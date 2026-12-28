//! Executing a plan: read a stream, route each batch to its table, rename to
//! destination columns, stamp system columns, stage, then commit every table of
//! the stream together with its new cursor. Destinations that keep state commit
//! the cursor in the same transaction as the data; otherwise it is saved to
//! files right after.

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use futures::StreamExt;
use haul_core::batch::{max_cursor, stamp_system_columns};
use haul_core::config::{PipelineConfig, resolve_placeholders};
use haul_core::destination::{Destination, DestinationTable, StateUpdate, StreamTarget};
use haul_core::error::{HaulError, Result};
use haul_core::mapping::ColumnMapper;
use haul_core::source::{ReadRequest, Source};
use haul_core::state::{CursorValue, StateBackend, StateStore, StreamState};
use haul_core::sync::{RunDecision, WriteMode, decide_run};
use serde::Serialize;

use crate::plan::{Plan, StreamPlan, TablePlan, mapper_for};

/// How far one run goes: a row limit or dry run for previews, and which
/// streams it covers.
#[derive(Debug, Clone, Default)]
pub struct RunOptions {
    /// Stop each stream after roughly this many rows. A limited run is a
    /// preview: state is not advanced and nothing is soft-deleted, because a
    /// partial read says nothing about rows it did not reach.
    pub limit: Option<usize>,
    /// Plan and open connections, move nothing, save nothing.
    pub dry_run: bool,
    /// Only these streams, by qualified source name.
    pub only: Vec<String>,
}

impl RunOptions {
    /// True when the run must leave state untouched.
    pub fn is_preview(&self) -> bool {
        self.limit.is_some() || self.dry_run
    }
}

/// What one run wrote to one table, root or child.
#[derive(Debug, Serialize)]
pub struct TableResult {
    /// Qualified source name of the table.
    pub source: String,
    /// The table written, as `schema.table` in destination names.
    pub destination: String,
    /// Rows inserted, new or replacing a row with the same key.
    pub rows_written: u64,
    /// Rows marked deleted because a `replace` write did not see them.
    pub rows_soft_deleted: u64,
    /// Columns added to the table during this run.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub columns_added: Vec<String>,
    /// Columns whose type widened during this run, as `name: from -> to`.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub columns_widened: Vec<String>,
}

/// How one stream's run went: what was read and written, and where its
/// cursor ended.
#[derive(Debug, Serialize)]
pub struct StreamResult {
    /// Qualified source name of the root table; also the state key.
    pub stream: String,
    /// Where the root table lands, as `schema.table` in destination names.
    pub destination: String,
    /// `ok`, `failed`, or `planned` in a dry run.
    pub status: String,
    /// When this stream started, UTC.
    pub started_at: DateTime<Utc>,
    /// `initial load`, `incremental`, `full refresh` or `periodic full refresh`.
    pub mode: String,
    /// The write mode this run used, which can differ from the plan's: a
    /// periodic full refresh uses `replace`, a preview never does.
    pub write: WriteMode,
    /// Rows read for the root table.
    pub rows_read: u64,
    /// Rows written across the root and its child tables.
    pub rows_written: u64,
    /// Rows soft-deleted across the root and its child tables.
    pub rows_soft_deleted: u64,
    /// Batches received from the source, root and child tables together.
    pub batches: u64,
    /// The saved cursor this run read past. None when it read everything.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cursor_from: Option<CursorValue>,
    /// The cursor after this run, saved unless it was a preview. None when the
    /// stream has no cursor, or the run failed or was a dry run.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cursor_to: Option<CursorValue>,
    /// One entry per table written, the root first. Empty when nothing was committed.
    pub tables: Vec<TableResult>,
    /// Wall time for the stream, in ms.
    pub duration_ms: u128,
    /// Why the stream failed, with a fix. None unless `status` is `failed`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<HaulError>,
}

/// What one run of a pipeline did, stream by stream; the document `haul sync`
/// prints.
#[derive(Debug, Serialize)]
pub struct RunReport {
    /// False when any stream failed; the other streams still ran and committed.
    pub ok: bool,
    /// Pipeline name in haul.yaml.
    pub pipeline: String,
    /// This run's id, its start time then random hex
    /// (`20260919021530_1a2b3c4d`); staging tables are named after it.
    pub run_id: String,
    /// When the run started, UTC; every row it writes carries this as its
    /// synced time.
    pub started_at: DateTime<Utc>,
    /// When the last stream finished, UTC.
    pub finished_at: DateTime<Utc>,
    /// True for `--dry-run`: streams were planned, nothing was read or written.
    pub dry_run: bool,
    /// False for previews (`--limit`, `--dry-run`): cursors were not advanced.
    pub state_saved: bool,
    /// One result per stream run, in plan order.
    pub streams: Vec<StreamResult>,
}

impl RunReport {
    /// Rows read across every stream's root table.
    pub fn rows_read(&self) -> u64 {
        self.streams.iter().map(|s| s.rows_read).sum()
    }
}

/// Where a pipeline's state lives: in the destination when it keeps state,
/// otherwise in `files`.
pub fn state_backend<'a>(destination: &'a dyn Destination, files: &'a StateStore) -> &'a dyn StateBackend {
    destination.state().unwrap_or(files)
}

/// Runs every stream in the plan, sequentially, committing state with each
/// one. `files` holds state only for destinations that cannot keep it.
pub async fn run(
    plan: &Plan,
    pipeline: &PipelineConfig,
    source: &dyn Source,
    destination: &dyn Destination,
    files: &StateStore,
    options: &RunOptions,
) -> Result<RunReport> {
    let started_at = Utc::now();
    let run_id = haul_core::run::new_run_id(started_at);
    let mut state = state_backend(destination, files).load(&plan.pipeline)?;
    let mut results = Vec::with_capacity(plan.streams.len());
    let mut ok = true;
    let salt = if options.dry_run {
        String::new()
    } else {
        hash_salt(plan, pipeline, options)?
    };

    for stream_plan in &plan.streams {
        if !options.only.is_empty() && !options.only.contains(&stream_plan.stream) {
            continue;
        }
        let previous = state.stream(&stream_plan.stream);
        let decision = decide_run(&stream_plan.resolution, &previous, started_at, options.is_preview());
        let mut result = StreamResult {
            stream: stream_plan.stream.clone(),
            destination: stream_plan.destination.clone(),
            status: "ok".into(),
            started_at: Utc::now(),
            mode: decision.reason.to_string(),
            write: decision.write,
            rows_read: 0,
            rows_written: 0,
            rows_soft_deleted: 0,
            batches: 0,
            cursor_from: if decision.full_read {
                None
            } else {
                previous.cursor.clone()
            },
            cursor_to: None,
            tables: vec![],
            duration_ms: 0,
            error: None,
        };
        let timer = std::time::Instant::now();

        if options.dry_run {
            result.status = "planned".into();
        } else {
            let ctx = StreamRun {
                plan,
                stream: stream_plan,
                pipeline,
                source,
                destination,
                run_id: &run_id,
                salt: salt.as_bytes(),
                synced_at: started_at,
                decision: &decision,
                options,
            };
            match ctx.execute(&previous, &mut result).await {
                Ok(new_state) => {
                    if !options.is_preview() {
                        state.set_stream(&stream_plan.stream, new_state);
                        if destination.state().is_none() {
                            files.save(&plan.pipeline, &state)?;
                        }
                    }
                }
                Err(error) => {
                    ok = false;
                    tracing::error!(stream = %stream_plan.stream, error = %error, "stream failed");
                    // A failure that is not recorded is a failure nobody can
                    // read back: `haul status` reports it from here. Previews
                    // leave state alone, and a state write that fails must not
                    // replace the error that caused it.
                    if !options.is_preview()
                        && let Err(e) = state_backend(destination, files).save_stream(
                            &plan.pipeline,
                            &stream_plan.stream,
                            &previous.failed(started_at, &error),
                        )
                    {
                        tracing::warn!(stream = %stream_plan.stream, error = %e, "cannot record the failure");
                    }
                    result.status = "failed".into();
                    result.error = Some(error);
                }
            }
        }
        result.duration_ms = timer.elapsed().as_millis();
        results.push(result);
    }

    let report = RunReport {
        pipeline: plan.pipeline.clone(),
        run_id,
        started_at,
        finished_at: Utc::now(),
        ok,
        dry_run: options.dry_run,
        state_saved: !options.is_preview(),
        streams: results,
    };
    // A preview is not a run anyone should find in a trend.
    if !options.is_preview() {
        crate::history::record(destination, &crate::history::of_sync(&report));
    }
    Ok(report)
}

/// The pipeline's `hash_salt`, resolved, when a stream this run covers hashes
/// a column. A run that hashes nothing never reads the secret.
fn hash_salt(plan: &Plan, pipeline: &PipelineConfig, options: &RunOptions) -> Result<String> {
    let hashes = plan
        .streams
        .iter()
        .filter(|s| options.only.is_empty() || options.only.contains(&s.stream))
        .flat_map(|s| std::iter::once(&s.root).chain(s.children.iter()))
        .any(|t| t.selection.hashes_any());
    if !hashes {
        return Ok(String::new());
    }
    let reference = pipeline.hash_salt.as_deref().ok_or_else(|| {
        HaulError::config(format!(
            "pipeline {} hashes columns and has no `hash_salt`",
            plan.pipeline
        ))
        .with_fix("Add `hash_salt: ${secret:HAUL_HASH_SALT}` to the pipeline.")
    })?;
    let salt = resolve_placeholders(reference)?;
    if salt.trim().is_empty() {
        return Err(
            HaulError::auth(format!("the hash salt of pipeline {} is empty", plan.pipeline))
                .with_fix("Set the variable `hash_salt` names to a long random value, and keep it: changing it changes every hash."),
        );
    }
    Ok(salt)
}

/// A table being written during one stream run.
struct TableSink {
    plan: TablePlan,
    mapper: ColumnMapper,
}

struct StreamRun<'a> {
    plan: &'a Plan,
    stream: &'a StreamPlan,
    pipeline: &'a PipelineConfig,
    source: &'a dyn Source,
    destination: &'a dyn Destination,
    run_id: &'a str,
    /// What `hash:` columns are hashed with. Empty when no stream hashes.
    salt: &'a [u8],
    synced_at: DateTime<Utc>,
    decision: &'a RunDecision,
    options: &'a RunOptions,
}

impl StreamRun<'_> {
    async fn execute(&self, previous: &StreamState, result: &mut StreamResult) -> Result<StreamState> {
        let mut sinks: Vec<TableSink> = Vec::with_capacity(1 + self.stream.children.len());
        for table_plan in std::iter::once(&self.stream.root).chain(self.stream.children.iter()) {
            sinks.push(TableSink {
                plan: table_plan.clone(),
                mapper: mapper_for(&table_plan.table, &table_plan.destination_table, self.plan.naming)?,
            });
        }
        let tables: Vec<DestinationTable> = sinks.iter().map(|s| s.plan.destination_table.clone()).collect();
        let target = StreamTarget {
            pipeline: &self.plan.pipeline,
            source: &self.plan.source,
            source_description: self.plan.source_description.as_deref(),
            stream: &self.stream.stream,
            run_id: self.run_id,
            mode: self.decision.write,
            tables: &tables,
        };
        let mut writer = tokio::task::block_in_place(|| self.destination.begin(&target))?;
        let index: HashMap<String, usize> = sinks
            .iter()
            .enumerate()
            .map(|(i, s)| (s.plan.source.clone(), i))
            .collect();

        let read_state = StreamState {
            cursor: if self.decision.full_read {
                None
            } else {
                previous.cursor.clone()
            },
            ..previous.clone()
        };
        let request = ReadRequest {
            table: self.stream.root.table.clone(),
            children: self.stream.children.iter().map(|c| c.table.clone()).collect(),
            mode: self.stream.resolution.sync.clone(),
            state: read_state,
            options: self.pipeline.read.clone(),
            row_limit: self.options.limit,
            now: self.synced_at,
        };
        let mut batches = self.source.read(request).await?;

        let cursor_column = self.stream.resolution.sync.cursor_column().map(str::to_string);
        let mut cursor_seen: Option<CursorValue> = None;

        while let Some(item) = batches.next().await {
            let item = item?;
            let (sink_index, sink) = index
                .get(&item.table)
                .and_then(|&i| Some((i, sinks.get_mut(i)?)))
                .ok_or_else(|| {
                    HaulError::internal(format!(
                        "source produced rows for {} while reading {}",
                        item.table, self.stream.stream
                    ))
                })?;
            let is_root = sink_index == 0;
            if is_root {
                if let Some(column) = &cursor_column
                    && item.batch.schema().index_of(column).is_ok()
                    && let Some(value) = max_cursor(&item.batch, column)?
                {
                    cursor_seen = Some(match cursor_seen.take() {
                        Some(current) => current.max(value),
                        None => value,
                    });
                }
                result.rows_read += item.batch.num_rows() as u64;
            }
            // Selection runs on source names, after the cursor was read from
            // the batch as the source sent it.
            let selected = sink.plan.selection.project(&item.batch, self.salt)?;
            let mapped = sink.mapper.map_batch(&selected)?;
            let dest: &DestinationTable = &sink.plan.destination_table;
            let stamped = stamp_system_columns(&mapped, &dest.system, self.synced_at, false, dest.has_surrogate)?;
            result.batches += 1;
            tokio::task::block_in_place(|| writer.write(sink_index, &stamped))?;
        }

        let cursor_to = match (previous.cursor.clone(), cursor_seen) {
            (Some(prev), Some(seen)) => Some(prev.max(seen)),
            (prev, seen) => seen.or(prev),
        };
        let new_state = StreamState {
            cursor: cursor_to.clone(),
            last_run_at: Some(self.synced_at),
            last_full_refresh_at: if self.decision.full_read {
                Some(self.synced_at)
            } else {
                previous.last_full_refresh_at
            },
            rows_moved_total: previous.rows_moved_total + result.rows_read,
            runs: previous.runs + 1,
            last_attempt_at: Some(self.synced_at),
            last_error: None,
        };

        // Previews never move the cursor. Destinations that keep state commit
        // it with the data; for the rest the caller saves it to files.
        let keeps_state = self.destination.state().is_some();
        let update = (keeps_state && !self.options.is_preview()).then_some(StateUpdate {
            pipeline: &self.plan.pipeline,
            stream: &self.stream.stream,
            state: &new_state,
        });
        let summaries = tokio::task::block_in_place(|| writer.commit(update))?;
        for (sink, summary) in sinks.into_iter().zip(summaries) {
            result.rows_written += summary.rows_written;
            result.rows_soft_deleted += summary.rows_soft_deleted;
            result.tables.push(TableResult {
                source: sink.plan.source,
                destination: sink.plan.destination,
                rows_written: summary.rows_written,
                rows_soft_deleted: summary.rows_soft_deleted,
                columns_added: summary.columns_added,
                columns_widened: summary.columns_widened,
            });
        }
        result.cursor_to = cursor_to;
        Ok(new_state)
    }
}
