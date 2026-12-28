//! Executing a plan: read a stream, route each batch to its table, rename to
//! destination columns, stamp system columns, stage, then commit every table of
//! the stream together with its new cursor. Destinations that keep state commit
//! the cursor in the same transaction as the data; otherwise it is saved to
//! files right after.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use arrow::record_batch::RecordBatch;
use chrono::{DateTime, Utc};
use futures::StreamExt;
use haul_core::batch::{max_cursor, stamp_system_columns};
use haul_core::config::{PipelineConfig, resolve_placeholders};
use haul_core::destination::{Destination, DestinationTable, StateUpdate, StreamTarget, StreamWriter};
use haul_core::error::{HaulError, Result};
use haul_core::mapping::ColumnMapper;
use haul_core::source::{KeyStream, ReadRequest, Source, SourceBatch};
use haul_core::state::{CursorValue, PipelineState, StateBackend, StateStore, StreamState};
use haul_core::sync::{RunDecision, WriteMode, decide_run};
use serde::Serialize;

use crate::plan::{Plan, StreamPlan, TablePlan, mapper_for};
use crate::retry;

/// How far one run goes: a row limit or dry run for previews, and which
/// streams it covers.
#[derive(Debug, Clone)]
pub struct RunOptions {
    /// Stop each stream after roughly this many rows. A limited run is a
    /// preview: state is not advanced and nothing is soft-deleted, because a
    /// partial read says nothing about rows it did not reach.
    pub limit: Option<usize>,
    /// Plan and open connections, move nothing, save nothing.
    pub dry_run: bool,
    /// Only these streams, by qualified source name.
    pub only: Vec<String>,
    /// How long to wait before each new try of a stream whose source dropped.
    /// Previews never try again: someone is waiting for the answer.
    pub retry_waits: Vec<Duration>,
}

impl Default for RunOptions {
    fn default() -> Self {
        Self {
            limit: None,
            dry_run: false,
            only: vec![],
            retry_waits: retry::WAITS.to_vec(),
        }
    }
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
    /// Whether this run knew every key the source has, so each row that is gone
    /// there is marked as deleted by now.
    pub deletes_checked: bool,
    /// Rows the source had and the table did not, found by that check and read
    /// by key: ones saved with a cursor value the stream was already past.
    #[serde(skip_serializing_if = "is_none")]
    pub rows_recovered: u64,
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
    /// Wall time for the stream, in ms, retries included.
    pub duration_ms: u128,
    /// Times the stream was read again from the start because the source
    /// dropped. Nothing from the tries before it landed.
    #[serde(skip_serializing_if = "is_zero")]
    pub retries: usize,
    /// What went wrong without stopping the stream, such as a check for deleted
    /// rows the source refused.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
    /// Why the check for deleted rows did not finish, for the run history. The
    /// report says it in `warnings`.
    #[serde(skip)]
    pub deletes_error: Option<HaulError>,
    /// Why the stream failed, with a fix. None unless `status` is `failed`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<HaulError>,
}

fn is_zero(n: &usize) -> bool {
    *n == 0
}

fn is_none(rows: &u64) -> bool {
    *rows == 0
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

/// Runs every stream in the plan, `read.streams` at a time, committing state
/// with each one. A stream whose source drops is read again from the start: no
/// try lands anything until it has read everything, so this is safe for every
/// write mode. `files` holds state only for destinations that cannot keep it.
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
    let state = state_backend(destination, files).load(&plan.pipeline)?;
    let salt = if options.dry_run {
        String::new()
    } else {
        hash_salt(plan, pipeline, options)?
    };
    let streams: Vec<&StreamPlan> = plan
        .streams
        .iter()
        .filter(|s| options.only.is_empty() || options.only.contains(&s.stream))
        .collect();
    let at_once = pipeline.read.streams.clamp(1, streams.len().max(1));
    let run = Run {
        plan,
        pipeline,
        source,
        destination,
        files,
        options,
        run_id: &run_id,
        salt: salt.as_bytes(),
        started_at,
        streams,
        next: AtomicUsize::new(0),
        state: Mutex::new(state),
    };
    let mut results = if at_once == 1 {
        run.take_streams().await?
    } else {
        run.side_by_side(at_once)?
    };
    results.sort_by_key(|(position, _)| *position);
    let streams: Vec<StreamResult> = results.into_iter().map(|(_, result)| result).collect();

    let report = RunReport {
        pipeline: plan.pipeline.clone(),
        run_id,
        started_at,
        finished_at: Utc::now(),
        ok: streams.iter().all(|s| s.error.is_none()),
        dry_run: options.dry_run,
        state_saved: !options.is_preview(),
        streams,
    };
    // A preview is not a run anyone should find in a trend.
    if !options.is_preview() {
        crate::history::record(destination, &crate::history::of_sync(&report));
    }
    Ok(report)
}

/// One run of a pipeline, shared by whatever runs its streams.
struct Run<'a> {
    plan: &'a Plan,
    pipeline: &'a PipelineConfig,
    source: &'a dyn Source,
    destination: &'a dyn Destination,
    files: &'a StateStore,
    options: &'a RunOptions,
    run_id: &'a str,
    /// What `hash:` columns are hashed with. Empty when no stream hashes.
    salt: &'a [u8],
    started_at: DateTime<Utc>,
    /// What this run covers, in plan order.
    streams: Vec<&'a StreamPlan>,
    /// The next stream nobody has taken yet.
    next: AtomicUsize,
    /// State as loaded, plus what this run saved.
    state: Mutex<PipelineState>,
}

/// A stream's place in the plan, and how it went.
type Placed = (usize, StreamResult);

impl Run<'_> {
    /// Runs streams on threads of their own. A stream is half waiting for the
    /// source and half blocking work (mapping, staging, merging), so tasks
    /// sharing one thread would still take turns.
    fn side_by_side(&self, threads: usize) -> Result<Vec<Placed>> {
        let runtime = tokio::runtime::Handle::current();
        tokio::task::block_in_place(|| {
            std::thread::scope(|scope| {
                let workers: Vec<_> = (0..threads)
                    .map(|_| scope.spawn(|| runtime.block_on(self.take_streams())))
                    .collect();
                let mut results = Vec::with_capacity(self.streams.len());
                for worker in workers {
                    match worker.join() {
                        Ok(done) => results.extend(done?),
                        Err(panic) => std::panic::resume_unwind(panic),
                    }
                }
                Ok(results)
            })
        })
    }

    /// Takes one stream after another until none is left.
    async fn take_streams(&self) -> Result<Vec<Placed>> {
        let mut results = Vec::new();
        loop {
            let position = self.next.fetch_add(1, Ordering::Relaxed);
            let Some(stream) = self.streams.get(position) else {
                return Ok(results);
            };
            results.push((position, self.stream(stream).await?));
        }
    }

    /// Runs one stream, again when its source drops. A stream that fails is a
    /// result; only state that cannot be saved to files is an error.
    async fn stream(&self, stream: &StreamPlan) -> Result<StreamResult> {
        let saved = self.state().stream(&stream.stream);
        let previous = if stream.starts_over {
            StreamState::default()
        } else {
            saved.clone()
        };
        let decision = decide_run(
            &stream.resolution,
            &previous,
            self.started_at,
            self.options.is_preview(),
        );
        let (started_at, timer) = (Utc::now(), std::time::Instant::now());
        let fresh = || StreamResult {
            stream: stream.stream.clone(),
            destination: stream.destination.clone(),
            status: "ok".into(),
            started_at,
            mode: decision.reason.to_string(),
            write: decision.write,
            rows_read: 0,
            rows_written: 0,
            rows_soft_deleted: 0,
            deletes_checked: false,
            rows_recovered: 0,
            batches: 0,
            cursor_from: if decision.full_read {
                None
            } else {
                previous.cursor.clone()
            },
            cursor_to: None,
            tables: vec![],
            duration_ms: 0,
            retries: 0,
            warnings: vec![],
            deletes_error: None,
            error: None,
        };
        let refused = stream.takes_over.as_ref().and_then(|t| t.refused.as_ref());
        if self.options.dry_run && refused.is_none() {
            return Ok(StreamResult {
                status: "planned".into(),
                ..fresh()
            });
        }
        let attempt = StreamRun {
            run: self,
            stream,
            decision: &decision,
        };
        let waits: &[Duration] = if self.options.is_preview() {
            &[]
        } else {
            &self.options.retry_waits
        };
        let mut retries = 0;
        let (mut result, outcome) = loop {
            let mut result = fresh();
            let outcome = attempt.execute(&previous, &mut result).await;
            if let Err(error) = &outcome
                && retry::again(&stream.stream, error, retries, waits).await
            {
                retries += 1;
                continue;
            }
            break (result, outcome);
        };
        match outcome {
            Ok(saved) => self.save(stream, saved)?,
            Err(error) => {
                self.record_failure(stream, &saved, &error);
                result.status = "failed".into();
                result.error = Some(error);
            }
        }
        result.retries = retries;
        result.duration_ms = timer.elapsed().as_millis();
        Ok(result)
    }

    fn state(&self) -> std::sync::MutexGuard<'_, PipelineState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Keeps a stream's new state, in files when the destination has not
    /// committed it with the data.
    fn save(&self, stream: &StreamPlan, saved: StreamState) -> Result<()> {
        if self.options.is_preview() {
            return Ok(());
        }
        let mut state = self.state();
        state.set_stream(&stream.stream, saved);
        if self.destination.state().is_none() {
            self.files.save(&self.plan.pipeline, &state)?;
        }
        Ok(())
    }

    /// A failure that is not recorded is a failure nobody can read back: `haul
    /// status` reports it from here. Previews leave state alone, and a state
    /// write that fails must not replace the error that caused it.
    fn record_failure(&self, stream: &StreamPlan, previous: &StreamState, error: &HaulError) {
        tracing::error!(stream = %stream.stream, error = %error, "stream failed");
        if self.options.is_preview() {
            return;
        }
        let failed = previous.failed(self.started_at, error);
        // Held while files are written, so two streams cannot save over each
        // other.
        let mut state = self.state();
        state.set_stream(&stream.stream, failed.clone());
        if let Err(e) =
            state_backend(self.destination, self.files).save_stream(&self.plan.pipeline, &stream.stream, &failed)
        {
            tracing::warn!(stream = %stream.stream, error = %e, "cannot record the failure");
        }
    }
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

/// Keys looked up at the source in one query.
const LOOKED_UP: usize = 50_000;

/// One try at a stream.
struct StreamRun<'a> {
    run: &'a Run<'a>,
    stream: &'a StreamPlan,
    decision: &'a RunDecision,
}

impl StreamRun<'_> {
    async fn execute(&self, previous: &StreamState, result: &mut StreamResult) -> Result<StreamState> {
        if let Some(refused) = self.stream.takes_over.as_ref().and_then(|t| t.refused.as_ref()) {
            return Err(refused.into());
        }
        let mut sinks: Vec<TableSink> = Vec::with_capacity(1 + self.stream.children.len());
        for table_plan in std::iter::once(&self.stream.root).chain(self.stream.children.iter()) {
            sinks.push(TableSink {
                plan: table_plan.clone(),
                mapper: mapper_for(&table_plan.table, &table_plan.destination_table, self.run.plan.naming)?,
            });
        }
        let tables: Vec<DestinationTable> = sinks.iter().map(|s| s.plan.destination_table.clone()).collect();
        let target = StreamTarget {
            pipeline: &self.run.plan.pipeline,
            source: &self.run.plan.source,
            source_description: self.run.plan.source_description.as_deref(),
            stream: &self.stream.stream,
            run_id: self.run.run_id,
            synced_at: self.run.started_at,
            mode: self.decision.write,
            tables: &tables,
        };
        let mut writer = tokio::task::block_in_place(|| self.run.destination.begin(&target))?;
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
            options: self.run.pipeline.read.clone(),
            row_limit: self.run.options.limit,
            now: self.run.started_at,
        };
        let (mut batches, keys) = if self.decision.lists_keys {
            let (rows, keys) = self.run.source.read_with_keys(request).await?;
            (rows, Some(keys))
        } else {
            (self.run.source.read(request).await?, None)
        };

        let cursor_column = self.stream.resolution.sync.cursor_column().map(str::to_string);
        let mut cursor_seen: Option<CursorValue> = None;

        while let Some(item) = batches.next().await {
            let item = item?;
            // Read from the batch as the source sent it, before selection.
            if item.table == self.stream.root.source
                && let Some(column) = &cursor_column
                && item.batch.schema().index_of(column).is_ok()
                && let Some(value) = max_cursor(&item.batch, column)?
            {
                cursor_seen = Some(match cursor_seen.take() {
                    Some(current) => current.max(value),
                    None => value,
                });
            }
            self.stage(&item, &index, &mut sinks, writer.as_mut(), result)?;
        }

        // The rows are read, and land whether or not the check works: a source
        // that refuses it, or takes too long, must not hold back what is new.
        result.deletes_checked = match keys {
            None => self.read_all_there_is(previous),
            Some(keys) => match self
                .find_deletes(keys, &index, &mut sinks, writer.as_mut(), result)
                .await
            {
                Ok(()) => true,
                Err(e) => {
                    tracing::warn!(stream = %self.stream.stream, error = %e, "the check for deleted rows did not finish");
                    result.warnings.push(e.message.clone());
                    result.deletes_error = Some(e);
                    false
                }
            },
        };

        let cursor_to = match (previous.cursor.clone(), cursor_seen) {
            (Some(prev), Some(seen)) => Some(prev.max(seen)),
            (prev, seen) => seen.or(prev),
        };
        let part_filled = self
            .stream
            .part_filled_after(previous, self.decision, self.run.started_at);
        let new: Vec<&str> = part_filled
            .iter()
            .filter(|(column, since)| previous.part_filled.get(*column) != Some(since))
            .map(|(column, _)| column.as_str())
            .collect();
        if !new.is_empty() && !self.run.options.is_preview() {
            result.warnings.push(format!(
                "new in {}: {}. Rows that landed before and do not change stay without it; {}",
                self.stream.destination,
                new.join(", "),
                self.stream.how_to_fill(&self.run.plan.pipeline)
            ));
        }
        let new_state = StreamState {
            cursor: cursor_to.clone(),
            last_run_at: Some(self.run.started_at),
            last_full_refresh_at: if self.decision.full_read {
                Some(self.run.started_at)
            } else {
                previous.last_full_refresh_at
            },
            deletes_checked_at: if result.deletes_checked {
                Some(self.run.started_at)
            } else {
                previous.deletes_checked_at
            },
            rows_moved_total: previous.rows_moved_total + result.rows_read,
            runs: previous.runs + 1,
            last_attempt_at: Some(self.run.started_at),
            last_error: None,
            landed_in: Some(self.stream.destination.clone()),
            columns: self
                .run
                .source
                .reads_whole_tables()
                .then(|| self.stream.landing_columns()),
            part_filled,
        };

        // Previews never move the cursor. Destinations that keep state commit
        // it with the data; for the rest the caller saves it to files.
        let keeps_state = self.run.destination.state().is_some();
        let update = (keeps_state && !self.run.options.is_preview()).then_some(StateUpdate {
            pipeline: &self.run.plan.pipeline,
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

    /// Gives one batch to the writer, as its table holds it: selected, renamed
    /// and stamped.
    fn stage(
        &self,
        item: &SourceBatch,
        index: &HashMap<String, usize>,
        sinks: &mut [TableSink],
        writer: &mut dyn StreamWriter,
        result: &mut StreamResult,
    ) -> Result<()> {
        let (sink_index, sink) = index
            .get(&item.table)
            .and_then(|&i| Some((i, sinks.get_mut(i)?)))
            .ok_or_else(|| {
                HaulError::internal(format!(
                    "source produced rows for {} while reading {}",
                    item.table, self.stream.stream
                ))
            })?;
        if sink_index == 0 {
            result.rows_read += item.batch.num_rows() as u64;
        }
        let mapped = self.as_landed(sink, &item.batch)?;
        let dest: &DestinationTable = &sink.plan.destination_table;
        let stamped = stamp_system_columns(&mapped, &dest.system, self.run.started_at, false, dest.has_surrogate)?;
        result.batches += 1;
        tokio::task::block_in_place(|| writer.write(sink_index, &stamped))
    }

    /// Whether a run that lists no keys leaves no row unmarked that is gone:
    /// it marked them itself, or no row was there before its own.
    fn read_all_there_is(&self, previous: &StreamState) -> bool {
        let first = previous.last_run_at.is_none() && self.stream.takes_over.as_ref().is_none_or(|t| t.rows == 0);
        self.decision.full_read
            && !self.run.options.is_preview()
            && match self.decision.write {
                WriteMode::Replace => true,
                WriteMode::Merge => first && self.stream.resolution.marks_deleted,
                WriteMode::Append => false,
            }
    }

    /// The columns that land, hashed where the stream says so, under the names
    /// they land with. Selection runs on source names.
    fn as_landed(&self, sink: &mut TableSink, batch: &RecordBatch) -> Result<RecordBatch> {
        let selected = sink.plan.selection.project(batch, self.run.salt)?;
        sink.mapper.map_batch(&selected)
    }

    /// Compares every key the source has with the table. Rows the source no
    /// longer has are marked at commit. Rows it has and the table does not were
    /// saved with a cursor value the stream had already passed, by a transaction
    /// that took long to commit or a restored backup: they are read now.
    async fn find_deletes(
        &self,
        mut keys: KeyStream,
        index: &HashMap<String, usize>,
        sinks: &mut [TableSink],
        writer: &mut dyn StreamWriter,
        result: &mut StreamResult,
    ) -> Result<()> {
        let unfinished = |what: &str, e: HaulError| {
            let again = "The rows read landed, and the next run tries again.";
            HaulError::extract(format!("{what}: {}. {again}", e.message.trim_end_matches('.')))
        };
        let not_looked = |e| unfinished("deleted rows were not looked for", e);
        let mut whole = false;
        while let Some(batch) = keys.next().await {
            let batch = batch.map_err(not_looked)?;
            whole = batch.num_rows() == 0;
            let root = sinks
                .first_mut()
                .ok_or_else(|| HaulError::internal("a stream has no root table"))?;
            let landed = self.as_landed(root, &batch).map_err(not_looked)?;
            tokio::task::block_in_place(|| writer.write_keys(&landed)).map_err(not_looked)?;
        }
        if !whole {
            return Err(not_looked(HaulError::internal(
                "the source's list of keys was cut short",
            )));
        }
        let missing = tokio::task::block_in_place(|| writer.compare_keys()).map_err(not_looked)?;
        if missing == 0 {
            return Ok(());
        }
        let not_read = |e| unfinished("rows the table does not have yet were found and not read", e);
        let root = &self.stream.root;
        if root.table.primary_key.iter().any(|k| root.selection.hashes(k)) {
            result.warnings.push(format!(
                "rows at the source that are not in the table: {missing}. Their key is hashed, so they cannot be looked up. A run with `mode: full_refresh` lands them"
            ));
            return Ok(());
        }
        while let Some(keys) = tokio::task::block_in_place(|| writer.next_missing_keys(LOOKED_UP)).map_err(not_read)? {
            let options = &self.run.pipeline.read;
            let mut rows = self
                .run
                .source
                .read_rows(&root.table, keys, options)
                .await
                .map_err(not_read)?;
            while let Some(item) = rows.next().await {
                let item = item.map_err(not_read)?;
                result.rows_recovered += item.batch.num_rows() as u64;
                self.stage(&item, index, sinks, writer, result)?;
            }
        }
        Ok(())
    }
}
