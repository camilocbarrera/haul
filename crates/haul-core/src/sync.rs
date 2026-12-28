//! Sync and write modes, the rule that picks them when a stream says `auto`,
//! and the per-run decision between an incremental read and a full refresh.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::error::{HaulError, Result};
use crate::schema::{TableKind, TableSchema};
use crate::state::StreamState;
use crate::types::CursorKind;

/// How a stream is read, as written in config. `Auto` is resolved at plan time.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum SyncMode {
    /// Chosen at plan time from the primary key, source hints and cursor candidates.
    #[default]
    Auto,
    /// Read the whole table every run. Writes with `replace` unless `write` says otherwise.
    FullRefresh,
    /// Read rows past the saved cursor. Writes with `merge` unless `write` says otherwise.
    Incremental {
        /// Column whose growing values mark new or changed rows.
        cursor: String,
        /// Seconds to re-read behind the saved cursor, for rows that land late.
        #[serde(default)]
        lookback_seconds: u64,
    },
    /// Read rows past the saved cursor. Writes with `append` unless `write` says otherwise.
    Append {
        /// Column whose growing values mark new rows.
        cursor: String,
        /// Seconds to re-read behind the saved cursor, for rows that land late.
        #[serde(default)]
        lookback_seconds: u64,
    },
    /// Log-based change data capture. Not available yet; resolving it fails.
    Cdc,
    /// Rows with a newer Postgres `xmin`. Not available yet; resolving it fails.
    Xmin,
}

/// How rows are applied at the destination.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WriteMode {
    /// Upsert by key: the primary key, or the surrogate id without one.
    Merge,
    /// Upsert by key, then soft-delete rows missing from this run.
    Replace,
    /// Insert only.
    Append,
}

/// How often a cursor stream looks for rows that are gone at the source, by
/// listing the key of every row there. Written `always`, `never`, or a duration
/// such as `24h`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DetectDeletes {
    /// Rows are never marked as deleted, by a full read either.
    Never,
    /// At least this often, in seconds. 0 is on every run.
    Every(u64),
}

impl DetectDeletes {
    fn parse(text: &str) -> Option<Self> {
        match text.trim() {
            "never" => Some(Self::Never),
            "always" => Some(Self::Every(0)),
            every => crate::duration::parse(every).ok().map(|d| Self::Every(d.as_secs())),
        }
    }
}

impl std::fmt::Display for DetectDeletes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Never => f.write_str("never"),
            Self::Every(0) => f.write_str("always"),
            Self::Every(seconds) => f.write_str(&crate::duration::text(*seconds)),
        }
    }
}

impl Serialize for DetectDeletes {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for DetectDeletes {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        let given = serde_json::Value::deserialize(deserializer)?;
        given.as_str().and_then(Self::parse).ok_or_else(|| {
            serde::de::Error::custom(format!(
                "`detect_deletes` is always, never or a duration such as 24h, not {given}"
            ))
        })
    }
}

/// Tables up to this many rows have their keys listed on every run, which asks
/// little of the source. Larger ones once a day.
pub const SMALL_TABLE_ROWS: i64 = 100_000;
/// What stands for a small table when the source has not counted its rows.
const SMALL_TABLE_BYTES: i64 = 8 * 1024 * 1024;
const DAY: u64 = 86_400;

/// How often a table's keys are listed when the stream does not say. Not at all
/// for a view: a row it stops showing may well still exist.
fn default_key_listing(table: &TableSchema) -> Option<u64> {
    let small = match table.estimated_rows.filter(|rows| *rows > 0) {
        Some(rows) => rows <= SMALL_TABLE_ROWS,
        // A partitioned table has no size of its own to go by.
        None => table.kind == TableKind::Table && table.estimated_bytes.is_some_and(|b| b <= SMALL_TABLE_BYTES),
    };
    match table.kind {
        TableKind::View => None,
        _ if small => Some(0),
        _ => Some(DAY),
    }
}

/// A sync mode with `Auto` resolved and the cursor validated against the table.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum ResolvedSyncMode {
    /// Read the whole table.
    FullRefresh,
    /// Read past the saved cursor, or everything when none is saved.
    Cursor {
        /// Source column the cursor tracks.
        column: String,
        /// Kind of values in that column.
        kind: CursorKind,
        /// Seconds to re-read behind the saved cursor.
        lookback_seconds: u64,
    },
}

impl ResolvedSyncMode {
    /// The cursor column, for cursor reads.
    pub fn cursor_column(&self) -> Option<&str> {
        match self {
            ResolvedSyncMode::Cursor { column, .. } => Some(column),
            ResolvedSyncMode::FullRefresh => None,
        }
    }
}

/// Column names tried in order when a stream is `auto` and the source gave no
/// cursor hint. Matched case-insensitively. Update-style names come first so
/// upserts catch changes, then create-style names for append-only tables.
pub const CURSOR_PREFERENCE: &[&str] = &[
    "updated_at",
    "updatedat",
    "updated",
    "modified_at",
    "modifiedat",
    "last_modified",
    "last_updated",
    "created_at",
    "createdat",
    "created",
    "inserted_at",
    "timestamp",
    "ts",
    "id",
];

/// The outcome of resolving a stream's mode, with the reason for the plan.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Resolution {
    /// How the stream is read.
    pub sync: ResolvedSyncMode,
    /// How its rows are applied.
    pub write: WriteMode,
    /// Why this mode, in words, for the plan.
    pub reason: String,
    /// Periodic full refresh for cursor streams, which is how deletes are
    /// caught without log-based CDC.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub full_refresh_every_seconds: Option<u64>,
    /// How often a cursor stream lists every key the source has, to find the
    /// rows that are gone and those the cursor passed by. 0 is on every run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub list_keys_every_seconds: Option<u64>,
    /// Whether a row that is gone at the source is ever marked as deleted.
    pub marks_deleted: bool,
    /// The first read finds rows already in the table and returns every row the
    /// source has, so the ones it does not return are marked as deleted.
    #[serde(skip)]
    pub replaces_on_load: bool,
    /// What the plan should flag, such as a cursor column without an index.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
}

/// Overrides a stream's config can carry on top of its mode.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Overrides {
    /// Write mode from config; wins over the resolved one.
    pub write: Option<WriteMode>,
    /// Periodic full refresh from config; wins over the source's hint. Ignored for full refresh streams.
    pub full_refresh_every_seconds: Option<u64>,
    /// How rows gone at the source are looked for, from config.
    pub detect_deletes: Option<DetectDeletes>,
}

/// Resolve a configured mode against a discovered table.
pub fn resolve(mode: &SyncMode, overrides: &Overrides, table: &TableSchema) -> Result<Resolution> {
    let mut resolution = match mode {
        SyncMode::Auto => choose_auto(table),
        SyncMode::FullRefresh => Resolution {
            sync: ResolvedSyncMode::FullRefresh,
            write: WriteMode::Replace,
            reason: "configured full_refresh".into(),
            full_refresh_every_seconds: None,
            list_keys_every_seconds: None,
            marks_deleted: true,
            replaces_on_load: false,
            warnings: vec![],
        },
        SyncMode::Incremental {
            cursor,
            lookback_seconds,
        } => cursor_resolution(
            table,
            cursor,
            *lookback_seconds,
            WriteMode::Merge,
            "configured incremental",
        )?,
        SyncMode::Append {
            cursor,
            lookback_seconds,
        } => cursor_resolution(table, cursor, *lookback_seconds, WriteMode::Append, "configured append")?,
        SyncMode::Cdc => {
            return Err(
                HaulError::unsupported(format!("cdc is not available yet for {}", table.qualified_name()))
                    .with_fix("Use `mode: incremental` with a cursor, or `mode: auto`. Log-based CDC lands in week 3."),
            );
        }
        SyncMode::Xmin => {
            return Err(HaulError::unsupported(format!(
                "xmin sync is not available yet for {}",
                table.qualified_name()
            ))
            .with_fix("Use `mode: incremental` with a cursor, or `mode: auto`."));
        }
    };

    if let Some(write) = overrides.write {
        resolution.write = write;
    }
    if overrides.full_refresh_every_seconds.is_some() {
        resolution.full_refresh_every_seconds = overrides.full_refresh_every_seconds;
    }
    if matches!(resolution.sync, ResolvedSyncMode::FullRefresh) {
        resolution.full_refresh_every_seconds = None;
    }
    if resolution.write == WriteMode::Merge
        && !table.has_primary_key()
        && matches!(resolution.sync, ResolvedSyncMode::Cursor { .. })
    {
        return Err(HaulError::validation(format!(
            "{} has no primary key, so changed rows cannot be merged",
            table.qualified_name()
        ))
        .with_fix("Set `primary_key: [col, ...]` on the stream, or use `mode: append`."));
    }
    resolve_deletes(&mut resolution, overrides, table)?;
    Ok(resolution)
}

/// Settles how rows gone at the source are found. A setting that cannot hold
/// is an error: whoever wrote it would go on trusting the table.
fn resolve_deletes(resolution: &mut Resolution, overrides: &Overrides, table: &TableSchema) -> Result<()> {
    let refuse = |why: String, fix: &str| Err(HaulError::validation(why).with_fix(fix));
    let name = table.qualified_name();
    if overrides.detect_deletes == Some(DetectDeletes::Never) {
        if overrides.write == Some(WriteMode::Replace) {
            return refuse(
                format!("{name} has `write: replace`, which marks deleted rows, and `detect_deletes: never`"),
                "Keep one: `write: merge` with `detect_deletes: never` leaves rows gone at the source as they are.",
            );
        }
        if resolution.write == WriteMode::Replace {
            resolution.write = WriteMode::Merge;
        }
        resolution.marks_deleted = false;
        return Ok(());
    }
    let cursor = matches!(resolution.sync, ResolvedSyncMode::Cursor { .. });
    match (resolution.write, overrides.detect_deletes) {
        // Reading everything finds them.
        (WriteMode::Replace, _) => Ok(()),
        (WriteMode::Merge, set) if cursor && table.lists_keys => {
            resolution.list_keys_every_seconds = match set {
                Some(DetectDeletes::Every(seconds)) => Some(seconds),
                _ => default_key_listing(table),
            };
            Ok(())
        }
        (_, None) => Ok(()),
        (WriteMode::Append, _) => refuse(
            format!("{name} only appends, so its rows are never marked as deleted"),
            "Take `detect_deletes` off the stream, or use `mode: incremental`.",
        ),
        (WriteMode::Merge, _) if cursor => refuse(
            format!("this source cannot list the keys {name} has, which `detect_deletes` needs"),
            "Use `full_refresh_every: 24h`, which reads the whole table to find deleted rows.",
        ),
        (WriteMode::Merge, _) => refuse(
            format!("{name} has `write: merge`, which leaves rows gone at the source as they are"),
            "Take `write: merge` off the stream: a full refresh then marks them on every run.",
        ),
    }
}

impl Resolution {
    /// How often rows gone at the source are marked as deleted, in seconds, by
    /// whichever way comes first. 0 is on every run, None is never.
    pub fn deletes_every_seconds(&self) -> Option<u64> {
        if !self.marks_deleted {
            return None;
        }
        match (self.write, &self.sync) {
            (WriteMode::Append, _) | (WriteMode::Merge, ResolvedSyncMode::FullRefresh) => None,
            (WriteMode::Replace, ResolvedSyncMode::FullRefresh) => Some(0),
            _ => [self.list_keys_every_seconds, self.full_refresh_every_seconds]
                .into_iter()
                .flatten()
                .min(),
        }
    }
}

/// Whether something done this often is due again. A twentieth early counts: a
/// daily run starts some seconds sooner or later each day, and one that starts
/// sooner must not put it off by another day.
fn is_due(every_seconds: u64, last: Option<DateTime<Utc>>, now: DateTime<Utc>) -> bool {
    let enough = i64::try_from(every_seconds - every_seconds / 20).unwrap_or(i64::MAX);
    last.is_none_or(|last| (now - last).num_seconds() >= enough)
}

fn choose_auto(table: &TableSchema) -> Resolution {
    let hinted_write = table.hints.write;
    let full_every = table.hints.full_refresh_every_seconds;

    if !table.has_primary_key() {
        return Resolution {
            sync: ResolvedSyncMode::FullRefresh,
            write: hinted_write.unwrap_or(WriteMode::Replace),
            reason: "no primary key, so rows are keyed by a surrogate hash".into(),
            full_refresh_every_seconds: None,
            list_keys_every_seconds: None,
            marks_deleted: true,
            replaces_on_load: false,
            warnings: vec!["a surrogate id column will be added".into()],
        };
    }

    let hinted = table.hints.cursor.as_deref().and_then(|name| {
        table
            .cursor_candidate(name)
            .map(|c| (c, format!("auto: cursor {name} hinted by the source")))
    });
    let preferred = || {
        CURSOR_PREFERENCE.iter().find_map(|name| {
            table
                .cursor_candidates
                .iter()
                .find(|c| c.column.eq_ignore_ascii_case(name))
                .filter(|c| *name != "id" || c.kind == CursorKind::Integer)
                .map(|c| (c, format!("auto: cursor {} found by preference", c.column)))
        })
    };

    match hinted.or_else(preferred) {
        Some((candidate, reason)) => {
            let mut warnings = vec![];
            if !candidate.indexed {
                warnings.push(format!(
                    "cursor column {} is not indexed; incremental scans will be slow",
                    candidate.column
                ));
            }
            Resolution {
                sync: ResolvedSyncMode::Cursor {
                    column: candidate.column.clone(),
                    kind: candidate.kind,
                    lookback_seconds: 0,
                },
                write: hinted_write.unwrap_or(WriteMode::Merge),
                reason,
                full_refresh_every_seconds: full_every,
                list_keys_every_seconds: None,
                marks_deleted: true,
                replaces_on_load: false,
                warnings,
            }
        }
        None => Resolution {
            sync: ResolvedSyncMode::FullRefresh,
            write: match hinted_write {
                Some(WriteMode::Append) | None => WriteMode::Replace,
                Some(other) => other,
            },
            reason: "auto: no cursor candidate, so the table is re-read every run".into(),
            full_refresh_every_seconds: None,
            list_keys_every_seconds: None,
            marks_deleted: true,
            replaces_on_load: false,
            warnings: vec![],
        },
    }
}

fn cursor_resolution(
    table: &TableSchema,
    cursor: &str,
    lookback_seconds: u64,
    write: WriteMode,
    reason: &str,
) -> Result<Resolution> {
    let candidate = table.cursor_candidate(cursor).ok_or_else(|| {
        let available: Vec<&str> = table.cursor_candidates.iter().map(|c| c.column.as_str()).collect();
        let fix = if available.is_empty() {
            "This table has no timestamp, date or integer column to use as a cursor. Use `mode: full_refresh`."
                .to_string()
        } else {
            format!("Available cursor columns: {}.", available.join(", "))
        };
        HaulError::validation(format!(
            "cursor column {cursor:?} does not exist on {} or is not a cursor type",
            table.qualified_name()
        ))
        .with_fix(fix)
    })?;
    let mut warnings = vec![];
    if !candidate.indexed {
        warnings.push(format!(
            "cursor column {cursor} is not indexed; incremental scans will be slow"
        ));
    }
    Ok(Resolution {
        sync: ResolvedSyncMode::Cursor {
            column: candidate.column.clone(),
            kind: candidate.kind,
            lookback_seconds,
        },
        write,
        reason: reason.into(),
        full_refresh_every_seconds: table.hints.full_refresh_every_seconds,
        list_keys_every_seconds: None,
        marks_deleted: true,
        replaces_on_load: false,
        warnings,
    })
}

/// What one run actually does for a stream, given its resolution and state.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct RunDecision {
    /// Read everything, ignoring any saved cursor.
    pub full_read: bool,
    /// Write mode for this run. A due full refresh or a preview can change the resolved one.
    pub write: WriteMode,
    /// List every key the source has along with the new rows, to find the ones
    /// that are gone.
    pub lists_keys: bool,
    /// Why, for the run report.
    pub reason: &'static str,
}

/// Decides between an incremental read and a full one. A cursor stream reads
/// everything on its first run and whenever its periodic full refresh is due;
/// a due full refresh writes with `replace` so rows gone at the source are
/// soft-deleted. In between, an incremental read lists the source's keys when
/// that is due. Previews do neither, because they read a slice.
pub fn decide_run(resolution: &Resolution, state: &StreamState, now: DateTime<Utc>, preview: bool) -> RunDecision {
    let guard = |write: WriteMode| {
        if preview && write == WriteMode::Replace {
            WriteMode::Merge
        } else {
            write
        }
    };
    match resolution.sync {
        ResolvedSyncMode::FullRefresh => RunDecision {
            full_read: true,
            write: guard(resolution.write),
            lists_keys: false,
            reason: "full refresh",
        },
        ResolvedSyncMode::Cursor { .. } => {
            let due = resolution
                .full_refresh_every_seconds
                .is_some_and(|every| is_due(every, state.last_full_refresh_at, now));
            // A full read soft-deletes what it did not see, unless rows are
            // only ever appended, or never marked.
            let full_write = match resolution.write {
                WriteMode::Append => WriteMode::Append,
                _ if resolution.marks_deleted => WriteMode::Replace,
                write => write,
            };
            if state.cursor.is_none() {
                // Rows landed before and none had a cursor value yet, so this
                // is not the first load, and is as good as a list of keys.
                let again = state.last_run_at.is_some() && resolution.list_keys_every_seconds.is_some();
                RunDecision {
                    full_read: true,
                    write: guard(if due || resolution.replaces_on_load || again {
                        full_write
                    } else {
                        resolution.write
                    }),
                    lists_keys: false,
                    reason: "initial load",
                }
            } else if due {
                RunDecision {
                    full_read: true,
                    write: guard(full_write),
                    lists_keys: false,
                    reason: "periodic full refresh",
                }
            } else {
                RunDecision {
                    full_read: false,
                    write: guard(resolution.write),
                    lists_keys: !preview
                        && resolution
                            .list_keys_every_seconds
                            .is_some_and(|every| is_due(every, state.deletes_checked_at, now)),
                    reason: "incremental",
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::{Column, CursorCandidate};
    use crate::state::CursorValue;
    use crate::types::CanonicalType;

    fn table(pk: &[&str], candidates: &[(&str, CursorKind, bool)]) -> TableSchema {
        let mut t = TableSchema::new("public", "t");
        t.columns.push(Column {
            name: "id".into(),
            source_type: "uuid".into(),
            canonical: CanonicalType::String,
            nullable: false,
            position: 1,
            meta: Default::default(),
        });
        t.primary_key = pk.iter().map(|s| s.to_string()).collect();
        t.cursor_candidates = candidates
            .iter()
            .map(|(c, k, i)| CursorCandidate {
                column: c.to_string(),
                kind: *k,
                indexed: *i,
            })
            .collect();
        t
    }

    fn none() -> Overrides {
        Overrides::default()
    }

    #[test]
    fn auto_prefers_updated_at_over_created_at() {
        let t = table(
            &["id"],
            &[
                ("created_at", CursorKind::Timestamp, true),
                ("updated_at", CursorKind::Timestamp, false),
            ],
        );
        let r = resolve(&SyncMode::Auto, &none(), &t).unwrap();
        assert_eq!(r.sync.cursor_column(), Some("updated_at"));
        assert_eq!(r.write, WriteMode::Merge);
        assert_eq!(r.warnings.len(), 1, "unindexed cursor warns");
    }

    #[test]
    fn auto_matches_preference_case_insensitively() {
        let t = table(&["id"], &[("createdAt", CursorKind::Timestamp, true)]);
        let r = resolve(&SyncMode::Auto, &none(), &t).unwrap();
        assert_eq!(r.sync.cursor_column(), Some("createdAt"));
    }

    #[test]
    fn source_hints_beat_the_preference_list() {
        let mut t = table(
            &["id"],
            &[
                ("updated_at", CursorKind::Timestamp, true),
                ("timestamp", CursorKind::Timestamp, true),
            ],
        );
        t.hints.cursor = Some("timestamp".into());
        t.hints.write = Some(WriteMode::Append);
        let r = resolve(&SyncMode::Auto, &none(), &t).unwrap();
        assert_eq!(r.sync.cursor_column(), Some("timestamp"));
        assert_eq!(r.write, WriteMode::Append);
    }

    #[test]
    fn auto_without_key_is_full_refresh_replace() {
        let t = table(&[], &[("updated_at", CursorKind::Timestamp, true)]);
        let r = resolve(&SyncMode::Auto, &none(), &t).unwrap();
        assert_eq!(r.sync, ResolvedSyncMode::FullRefresh);
        assert_eq!(r.write, WriteMode::Replace);
    }

    #[test]
    fn auto_ignores_non_integer_id_cursor() {
        let t = table(&["id"], &[("id", CursorKind::Timestamp, true)]);
        let r = resolve(&SyncMode::Auto, &none(), &t).unwrap();
        assert_eq!(r.sync, ResolvedSyncMode::FullRefresh);
    }

    #[test]
    fn configured_cursor_must_exist() {
        let t = table(&["id"], &[("created_at", CursorKind::Timestamp, true)]);
        let err = resolve(
            &SyncMode::Incremental {
                cursor: "nope".into(),
                lookback_seconds: 0,
            },
            &none(),
            &t,
        )
        .unwrap_err();
        assert_eq!(err.code, crate::ErrorCode::Validation);
        assert!(err.fix.unwrap().contains("created_at"));
    }

    #[test]
    fn merge_on_a_cursor_without_key_is_rejected() {
        let t = table(&[], &[("created_at", CursorKind::Timestamp, true)]);
        let mode = SyncMode::Incremental {
            cursor: "created_at".into(),
            lookback_seconds: 0,
        };
        assert_eq!(
            resolve(&mode, &none(), &t).unwrap_err().code,
            crate::ErrorCode::Validation
        );
    }

    #[test]
    fn cdc_is_reported_as_unsupported_for_now() {
        let t = table(&["id"], &[]);
        assert_eq!(
            resolve(&SyncMode::Cdc, &none(), &t).unwrap_err().code,
            crate::ErrorCode::Unsupported
        );
    }

    fn cursor_resolution_every(seconds: Option<u64>) -> Resolution {
        Resolution {
            sync: ResolvedSyncMode::Cursor {
                column: "updated_at".into(),
                kind: CursorKind::Timestamp,
                lookback_seconds: 0,
            },
            write: WriteMode::Merge,
            reason: String::new(),
            full_refresh_every_seconds: seconds,
            list_keys_every_seconds: None,
            marks_deleted: true,
            replaces_on_load: false,
            warnings: vec![],
        }
    }

    #[test]
    fn first_run_is_an_initial_load_and_later_runs_are_incremental() {
        let r = cursor_resolution_every(None);
        let now = Utc::now();
        let first = decide_run(&r, &StreamState::default(), now, false);
        assert!(first.full_read);
        assert_eq!(first.write, WriteMode::Merge);

        let with_cursor = StreamState {
            cursor: Some(CursorValue::Integer(1)),
            ..Default::default()
        };
        let later = decide_run(&r, &with_cursor, now, false);
        assert!(!later.full_read);
    }

    #[test]
    fn a_first_run_is_always_called_an_initial_load() {
        let r = cursor_resolution_every(Some(3600));
        let first = decide_run(&r, &StreamState::default(), Utc::now(), false);
        assert_eq!(first.reason, "initial load");
        assert!(first.full_read);
        assert_eq!(first.write, WriteMode::Replace);
    }

    #[test]
    fn periodic_full_refresh_replaces_when_due_and_never_in_previews() {
        let r = cursor_resolution_every(Some(3600));
        let now = Utc::now();
        let recent = StreamState {
            cursor: Some(CursorValue::Integer(1)),
            last_full_refresh_at: Some(now - chrono::Duration::minutes(10)),
            ..Default::default()
        };
        assert!(!decide_run(&r, &recent, now, false).full_read);

        let stale = StreamState {
            last_full_refresh_at: Some(now - chrono::Duration::hours(2)),
            ..recent
        };
        let due = decide_run(&r, &stale, now, false);
        assert!(due.full_read);
        assert_eq!(due.write, WriteMode::Replace);
        assert_eq!(decide_run(&r, &stale, now, true).write, WriteMode::Merge);
    }

    fn listed(rows: Option<i64>, bytes: i64, kind: TableKind) -> TableSchema {
        let mut t = table(&["id"], &[("updated_at", CursorKind::Timestamp, true)]);
        (t.estimated_rows, t.estimated_bytes, t.kind, t.lists_keys) = (rows, Some(bytes), kind, true);
        t
    }

    fn detect(detect_deletes: DetectDeletes, write: Option<WriteMode>) -> Overrides {
        Overrides {
            write,
            detect_deletes: Some(detect_deletes),
            ..Overrides::default()
        }
    }

    #[test]
    fn keys_are_listed_on_every_run_of_a_small_table_and_daily_for_a_large_one() {
        let every = |t: &TableSchema| resolve(&SyncMode::Auto, &none(), t).unwrap().deletes_every_seconds();
        let (table, parts, view) = (TableKind::Table, TableKind::Partitioned, TableKind::View);
        assert_eq!(every(&listed(Some(100_000), 0, table)), Some(0));
        assert_eq!(every(&listed(Some(100_001), 0, table)), Some(DAY));
        assert_eq!(every(&listed(None, 8192, table)), Some(0), "never counted, and small");
        assert_eq!(
            every(&listed(Some(0), 1 << 30, table)),
            Some(DAY),
            "0 is Postgres 13 for unknown"
        );
        assert_eq!(every(&listed(None, 0, parts)), Some(DAY), "its parts hold the rows");
        assert_eq!(every(&listed(Some(5), 0, view)), None);
        let mut other = listed(Some(5), 0, table);
        other.lists_keys = false;
        assert_eq!(every(&other), None);
    }

    #[test]
    fn detect_deletes_wins_and_never_holds_for_full_reads_too() {
        let t = listed(Some(5), 0, TableKind::Table);
        let hourly = resolve(&SyncMode::Auto, &detect(DetectDeletes::Every(3600), None), &t).unwrap();
        assert_eq!(hourly.list_keys_every_seconds, Some(3600));

        let mut never = detect(DetectDeletes::Never, None);
        never.full_refresh_every_seconds = Some(60);
        let never = resolve(&SyncMode::Auto, &never, &t).unwrap();
        assert_eq!(never.deletes_every_seconds(), None);
        let due = decide_run(&never, &StreamState::default(), Utc::now(), false);
        assert_eq!(
            (due.full_read, due.write),
            (true, WriteMode::Merge),
            "reads it all and marks nothing"
        );
        let whole = resolve(&SyncMode::FullRefresh, &detect(DetectDeletes::Never, None), &t).unwrap();
        assert_eq!(whole.write, WriteMode::Merge);
    }

    #[test]
    fn a_detect_deletes_that_cannot_hold_is_an_error() {
        let t = listed(Some(5), 0, TableKind::Table);
        let mut api = t.clone();
        api.lists_keys = false;
        let hourly = DetectDeletes::Every(3600);
        let append = SyncMode::Append {
            cursor: "updated_at".into(),
            lookback_seconds: 0,
        };
        for (mode, overrides, table, fix) in [
            (&append, detect(hourly, None), &t, "mode: incremental"),
            (&SyncMode::Auto, detect(hourly, None), &api, "full_refresh_every"),
            (
                &SyncMode::FullRefresh,
                detect(hourly, Some(WriteMode::Merge)),
                &t,
                "write: merge",
            ),
            (
                &SyncMode::Auto,
                detect(DetectDeletes::Never, Some(WriteMode::Replace)),
                &t,
                "Keep one",
            ),
        ] {
            let error = resolve(mode, &overrides, table).unwrap_err();
            assert!(error.fix.as_deref().unwrap().contains(fix), "{error:?}");
        }
        let whole = resolve(&SyncMode::FullRefresh, &detect(hourly, None), &t).unwrap();
        assert_eq!(whole.deletes_every_seconds(), Some(0), "every run is often enough");
    }

    #[test]
    fn a_daily_check_is_not_put_off_by_a_run_that_starts_a_little_early() {
        let mut r = cursor_resolution_every(None);
        r.list_keys_every_seconds = Some(DAY);
        let now = Utc::now();
        let lists = |ago: Option<i64>, preview| {
            let state = StreamState {
                cursor: Some(CursorValue::Integer(1)),
                deletes_checked_at: ago.map(|seconds| now - chrono::Duration::seconds(seconds)),
                ..Default::default()
            };
            decide_run(&r, &state, now, preview).lists_keys
        };
        assert!(lists(None, false), "never checked");
        assert!(lists(Some(86_390), false));
        assert!(!lists(Some(3600), false));
        assert!(!lists(None, true), "a preview marks nothing");
        assert!(
            !decide_run(&r, &StreamState::default(), now, false).lists_keys,
            "a full read needs no list"
        );
    }
}
