//! Sync and write modes, the rule that picks them when a stream says `auto`,
//! and the per-run decision between an incremental read and a full refresh.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::error::{HaulError, Result};
use crate::schema::TableSchema;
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
    Ok(resolution)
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
    /// Why, for the run report.
    pub reason: &'static str,
}

/// Decides between an incremental read and a full one. A cursor stream reads
/// everything on its first run and whenever its periodic full refresh is due;
/// a due full refresh writes with `replace` so rows gone at the source are
/// soft-deleted. Previews never replace, because they read a slice.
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
            reason: "full refresh",
        },
        ResolvedSyncMode::Cursor { .. } => {
            let due = resolution.full_refresh_every_seconds.is_some_and(|every| {
                state
                    .last_full_refresh_at
                    .is_none_or(|last| (now - last).num_seconds() >= i64::try_from(every).unwrap_or(i64::MAX))
            });
            // A full read soft-deletes what it did not see, unless rows are
            // only ever appended.
            let full_write = match resolution.write {
                WriteMode::Append => WriteMode::Append,
                _ => WriteMode::Replace,
            };
            if state.cursor.is_none() {
                RunDecision {
                    full_read: true,
                    write: guard(if due || resolution.replaces_on_load {
                        full_write
                    } else {
                        resolution.write
                    }),
                    reason: "initial load",
                }
            } else if due {
                RunDecision {
                    full_read: true,
                    write: guard(full_write),
                    reason: "periodic full refresh",
                }
            } else {
                RunDecision {
                    full_read: false,
                    write: guard(resolution.write),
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
}
