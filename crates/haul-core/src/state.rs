//! Per-pipeline state: one cursor per stream. Destinations that can keep it do,
//! committed in the same transaction as the data (see
//! `Destination::state`); otherwise it is saved as JSON files under
//! `.haul/state`.

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use chrono::{DateTime, NaiveDate, NaiveDateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::error::{HaulError, Result};

/// The last value of a stream's cursor. Variants are compared only within the
/// same kind; mixing kinds is a bug upstream, not a runtime condition.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum CursorValue {
    /// An integer, such as a serial id.
    Integer(i64),
    /// A calendar date.
    Date(NaiveDate),
    /// A timestamp without a time zone.
    Timestamp(NaiveDateTime),
    /// An instant in UTC.
    Instant(DateTime<Utc>),
    /// Text, compared lexicographically: right for ISO timestamps and zero-padded ids.
    Text(String),
}

impl CursorValue {
    /// The greater of two cursors of the same kind. A kind mismatch keeps `self`.
    pub fn max(self, other: CursorValue) -> CursorValue {
        match self.compare(&other) {
            Some(Ordering::Less) => other,
            _ => self,
        }
    }

    /// Ordering between cursors of the same kind; `None` across kinds.
    pub fn compare(&self, other: &CursorValue) -> Option<Ordering> {
        match (self, other) {
            (CursorValue::Integer(a), CursorValue::Integer(b)) => Some(a.cmp(b)),
            (CursorValue::Date(a), CursorValue::Date(b)) => Some(a.cmp(b)),
            (CursorValue::Timestamp(a), CursorValue::Timestamp(b)) => Some(a.cmp(b)),
            (CursorValue::Instant(a), CursorValue::Instant(b)) => Some(a.cmp(b)),
            (CursorValue::Text(a), CursorValue::Text(b)) => Some(a.cmp(b)),
            _ => None,
        }
    }

    /// Human-readable value for plans and reports.
    pub fn display(&self) -> String {
        match self {
            CursorValue::Integer(v) => v.to_string(),
            CursorValue::Date(v) => v.to_string(),
            CursorValue::Timestamp(v) => v.format("%Y-%m-%dT%H:%M:%S%.6f").to_string(),
            CursorValue::Instant(v) => v.to_rfc3339(),
            CursorValue::Text(v) => v.clone(),
        }
    }
}

/// What one stream remembers between runs.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct StreamState {
    /// Greatest cursor value landed so far. `None` makes the next read a full one.
    pub cursor: Option<CursorValue>,
    /// Start of the last run that saved state.
    pub last_run_at: Option<DateTime<Utc>>,
    /// When the stream last read its whole table, initial load included.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_full_refresh_at: Option<DateTime<Utc>>,
    /// When every key the source has was last compared with the table, by a
    /// run that listed them or one that read everything.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deletes_checked_at: Option<DateTime<Utc>>,
    /// Root table rows read, summed over every run that saved state.
    #[serde(default)]
    pub rows_moved_total: u64,
    /// Runs that saved state.
    #[serde(default)]
    pub runs: u64,
    /// Start of the last run that tried this stream, whether or not it landed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_attempt_at: Option<DateTime<Utc>>,
    /// Why the last attempt failed. The next run that lands data clears it, so
    /// a value here means the stream is failing now.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    /// The table the cursor describes, as `schema.name`. Next to any other
    /// table it means nothing. None in state older versions saved.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub landed_in: Option<String>,
    /// The columns the last run landed, in destination names. None when the
    /// source cannot say it has no others, and in state older versions saved.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub columns: Option<Vec<String>>,
    /// Columns that began to land after rows did, and when. A row that has not
    /// changed since may be without them. A full read that rewrites every row
    /// empties this.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub part_filled: BTreeMap<String, DateTime<Utc>>,
}

impl StreamState {
    /// Whether the position was saved for another table than this one.
    pub fn is_for_another(&self, table: &str) -> bool {
        self.landed_in.as_deref().is_some_and(|landed| landed != table)
    }

    /// `part_filled` after a run at `at` that lands `columns` and reads only new
    /// and changed rows. `known` is what landed before it; without that, no
    /// column can be called new.
    pub fn part_filled_after(
        &self,
        known: Option<&[String]>,
        columns: &[String],
        at: DateTime<Utc>,
    ) -> BTreeMap<String, DateTime<Utc>> {
        columns
            .iter()
            .filter_map(|column| {
                let new = known.is_some_and(|known| !known.contains(column));
                let since = if new {
                    Some(at)
                } else {
                    self.part_filled.get(column).copied()
                };
                Some((column.clone(), since?))
            })
            .collect()
    }

    /// What to save when a run fails: everything the last good run left, plus
    /// when this one tried and why it did not land. The cursor stays where the
    /// last landed rows put it, so the next run picks up from there.
    pub fn failed(&self, at: DateTime<Utc>, error: &HaulError) -> Self {
        Self {
            last_attempt_at: Some(at),
            last_error: Some(short_message(error)),
            ..self.clone()
        }
    }
}

/// How much of a failure's message the state keeps. Long enough to name what
/// broke, short enough that a stuck stream cannot grow the state table.
const ERROR_LIMIT: usize = 400;

/// An error's message, cut to what is worth keeping in a warehouse table.
pub(crate) fn short_message(error: &HaulError) -> String {
    let mut message: String = error.message.chars().take(ERROR_LIMIT).collect();
    if error.message.chars().count() > ERROR_LIMIT {
        message.push('…');
    }
    message
}

/// Every stream's state for one pipeline.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct PipelineState {
    /// Format version of the saved state.
    #[serde(default = "PipelineState::current_version")]
    pub version: u32,
    /// State by the qualified source name of each stream's root table.
    #[serde(default)]
    pub streams: BTreeMap<String, StreamState>,
}

impl PipelineState {
    /// The format version this build writes.
    pub const fn current_version() -> u32 {
        1
    }

    /// A stream's state, or the empty state of a stream that has never run.
    pub fn stream(&self, name: &str) -> StreamState {
        self.streams.get(name).cloned().unwrap_or_default()
    }

    /// Replaces one stream's state.
    pub fn set_stream(&mut self, name: &str, state: StreamState) {
        self.streams.insert(name.to_string(), state);
    }
}

/// Where a pipeline's state is read, written on its own, and reset. A run that
/// lands data saves state with the data; `save` is for what happens outside
/// that transaction, such as a run recording that it failed.
pub trait StateBackend: Send + Sync {
    /// Every stream's state for a pipeline; empty when it has never run.
    fn load(&self, pipeline: &str) -> Result<PipelineState>;

    /// Writes one stream's state on its own, leaving the other streams alone.
    fn save_stream(&self, pipeline: &str, stream: &str, state: &StreamState) -> Result<()>;

    /// Removes one stream's state, or the whole pipeline's when `stream` is
    /// `None`, so the next run reads everything again.
    fn reset(&self, pipeline: &str, stream: Option<&str>) -> Result<()>;

    /// Where the state lives, for people reading `haul state get`.
    fn location(&self, pipeline: &str) -> String;
}

/// Reads and writes pipeline state files atomically.
#[derive(Debug, Clone)]
pub struct StateStore {
    root: PathBuf,
}

impl StateStore {
    /// `root` is the directory that holds one `<pipeline>.json` per pipeline.
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    /// The file that holds a pipeline's state.
    pub fn path(&self, pipeline: &str) -> PathBuf {
        self.root.join(format!("{pipeline}.json"))
    }

    /// A pipeline's state; empty when its file does not exist yet.
    pub fn load(&self, pipeline: &str) -> Result<PipelineState> {
        let path = self.path(pipeline);
        if !path.exists() {
            return Ok(PipelineState {
                version: PipelineState::current_version(),
                streams: BTreeMap::new(),
            });
        }
        let raw = fs::read_to_string(&path).map_err(|e| {
            HaulError::state(format!("cannot read state file {}: {e}", path.display()))
                .with_fix("Check permissions, or reset the stream with `haul state reset <pipeline> --confirm`.")
        })?;
        serde_json::from_str(&raw).map_err(|e| {
            HaulError::state(format!("state file {} is not valid: {e}", path.display()))
                .with_fix("Reset the stream with `haul state reset <pipeline> --confirm` to start over.")
        })
    }

    /// Writes to a temp file next to the target and renames it into place, so a
    /// crash never leaves a half-written state file.
    pub fn save(&self, pipeline: &str, state: &PipelineState) -> Result<()> {
        fs::create_dir_all(&self.root)?;
        let path = self.path(pipeline);
        let tmp = path.with_extension("json.tmp");
        let body = serde_json::to_vec_pretty(state)?;
        fs::write(&tmp, body)?;
        fs::rename(&tmp, &path)?;
        Ok(())
    }

    /// Removes one stream's state, or the whole pipeline's when `stream` is None.
    pub fn reset(&self, pipeline: &str, stream: Option<&str>) -> Result<()> {
        match stream {
            None => {
                let path = self.path(pipeline);
                if path.exists() {
                    fs::remove_file(path)?;
                }
                Ok(())
            }
            Some(name) => {
                let mut state = self.load(pipeline)?;
                state.streams.remove(name);
                self.save(pipeline, &state)
            }
        }
    }

    /// The directory the state files live in.
    pub fn root(&self) -> &Path {
        &self.root
    }
}

impl StateBackend for StateStore {
    fn load(&self, pipeline: &str) -> Result<PipelineState> {
        StateStore::load(self, pipeline)
    }

    fn save_stream(&self, pipeline: &str, stream: &str, state: &StreamState) -> Result<()> {
        let mut all = StateStore::load(self, pipeline)?;
        all.set_stream(stream, state.clone());
        StateStore::save(self, pipeline, &all)
    }

    fn reset(&self, pipeline: &str, stream: Option<&str>) -> Result<()> {
        StateStore::reset(self, pipeline, stream)
    }

    fn location(&self, pipeline: &str) -> String {
        self.path(pipeline).display().to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn max_keeps_the_greater_cursor_of_the_same_kind() {
        let a = CursorValue::Integer(3);
        let b = CursorValue::Integer(7);
        assert_eq!(a.clone().max(b.clone()), b);
        assert_eq!(b.clone().max(a.clone()), b);
        assert_eq!(a.clone().max(CursorValue::Text("z".into())), a);
    }

    #[test]
    fn store_round_trips_and_resets() {
        let dir = std::env::temp_dir().join(format!("haul-state-test-{}", std::process::id()));
        let store = StateStore::new(&dir);
        let mut state = store.load("p").unwrap();
        assert!(state.streams.is_empty());

        let landed = StreamState {
            cursor: Some(CursorValue::Integer(42)),
            last_run_at: Some(Utc::now()),
            last_full_refresh_at: None,
            deletes_checked_at: None,
            rows_moved_total: 10,
            runs: 1,
            last_attempt_at: Some(Utc::now()),
            last_error: None,
            ..Default::default()
        };
        state.set_stream("public.requests", landed.clone());
        store.save("p", &state).unwrap();
        let loaded = store.load("p").unwrap();
        assert_eq!(loaded.stream("public.requests").cursor, Some(CursorValue::Integer(42)));

        // A failed run keeps what landed and records why it failed, so the
        // next run reads from the same cursor.
        let failed = landed.failed(Utc::now(), &HaulError::load("connection refused"));
        store.save_stream("p", "public.requests", &failed).unwrap();
        let reloaded = store.load("p").unwrap();
        let stream = reloaded.stream("public.requests");
        assert_eq!(stream.cursor, Some(CursorValue::Integer(42)), "the cursor stays put");
        assert_eq!(stream.last_run_at, landed.last_run_at, "the last landed run is kept");
        assert_eq!(stream.last_error.as_deref(), Some("connection refused"));
        assert!(stream.last_attempt_at > landed.last_attempt_at);

        store.reset("p", Some("public.requests")).unwrap();
        assert!(store.load("p").unwrap().streams.is_empty());
        store.reset("p", None).unwrap();
        assert!(!store.path("p").exists());
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn a_column_is_part_filled_from_when_it_began_to_land() {
        let at = |minute: i64| DateTime::UNIX_EPOCH + chrono::TimeDelta::minutes(minute);
        let names = |names: &[&str]| names.iter().map(|n| n.to_string()).collect::<Vec<_>>();
        let state = StreamState {
            part_filled: [("views".to_string(), at(1))].into(),
            ..Default::default()
        };
        let known = names(&["id", "views"]);
        let after = |known: Option<&[String]>, columns: &[&str]| {
            let after = state.part_filled_after(known, &names(columns), at(9));
            after.into_iter().map(|(c, t)| (c, t == at(1))).collect::<Vec<_>>()
        };
        let views = ("views".to_string(), true);
        assert_eq!(after(Some(&known), &["id", "views"]), std::slice::from_ref(&views));
        assert_eq!(
            after(Some(&known), &["id", "views", "likes"]),
            [("likes".to_string(), false), views.clone()]
        );
        // Left out for a while and listed again: it starts again too.
        assert_eq!(after(Some(&known), &["id"]), []);
        assert_eq!(
            after(Some(&names(&["id"])), &["id", "views"]),
            [("views".to_string(), false)]
        );
        assert_eq!(
            after(None, &["id", "views", "likes"]),
            [views],
            "nothing to compare with"
        );
    }

    #[test]
    fn cursor_serializes_with_kind_and_value() {
        let json = serde_json::to_string(&CursorValue::Integer(5)).unwrap();
        assert_eq!(json, r#"{"kind":"integer","value":5}"#);
    }
}
