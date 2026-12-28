//! Pipeline state as a table in the warehouse, `_haul.state`, with one row per
//! stream. Stream writers upsert the row inside the transaction that applies
//! the stream's data, so a cursor can never move past rows that did not land.
//! The laptop and the cloud read the same rows.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use duckdb::{Connection, params};
use haul_core::destination::{Landing, StateUpdate};
use haul_core::error::{HaulError, Result};
use haul_core::state::{PipelineState, StateBackend, StreamState};

use crate::{Layout, WriteLock, quote};

/// Schema that holds haul's own tables in the warehouse.
pub const STATE_SCHEMA: &str = "_haul";
const STATE_TABLE: &str = "state";

pub(crate) struct DuckDbState {
    conn: Mutex<Connection>,
    /// Qualified name of the state table.
    table: String,
    location: String,
    writing: Arc<WriteLock>,
}

impl DuckDbState {
    /// Creates the state table in `warehouse` when it does not exist.
    pub(crate) fn create(conn: Connection, warehouse: &str, location: String, writing: Arc<WriteLock>) -> Result<Self> {
        let table = Layout::name(warehouse, STATE_SCHEMA, STATE_TABLE);
        let schema = format!("{}.{}", quote(warehouse), quote(STATE_SCHEMA));
        conn.execute_batch(&format!(
            "CREATE SCHEMA IF NOT EXISTS {schema};
             CREATE TABLE IF NOT EXISTS {table} (
                 pipeline VARCHAR NOT NULL,
                 stream VARCHAR NOT NULL,
                 cursor VARCHAR,
                 state VARCHAR NOT NULL,
                 updated_at TIMESTAMP WITH TIME ZONE NOT NULL
             );"
        ))
        .map_err(|e| state_error("cannot create the state table", e))?;
        Ok(Self {
            conn: Mutex::new(conn),
            table,
            location,
            writing,
        })
    }

    pub(crate) fn table(&self) -> &str {
        &self.table
    }

    /// Every stream that has landed, with the table when its state says which.
    /// haul 0.0.9 and earlier did not keep it.
    pub(crate) fn landed(&self) -> Result<Vec<(String, String, Option<String>)>> {
        let conn = self.lock()?;
        let fail = |e| state_error("cannot read state", e);
        let mut statement = conn
            .prepare(&format!("SELECT pipeline, stream, state FROM {}", self.table))
            .map_err(fail)?;
        let rows = statement
            .query_map([], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?))
            })
            .map_err(fail)?;
        let mut landed = Vec::new();
        for row in rows {
            let (pipeline, stream, body) = row.map_err(fail)?;
            // One that cannot be read is told about by the pipeline it is of.
            if let Ok(state) = serde_json::from_str::<StreamState>(&body)
                && state.last_run_at.is_some()
            {
                landed.push((pipeline, stream, state.landed_in));
            }
        }
        Ok(landed)
    }

    /// `landings`, for a warehouse whose state older versions wrote too.
    pub(crate) fn landings(&self, history: impl FnOnce() -> Result<Vec<Landing>>) -> Result<Vec<Landing>> {
        let landed = self.landed()?;
        let past = if landed.iter().any(|(_, _, table)| table.is_none()) {
            history()?
        } else {
            vec![]
        };
        Ok(landed
            .into_iter()
            .flat_map(|(pipeline, stream, table)| match table {
                Some(table) => vec![Landing {
                    pipeline,
                    stream,
                    table,
                }],
                None => past
                    .iter()
                    .filter(|l| l.pipeline == pipeline && l.stream == stream)
                    .cloned()
                    .collect(),
            })
            .collect())
    }

    fn lock(&self) -> Result<std::sync::MutexGuard<'_, Connection>> {
        self.conn
            .lock()
            .map_err(|_| HaulError::internal("state connection mutex poisoned"))
    }
}

/// Replaces a stream's row. Runs on the caller's connection so it joins the
/// caller's transaction.
pub(crate) fn upsert(conn: &Connection, table: &str, update: &StateUpdate<'_>) -> Result<()> {
    let body = serde_json::to_string(update.state)?;
    let cursor = update.state.cursor.as_ref().map(|c| c.display());
    conn.execute(
        &format!("DELETE FROM {table} WHERE pipeline = ? AND stream = ?"),
        params![update.pipeline, update.stream],
    )
    .map_err(|e| state_error("cannot save state", e))?;
    conn.execute(
        &format!("INSERT INTO {table} (pipeline, stream, cursor, state, updated_at) VALUES (?, ?, ?, ?, now())"),
        params![update.pipeline, update.stream, cursor, body],
    )
    .map_err(|e| state_error("cannot save state", e))?;
    Ok(())
}

impl StateBackend for DuckDbState {
    fn save_stream(&self, pipeline: &str, stream: &str, state: &StreamState) -> Result<()> {
        let _writing = self.writing.hold();
        let conn = self.lock()?;
        upsert(
            &conn,
            &self.table,
            &StateUpdate {
                pipeline,
                stream,
                state,
            },
        )
    }

    fn load(&self, pipeline: &str) -> Result<PipelineState> {
        let conn = self.lock()?;
        let mut stmt = conn
            .prepare(&format!("SELECT stream, state FROM {} WHERE pipeline = ?", self.table))
            .map_err(|e| state_error("cannot read state", e))?;
        let rows = stmt
            .query_map([pipeline], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
            .map_err(|e| state_error("cannot read state", e))?;
        let mut streams = BTreeMap::new();
        for row in rows {
            let (stream, body) = row.map_err(|e| state_error("cannot read state", e))?;
            let state: StreamState = serde_json::from_str(&body).map_err(|e| {
                HaulError::state(format!("state for {pipeline} / {stream} is not valid: {e}")).with_fix(format!(
                    "Reset the stream with `haul state reset {pipeline} --stream {stream} --confirm` to read it again."
                ))
            })?;
            streams.insert(stream, state);
        }
        Ok(PipelineState {
            version: PipelineState::current_version(),
            streams,
        })
    }

    fn reset(&self, pipeline: &str, stream: Option<&str>) -> Result<()> {
        let conn = self.lock()?;
        let outcome = match stream {
            Some(stream) => conn.execute(
                &format!("DELETE FROM {} WHERE pipeline = ? AND stream = ?", self.table),
                params![pipeline, stream],
            ),
            None => conn.execute(
                &format!("DELETE FROM {} WHERE pipeline = ?", self.table),
                params![pipeline],
            ),
        };
        outcome.map_err(|e| state_error("cannot reset state", e))?;
        Ok(())
    }

    fn location(&self, _pipeline: &str) -> String {
        format!("{STATE_SCHEMA}.{STATE_TABLE} in {}", self.location)
    }
}

fn state_error(what: &str, e: duckdb::Error) -> HaulError {
    HaulError::state(format!("{what}: {e}")).with_source(e)
}
