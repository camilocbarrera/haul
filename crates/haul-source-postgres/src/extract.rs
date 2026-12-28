//! Reading rows into Arrow batches: SELECT construction from the mapped
//! columns, typed cursor parameters, block-range parallelism, and a row to
//! Arrow builder for every canonical type.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, PoisonError};

use arrow::array::{
    ArrayRef, BinaryBuilder, BooleanBuilder, Date32Builder, Float32Builder, Float64Builder, Int16Builder, Int32Builder,
    Int64Builder, StringBuilder, Time64MicrosecondBuilder, TimestampMicrosecondBuilder,
};
use arrow::datatypes::{DataType, SchemaRef, TimeUnit};
use arrow::record_batch::RecordBatch;
use arrow::util::display::{ArrayFormatter, FormatOptions};
use chrono::{DateTime, Duration, NaiveDate, NaiveDateTime, NaiveTime, Timelike, Utc};
use futures::{TryStreamExt, pin_mut};
use haul_core::config::ReadOptions;
use haul_core::error::{HaulError, Result};
use haul_core::schema::{Column, TableKind, TableSchema};
use haul_core::source::{BatchStream, KeyStream, ReadRequest, SourceBatch, guarded};
use haul_core::state::CursorValue;
use haul_core::sync::ResolvedSyncMode;
use tokio::sync::{Semaphore, SemaphorePermit, mpsc, watch};
use tokio_postgres::types::ToSql;
use tokio_postgres::{Client, Row};
use tokio_stream::wrappers::ReceiverStream;

use crate::PostgresSource;
use crate::partition::{blocks_for_bytes, ranges};
use crate::types::{Decode, map_type};

/// Entry point used by `Source::read`.
pub(crate) async fn read(source: PostgresSource, request: ReadRequest) -> Result<BatchStream> {
    let jobs = jobs(&request)?;
    Ok(start(source, &request.table, &request.options, jobs))
}

/// Entry point used by `Source::read_with_keys`: the rows, then the keys, over
/// one connection and as of one moment.
pub(crate) async fn read_with_keys(source: PostgresSource, request: ReadRequest) -> Result<(BatchStream, KeyStream)> {
    let list = {
        let table = key_table(&request.table)?;
        let from = qualified(&table.namespace, &table.name);
        (build_sql(&select_list(&table), &from, None, None), table.arrow_schema())
    };
    let reading = Reading::new(source, &request.table, &request.options, jobs(&request)?);
    let (rows, rows_out) = mpsc::channel::<Result<SourceBatch>>(2);
    let (keys, keys_out) = mpsc::channel::<Result<RecordBatch>>(2);
    tokio::spawn(async move {
        let mut open = None;
        let read = guarded(async {
            let Some(permit) = reading.turn(&rows).await? else {
                return Ok(());
            };
            let client = reading.source.client().await?;
            reading.begin(&client).await?;
            reading.take_jobs(&client, &rows).await?;
            open = Some((permit, client));
            Ok(())
        })
        .await;
        if let Err(e) = read {
            let _ = rows.send(Err(e)).await;
            return;
        }
        // The rows end here, and land whatever becomes of the keys.
        drop(rows);
        let Some((_permit, client)) = open else {
            return;
        };
        let listed = guarded(async {
            let (sql, schema) = list;
            let job = Job { sql, params: vec![] };
            stream_rows(
                &client,
                &job,
                &reading.table,
                schema.clone(),
                reading.batch_rows,
                &keys,
                |keys| keys,
            )
            .await?;
            let _ = keys.send(Ok(RecordBatch::new_empty(schema))).await;
            commit(&client).await;
            Ok(())
        })
        .await;
        if let Err(e) = listed {
            let _ = keys.send(Err(e)).await;
        }
    });
    Ok((
        Box::pin(ReceiverStream::new(rows_out)),
        Box::pin(ReceiverStream::new(keys_out)),
    ))
}

/// Entry point used by `Source::read_rows`.
pub(crate) async fn read_rows(
    source: PostgresSource,
    table: &TableSchema,
    keys: &RecordBatch,
    options: &ReadOptions,
) -> Result<BatchStream> {
    let (predicate, params) = keys_predicate(&key_table(table)?, keys)?;
    let from = qualified(&table.namespace, &table.name);
    let job = Job {
        sql: build_sql(&select_list(table), &from, Some(&predicate), None),
        params,
    };
    Ok(start(source, table, options, vec![job]))
}

/// The table with only its primary key columns, in the key's order.
fn key_table(table: &TableSchema) -> Result<TableSchema> {
    let columns = table
        .primary_key
        .iter()
        .map(|name| table.column(name).cloned())
        .collect::<Option<Vec<Column>>>()
        .filter(|columns| !columns.is_empty())
        .ok_or_else(|| HaulError::internal(format!("{} has no key to list", table.qualified_name())))?;
    Ok(TableSchema {
        columns,
        ..table.clone()
    })
}

/// Rows whose key is one of `keys`, which come as text and are cast to the
/// column's own type, so the primary key's index finds them.
fn keys_predicate(table: &TableSchema, keys: &RecordBatch) -> Result<(String, Vec<Param>)> {
    if keys.num_columns() != table.columns.len() {
        return Err(HaulError::internal(format!(
            "{} keys of {} columns for a key of {}",
            table.qualified_name(),
            keys.num_columns(),
            table.columns.len()
        )));
    }
    let mut left = Vec::new();
    let mut right = Vec::new();
    let mut arrays = Vec::new();
    let mut params = Vec::new();
    for (i, (column, values)) in table.columns.iter().zip(keys.columns()).enumerate() {
        let (expression, own_type) = match decode_of(column) {
            Decode::Native | Decode::CastText => (quote(&column.name), column.source_type.as_str()),
            // What was read is not the value itself, so the same is made of
            // the column. No index helps, and no key is looked up wrongly.
            Decode::IntervalSeconds => (select_expression(column), "float8"),
            Decode::ToJsonText | Decode::MoneyText => (select_expression(column), "text"),
        };
        left.push(expression);
        right.push(format!("k{i}::{own_type}"));
        arrays.push(format!("${}::text[]", i + 1));
        params.push(Param::Texts(as_text(values)?));
    }
    let names: Vec<String> = (0..params.len()).map(|i| format!("k{i}")).collect();
    Ok((
        format!(
            "({}) IN (SELECT {} FROM unnest({}) AS keys({}))",
            left.join(", "),
            right.join(", "),
            arrays.join(", "),
            names.join(", ")
        ),
        params,
    ))
}

/// Values the way Postgres reads them back.
fn as_text(values: &ArrayRef) -> Result<Vec<Option<String>>> {
    let formatter = ArrayFormatter::try_new(values.as_ref(), &FormatOptions::default())?;
    let prefix = if matches!(values.data_type(), DataType::Binary) {
        "\\x"
    } else {
        ""
    };
    Ok((0..values.len())
        .map(|i| (!values.is_null(i)).then(|| format!("{prefix}{}", formatter.value(i))))
        .collect())
}

/// Reads the jobs over as many connections as there are jobs, at most.
fn start(source: PostgresSource, table: &TableSchema, options: &ReadOptions, jobs: Vec<Job>) -> BatchStream {
    let (tx, rx) = mpsc::channel::<Result<SourceBatch>>(jobs.len().max(1) * 2);
    let helpers = jobs.len().saturating_sub(1);
    let reading = Arc::new(Reading::new(source, table, options, jobs));
    spawn(reading.lead(helpers, tx.clone()), tx);
    Box::pin(ReceiverStream::new(rx))
}

/// What a read asks the database, one query per part of the table.
fn jobs(request: &ReadRequest) -> Result<Vec<Job>> {
    let table = &request.table;
    let select = select_list(table);
    let from = qualified(&table.namespace, &table.name);

    // A cursor stream with no saved cursor is an initial load: read it like a
    // full refresh, partitioned, and let the engine record the cursor.
    let whole_table = match &request.mode {
        ResolvedSyncMode::FullRefresh => true,
        ResolvedSyncMode::Cursor { .. } => request.state.cursor.is_none(),
    };

    if whole_table {
        let blocks = blocks_for_bytes(table.estimated_bytes.unwrap_or(0));
        let partitions = if table.kind == TableKind::Table {
            ranges(blocks, request.options.partitions)
        } else {
            ranges(0, 1)
        };
        let per_partition_limit = request.row_limit.map(|n| n.div_ceil(partitions.len()));
        Ok(partitions
            .into_iter()
            .map(|range| {
                let predicate = if partitions_are_trivial(&range) {
                    None
                } else {
                    Some(range.predicate())
                };
                Job {
                    sql: build_sql(&select, &from, predicate.as_deref(), per_partition_limit),
                    params: vec![],
                }
            })
            .collect())
    } else {
        let ResolvedSyncMode::Cursor {
            column,
            lookback_seconds,
            ..
        } = &request.mode
        else {
            unreachable!("whole_table is false only for cursor reads with state");
        };
        let column_def = table.column(column).ok_or_else(|| {
            HaulError::internal(format!(
                "cursor column {column} vanished from {}",
                table.qualified_name()
            ))
        })?;
        let param = request
            .state
            .cursor
            .clone()
            .map(|c| cursor_param(c, column_def, *lookback_seconds))
            .transpose()?;
        let predicate = param.as_ref().map(|_| format!("{} > $1", quote(column)));
        Ok(vec![Job {
            sql: build_sql(&select, &from, predicate.as_deref(), request.row_limit),
            params: param.into_iter().collect(),
        }])
    }
}

/// Runs one connection's share of a read; what goes wrong in it fails the stream.
fn spawn(work: impl Future<Output = Result<()>> + Send + 'static, tx: mpsc::Sender<Result<SourceBatch>>) {
    tokio::spawn(async move {
        if let Err(e) = guarded(work).await {
            let _ = tx.send(Err(e)).await;
        }
    });
}

/// Opens a transaction in which every query sees the table as it was at the
/// first one.
pub(crate) const ONE_MOMENT: &str = "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY";

/// One read of a table, shared by the connections it is split over.
///
/// All of them see the table as it was at one moment. Were each to see it as
/// it was when its own query began, a row updated in between could move from a
/// range not read yet to one already read, and a full refresh would take it
/// for deleted.
struct Reading {
    source: PostgresSource,
    table: String,
    schema: SchemaRef,
    batch_rows: usize,
    permits: Arc<Semaphore>,
    /// What no connection has taken yet.
    left: Mutex<VecDeque<Job>>,
    /// Turns true once nothing is left to take.
    finished: watch::Sender<bool>,
}

impl Reading {
    fn new(source: PostgresSource, table: &TableSchema, options: &ReadOptions, jobs: Vec<Job>) -> Self {
        Self {
            permits: source.permits(options.connections()),
            source,
            table: table.qualified_name(),
            schema: table.arrow_schema(),
            batch_rows: options.batch_rows,
            left: Mutex::new(jobs.into()),
            finished: watch::Sender::new(false),
        }
    }

    async fn begin(&self, client: &Client) -> Result<()> {
        client
            .batch_execute(ONE_MOMENT)
            .await
            .map_err(|e| query_error(&self.table, e))
    }

    /// The first connection. It decides the moment, tells it to the others,
    /// and reads whatever they do not get to.
    async fn lead(self: Arc<Self>, helpers: usize, tx: mpsc::Sender<Result<SourceBatch>>) -> Result<()> {
        let Some(_permit) = self.turn(&tx).await? else {
            return Ok(());
        };
        let client = self.source.client().await?;
        if helpers > 0
            && let Some(moment) = self.share_moment(&client).await?
        {
            for _ in 0..helpers {
                spawn(self.clone().help(moment.clone(), tx.clone()), tx.clone());
            }
        }
        self.take_jobs(&client, &tx).await?;
        if helpers > 0 {
            commit(&client).await;
        }
        Ok(())
    }

    /// Another connection. One that cannot join leaves its share to the first.
    async fn help(self: Arc<Self>, moment: String, tx: mpsc::Sender<Result<SourceBatch>>) -> Result<()> {
        let Some(_permit) = self.turn(&tx).await? else {
            return Ok(());
        };
        match self.join(&moment).await {
            Ok(client) => {
                self.take_jobs(&client, &tx).await?;
                commit(&client).await;
                Ok(())
            }
            Err(e) => {
                tracing::debug!(table = %self.table, error = %e, "one connection fewer for this read");
                Ok(())
            }
        }
    }

    /// Waits for a connection to be free. None when there is nothing left to
    /// use it for.
    async fn turn(&self, tx: &mpsc::Sender<Result<SourceBatch>>) -> Result<Option<SemaphorePermit<'_>>> {
        let mut finished = self.finished.subscribe();
        tokio::select! {
            permit = self.permits.acquire() => {
                permit.map(Some).map_err(|_| HaulError::internal("connection limit closed"))
            }
            _ = finished.wait_for(|finished| *finished) => Ok(None),
            // The stream failed on another connection while this one waited.
            () = tx.closed() => Ok(None),
        }
    }

    /// Starts this connection's transaction and returns the name others join
    /// its moment by. None from a server that cannot share one: then this
    /// connection reads everything itself, slower and just as exact.
    async fn share_moment(&self, client: &Client) -> Result<Option<String>> {
        let failed = |e| query_error(&self.table, e);
        self.begin(client).await?;
        match client.query_one("SELECT pg_export_snapshot()", &[]).await {
            Ok(row) => Ok(Some(row.get(0))),
            Err(e) if crate::connect::is_transient(&e) => Err(failed(e)),
            Err(e) => {
                tracing::debug!(table = %self.table, error = %e, "this server cannot share a snapshot");
                let again = format!("ROLLBACK; {ONE_MOMENT}");
                client.batch_execute(&again).await.map_err(failed)?;
                Ok(None)
            }
        }
    }

    async fn join(&self, moment: &str) -> Result<Client> {
        let client = self.source.client().await?;
        let moment = moment.replace('\'', "''");
        client
            .batch_execute(&format!("{ONE_MOMENT}; SET TRANSACTION SNAPSHOT '{moment}'"))
            .await
            .map_err(|e| query_error(&self.table, e))?;
        Ok(client)
    }

    /// Reads one part of the table after another until none is left.
    async fn take_jobs(&self, client: &Client, tx: &mpsc::Sender<Result<SourceBatch>>) -> Result<()> {
        while !tx.is_closed() {
            let job = self.left.lock().unwrap_or_else(PoisonError::into_inner).pop_front();
            let Some(job) = job else {
                self.finished.send_replace(true);
                break;
            };
            let rows = |batch| SourceBatch {
                table: self.table.clone(),
                batch,
            };
            stream_rows(
                client,
                &job,
                &self.table,
                self.schema.clone(),
                self.batch_rows,
                tx,
                rows,
            )
            .await?;
        }
        Ok(())
    }
}

/// Ends a transaction that only read, so a pooler can use its connection
/// again. Everything was read by now, so a failure changes nothing.
pub(crate) async fn commit(client: &Client) {
    let _ = client.batch_execute("COMMIT").await;
}

fn partitions_are_trivial(range: &crate::partition::CtidRange) -> bool {
    range.start == 0 && range.end.is_none()
}

struct Job {
    sql: String,
    params: Vec<Param>,
}

/// A typed query parameter. The variant follows the source column type so the
/// server-side type inference of `col > $1` always binds.
#[derive(Debug, Clone)]
enum Param {
    I16(i16),
    I32(i32),
    I64(i64),
    Date(NaiveDate),
    Timestamp(NaiveDateTime),
    Instant(DateTime<Utc>),
    Text(String),
    /// One key column of the rows to look up.
    Texts(Vec<Option<String>>),
}

impl Param {
    fn to_sql(&self) -> Box<dyn ToSql + Sync + Send> {
        match self {
            Param::I16(v) => Box::new(*v),
            Param::I32(v) => Box::new(*v),
            Param::I64(v) => Box::new(*v),
            Param::Date(v) => Box::new(*v),
            Param::Timestamp(v) => Box::new(*v),
            Param::Instant(v) => Box::new(*v),
            Param::Text(v) => Box::new(v.clone()),
            Param::Texts(v) => Box::new(v.clone()),
        }
    }
}

fn cursor_param(cursor: CursorValue, column: &Column, lookback_seconds: u64) -> Result<Param> {
    let lookback = i64::try_from(lookback_seconds)
        .ok()
        .and_then(Duration::try_seconds)
        .ok_or_else(|| {
            HaulError::validation(format!("a lookback of {lookback_seconds}s is too long"))
                .with_fix("Use a lookback of hours or days, for example `1h`.")
        })?;
    let source_type = column.source_type.to_lowercase();
    Ok(match cursor {
        CursorValue::Integer(v) => {
            if source_type.starts_with("smallint") {
                Param::I16(i16::try_from(v).map_err(|_| cursor_overflow(column))?)
            } else if source_type.starts_with("integer") || source_type.starts_with("int4") {
                Param::I32(i32::try_from(v).map_err(|_| cursor_overflow(column))?)
            } else {
                Param::I64(v)
            }
        }
        CursorValue::Date(v) => Param::Date(v - Duration::days(lookback.num_days())),
        CursorValue::Timestamp(v) => Param::Timestamp(v - lookback),
        CursorValue::Instant(v) => Param::Instant(v - lookback),
        CursorValue::Text(v) => Param::Text(v),
    })
}

fn cursor_overflow(column: &Column) -> HaulError {
    HaulError::state(format!(
        "saved cursor does not fit column {} ({})",
        column.name, column.source_type
    ))
    .with_fix("Reset the stream state and run again.")
}

/// How a column has to be selected. Discovery already mapped the type; mapping
/// it again gives the decode strategy, a pure function of the type's name.
fn decode_of(column: &Column) -> Decode {
    let mapped = map_type(&column.source_type, "b", "S", None);
    if mapped.canonical == column.canonical {
        return mapped.decode;
    }
    // Enums, domains and user types were mapped with catalog context that is
    // gone by now; text is always safe for strings, jsonb for json.
    match column.canonical {
        haul_core::types::CanonicalType::Json => Decode::ToJsonText,
        _ => Decode::CastText,
    }
}

fn select_expression(column: &Column) -> String {
    let q = quote(&column.name);
    match decode_of(column) {
        Decode::Native => q,
        Decode::CastText => format!("{q}::text"),
        Decode::ToJsonText => format!("to_jsonb({q})::text"),
        Decode::IntervalSeconds => format!("extract(epoch from {q})::float8"),
        Decode::MoneyText => format!("{q}::numeric::text"),
    }
}

/// Column expressions in table order, aliased back to the source names.
fn select_list(table: &TableSchema) -> String {
    let columns: Vec<String> = table
        .columns
        .iter()
        .map(|c| format!("{} AS {}", select_expression(c), quote(&c.name)))
        .collect();
    columns.join(", ")
}

fn build_sql(select: &str, from: &str, predicate: Option<&str>, limit: Option<usize>) -> String {
    let mut sql = format!("SELECT {select} FROM {from}");
    if let Some(p) = predicate {
        sql.push_str(" WHERE ");
        sql.push_str(p);
    }
    if let Some(n) = limit {
        sql.push_str(&format!(" LIMIT {n}"));
    }
    sql
}

pub(crate) fn quote(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}

pub(crate) fn qualified(namespace: &str, name: &str) -> String {
    format!("{}.{}", quote(namespace), quote(name))
}

/// A failed read, saying what the database said. tokio-postgres prints a
/// server error as "db error" alone, which hides the one line that tells a
/// refused column from a wrong type.
fn query_error(table: &str, error: tokio_postgres::Error) -> HaulError {
    if crate::connect::is_transient(&error) {
        let reason = error
            .as_db_error()
            .map_or_else(|| error.to_string(), |db| db.message().to_string());
        return HaulError::connection(format!("lost the connection while reading {table}: {reason}"))
            .with_fix("Nothing from this stream landed. Run the sync again; if it keeps happening, read with fewer connections: `read: { partitions: 1, streams: 1 }`.")
            .with_transient(true)
            .with_source(error);
    }
    let (reason, refused) = match error.as_db_error() {
        Some(db) => (
            db.message().to_string(),
            db.code() == &tokio_postgres::error::SqlState::INSUFFICIENT_PRIVILEGE,
        ),
        None => (error.to_string(), false),
    };
    let fix = if refused {
        "Grant the role SELECT on the table, or on each column that lands: haul reads every column the stream does not leave out with `exclude` or `select`."
    } else {
        "Check the role has SELECT on the table and that the cursor column type matches the saved state."
    };
    HaulError::extract(format!("reading {table} failed: {reason}"))
        .with_fix(fix)
        .with_source(error)
}

/// Runs one query and sends its rows in batches, each made into what the
/// channel carries. Stops quietly when nobody receives them any more.
async fn stream_rows<T>(
    client: &Client,
    job: &Job,
    table_name: &str,
    schema: SchemaRef,
    batch_rows: usize,
    tx: &mpsc::Sender<Result<T>>,
    item: impl Fn(RecordBatch) -> T,
) -> Result<()> {
    let boxed: Vec<Box<dyn ToSql + Sync + Send>> = job.params.iter().map(Param::to_sql).collect();
    let params: Vec<&(dyn ToSql + Sync)> = boxed.iter().map(|b| &**b as &(dyn ToSql + Sync)).collect();

    let rows = client
        .query_raw(&job.sql, params)
        .await
        .map_err(|e| query_error(table_name, e))?;
    pin_mut!(rows);

    let mut builder = BatchBuilder::new(schema.clone(), batch_rows);
    while let Some(row) = rows.try_next().await.map_err(|e| query_error(table_name, e))? {
        builder.append(&row)?;
        if builder.len() >= batch_rows && tx.send(Ok(item(builder.finish()?))).await.is_err() {
            return Ok(());
        }
    }
    if builder.len() > 0 {
        let _ = tx.send(Ok(item(builder.finish()?))).await;
    }
    Ok(())
}

/// Accumulates rows into Arrow arrays, one builder per column.
struct BatchBuilder {
    schema: SchemaRef,
    builders: Vec<ColumnBuilder>,
    rows: usize,
    capacity: usize,
}

impl BatchBuilder {
    fn new(schema: SchemaRef, capacity: usize) -> Self {
        let builders = schema
            .fields()
            .iter()
            .map(|f| ColumnBuilder::for_type(f.data_type(), capacity))
            .collect();
        Self {
            schema,
            builders,
            rows: 0,
            capacity,
        }
    }

    fn len(&self) -> usize {
        self.rows
    }

    fn append(&mut self, row: &Row) -> Result<()> {
        // The builders are made from the schema's fields, one each, in order.
        for (i, (builder, field)) in self.builders.iter_mut().zip(self.schema.fields()).enumerate() {
            builder.append(row, i).map_err(|e| {
                HaulError::extract(format!("column {} could not be decoded: {e}", field.name()))
                    .with_fix("Report the column type; the decoder needs a mapping for it.")
            })?;
        }
        self.rows += 1;
        Ok(())
    }

    fn finish(&mut self) -> Result<RecordBatch> {
        let arrays: Vec<ArrayRef> = self.builders.iter_mut().map(ColumnBuilder::finish).collect();
        self.rows = 0;
        self.builders = self
            .schema
            .fields()
            .iter()
            .map(|f| ColumnBuilder::for_type(f.data_type(), self.capacity))
            .collect();
        Ok(RecordBatch::try_new(self.schema.clone(), arrays)?)
    }
}

enum ColumnBuilder {
    Bool(BooleanBuilder),
    I16(Int16Builder),
    I32(Int32Builder),
    I64(Int64Builder),
    F32(Float32Builder),
    F64(Float64Builder),
    Utf8(StringBuilder),
    Date(Date32Builder),
    Time(Time64MicrosecondBuilder),
    Timestamp(TimestampMicrosecondBuilder),
    Instant(TimestampMicrosecondBuilder),
    Binary(BinaryBuilder),
}

impl ColumnBuilder {
    fn for_type(data_type: &DataType, capacity: usize) -> Self {
        match data_type {
            DataType::Boolean => ColumnBuilder::Bool(BooleanBuilder::with_capacity(capacity)),
            DataType::Int16 => ColumnBuilder::I16(Int16Builder::with_capacity(capacity)),
            DataType::Int32 => ColumnBuilder::I32(Int32Builder::with_capacity(capacity)),
            DataType::Int64 => ColumnBuilder::I64(Int64Builder::with_capacity(capacity)),
            DataType::Float32 => ColumnBuilder::F32(Float32Builder::with_capacity(capacity)),
            DataType::Float64 => ColumnBuilder::F64(Float64Builder::with_capacity(capacity)),
            DataType::Date32 => ColumnBuilder::Date(Date32Builder::with_capacity(capacity)),
            DataType::Time64(TimeUnit::Microsecond) => {
                ColumnBuilder::Time(Time64MicrosecondBuilder::with_capacity(capacity))
            }
            DataType::Timestamp(TimeUnit::Microsecond, None) => {
                ColumnBuilder::Timestamp(TimestampMicrosecondBuilder::with_capacity(capacity))
            }
            DataType::Timestamp(TimeUnit::Microsecond, Some(_)) => ColumnBuilder::Instant(
                TimestampMicrosecondBuilder::with_capacity(capacity).with_timezone(haul_core::types::UTC),
            ),
            DataType::Binary => ColumnBuilder::Binary(BinaryBuilder::with_capacity(capacity, capacity * 16)),
            _ => ColumnBuilder::Utf8(StringBuilder::with_capacity(capacity, capacity * 32)),
        }
    }

    fn append(&mut self, row: &Row, i: usize) -> std::result::Result<(), tokio_postgres::Error> {
        match self {
            ColumnBuilder::Bool(b) => b.append_option(row.try_get::<_, Option<bool>>(i)?),
            ColumnBuilder::I16(b) => b.append_option(row.try_get::<_, Option<i16>>(i)?),
            ColumnBuilder::I32(b) => b.append_option(row.try_get::<_, Option<i32>>(i)?),
            ColumnBuilder::I64(b) => b.append_option(row.try_get::<_, Option<i64>>(i)?),
            ColumnBuilder::F32(b) => b.append_option(row.try_get::<_, Option<f32>>(i)?),
            ColumnBuilder::F64(b) => b.append_option(row.try_get::<_, Option<f64>>(i)?),
            ColumnBuilder::Utf8(b) => b.append_option(row.try_get::<_, Option<String>>(i)?),
            ColumnBuilder::Date(b) => {
                b.append_option(row.try_get::<_, Option<NaiveDate>>(i)?.map(days_since_epoch));
            }
            ColumnBuilder::Time(b) => {
                b.append_option(row.try_get::<_, Option<NaiveTime>>(i)?.map(micros_since_midnight));
            }
            ColumnBuilder::Timestamp(b) => {
                b.append_option(
                    row.try_get::<_, Option<NaiveDateTime>>(i)?
                        .map(|v| v.and_utc().timestamp_micros()),
                );
            }
            ColumnBuilder::Instant(b) => {
                b.append_option(
                    row.try_get::<_, Option<DateTime<Utc>>>(i)?
                        .map(|v| v.timestamp_micros()),
                );
            }
            ColumnBuilder::Binary(b) => b.append_option(row.try_get::<_, Option<Vec<u8>>>(i)?),
        }
        Ok(())
    }

    fn finish(&mut self) -> ArrayRef {
        match self {
            ColumnBuilder::Bool(b) => Arc::new(b.finish()),
            ColumnBuilder::I16(b) => Arc::new(b.finish()),
            ColumnBuilder::I32(b) => Arc::new(b.finish()),
            ColumnBuilder::I64(b) => Arc::new(b.finish()),
            ColumnBuilder::F32(b) => Arc::new(b.finish()),
            ColumnBuilder::F64(b) => Arc::new(b.finish()),
            ColumnBuilder::Utf8(b) => Arc::new(b.finish()),
            ColumnBuilder::Date(b) => Arc::new(b.finish()),
            ColumnBuilder::Time(b) => Arc::new(b.finish()),
            ColumnBuilder::Timestamp(b) => Arc::new(b.finish()),
            ColumnBuilder::Instant(b) => Arc::new(b.finish()),
            ColumnBuilder::Binary(b) => Arc::new(b.finish()),
        }
    }
}

fn days_since_epoch(date: NaiveDate) -> i32 {
    date.to_epoch_days()
}

fn micros_since_midnight(time: NaiveTime) -> i64 {
    time.num_seconds_from_midnight() as i64 * 1_000_000 + (time.nanosecond() / 1_000) as i64
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{BinaryArray, Date32Array, StringArray};
    use haul_core::types::CanonicalType;

    #[test]
    fn select_list_casts_by_decode_strategy() {
        let mut table = TableSchema::new("public", "t");
        table.primary_key = vec!["_id".into()];
        table.columns = vec![
            Column {
                name: "_id".into(),
                source_type: "uuid".into(),
                canonical: CanonicalType::String,
                nullable: false,
                position: 1,
                meta: Default::default(),
            },
            Column {
                name: "n".into(),
                source_type: "integer".into(),
                canonical: CanonicalType::Int,
                nullable: true,
                position: 2,
                meta: Default::default(),
            },
            Column {
                name: "tags".into(),
                source_type: "text[]".into(),
                canonical: CanonicalType::Json,
                nullable: true,
                position: 3,
                meta: Default::default(),
            },
        ];
        let select = select_list(&table);
        assert_eq!(
            select,
            r#""_id"::text AS "_id", "n" AS "n", to_jsonb("tags")::text AS "tags""#
        );
        let sql = build_sql(&select, &qualified("public", "t"), Some("\"n\" > $1"), Some(10));
        assert!(sql.ends_with(r#"FROM "public"."t" WHERE "n" > $1 LIMIT 10"#));
    }

    #[test]
    fn rows_are_looked_up_by_the_key_in_its_own_type() {
        let mut table = TableSchema::new("public", "t");
        for (name, source_type, canonical) in [
            ("body", "text", CanonicalType::String),
            ("day", "date", CanonicalType::LocalDate),
            ("ref", "uuid", CanonicalType::String),
        ] {
            let mut column = Column::inferred(name, canonical, 1);
            column.source_type = source_type.into();
            table.columns.push(column);
        }
        table.primary_key = vec!["ref".into(), "day".into()];
        let keys = key_table(&table).unwrap();
        let batch = RecordBatch::try_from_iter([
            ("ref", Arc::new(StringArray::from(vec!["a1"])) as ArrayRef),
            ("day", Arc::new(Date32Array::from(vec![1]))),
        ])
        .unwrap();
        let (predicate, params) = keys_predicate(&keys, &batch).unwrap();
        assert_eq!(
            predicate,
            r#"("ref", "day") IN (SELECT k0::uuid, k1::date FROM unnest($1::text[], $2::text[]) AS keys(k0, k1))"#
        );
        assert!(matches!(&params[1], Param::Texts(days) if days[0].as_deref() == Some("1970-01-02")));
        let bytes: ArrayRef = Arc::new(BinaryArray::from(vec![Some(&b"\x01\xff"[..]), None]));
        assert_eq!(as_text(&bytes).unwrap(), [Some("\\x01ff".to_string()), None]);
    }

    #[test]
    fn quoting_escapes_embedded_quotes() {
        assert_eq!(quote(r#"we"ird"#), r#""we""ird""#);
    }

    #[test]
    fn epoch_helpers() {
        assert_eq!(days_since_epoch(NaiveDate::from_ymd_opt(1970, 1, 2).unwrap()), 1);
        assert_eq!(
            micros_since_midnight(NaiveTime::from_hms_micro_opt(0, 0, 1, 5).unwrap()),
            1_000_005
        );
    }
}
