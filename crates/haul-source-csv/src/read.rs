//! Streaming one file as Arrow batches, under the sync mode the plan resolved.

use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use arrow::array::{
    ArrayRef, BooleanBuilder, Date32Builder, Float64Builder, Int64Builder, StringBuilder, TimestampMicrosecondBuilder,
};
use arrow::record_batch::RecordBatch;
use chrono::{Duration, NaiveDate};
use haul_core::error::{HaulError, Result};
use haul_core::schema::TableSchema;
use haul_core::source::{BatchStream, ReadRequest, SourceBatch, panicked};
use haul_core::state::CursorValue;
use haul_core::sync::ResolvedSyncMode;
use haul_core::types::{CanonicalType, UTC};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

use crate::discover;
use crate::files::CsvFile;
use crate::infer;

/// The whole file, or the rows past the saved cursor, in batches of
/// `options.batch_rows`. The file is read on a blocking thread and the
/// batches arrive as they are built.
pub(crate) fn stream(file: CsvFile, request: ReadRequest) -> Result<BatchStream> {
    let (tx, rx) = mpsc::channel::<Result<SourceBatch>>(2);
    let worker = tx.clone();
    tokio::task::spawn_blocking(move || {
        let scanned = std::panic::catch_unwind(AssertUnwindSafe(|| scan(&file, &request, &worker)))
            .unwrap_or_else(|panic| Err(panicked(panic.as_ref())));
        if let Err(error) = scanned {
            let _ = worker.blocking_send(Err(error));
        }
    });
    drop(tx);
    Ok(Box::pin(ReceiverStream::new(rx)))
}

fn scan(file: &CsvFile, request: &ReadRequest, tx: &mpsc::Sender<Result<SourceBatch>>) -> Result<()> {
    let table = &request.table;
    let mut reader = discover::open(file)?;
    let names = discover::header(&mut reader, &file.path)?;
    // Columns are matched by name, so a file whose columns moved still lands
    // in the right ones, and a column the plan knows but the file lost is null.
    let positions: Vec<Option<usize>> = table
        .columns
        .iter()
        .map(|column| names.iter().position(|name| name == &column.name))
        .collect();
    let filter = Filter::new(request, &names)?;

    let mut rows = Rows::new(table);
    let mut record = csv::StringRecord::new();
    let mut sent = 0usize;
    loop {
        match reader.read_record(&mut record) {
            Ok(true) => {}
            Ok(false) => break,
            Err(e) => return Err(discover::row_error(&file.path, &e)),
        }
        discover::check_width(&record, names.len(), &file.path)?;
        if !filter.keeps(&record) {
            continue;
        }
        rows.push(&record, &positions);
        if rows.len() >= request.options.batch_rows.max(1) {
            sent += rows.len();
            send(tx, table, rows.finish()?)?;
        }
        if request.row_limit.is_some_and(|limit| sent + rows.len() >= limit) {
            break;
        }
    }
    if !rows.is_empty() {
        send(tx, table, rows.finish()?)?;
    }
    rows.report(&file.path.display().to_string());
    Ok(())
}

fn send(tx: &mpsc::Sender<Result<SourceBatch>>, table: &TableSchema, batch: RecordBatch) -> Result<()> {
    tx.blocking_send(Ok(SourceBatch {
        table: table.qualified_name(),
        batch,
    }))
    .map_err(|_| HaulError::internal("the reader stopped before the file was read"))
}

/// Which rows a cursor read keeps: those past the saved cursor, less the
/// lookback. A full refresh keeps everything, and so does a cursor read with
/// no saved cursor, which is an initial load.
struct Filter {
    column: Option<usize>,
    canonical: CanonicalType,
    floor: Option<CursorValue>,
}

impl Filter {
    fn new(request: &ReadRequest, names: &[String]) -> Result<Self> {
        let ResolvedSyncMode::Cursor {
            column,
            lookback_seconds,
            ..
        } = &request.mode
        else {
            return Ok(Self {
                column: None,
                canonical: CanonicalType::String,
                floor: None,
            });
        };
        let Some(saved) = request.state.cursor.clone() else {
            return Ok(Self {
                column: None,
                canonical: CanonicalType::String,
                floor: None,
            });
        };
        let canonical = request
            .table
            .column(column)
            .map(|c| c.canonical.clone())
            .ok_or_else(|| {
                HaulError::internal(format!(
                    "cursor column {column} is not in {}",
                    request.table.qualified_name()
                ))
            })?;
        let lookback = i64::try_from(*lookback_seconds)
            .ok()
            .and_then(Duration::try_seconds)
            .ok_or_else(|| {
                HaulError::validation(format!("a lookback of {lookback_seconds}s is too long"))
                    .with_fix("Use a lookback of hours or days, for example `1h`.")
            })?;
        Ok(Self {
            column: names.iter().position(|name| name == column),
            canonical,
            floor: Some(back(saved, lookback)),
        })
    }

    fn keeps(&self, record: &csv::StringRecord) -> bool {
        let (Some(index), Some(floor)) = (self.column, self.floor.as_ref()) else {
            return true;
        };
        // A row whose cursor is empty or unreadable cannot be placed against
        // the saved one, so it waits for a full refresh rather than landing twice.
        record
            .get(index)
            .and_then(|value| cursor_value(&self.canonical, value))
            .and_then(|value| value.compare(floor))
            .is_some_and(std::cmp::Ordering::is_gt)
    }
}

/// The saved cursor moved back by the lookback, so rows written late are read
/// again. Integer and text cursors resume exactly where they stopped.
fn back(cursor: CursorValue, lookback: Duration) -> CursorValue {
    match cursor {
        CursorValue::Date(v) => CursorValue::Date(v - Duration::days(lookback.num_days())),
        CursorValue::Timestamp(v) => CursorValue::Timestamp(v - lookback),
        CursorValue::Instant(v) => CursorValue::Instant(v - lookback),
        other => other,
    }
}

fn cursor_value(canonical: &CanonicalType, value: &str) -> Option<CursorValue> {
    match canonical {
        CanonicalType::Short | CanonicalType::Int | CanonicalType::Long => infer::long(value).map(CursorValue::Integer),
        CanonicalType::LocalDate => infer::date(value).map(CursorValue::Date),
        CanonicalType::LocalDateTime => infer::local(value).map(CursorValue::Timestamp),
        CanonicalType::Instant => infer::instant(value).map(CursorValue::Instant),
        _ => (!value.is_empty()).then(|| CursorValue::Text(value.to_string())),
    }
}

/// The batch being built: one builder per planned column.
struct Rows {
    schema: arrow::datatypes::SchemaRef,
    columns: Vec<Values>,
    rows: usize,
    unreadable: Vec<(String, usize)>,
}

impl Rows {
    fn new(table: &TableSchema) -> Self {
        Self {
            schema: table.arrow_schema(),
            columns: table
                .columns
                .iter()
                .map(|column| Values::new(&column.name, &column.canonical))
                .collect(),
            rows: 0,
            unreadable: Vec::new(),
        }
    }

    fn push(&mut self, record: &csv::StringRecord, positions: &[Option<usize>]) {
        for (values, position) in self.columns.iter_mut().zip(positions) {
            let raw = position.and_then(|index| record.get(index)).unwrap_or("");
            values.push(raw);
        }
        self.rows += 1;
    }

    fn len(&self) -> usize {
        self.rows
    }

    fn is_empty(&self) -> bool {
        self.rows == 0
    }

    fn finish(&mut self) -> Result<RecordBatch> {
        let arrays: Vec<ArrayRef> = self.columns.iter_mut().map(Values::finish).collect();
        self.rows = 0;
        for values in &mut self.columns {
            if values.skipped > 0 {
                match self.unreadable.iter_mut().find(|(name, _)| name == &values.name) {
                    Some((_, total)) => *total += values.skipped,
                    None => self.unreadable.push((values.name.clone(), values.skipped)),
                }
                values.skipped = 0;
            }
        }
        Ok(RecordBatch::try_new(self.schema.clone(), arrays)?)
    }

    /// Values that did not fit the column's type are null, and saying so once
    /// per file is how a person learns the type was inferred from a sample.
    fn report(&self, file: &str) {
        for (column, count) in &self.unreadable {
            tracing::warn!(
                file,
                column,
                values = count,
                "values did not fit the column's type and landed as null; \
                 raise `infer_rows:` so the type is inferred from more rows"
            );
        }
    }
}

/// A column being built, in the type the plan says it lands as.
struct Values {
    name: String,
    skipped: usize,
    inner: Builder,
}

enum Builder {
    Boolean(BooleanBuilder),
    Long(Int64Builder),
    Double(Float64Builder),
    Date(Date32Builder),
    Local(TimestampMicrosecondBuilder),
    Instant(TimestampMicrosecondBuilder),
    Text(StringBuilder),
}

impl Values {
    fn new(name: &str, canonical: &CanonicalType) -> Self {
        let inner = match canonical {
            CanonicalType::Boolean => Builder::Boolean(BooleanBuilder::new()),
            CanonicalType::Short | CanonicalType::Int | CanonicalType::Long => Builder::Long(Int64Builder::new()),
            CanonicalType::Float | CanonicalType::Double => Builder::Double(Float64Builder::new()),
            CanonicalType::LocalDate => Builder::Date(Date32Builder::new()),
            CanonicalType::LocalDateTime => Builder::Local(TimestampMicrosecondBuilder::new()),
            CanonicalType::Instant => Builder::Instant(TimestampMicrosecondBuilder::new().with_timezone(UTC)),
            _ => Builder::Text(StringBuilder::new()),
        };
        Self {
            name: name.to_string(),
            skipped: 0,
            inner,
        }
    }

    fn push(&mut self, raw: &str) {
        if raw.is_empty() {
            self.append_null();
            return;
        }
        let parsed = match &mut self.inner {
            Builder::Boolean(b) => match infer::boolean(raw) {
                Some(v) => {
                    b.append_value(v);
                    true
                }
                None => false,
            },
            Builder::Long(b) => match infer::long(raw) {
                Some(v) => {
                    b.append_value(v);
                    true
                }
                None => false,
            },
            Builder::Double(b) => match infer::double(raw) {
                Some(v) => {
                    b.append_value(v);
                    true
                }
                None => false,
            },
            Builder::Date(b) => match infer::date(raw).and_then(days_since_epoch) {
                Some(v) => {
                    b.append_value(v);
                    true
                }
                None => false,
            },
            Builder::Local(b) => match infer::local(raw) {
                Some(v) => {
                    b.append_value(v.and_utc().timestamp_micros());
                    true
                }
                None => false,
            },
            Builder::Instant(b) => match infer::instant(raw) {
                Some(v) => {
                    b.append_value(v.timestamp_micros());
                    true
                }
                None => false,
            },
            Builder::Text(b) => {
                b.append_value(raw);
                true
            }
        };
        if !parsed {
            self.skipped += 1;
            self.append_null();
        }
    }

    fn append_null(&mut self) {
        match &mut self.inner {
            Builder::Boolean(b) => b.append_null(),
            Builder::Long(b) => b.append_null(),
            Builder::Double(b) => b.append_null(),
            Builder::Date(b) => b.append_null(),
            Builder::Local(b) | Builder::Instant(b) => b.append_null(),
            Builder::Text(b) => b.append_null(),
        }
    }

    fn finish(&mut self) -> ArrayRef {
        match &mut self.inner {
            Builder::Boolean(b) => Arc::new(b.finish()),
            Builder::Long(b) => Arc::new(b.finish()),
            Builder::Double(b) => Arc::new(b.finish()),
            Builder::Date(b) => Arc::new(b.finish()),
            Builder::Local(b) | Builder::Instant(b) => Arc::new(b.finish()),
            Builder::Text(b) => Arc::new(b.finish()),
        }
    }
}

fn days_since_epoch(date: NaiveDate) -> Option<i32> {
    let epoch = NaiveDate::from_ymd_opt(1970, 1, 1)?;
    i32::try_from((date - epoch).num_days()).ok()
}
