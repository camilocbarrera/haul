//! Operations on Arrow batches that every source and destination shares:
//! stamping system columns, reading the max cursor, hashing rows.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BooleanArray, StringArray, TimestampMicrosecondArray, new_null_array};
use arrow::compute;
use arrow::datatypes::{
    DataType, Date32Type, Field, Int16Type, Int32Type, Int64Type, Schema, SchemaRef, TimeUnit, TimestampMicrosecondType,
};
use arrow::record_batch::RecordBatch;
use arrow::util::display::{ArrayFormatter, FormatOptions};
use chrono::{DateTime, NaiveDate, Utc};
use sha2::{Digest, Sha256};

use crate::error::{HaulError, Result};
use crate::state::CursorValue;
use crate::system_columns::SystemColumns;
use crate::types::UTC;

/// Appends the system columns to a batch. When `surrogate` is set, a SHA-256
/// of every source value is added as the surrogate id.
pub fn stamp_system_columns(
    batch: &RecordBatch,
    sys: &SystemColumns,
    synced_at: DateTime<Utc>,
    deleted: bool,
    surrogate: bool,
) -> Result<RecordBatch> {
    let rows = batch.num_rows();
    let mut fields: Vec<Field> = batch.schema().fields().iter().map(|f| f.as_ref().clone()).collect();
    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();

    let synced = TimestampMicrosecondArray::from(vec![synced_at.timestamp_micros(); rows]).with_timezone(UTC);
    columns.push(Arc::new(synced));
    columns.push(Arc::new(BooleanArray::from(vec![deleted; rows])));
    fields.extend(sys.arrow_fields(false));

    if surrogate {
        let hashes: Vec<String> = (0..rows).map(|row| row_hash(batch, row)).collect::<Result<_>>()?;
        columns.push(Arc::new(StringArray::from(hashes)));
        fields.push(crate::types::field(
            &sys.surrogate_id,
            &crate::types::CanonicalType::String,
            false,
        ));
    }

    let schema: SchemaRef = Arc::new(Schema::new(fields));
    Ok(RecordBatch::try_new(schema, columns)?)
}

/// Reorders, casts and null-fills `batch` so it has exactly `schema`'s fields
/// in `schema`'s order. Fails when the batch has a column the schema lacks,
/// because silently dropping data is never right; evolve the schema first.
pub fn align_to(batch: &RecordBatch, schema: &SchemaRef) -> Result<RecordBatch> {
    let source = batch.schema();
    for field in source.fields() {
        if schema.field_with_name(field.name()).is_err() {
            return Err(HaulError::internal(format!(
                "column {} is not in the target schema; evolve the schema before aligning",
                field.name()
            )));
        }
    }
    let rows = batch.num_rows();
    let columns: Vec<ArrayRef> = schema
        .fields()
        .iter()
        .map(|target| match source.index_of(target.name()) {
            Ok(i) => {
                let column = batch.column(i);
                if column.data_type() == target.data_type() {
                    Ok(column.clone())
                } else {
                    compute::cast(column, target.data_type()).map_err(HaulError::from)
                }
            }
            Err(_) => Ok(new_null_array(target.data_type(), rows)),
        })
        .collect::<Result<_>>()?;
    let nullable_fields: Vec<Field> = schema
        .fields()
        .iter()
        .map(|f| f.as_ref().clone().with_nullable(true))
        .collect();
    Ok(RecordBatch::try_new(Arc::new(Schema::new(nullable_fields)), columns)?)
}

/// SHA-256 over `name=value` for every non-null value in the row, columns in
/// name order. A missing column and a null column hash the same, and column
/// order does not matter, so the surrogate id of a row is stable while a
/// table's schema evolves.
pub fn row_hash(batch: &RecordBatch, row: usize) -> Result<String> {
    let schema = batch.schema();
    let mut order: Vec<usize> = (0..batch.num_columns()).collect();
    order.sort_by(|a, b| schema.field(*a).name().cmp(schema.field(*b).name()));
    let options = FormatOptions::default();
    let mut hasher = Sha256::new();
    for index in order {
        let column = batch.column(index);
        if column.is_null(row) {
            continue;
        }
        let formatter = ArrayFormatter::try_new(column.as_ref(), &options)?;
        hasher.update(schema.field(index).name().as_bytes());
        hasher.update([0x1e]);
        hasher.update(formatter.value(row).to_string().as_bytes());
        hasher.update([0x1f]);
    }
    Ok(hex::encode(hasher.finalize()))
}

/// The greatest non-null value of a cursor column in the batch.
pub fn max_cursor(batch: &RecordBatch, column: &str) -> Result<Option<CursorValue>> {
    let index = batch
        .schema()
        .index_of(column)
        .map_err(|_| HaulError::internal(format!("cursor column {column} missing from batch")))?;
    let array = batch.column(index);
    let value = match array.data_type() {
        DataType::Int16 => compute::max(array.as_primitive::<Int16Type>()).map(|v| CursorValue::Integer(v as i64)),
        DataType::Int32 => compute::max(array.as_primitive::<Int32Type>()).map(|v| CursorValue::Integer(v as i64)),
        DataType::Int64 => compute::max(array.as_primitive::<Int64Type>()).map(CursorValue::Integer),
        DataType::Date32 => compute::max(array.as_primitive::<Date32Type>()).and_then(|days| {
            NaiveDate::from_ymd_opt(1970, 1, 1)
                .and_then(|epoch| epoch.checked_add_signed(chrono::Duration::days(days as i64)))
                .map(CursorValue::Date)
        }),
        DataType::Timestamp(TimeUnit::Microsecond, tz) => {
            let micros = compute::max(array.as_primitive::<TimestampMicrosecondType>());
            micros.and_then(|m| {
                let instant = DateTime::<Utc>::from_timestamp_micros(m)?;
                Some(if tz.is_some() {
                    CursorValue::Instant(instant)
                } else {
                    CursorValue::Timestamp(instant.naive_utc())
                })
            })
        }
        DataType::Utf8 => {
            // Text cursors compare lexicographically, which is right for ISO
            // timestamps and zero-padded ids.
            let strings = array.as_string::<i32>();
            strings.iter().flatten().max().map(|s| CursorValue::Text(s.to_string()))
        }
        other => {
            return Err(HaulError::internal(format!(
                "cursor column {column} has unsupported arrow type {other}"
            )));
        }
    };
    Ok(value)
}

/// Number of rows in the batch that are not null in `column`. Used for reports.
pub fn non_null_count(batch: &RecordBatch, column: &str) -> usize {
    match batch.schema().index_of(column) {
        Ok(i) => batch.num_rows() - batch.column(i).null_count(),
        Err(_) => 0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Int64Array;

    fn sample() -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1, 7, 3])),
                Arc::new(StringArray::from(vec![Some("a"), None, Some("c")])),
            ],
        )
        .unwrap()
    }

    #[test]
    fn stamping_appends_system_columns() {
        let sys = SystemColumns::default();
        let stamped = stamp_system_columns(&sample(), &sys, Utc::now(), false, true).unwrap();
        let schema = stamped.schema();
        let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(names, vec!["id", "name", "_haul_synced", "_haul_deleted", "_haul_id"]);
        assert_eq!(stamped.num_rows(), 3);
    }

    #[test]
    fn align_reorders_casts_and_fills_missing_columns() {
        let target: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("name", DataType::Utf8, true),
            Field::new("id", DataType::Float64, true),
            Field::new("extra", DataType::Boolean, true),
        ]));
        let aligned = align_to(&sample(), &target).unwrap();
        assert_eq!(aligned.schema().field(0).name(), "name");
        assert_eq!(aligned.column(1).data_type(), &DataType::Float64);
        assert_eq!(aligned.column(2).null_count(), 3);

        let too_small: SchemaRef = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
        assert!(align_to(&sample(), &too_small).is_err());
    }

    /// `_haul_id` for keyless tables is this hash, and warehouses already hold
    /// it: a change here duplicates every such row on the next merge.
    #[test]
    fn row_hash_never_changes_value() {
        let b = sample();
        assert_eq!(
            row_hash(&b, 0).unwrap(),
            "cdf770d0e2d3d6122405b315f2f13f4d51a405b4d8c15b61c60d98ff4ab5d888"
        );
        assert_eq!(
            row_hash(&b, 1).unwrap(),
            "31dbc81baceac9767f22ad00039ff7f85d84f18330f30e711667aff7e8f9c289"
        );
    }

    #[test]
    fn row_hash_is_stable_and_distinct() {
        let b = sample();
        assert_eq!(row_hash(&b, 0).unwrap(), row_hash(&b, 0).unwrap());
        assert_ne!(row_hash(&b, 0).unwrap(), row_hash(&b, 1).unwrap());
    }

    #[test]
    fn row_hash_ignores_column_order_and_missing_nulls() {
        let reordered = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("name", DataType::Utf8, true),
                Field::new("id", DataType::Int64, false),
                Field::new("extra", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(StringArray::from(vec![Some("a"), None, Some("c")])),
                Arc::new(Int64Array::from(vec![1, 7, 3])),
                Arc::new(StringArray::from(vec![None::<&str>, None, None])),
            ],
        )
        .unwrap();
        for row in 0..3 {
            assert_eq!(row_hash(&sample(), row).unwrap(), row_hash(&reordered, row).unwrap());
        }
    }

    #[test]
    fn max_cursor_reads_integers() {
        assert_eq!(max_cursor(&sample(), "id").unwrap(), Some(CursorValue::Integer(7)));
        assert_eq!(
            max_cursor(&sample(), "name").unwrap(),
            Some(CursorValue::Text("c".into()))
        );
    }

    #[test]
    fn max_cursor_reads_timestamps_with_and_without_zone() {
        let naive = TimestampMicrosecondArray::from(vec![Some(10), Some(20)]);
        let utc = TimestampMicrosecondArray::from(vec![Some(10), Some(30)]).with_timezone(UTC);
        let schema = Arc::new(Schema::new(vec![
            Field::new("t", DataType::Timestamp(TimeUnit::Microsecond, None), true),
            Field::new("u", DataType::Timestamp(TimeUnit::Microsecond, Some(UTC.into())), true),
        ]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(naive), Arc::new(utc)]).unwrap();
        match max_cursor(&batch, "t").unwrap() {
            Some(CursorValue::Timestamp(v)) => assert_eq!(v.and_utc().timestamp_micros(), 20),
            other => panic!("unexpected {other:?}"),
        }
        match max_cursor(&batch, "u").unwrap() {
            Some(CursorValue::Instant(v)) => assert_eq!(v.timestamp_micros(), 30),
            other => panic!("unexpected {other:?}"),
        }
    }
}
