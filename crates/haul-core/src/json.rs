//! JSON records to Arrow batches, with the schema inferred from the data.
//!
//! Top-level keys become columns, nested objects and arrays land as JSON. Types start from what the values look like, and a
//! column's type only ever widens across records and batches, so every batch
//! a builder emits has a superset of the previous batch's columns.

use std::sync::Arc;

use arrow::array::{
    ArrayRef, BooleanBuilder, Float64Builder, Int64Builder, StringBuilder, TimestampMicrosecondBuilder,
};
use arrow::datatypes::Schema;
use arrow::record_batch::RecordBatch;
use chrono::DateTime;
use globset::{Glob, GlobSet, GlobSetBuilder};
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::error::{HaulError, Result};
use crate::schema::Column;
use crate::types::{self, CanonicalType, UTC};

/// How numeric timestamps are encoded.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EpochUnit {
    /// Seconds since the Unix epoch (`epoch_s`).
    #[serde(rename = "epoch_s")]
    Seconds,
    /// Milliseconds since the Unix epoch (`epoch_ms`).
    #[default]
    #[serde(rename = "epoch_ms")]
    Milliseconds,
    /// Microseconds since the Unix epoch (`epoch_us`).
    #[serde(rename = "epoch_us")]
    Microseconds,
}

impl EpochUnit {
    /// An epoch value in this unit as microseconds; `None` on overflow.
    pub fn to_micros(self, value: i64) -> Option<i64> {
        match self {
            EpochUnit::Seconds => value.checked_mul(1_000_000),
            EpochUnit::Milliseconds => value.checked_mul(1_000),
            EpochUnit::Microseconds => Some(value),
        }
    }
}

/// Which fields hold timestamps. Numbers in `numeric` fields are epoch values
/// in `unit`; RFC 3339 strings in `string` fields are parsed. Keeping the two
/// apart lets a manifest say "this cursor is an ISO string" without turning
/// integer ids into dates.
#[derive(Debug, Clone)]
pub struct TimestampHints {
    patterns: Vec<String>,
    numeric: GlobSet,
    strings: GlobSet,
    /// Unit of the epoch numbers in numeric timestamp fields.
    pub unit: EpochUnit,
}

fn glob_set(patterns: &[String]) -> Result<GlobSet> {
    let mut builder = GlobSetBuilder::new();
    for pattern in patterns {
        let glob = Glob::new(pattern).map_err(|e| {
            HaulError::validation(format!("invalid timestamp field pattern {pattern:?}: {e}"))
                .with_fix("Use a field name or a glob such as `*_at`.")
        })?;
        builder.add(glob);
    }
    builder
        .build()
        .map_err(|e| HaulError::validation(format!("invalid timestamp field patterns: {e}")))
}

impl TimestampHints {
    /// Fields matching `patterns` hold epoch numbers in `unit` or RFC 3339
    /// strings.
    pub fn new(patterns: &[String], unit: EpochUnit) -> Result<Self> {
        Ok(Self {
            patterns: patterns.to_vec(),
            numeric: glob_set(patterns)?,
            strings: glob_set(patterns)?,
            unit,
        })
    }

    /// Fields matching `patterns` hold RFC 3339 strings; numbers stay numbers.
    pub fn strings_only(patterns: &[String]) -> Result<Self> {
        Ok(Self {
            patterns: patterns.to_vec(),
            numeric: glob_set(&[])?,
            strings: glob_set(patterns)?,
            unit: EpochUnit::default(),
        })
    }

    /// Also parse RFC 3339 strings in these fields.
    pub fn with_string_fields(mut self, fields: &[String]) -> Result<Self> {
        let mut all = self.patterns.clone();
        all.extend(fields.iter().cloned());
        self.strings = glob_set(&all)?;
        self.patterns = all;
        Ok(self)
    }

    /// No field is a timestamp.
    pub fn none() -> Self {
        Self {
            patterns: Vec::new(),
            numeric: GlobSet::empty(),
            strings: GlobSet::empty(),
            unit: EpochUnit::default(),
        }
    }

    /// Whether a field is declared a timestamp, as a number or as a string.
    pub fn is_timestamp(&self, field: &str) -> bool {
        self.numeric.is_match(field) || self.strings.is_match(field)
    }

    /// Microseconds since the epoch, when `value` is a timestamp for `field`.
    pub fn micros(&self, field: &str, value: &Value) -> Option<i64> {
        match value {
            Value::Number(n) if self.numeric.is_match(field) => n.as_i64().and_then(|v| self.unit.to_micros(v)),
            Value::String(s) if self.strings.is_match(field) => {
                DateTime::parse_from_rfc3339(s).ok().map(|d| d.timestamp_micros())
            }
            _ => None,
        }
    }
}

/// Accumulates JSON objects and emits Arrow batches with a stable, growing
/// schema.
pub struct JsonTableBuilder {
    columns: IndexMap<String, CanonicalType>,
    rows: Vec<Map<String, Value>>,
    hints: Arc<TimestampHints>,
}

impl JsonTableBuilder {
    /// A builder with no columns yet; records bring them.
    pub fn new(hints: Arc<TimestampHints>) -> Self {
        Self {
            columns: IndexMap::new(),
            rows: Vec::new(),
            hints,
        }
    }

    /// Starts from known columns, for example what discovery saw, so column
    /// order and types stay stable even when a batch lacks some fields.
    pub fn with_columns(hints: Arc<TimestampHints>, columns: &[Column]) -> Self {
        let mut builder = Self::new(hints);
        for column in columns {
            builder.columns.insert(column.name.clone(), column.canonical.clone());
        }
        builder
    }

    /// Declares a column without a value, for keys that must exist even when
    /// no record has them yet.
    pub fn declare(&mut self, name: &str, canonical: CanonicalType) {
        match self.columns.get_mut(name) {
            Some(existing) => *existing = existing.widen(&canonical),
            None => {
                self.columns.insert(name.to_string(), canonical);
            }
        }
    }

    /// Buffers one record, adding or widening a column for each non-null value it carries.
    pub fn push(&mut self, record: Map<String, Value>) {
        for (name, value) in &record {
            if let Some(observed) = self.observe(name, value) {
                self.declare(name, observed);
            }
        }
        self.rows.push(record);
    }

    /// Records buffered since the last [`finish`](Self::finish).
    pub fn len(&self) -> usize {
        self.rows.len()
    }

    /// Whether no record is buffered.
    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    /// Current columns, in first-seen order.
    pub fn columns(&self) -> Vec<Column> {
        self.columns
            .iter()
            .enumerate()
            .map(|(i, (name, canonical))| {
                Column::inferred(name, canonical.clone(), i32::try_from(i + 1).unwrap_or(i32::MAX))
            })
            .collect()
    }

    /// Builds a batch from the buffered rows and clears the buffer. Returns
    /// `None` when nothing is buffered.
    pub fn finish(&mut self) -> Result<Option<RecordBatch>> {
        if self.rows.is_empty() {
            return Ok(None);
        }
        let rows = std::mem::take(&mut self.rows);
        let mut fields = Vec::with_capacity(self.columns.len());
        let mut arrays: Vec<ArrayRef> = Vec::with_capacity(self.columns.len());
        for (name, canonical) in &self.columns {
            fields.push(types::field(name, canonical, true));
            arrays.push(self.build_array(name, canonical, &rows)?);
        }
        let schema = Arc::new(Schema::new(fields));
        Ok(Some(RecordBatch::try_new(schema, arrays)?))
    }

    fn observe(&self, name: &str, value: &Value) -> Option<CanonicalType> {
        match value {
            Value::Null => None,
            Value::Bool(_) => Some(CanonicalType::Boolean),
            Value::Number(n) => {
                if self.hints.micros(name, value).is_some() {
                    Some(CanonicalType::Instant)
                } else if n.is_i64() {
                    Some(CanonicalType::Long)
                } else {
                    Some(CanonicalType::Double)
                }
            }
            Value::String(_) => {
                if self.hints.micros(name, value).is_some() {
                    Some(CanonicalType::Instant)
                } else {
                    Some(CanonicalType::String)
                }
            }
            Value::Array(_) | Value::Object(_) => Some(CanonicalType::Json),
        }
    }

    fn build_array(&self, name: &str, canonical: &CanonicalType, rows: &[Map<String, Value>]) -> Result<ArrayRef> {
        let values = rows.iter().map(|r| r.get(name).filter(|v| !v.is_null()));
        Ok(match canonical {
            CanonicalType::Boolean => {
                let mut b = BooleanBuilder::with_capacity(rows.len());
                values.for_each(|v| b.append_option(v.and_then(Value::as_bool)));
                Arc::new(b.finish())
            }
            CanonicalType::Short | CanonicalType::Int | CanonicalType::Long => {
                let mut b = Int64Builder::with_capacity(rows.len());
                values.for_each(|v| b.append_option(v.and_then(Value::as_i64)));
                let array = b.finish();
                // Inference only produces Long; seeded narrower integers are
                // cast so the array matches the field type.
                arrow::compute::cast(&array, &canonical.arrow())?
            }
            CanonicalType::Float | CanonicalType::Double => {
                let mut b = Float64Builder::with_capacity(rows.len());
                values.for_each(|v| b.append_option(v.and_then(Value::as_f64)));
                let array = b.finish();
                arrow::compute::cast(&array, &canonical.arrow())?
            }
            CanonicalType::Instant => {
                let mut b = TimestampMicrosecondBuilder::with_capacity(rows.len()).with_timezone(UTC);
                values.for_each(|v| b.append_option(v.and_then(|v| self.hints.micros(name, v))));
                Arc::new(b.finish())
            }
            CanonicalType::Json => {
                let mut b = StringBuilder::with_capacity(rows.len(), rows.len() * 64);
                values.for_each(|v| b.append_option(v.map(|v| v.to_string())));
                Arc::new(b.finish())
            }
            // String and everything that widened to it, plus types inference
            // never produces but a seed might carry: values render as text.
            _ => {
                let mut b = StringBuilder::with_capacity(rows.len(), rows.len() * 32);
                values.for_each(|v| {
                    b.append_option(v.map(|v| match v {
                        Value::String(s) => s.clone(),
                        other => other.to_string(),
                    }))
                });
                let array: ArrayRef = Arc::new(b.finish());
                if canonical.arrow() == arrow::datatypes::DataType::Utf8 {
                    array
                } else {
                    arrow::compute::cast(&array, &canonical.arrow()).unwrap_or(array)
                }
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{AsArray, Int64Array};
    use arrow::datatypes::TimestampMicrosecondType;
    use serde_json::json;

    fn hints() -> Arc<TimestampHints> {
        Arc::new(TimestampHints::new(&["*_at".into(), "timestamp".into()], EpochUnit::Milliseconds).unwrap())
    }

    fn obj(v: Value) -> Map<String, Value> {
        v.as_object().unwrap().clone()
    }

    #[test]
    fn infers_types_and_promotes_nested_values_to_json() {
        let mut b = JsonTableBuilder::new(hints());
        b.push(obj(json!({"id": "u1", "n": 3, "ok": true, "created_at": 1_700_000_000_000i64, "meta": {"a": 1}, "tags": ["x"]})));
        b.push(obj(
            json!({"id": "u2", "n": null, "ok": false, "created_at": "2024-01-01T00:00:00Z"}),
        ));
        let batch = b.finish().unwrap().unwrap();
        let schema = batch.schema();
        let kinds: Vec<CanonicalType> = schema.fields().iter().map(|f| types::canonical_of(f)).collect();
        assert_eq!(
            kinds,
            vec![
                CanonicalType::String,
                CanonicalType::Long,
                CanonicalType::Boolean,
                CanonicalType::Instant,
                CanonicalType::Json,
                CanonicalType::Json
            ]
        );
        let created = batch.column(3).as_primitive::<TimestampMicrosecondType>();
        assert_eq!(created.value(0), 1_700_000_000_000_000);
        assert_eq!(created.value(1), 1_704_067_200_000_000);
        assert_eq!(batch.column(4).as_string::<i32>().value(0), r#"{"a":1}"#);
        assert!(batch.column(4).is_null(1));
    }

    #[test]
    fn conflicting_values_widen() {
        let mut b = JsonTableBuilder::new(hints());
        b.push(obj(json!({"v": 1})));
        b.push(obj(json!({"v": 2.5})));
        let batch = b.finish().unwrap().unwrap();
        assert_eq!(types::canonical_of(batch.schema().field(0)), CanonicalType::Double);

        b.push(obj(json!({"v": "text"})));
        let batch = b.finish().unwrap().unwrap();
        assert_eq!(types::canonical_of(batch.schema().field(0)), CanonicalType::String);
        assert_eq!(batch.column(0).as_string::<i32>().value(0), "text");
    }

    #[test]
    fn later_batches_keep_earlier_columns() {
        let mut b = JsonTableBuilder::new(hints());
        b.push(obj(json!({"a": 1, "b": "x"})));
        let first = b.finish().unwrap().unwrap();
        b.push(obj(json!({"c": true})));
        let second = b.finish().unwrap().unwrap();
        assert_eq!(first.num_columns(), 2);
        assert_eq!(second.num_columns(), 3);
        assert!(second.column(0).is_null(0));
        assert!(b.finish().unwrap().is_none());
    }

    #[test]
    fn a_value_too_big_for_a_seeded_narrow_column_widens_it_instead_of_nulling() {
        let seed = vec![Column::inferred("n", CanonicalType::Int, 1)];
        let mut b = JsonTableBuilder::with_columns(hints(), &seed);
        b.push(obj(json!({"n": 5_000_000_000_i64})));
        b.push(obj(json!({"n": null})));
        let batch = b.finish().unwrap().unwrap();
        assert_eq!(b.columns()[0].canonical, CanonicalType::Long);
        let n = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(n.value(0), 5_000_000_000);
        assert!(arrow::array::Array::is_null(n, 1));

        // Only an all-null batch keeps the narrow seed, and it casts cleanly.
        let mut quiet = JsonTableBuilder::with_columns(hints(), &seed);
        quiet.push(obj(json!({"n": null})));
        let batch = quiet.finish().unwrap().unwrap();
        assert_eq!(batch.column(0).null_count(), 1);
    }

    #[test]
    fn seeded_columns_fix_order_and_type() {
        let seed = vec![
            Column::inferred("id", CanonicalType::String, 1),
            Column::inferred("n", CanonicalType::Long, 2),
        ];
        let mut b = JsonTableBuilder::with_columns(hints(), &seed);
        b.push(obj(json!({"n": 7, "id": "a"})));
        let batch = b.finish().unwrap().unwrap();
        assert_eq!(batch.schema().field(0).name(), "id");
        let n = batch.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(n.value(0), 7);
    }

    #[test]
    fn string_only_hints_leave_numbers_alone() {
        let hints = Arc::new(
            TimestampHints::strings_only(&["*_at".into()])
                .unwrap()
                .with_string_fields(&["updatedAt".into()])
                .unwrap(),
        );
        let mut b = JsonTableBuilder::new(hints);
        b.push(obj(
            json!({"created_at": 1_700_000_000, "updatedAt": "2024-05-01T10:00:00Z"}),
        ));
        let batch = b.finish().unwrap().unwrap();
        assert_eq!(types::canonical_of(batch.schema().field(0)), CanonicalType::Long);
        assert_eq!(types::canonical_of(batch.schema().field(1)), CanonicalType::Instant);
    }

    #[test]
    fn timestamp_hints_ignore_unparseable_strings() {
        let mut b = JsonTableBuilder::new(hints());
        b.push(obj(json!({"deleted_at": "never"})));
        let batch = b.finish().unwrap().unwrap();
        assert_eq!(types::canonical_of(batch.schema().field(0)), CanonicalType::String);
    }
}
