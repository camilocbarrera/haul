//! Turning one API record into rows: derive columns, drop blocked fields,
//! split flattened arrays and maps into child rows linked by the parent key.

use chrono::DateTime;
use haul_core::json::TimestampHints;
use haul_core::state::CursorValue;
use serde_json::{Map, Value};

use crate::manifest::{CompiledStream, CursorFormat, FlattenKind};
use crate::path;

/// A record split into its root row and child rows, each child tagged with the
/// index of its flatten rule.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Shaped {
    pub root: Map<String, Value>,
    pub children: Vec<(usize, Map<String, Value>)>,
}

/// Derive, then block, then flatten. Records that are not objects become
/// `{ "value": <record> }`.
pub(crate) fn shape(stream: &CompiledStream, record: Value) -> Shaped {
    let mut root = into_object(record);

    for (column, source) in &stream.derive {
        if let Some(value) = path::select_in(&root, source).cloned() {
            root.insert(column.clone(), value);
        }
    }
    for blocked in &stream.block {
        path::remove(&mut root, blocked);
    }

    let parent_keys: Vec<Value> = stream
        .primary_key
        .iter()
        .map(|k| root.get(k).cloned().unwrap_or(Value::Null))
        .collect();

    let mut children = Vec::new();
    for (index, rule) in stream.flatten.iter().enumerate() {
        let value = if rule.keep_in_parent {
            root.get(&rule.field).cloned()
        } else {
            path::remove(&mut root, &rule.field)
        };
        let child_blocks: Vec<&str> = stream
            .block
            .iter()
            .filter_map(|b| b.strip_prefix(&format!("{}.", rule.field)))
            .collect();
        let mut emit = |position: Value, is_map: bool, item: Value| {
            let mut row = Map::new();
            for (column, key) in rule.parent_key.iter().zip(parent_keys.iter()) {
                row.insert(column.clone(), key.clone());
            }
            if is_map {
                row.insert(rule.key_column.clone(), position.clone());
            } else if let Some(index_column) = &rule.index_column {
                row.insert(index_column.clone(), position.clone());
            }
            for (k, v) in into_object(item) {
                row.entry(k).or_insert(v);
            }
            for blocked in &child_blocks {
                path::remove(&mut row, blocked);
            }
            children.push((index, row));
        };
        match (rule.kind, value) {
            (FlattenKind::Array, Some(Value::Array(items))) => {
                for (i, item) in items.into_iter().enumerate() {
                    emit(Value::from(i as u64), false, item);
                }
            }
            (FlattenKind::Map, Some(Value::Object(entries))) => {
                for (key, item) in entries {
                    emit(Value::String(key), true, item);
                }
            }
            _ => {}
        }
    }
    Shaped { root, children }
}

fn into_object(value: Value) -> Map<String, Value> {
    match value {
        Value::Object(map) => map,
        other => {
            let mut map = Map::new();
            map.insert("value".into(), other);
            map
        }
    }
}

/// The cursor value of a shaped root row, typed the way the engine will see
/// the same column once it is an Arrow batch.
pub(crate) fn cursor_of(row: &Map<String, Value>, cursor: &str, hints: &TimestampHints) -> Option<CursorValue> {
    let value = path::select_in(row, cursor)?;
    if let Some(micros) = hints.micros(cursor, value) {
        return DateTime::from_timestamp_micros(micros).map(CursorValue::Instant);
    }
    match value {
        Value::Number(n) => n.as_i64().map(CursorValue::Integer),
        Value::String(s) => Some(CursorValue::Text(s.clone())),
        _ => None,
    }
}

/// A cursor rendered for a request parameter or body field.
pub(crate) fn render_cursor(value: &CursorValue, format: CursorFormat) -> Value {
    let instant = match value {
        CursorValue::Instant(t) => Some(*t),
        CursorValue::Timestamp(t) => Some(t.and_utc()),
        CursorValue::Date(d) => d.and_hms_opt(0, 0, 0).map(|t| t.and_utc()),
        CursorValue::Integer(i) => return Value::from(*i),
        CursorValue::Text(s) => return Value::String(s.clone()),
    };
    let Some(t) = instant else { return Value::Null };
    match format {
        CursorFormat::EpochS => Value::from(t.timestamp()),
        CursorFormat::EpochMs => Value::from(t.timestamp_millis()),
        CursorFormat::EpochUs => Value::from(t.timestamp_micros()),
        CursorFormat::Iso8601 => Value::String(t.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true)),
        CursorFormat::Date => Value::String(t.date_naive().to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::manifest::{Manifest, compile};
    use serde_json::json;

    fn stream(yaml: &str) -> CompiledStream {
        let full = format!("version: 1\nname: t\nbase_url: https://x.test\nstreams:\n  s:\n{yaml}");
        let (connector, validation) = compile(&Manifest::parse(&full).unwrap());
        assert!(validation.is_ok(), "{validation:?}");
        connector.unwrap().streams.shift_remove("s").unwrap()
    }

    #[test]
    fn flattens_arrays_and_maps_with_parent_keys() {
        let s = stream(
            "    path: /c\n    primary_key: id\n    derive: { org_id: organization.id }\n    block: [secret, invoices.hosted_url]\n    flatten:\n      subscriptions: { table: subs, primary_key: id, parent_key: customer_id }\n      balances: { table: balances, kind: map, key_column: feature_id, primary_key: [customer_id, feature_id], parent_key: customer_id }\n      invoices: { table: invoice_rows, index_column: index, primary_key: [customer_id, index], parent_key: customer_id }\n",
        );
        let shaped = shape(
            &s,
            json!({
                "id": "cus_1",
                "secret": "x",
                "organization": {"id": "org_9"},
                "subscriptions": [{"id": "sub_1", "plan_id": "pro"}],
                "balances": {"live_requests": {"remaining": 10}, "dataset_requests": {"remaining": 0}},
                "invoices": [{"total": 5, "hosted_url": "https://pay"}]
            }),
        );
        assert_eq!(shaped.root.get("org_id"), Some(&json!("org_9")));
        assert!(!shaped.root.contains_key("secret"));
        assert!(!shaped.root.contains_key("subscriptions"));
        let rows: Vec<(usize, Value)> = shaped
            .children
            .into_iter()
            .map(|(i, r)| (i, Value::Object(r)))
            .collect();
        assert_eq!(
            rows[0],
            (0, json!({"customer_id": "cus_1", "id": "sub_1", "plan_id": "pro"}))
        );
        assert_eq!(
            rows[1],
            (
                1,
                json!({"customer_id": "cus_1", "feature_id": "live_requests", "remaining": 10})
            )
        );
        assert_eq!(rows[3], (2, json!({"customer_id": "cus_1", "index": 0, "total": 5})));
    }

    #[test]
    fn cursors_render_in_every_format() {
        let t = DateTime::parse_from_rfc3339("2024-01-02T03:04:05Z")
            .unwrap()
            .with_timezone(&chrono::Utc);
        let c = CursorValue::Instant(t);
        assert_eq!(render_cursor(&c, CursorFormat::EpochMs), json!(1_704_164_645_000i64));
        assert_eq!(render_cursor(&c, CursorFormat::Iso8601), json!("2024-01-02T03:04:05Z"));
        assert_eq!(render_cursor(&c, CursorFormat::Date), json!("2024-01-02"));
        assert_eq!(render_cursor(&CursorValue::Integer(7), CursorFormat::Iso8601), json!(7));
    }

    #[test]
    fn cursor_values_follow_timestamp_hints() {
        let hints = TimestampHints::new(&["*_at".into()], haul_core::json::EpochUnit::Milliseconds).unwrap();
        let row = json!({"updated_at": 1_700_000_000_000i64, "seq": 4})
            .as_object()
            .unwrap()
            .clone();
        assert!(matches!(
            cursor_of(&row, "updated_at", &hints),
            Some(CursorValue::Instant(_))
        ));
        assert_eq!(cursor_of(&row, "seq", &hints), Some(CursorValue::Integer(4)));
    }
}
