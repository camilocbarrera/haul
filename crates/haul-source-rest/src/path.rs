//! Dotted paths into JSON: `$`, `data`, `data.items`, `items.0.id`. Small on
//! purpose; anything fancier belongs in `derive` or a WASM component.

use serde_json::{Map, Value};

/// Whether a path is syntactically valid.
pub(crate) fn is_valid(path: &str) -> bool {
    let trimmed = strip_root(path);
    trimmed.is_empty() || trimmed.split('.').all(|s| !s.is_empty())
}

fn strip_root(path: &str) -> &str {
    let p = path.trim();
    if p == "$" {
        ""
    } else if let Some(rest) = p.strip_prefix("$.") {
        rest
    } else {
        p
    }
}

/// The value at `path`, if every segment exists.
pub(crate) fn select<'a>(value: &'a Value, path: &str) -> Option<&'a Value> {
    let trimmed = strip_root(path);
    if trimmed.is_empty() {
        return Some(value);
    }
    trimmed.split('.').try_fold(value, |current, segment| match current {
        Value::Object(map) => map.get(segment),
        Value::Array(items) => segment.parse::<usize>().ok().and_then(|i| items.get(i)),
        _ => None,
    })
}

/// The value at `path` inside an object, without wrapping it in a `Value`.
pub(crate) fn select_in<'a>(object: &'a Map<String, Value>, path: &str) -> Option<&'a Value> {
    let trimmed = strip_root(path);
    let (first, rest) = match trimmed.split_once('.') {
        Some((first, rest)) => (first, Some(rest)),
        None => (trimmed, None),
    };
    let value = object.get(first)?;
    match rest {
        Some(rest) => select(value, rest),
        None => Some(value),
    }
}

/// Removes the value at `path` from an object and returns it.
pub(crate) fn remove(object: &mut Map<String, Value>, path: &str) -> Option<Value> {
    let trimmed = strip_root(path);
    match trimmed.rsplit_once('.') {
        None => object.shift_remove(trimmed),
        Some((parent, last)) => {
            let mut current = object;
            for segment in parent.split('.') {
                current = current.get_mut(segment)?.as_object_mut()?;
            }
            current.shift_remove(last)
        }
    }
}

/// Sets `value` at a dotted path inside an object, creating objects on the way.
pub(crate) fn set(object: &mut Map<String, Value>, path: &str, value: Value) {
    let trimmed = strip_root(path);
    match trimmed.rsplit_once('.') {
        None => {
            object.insert(trimmed.to_string(), value);
        }
        Some((parent, last)) => set_under(object, parent.split('.'), last, value),
    }
}

/// Sets `value` at `last` inside the objects named by `parents`, replacing any
/// value on the way that is not an object.
fn set_under<'a>(
    object: &mut Map<String, Value>,
    mut parents: impl Iterator<Item = &'a str>,
    last: &str,
    value: Value,
) {
    let Some(segment) = parents.next() else {
        object.insert(last.to_string(), value);
        return;
    };
    match object
        .entry(segment.to_string())
        .or_insert_with(|| Value::Object(Map::new()))
    {
        Value::Object(child) => set_under(child, parents, last, value),
        other => {
            let mut child = Map::new();
            set_under(&mut child, parents, last, value);
            *other = Value::Object(child);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn selects_nested_values_and_array_indices() {
        let v = json!({"data": {"items": [{"id": "a"}, {"id": "b"}]}, "next": null});
        assert_eq!(select(&v, "$"), Some(&v));
        assert_eq!(select(&v, "data.items.1.id"), Some(&json!("b")));
        assert_eq!(select(&v, "$.data.items.0.id"), Some(&json!("a")));
        assert_eq!(select(&v, "next"), Some(&Value::Null));
        assert_eq!(select(&v, "data.missing"), None);
    }

    #[test]
    fn removes_and_sets_nested_fields() {
        let mut obj = json!({"a": 1, "invitation": {"url": "secret", "id": 2}})
            .as_object()
            .unwrap()
            .clone();
        assert_eq!(remove(&mut obj, "invitation.url"), Some(json!("secret")));
        assert_eq!(obj["invitation"], json!({"id": 2}));
        assert_eq!(remove(&mut obj, "missing.x"), None);
        set(&mut obj, "custom_range.start", json!(5));
        assert_eq!(obj["custom_range"], json!({"start": 5}));
    }

    #[test]
    fn validates_paths() {
        assert!(is_valid("$"));
        assert!(is_valid("data.items"));
        assert!(!is_valid("data..items"));
    }
}
