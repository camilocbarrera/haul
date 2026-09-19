//! `{variable}` templates in paths, params and bodies.
//!
//! Variables: `parent.<path>`, `incremental.start`, `incremental.end`, `now`.
//! `${secret:NAME}` is left alone here; secrets are resolved once, when the
//! client is built.
//!
//! A string that is exactly one template takes the variable's JSON value, so
//! `"{incremental.start}"` in a body can be a number. When that value is
//! missing, the enclosing key is dropped, which is how a first run sends no
//! lower bound.

use haul_core::error::{HaulError, Result};
use serde_json::{Map, Value};

use crate::path;

/// Values available to templates for one request.
#[derive(Debug, Clone, Default)]
pub(crate) struct Vars<'a> {
    pub parent: Option<&'a Value>,
    pub incremental_start: Option<Value>,
    pub incremental_end: Option<Value>,
    pub now: Option<Value>,
}

impl Vars<'_> {
    /// `Ok(None)` when the variable is known but has no value right now.
    fn lookup(&self, name: &str) -> Result<Option<Value>> {
        let name = name.trim();
        if let Some(rest) = name.strip_prefix("parent.") {
            return Ok(self
                .parent
                .and_then(|p| path::select(p, rest))
                .filter(|v| !v.is_null())
                .cloned());
        }
        match name {
            "incremental.start" => Ok(self.incremental_start.clone()),
            "incremental.end" => Ok(self.incremental_end.clone()),
            "now" => Ok(self.now.clone()),
            other => Err(unknown(other)),
        }
    }
}

fn unknown(name: &str) -> HaulError {
    HaulError::validation(format!("unknown template variable {{{name}}}"))
        .with_fix("Use {parent.<field>}, {incremental.start}, {incremental.end} or {now}. Secrets use ${secret:NAME}.")
}

/// Every `{variable}` name in a string, skipping `${...}` secrets.
pub(crate) fn variables(text: &str) -> Vec<String> {
    let mut names = Vec::new();
    scan(text, |part| {
        if let Part::Variable(name) = part {
            names.push(name.trim().to_string());
        }
    });
    names
}

/// Every `{variable}` name anywhere inside a JSON value.
pub(crate) fn variables_in_value(value: &Value) -> Vec<String> {
    match value {
        Value::String(s) => variables(s),
        Value::Array(items) => items.iter().flat_map(variables_in_value).collect(),
        Value::Object(map) => map.values().flat_map(variables_in_value).collect(),
        _ => Vec::new(),
    }
}

/// Whether a variable name is one templates understand.
pub(crate) fn is_known_variable(name: &str) -> bool {
    matches!(name, "incremental.start" | "incremental.end" | "now")
        || name.strip_prefix("parent.").is_some_and(path::is_valid)
}

enum Part<'a> {
    Literal(&'a str),
    Variable(&'a str),
}

fn scan<'a>(text: &'a str, mut f: impl FnMut(Part<'a>)) {
    let mut rest = text;
    while let Some(open) = rest.find('{') {
        let is_secret = open > 0 && rest.as_bytes()[open - 1] == b'$';
        let Some(close_rel) = rest[open..].find('}') else { break };
        let close = open + close_rel;
        if is_secret {
            f(Part::Literal(&rest[..=close]));
        } else {
            f(Part::Literal(&rest[..open]));
            f(Part::Variable(&rest[open + 1..close]));
        }
        rest = &rest[close + 1..];
    }
    f(Part::Literal(rest));
}

/// The single variable a string consists of, if that is all it is.
fn whole_variable(text: &str) -> Option<&str> {
    let t = text.trim();
    let inner = t.strip_prefix('{')?.strip_suffix('}')?;
    (!inner.contains('{') && !inner.contains('}') && !t.starts_with("${")).then_some(inner)
}

/// Renders a string. Missing values render as empty text.
pub(crate) fn render_str(text: &str, vars: &Vars<'_>) -> Result<String> {
    let mut out = String::with_capacity(text.len());
    let mut error = None;
    scan(text, |part| match part {
        Part::Literal(l) => out.push_str(l),
        Part::Variable(name) => match vars.lookup(name) {
            Ok(Some(Value::String(s))) => out.push_str(&s),
            Ok(Some(other)) => out.push_str(&other.to_string()),
            Ok(None) => {}
            Err(e) => error = error.take().or(Some(e)),
        },
    });
    match error {
        Some(e) => Err(e),
        None => Ok(out),
    }
}

/// Renders a JSON value. `Ok(None)` means "leave this key out".
pub(crate) fn render_value(value: &Value, vars: &Vars<'_>) -> Result<Option<Value>> {
    match value {
        Value::String(s) => match whole_variable(s) {
            Some(name) => vars.lookup(name),
            None => render_str(s, vars).map(|r| Some(Value::String(r))),
        },
        Value::Array(items) => {
            let rendered = items
                .iter()
                .map(|item| render_value(item, vars).map(|v| v.unwrap_or(Value::Null)))
                .collect::<Result<Vec<_>>>()?;
            Ok(Some(Value::Array(rendered)))
        }
        Value::Object(map) => {
            let mut out = Map::with_capacity(map.len());
            for (key, item) in map {
                if let Some(rendered) = render_value(item, vars)? {
                    out.insert(key.clone(), rendered);
                }
            }
            // An object whose every templated field dropped out is dropped too,
            // so `custom_range: {start: ..., end: ...}` vanishes on a first run
            // only when both bounds are missing.
            if out.is_empty() && !map.is_empty() {
                Ok(None)
            } else {
                Ok(Some(Value::Object(out)))
            }
        }
        other => Ok(Some(other.clone())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn whole_templates_keep_json_types_and_drop_when_missing() {
        let parent = json!({"id": "org_1", "meta": {"n": 3}});
        let vars = Vars {
            parent: Some(&parent),
            incremental_start: Some(json!(1_700_000_000_000i64)),
            incremental_end: None,
            now: None,
        };
        let body = json!({"custom_range": {"start": "{incremental.start}", "end": "{incremental.end}"}, "subject": "{parent.id}", "n": "{parent.meta.n}"});
        let rendered = render_value(&body, &vars).unwrap().unwrap();
        assert_eq!(
            rendered,
            json!({"custom_range": {"start": 1_700_000_000_000i64}, "subject": "org_1", "n": 3})
        );

        let empty = Vars::default();
        let params = json!({"updated_after": "{incremental.start}", "limit": 10});
        assert_eq!(render_value(&params, &empty).unwrap().unwrap(), json!({"limit": 10}));
    }

    #[test]
    fn strings_interpolate_and_secrets_pass_through() {
        let parent = json!({"id": "u_1"});
        let vars = Vars {
            parent: Some(&parent),
            ..Default::default()
        };
        assert_eq!(
            render_str("/users/{parent.id}/sessions", &vars).unwrap(),
            "/users/u_1/sessions"
        );
        assert_eq!(
            render_str("Bearer ${secret:TOKEN}", &vars).unwrap(),
            "Bearer ${secret:TOKEN}"
        );
        assert_eq!(
            variables("/a/{parent.id}/{incremental.start}?k=${secret:X}"),
            vec!["parent.id", "incremental.start"]
        );
    }

    #[test]
    fn unknown_variables_are_errors_with_a_fix() {
        let err = render_str("{nope}", &Vars::default()).unwrap_err();
        assert!(err.fix.unwrap().contains("parent"));
        assert!(is_known_variable("parent.public_user_data.user_id"));
        assert!(!is_known_variable("state.cursor"));
    }
}
