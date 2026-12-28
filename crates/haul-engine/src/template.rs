//! The template syntax haul reads in dbt's files: `{{ call }}`, `{% tag %}` and
//! `{# comment #}`, with `-` trimming the whitespace on its side. What a call or
//! a tag may say is up to whoever reads the file; this only takes it apart.

use haul_core::error::{HaulError, Result};
use serde_json::Value;

/// A stretch of a file.
#[derive(Debug, PartialEq)]
pub(crate) enum Piece<'a> {
    /// Text outside every template.
    Text(&'a str),
    /// The inside of `{{ ... }}`, trimmed.
    Call(&'a str),
    /// The inside of `{% ... %}`, trimmed.
    Tag(&'a str),
}

/// Takes a file apart, in order. Comments are left out.
pub(crate) fn pieces(text: &str) -> Result<Vec<Piece<'_>>> {
    let mut found = Vec::new();
    let mut rest = text;
    let mut trim = false;
    loop {
        let next = [("{{", "}}"), ("{%", "%}"), ("{#", "#}")]
            .into_iter()
            .filter_map(|(open, close)| rest.find(open).map(|at| (at, open, close)))
            .min_by_key(|(at, ..)| *at);
        let (before, opened) = match next {
            Some((at, ..)) => rest.split_at(at),
            None => (rest, ""),
        };
        let mut before = if trim { before.trim_start() } else { before };
        let Some((_, open, close)) = next else {
            if !before.is_empty() {
                found.push(Piece::Text(before));
            }
            return Ok(found);
        };
        let (inside, after) = opened
            .strip_prefix(open)
            .and_then(|inside| inside.split_once(close))
            .ok_or_else(|| {
                HaulError::validation(format!("unclosed {open}")).with_fix(format!(
                    "Close it with {close}, for example {{{{ ref('org_identity') }}}}."
                ))
            })?;
        let inside = match inside.strip_prefix('-') {
            Some(inside) => {
                before = before.trim_end();
                inside
            }
            None => inside,
        };
        trim = inside.ends_with('-');
        let inside = inside.strip_suffix('-').unwrap_or(inside).trim();
        if !before.is_empty() {
            found.push(Piece::Text(before));
        }
        match open {
            "{{" => found.push(Piece::Call(inside)),
            "{%" => found.push(Piece::Tag(inside)),
            _ => {}
        }
        rest = after;
    }
}

/// The settings a `config(...)` call makes, by name. `None` when it is another
/// call.
pub(crate) fn config(call: &str) -> Option<Result<Vec<(String, Value)>>> {
    let arguments = call
        .trim()
        .strip_prefix("config")?
        .trim()
        .strip_prefix('(')?
        .strip_suffix(')')?;
    let setting = |argument: &String| {
        let (key, value) = argument.split_once('=').ok_or_else(|| {
            HaulError::validation(format!("config({argument}) has no name"))
                .with_fix("Name each setting, as in config(materialized='table').")
        })?;
        Ok((key.trim().to_string(), value_of(value)))
    };
    Some(split(arguments).iter().map(setting).collect())
}

/// A setting's value: a list, nothing, or a [`literal`].
fn value_of(written: &str) -> Value {
    let written = written.trim();
    let list = [('[', ']'), ('(', ')')]
        .into_iter()
        .find_map(|(open, close)| written.strip_prefix(open)?.strip_suffix(close));
    match (list, written) {
        (Some(items), _) => Value::Array(split(items).iter().map(|item| value_of(item)).collect()),
        (None, "none" | "None") => Value::Null,
        (None, other) => literal(other),
    }
}

/// Arguments split at the commas between them, not the ones inside quotes or
/// brackets.
pub(crate) fn split(arguments: &str) -> Vec<String> {
    let mut parts = vec![String::new()];
    let (mut quoted, mut depth) = (None, 0_i32);
    for c in arguments.chars() {
        match (quoted, c) {
            (Some(open), _) if c == open => quoted = None,
            (Some(_), _) => {}
            (None, '\'' | '"') => quoted = Some(c),
            (None, '(' | '[' | '{') => depth += 1,
            (None, ')' | ']' | '}') => depth -= 1,
            (None, ',') if depth == 0 => {
                parts.push(String::new());
                continue;
            }
            _ => {}
        }
        if let Some(part) = parts.last_mut() {
            part.push(c);
        }
    }
    parts
        .into_iter()
        .map(|p| p.trim().to_string())
        .filter(|p| !p.is_empty())
        .collect()
}

/// A template literal: quoted text, true, false, or anything else as text.
pub(crate) fn literal(written: &str) -> Value {
    let written = written.trim();
    for quote in ['\'', '"'] {
        if let Some(inner) = written.strip_prefix(quote).and_then(|w| w.strip_suffix(quote)) {
            return Value::String(inner.to_string());
        }
    }
    match written {
        "true" | "True" => Value::Bool(true),
        "false" | "False" => Value::Bool(false),
        other => Value::String(other.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn a_file_comes_apart_in_order_without_its_comments() {
        let text = "a {{ x }} b{# {{ no }} #} c\n{%- if y -%}\n d {{- z -}} e";
        assert_eq!(
            pieces(text).unwrap(),
            [
                Piece::Text("a "),
                Piece::Call("x"),
                Piece::Text(" b"),
                Piece::Text(" c"),
                Piece::Tag("if y"),
                Piece::Text("d"),
                Piece::Call("z"),
                Piece::Text("e"),
            ]
        );
        assert_eq!(pieces("select {'a': 1}").unwrap(), [Piece::Text("select {'a': 1}")]);
        for unclosed in ["a {{ x", "a {% x }}", "a {# x"] {
            assert!(pieces(unclosed).unwrap_err().message.starts_with("unclosed {"));
        }
    }

    #[test]
    fn a_config_call_gives_its_settings() {
        let read = config("config(a='x, y', b=['p', \"q\"], c=True, d=none, e = 3,)")
            .unwrap()
            .unwrap();
        let expected = [
            ("a", json!("x, y")),
            ("b", json!(["p", "q"])),
            ("c", json!(true)),
            ("d", json!(null)),
            ("e", json!("3")),
        ];
        assert_eq!(read, expected.map(|(k, v)| (k.to_string(), v)));
        assert!(config("ref('config')").is_none());
        assert!(config("config('table')").unwrap().is_err());
    }
}
