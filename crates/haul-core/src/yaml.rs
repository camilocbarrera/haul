//! YAML in and out, in one place: which parser, the limits it enforces and
//! how its errors read. haul.yaml, connector manifests, their docs files and
//! OpenAPI specs all come through here.
//!
//! The parser is serde-saphyr: maintained, pure Rust, no unsafe code. It is
//! configured for YAML 1.2, where only `true` and `false` are booleans, so an
//! unquoted `no` or `NO` stays a string. Every document is parsed under a
//! budget, so a YAML bomb fails fast instead of exhausting memory.

use serde::Serialize;
use serde::de::Deserialize;

pub use serde_saphyr::{Deserializer, Error, SerializeError};

/// How large a document may grow before parsing stops.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Size {
    /// haul.yaml, manifests and docs files: the parser's defaults (250,000
    /// nodes, 64 levels deep), far more than any of them needs.
    Config,
    /// Published OpenAPI specs, which run to millions of nodes (GitHub's and
    /// Stripe's pass 250,000).
    Spec,
}

fn options(size: Size) -> serde_saphyr::Options {
    let mut options = serde_saphyr::Options::default();
    options.strict_booleans = true;
    // Errors land in one-line messages; a rendered source snippet would
    // spread them over several.
    options.with_snippet = false;
    if size == Size::Spec
        && let Some(budget) = options.budget.as_mut()
    {
        budget.max_nodes = 20_000_000;
        budget.max_events = 50_000_000;
        budget.max_depth = 512;
    }
    options
}

/// Parses a config-sized document.
pub fn from_str<'de, T: Deserialize<'de>>(text: &'de str) -> Result<T, Error> {
    from_str_sized(text, Size::Config)
}

/// Parses a document under the budget for its size.
pub fn from_str_sized<'de, T: Deserialize<'de>>(text: &'de str, size: Size) -> Result<T, Error> {
    serde_saphyr::from_str_with_options(text, options(size))
}

/// Runs `f` against a deserializer for a config-sized document, for callers
/// that wrap it, such as `serde_path_to_error` for the path of a mistake.
pub fn with_deserializer<'de, R, F>(text: &'de str, f: F) -> Result<R, Error>
where
    for<'e> F: FnOnce(Deserializer<'de, 'e>) -> Result<R, Error>,
{
    serde_saphyr::with_deserializer_from_str_with_options(text, options(Size::Config), f)
}

/// Writes a value as YAML. Long strings stay on one line, as plain scalars,
/// so a regenerated file diffs by what changed rather than by how it wraps.
pub fn to_string<T: Serialize>(value: &T) -> Result<String, SerializeError> {
    let mut options = serde_saphyr::SerializerOptions::default();
    options.prefer_block_scalars = false;
    serde_saphyr::to_string_with_options(value, options)
}

/// An error as a one-line message for a haul user: the parser's advice to
/// its own callers (which option to change) is left out.
pub fn describe(error: &Error) -> String {
    error
        .to_string()
        .replace(", set DuplicateKeyPolicy in Options if acceptable", "")
}

/// The line an error points at, 1-based, when it has one.
pub fn error_line(error: &Error) -> Option<usize> {
    error
        .location()
        .and_then(|location| usize::try_from(location.line()).ok())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    #[test]
    fn only_true_and_false_are_booleans() {
        let map: BTreeMap<String, serde_json::Value> =
            from_str("a: yes\nb: no\nc: NO\nd: on\ne: true\nf: false\n").unwrap();
        assert_eq!(map["a"], "yes");
        assert_eq!(map["b"], "no");
        assert_eq!(map["c"], "NO", "the Norway problem does not happen");
        assert_eq!(map["d"], "on");
        assert_eq!(map["e"], true);
        assert_eq!(map["f"], false);
    }

    #[test]
    fn a_config_past_the_budget_is_refused_and_a_spec_is_not() {
        let deep = format!("{}1{}", "[".repeat(100), "]".repeat(100));
        assert!(from_str::<serde_json::Value>(&deep).is_err(), "deeper than 64 levels");
        assert!(from_str_sized::<serde_json::Value>(&deep, Size::Spec).is_ok());
    }

    #[test]
    fn errors_are_one_line_and_know_their_line() {
        let error = from_str::<BTreeMap<String, u32>>("a: 1\nb: [\n").unwrap_err();
        assert!(!error.to_string().contains('\n'), "{error}");
        assert!(error_line(&error).is_some(), "{error}");
    }

    #[test]
    fn a_duplicate_key_is_an_error_that_names_it() {
        let error = from_str::<BTreeMap<String, u32>>("a: 1\na: 2\n").unwrap_err();
        let message = describe(&error);
        assert!(message.contains("duplicate mapping key: a"), "{message}");
        assert!(!message.contains("Options"), "{message}");
    }

    #[test]
    fn writes_what_it_reads() {
        let map: BTreeMap<String, Vec<String>> = BTreeMap::from([("k".into(), vec!["a".into(), "no".into()])]);
        let text = to_string(&map).unwrap();
        assert_eq!(from_str::<BTreeMap<String, Vec<String>>>(&text).unwrap(), map);
    }
}
