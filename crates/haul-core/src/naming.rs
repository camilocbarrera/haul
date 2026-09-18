//! Naming policies that turn source identifiers into destination identifiers.
//! Database and application styles give warehouse-friendly names that dbt
//! models can rely on; source style passes names through.

use serde::{Deserialize, Serialize};

/// Longest identifier we will emit, safe on every supported warehouse.
pub const MAX_IDENTIFIER_LEN: usize = 127;

/// How source identifiers become destination identifiers. Each source kind has
/// a default; a pipeline can set `naming` to override it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NamingStyle {
    /// Database connectors: lowercase, unsafe characters to `_`, capped.
    #[default]
    Database,
    /// Application connectors: transliterate, split word and digit boundaries,
    /// snake_case, capped.
    Application,
    /// Keep the source name.
    Source,
}

/// Normalize one identifier under a policy.
pub fn normalize(name: &str, style: NamingStyle) -> String {
    match style {
        NamingStyle::Source => name.to_string(),
        NamingStyle::Database => truncate(&database_style(name)),
        NamingStyle::Application => truncate(&application_style(name)),
    }
}

/// Where a source table lands: `(namespace, table)` in the destination. The
/// planner and model `source()` references both go through here, so they agree.
pub fn destination_table_name(
    connection: &str,
    source_namespace: Option<&str>,
    table: &str,
    style: NamingStyle,
) -> (String, String) {
    (
        destination_namespace(connection, source_namespace, style),
        normalize(table, style),
    )
}

/// Destination namespace for a connection. Database sources land in
/// `<connection>_<source namespace>`, application sources in `<connection>`.
pub fn destination_namespace(connection: &str, source_namespace: Option<&str>, style: NamingStyle) -> String {
    match source_namespace {
        Some(ns) if style != NamingStyle::Source => normalize(&format!("{connection}_{ns}"), NamingStyle::Database),
        Some(ns) => format!("{connection}_{ns}"),
        None => normalize(connection, NamingStyle::Database),
    }
}

fn database_style(name: &str) -> String {
    name.chars()
        .map(|c| match c.to_ascii_lowercase() {
            c if c.is_ascii_alphanumeric() || c == '_' => c,
            _ => '_',
        })
        .collect()
}

fn application_style(name: &str) -> String {
    let ascii = deunicode::deunicode(name);
    let chars: Vec<char> = ascii.chars().collect();
    let mut out = String::with_capacity(chars.len() + 8);
    let mut prev: Option<Class> = None;

    for (i, &c) in chars.iter().enumerate() {
        let class = Class::of(c);
        let next = chars.get(i + 1).map(|&n| Class::of(n));
        if let Some(p) = prev {
            let boundary = match (p, class) {
                (Class::Lower, Class::Upper) => true,
                (Class::Digit, Class::Upper) => true,
                (Class::Lower | Class::Upper, Class::Digit) => true,
                (Class::Digit, Class::Lower) => true,
                // URLValue -> url_value: an uppercase run ends before a lowercase.
                (Class::Upper, Class::Upper) => next == Some(Class::Lower),
                _ => false,
            };
            if boundary {
                out.push('_');
            }
        }
        match class {
            Class::Lower | Class::Digit => out.push(c),
            Class::Upper => out.push(c.to_ascii_lowercase()),
            Class::Other => out.push('_'),
        }
        prev = Some(class);
    }

    let collapsed = collapse_underscores(&out);
    match collapsed.chars().next() {
        Some(c) if c.is_ascii_digit() => format!("_{collapsed}"),
        _ => collapsed,
    }
}

fn collapse_underscores(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut last_underscore = false;
    for c in s.chars() {
        if c == '_' {
            if !last_underscore {
                out.push('_');
            }
            last_underscore = true;
        } else {
            out.push(c);
            last_underscore = false;
        }
    }
    out
}

fn truncate(s: &str) -> String {
    s.chars().take(MAX_IDENTIFIER_LEN).collect()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Class {
    Lower,
    Upper,
    Digit,
    Other,
}

impl Class {
    fn of(c: char) -> Self {
        if c.is_ascii_lowercase() {
            Class::Lower
        } else if c.is_ascii_uppercase() {
            Class::Upper
        } else if c.is_ascii_digit() {
            Class::Digit
        } else {
            Class::Other
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn application_style_splits_words_and_digits() {
        let app = |s: &str| normalize(s, NamingStyle::Application);
        assert_eq!(app("MyName123"), "my_name_123");
        assert_eq!(app("firstName"), "first_name");
        assert_eq!(app("URLValue"), "url_value");
        assert_eq!(app("Año Nuevo"), "ano_nuevo");
        assert_eq!(app("123abc"), "_123_abc");
        assert_eq!(app("_id"), "_id");
        assert_eq!(app("Hello--World"), "hello_world");
        assert_eq!(app("public_metadata"), "public_metadata");
    }

    #[test]
    fn database_style_only_lowercases_and_sanitizes() {
        let db = |s: &str| normalize(s, NamingStyle::Database);
        assert_eq!(db("MyTable"), "mytable");
        assert_eq!(db("_id"), "_id");
        assert_eq!(db("weird-name"), "weird_name");
        assert_eq!(db("with space"), "with_space");
    }

    #[test]
    fn source_style_is_identity() {
        assert_eq!(normalize("MyTable", NamingStyle::Source), "MyTable");
    }

    #[test]
    fn identifiers_are_capped() {
        let long = "a".repeat(200);
        assert_eq!(normalize(&long, NamingStyle::Database).len(), MAX_IDENTIFIER_LEN);
    }

    #[test]
    fn namespaces_follow_the_connection_name() {
        assert_eq!(
            destination_namespace("platform", Some("public"), NamingStyle::Database),
            "platform_public"
        );
        assert_eq!(destination_namespace("clerk", None, NamingStyle::Application), "clerk");
    }
}
