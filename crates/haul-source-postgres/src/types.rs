//! Postgres type names to canonical types, plus how each column has to be
//! selected so the wire value decodes into the canonical Arrow type.
//!
//! Each Postgres type maps to the closest canonical type that keeps its
//! precision.

use haul_core::types::CanonicalType;

/// How the extractor selects a column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Decode {
    /// Bind the native wire type.
    Native,
    /// `col::text`, for types that are strings at the destination.
    CastText,
    /// `to_jsonb(col)::text`, for arrays, composites and ranges.
    ToJsonText,
    /// `extract(epoch from col)::float8`, for intervals.
    IntervalSeconds,
    /// `col::numeric::text`, for money.
    MoneyText,
}

/// Where one Postgres column type lands, and how to select it to get there.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Mapped {
    /// The canonical type the column lands as.
    pub canonical: CanonicalType,
    /// How the extractor selects the column so its wire value decodes as
    /// `canonical`.
    pub decode: Decode,
}

impl Mapped {
    fn new(canonical: CanonicalType, decode: Decode) -> Self {
        Self { canonical, decode }
    }
}

/// Map one column.
///
/// `format_type` is what `format_type(atttypid, atttypmod)` returns, for
/// example `character varying(255)` or `integer[]`. `typtype` and
/// `typcategory` come from `pg_type`. `base_type` is the base `typname` for
/// domains.
pub fn map_type(format_type: &str, typtype: &str, typcategory: &str, base_type: Option<&str>) -> Mapped {
    let (name, modifiers, is_array) = split(format_type);

    if is_array {
        return Mapped::new(CanonicalType::Json, Decode::ToJsonText);
    }
    if typtype == "d"
        && let Some(base) = base_type
    {
        return map_type(base, "b", typcategory, None);
    }
    if typtype == "e" {
        return Mapped::new(CanonicalType::String, Decode::CastText);
    }

    match name.as_str() {
        "boolean" | "bool" => Mapped::new(CanonicalType::Boolean, Decode::Native),
        "smallint" | "int2" => Mapped::new(CanonicalType::Short, Decode::Native),
        "integer" | "int4" | "int" => Mapped::new(CanonicalType::Int, Decode::Native),
        "bigint" | "int8" => Mapped::new(CanonicalType::Long, Decode::Native),
        "real" | "float4" => Mapped::new(CanonicalType::Float, Decode::Native),
        "double precision" | "float8" => Mapped::new(CanonicalType::Double, Decode::Native),
        "numeric" | "decimal" => {
            let (precision, scale) = parse_numeric_modifiers(modifiers.as_deref());
            Mapped::new(CanonicalType::BigDecimal { precision, scale }, Decode::CastText)
        }
        "money" => Mapped::new(
            CanonicalType::BigDecimal {
                precision: None,
                scale: Some(2),
            },
            Decode::MoneyText,
        ),
        "text" | "character varying" | "varchar" | "character" | "bpchar" | "char" | "name" => {
            Mapped::new(CanonicalType::String, Decode::Native)
        }
        "uuid" => Mapped::new(CanonicalType::String, Decode::CastText),
        "date" => Mapped::new(CanonicalType::LocalDate, Decode::Native),
        "time without time zone" | "time" => Mapped::new(CanonicalType::LocalTime, Decode::Native),
        "time with time zone" | "timetz" => Mapped::new(CanonicalType::String, Decode::CastText),
        "timestamp without time zone" | "timestamp" => Mapped::new(CanonicalType::LocalDateTime, Decode::Native),
        "timestamp with time zone" | "timestamptz" => Mapped::new(CanonicalType::Instant, Decode::Native),
        "json" | "jsonb" | "hstore" => Mapped::new(CanonicalType::Json, Decode::CastText),
        "bytea" => Mapped::new(CanonicalType::Binary, Decode::Native),
        "xml" => Mapped::new(CanonicalType::Xml, Decode::CastText),
        "interval" => Mapped::new(CanonicalType::Double, Decode::IntervalSeconds),
        _ => match typcategory {
            // Ranges, composites, geometric and most user types serialize
            // faithfully through jsonb.
            "R" | "C" | "G" | "U" if typtype != "b" || typcategory != "U" => {
                Mapped::new(CanonicalType::Json, Decode::ToJsonText)
            }
            _ => Mapped::new(CanonicalType::String, Decode::CastText),
        },
    }
}

/// Splits `character varying(255)[]` into (`character varying`, Some("255"), true).
fn split(format_type: &str) -> (String, Option<String>, bool) {
    let trimmed = format_type.trim();
    let (without_array, is_array) = match trimmed.strip_suffix("[]") {
        Some(inner) => (inner, true),
        None => (trimmed, false),
    };
    match without_array.find('(') {
        Some(open) => {
            let name = without_array[..open].trim().to_string();
            let close = without_array
                .rfind(')')
                .filter(|&close| close > open)
                .unwrap_or(without_array.len());
            let modifiers = without_array[open + 1..close].to_string();
            // `timestamp(3) without time zone`: the modifier sits before the suffix.
            let suffix = without_array[close.min(without_array.len() - 1) + 1..].trim();
            let full_name = if suffix.is_empty() {
                name
            } else {
                format!("{name} {suffix}")
            };
            (full_name.to_lowercase(), Some(modifiers), is_array)
        }
        None => (without_array.to_lowercase(), None, is_array),
    }
}

fn parse_numeric_modifiers(modifiers: Option<&str>) -> (Option<u8>, Option<i8>) {
    let Some(m) = modifiers else {
        return (None, None);
    };
    let mut parts = m.split(',').map(|p| p.trim());
    let precision = parts.next().and_then(|p| p.parse::<u8>().ok());
    let scale = parts.next().and_then(|s| s.parse::<i8>().ok()).or(Some(0));
    (precision, scale)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn m(t: &str) -> Mapped {
        map_type(t, "b", "S", None)
    }

    #[test]
    fn malformed_type_names_do_not_panic() {
        for odd in ["foo)bar(", "numeric(", ")(", "x(3"] {
            let _ = split(odd);
        }
    }

    #[test]
    fn scalar_types_map_to_canonical() {
        assert_eq!(m("integer").canonical, CanonicalType::Int);
        assert_eq!(m("bigint").canonical, CanonicalType::Long);
        assert_eq!(m("character varying(255)").canonical, CanonicalType::String);
        assert_eq!(m("uuid"), Mapped::new(CanonicalType::String, Decode::CastText));
        assert_eq!(m("timestamp without time zone").canonical, CanonicalType::LocalDateTime);
        assert_eq!(m("timestamp(3) with time zone").canonical, CanonicalType::Instant);
        assert_eq!(m("jsonb"), Mapped::new(CanonicalType::Json, Decode::CastText));
        assert_eq!(
            m("interval"),
            Mapped::new(CanonicalType::Double, Decode::IntervalSeconds)
        );
        assert_eq!(m("bytea").canonical, CanonicalType::Binary);
    }

    #[test]
    fn numeric_keeps_precision_and_scale() {
        assert_eq!(
            m("numeric(10,2)").canonical,
            CanonicalType::BigDecimal {
                precision: Some(10),
                scale: Some(2)
            }
        );
        assert_eq!(
            m("numeric").canonical,
            CanonicalType::BigDecimal {
                precision: None,
                scale: None
            }
        );
    }

    #[test]
    fn arrays_enums_and_domains() {
        assert_eq!(
            map_type("integer[]", "b", "A", None),
            Mapped::new(CanonicalType::Json, Decode::ToJsonText)
        );
        assert_eq!(
            map_type("mood", "e", "E", None),
            Mapped::new(CanonicalType::String, Decode::CastText)
        );
        assert_eq!(
            map_type("positive_int", "d", "N", Some("int4")).canonical,
            CanonicalType::Int
        );
        assert_eq!(map_type("int4range", "r", "R", None).decode, Decode::ToJsonText);
        assert_eq!(
            map_type("inet", "b", "I", None),
            Mapped::new(CanonicalType::String, Decode::CastText)
        );
    }
}
