//! Canonical and Arrow types to DuckDB types, and back.

use arrow::datatypes::{DataType, TimeUnit};
use haul_core::types::CanonicalType;

/// Type of a target table column.
pub fn duckdb_type(canonical: &CanonicalType, json_supported: bool) -> String {
    match canonical {
        CanonicalType::Boolean => "BOOLEAN".into(),
        CanonicalType::Short => "SMALLINT".into(),
        CanonicalType::Int => "INTEGER".into(),
        CanonicalType::Long => "BIGINT".into(),
        CanonicalType::BigDecimal {
            precision: Some(p),
            scale: Some(s),
        } if *p <= 38 && u8::try_from(*s).is_ok_and(|s| s <= *p) => format!("DECIMAL({p},{s})"),
        CanonicalType::BigDecimal { .. } => "VARCHAR".into(),
        CanonicalType::Float => "FLOAT".into(),
        CanonicalType::Double => "DOUBLE".into(),
        CanonicalType::String | CanonicalType::Xml => "VARCHAR".into(),
        CanonicalType::LocalDate => "DATE".into(),
        CanonicalType::LocalTime => "TIME".into(),
        CanonicalType::LocalDateTime => "TIMESTAMP".into(),
        CanonicalType::Instant => "TIMESTAMPTZ".into(),
        CanonicalType::Json if json_supported => "JSON".into(),
        CanonicalType::Json => "VARCHAR".into(),
        CanonicalType::Binary => "BLOB".into(),
    }
}

/// Canonical type of an existing DuckDB column, as `information_schema`
/// reports it. Types haul never creates map to String, which every DuckDB
/// type can be cast to.
pub(crate) fn canonical_from_duckdb(data_type: &str) -> CanonicalType {
    let upper = data_type.trim().to_ascii_uppercase();
    if let Some(inner) = upper.strip_prefix("DECIMAL(").and_then(|r| r.strip_suffix(')')) {
        let mut parts = inner.split(',').map(str::trim);
        let precision = parts.next().and_then(|p| p.parse::<u8>().ok());
        let scale = parts.next().and_then(|s| s.parse::<i8>().ok());
        return CanonicalType::BigDecimal { precision, scale };
    }
    match upper.as_str() {
        "BOOLEAN" => CanonicalType::Boolean,
        "TINYINT" | "SMALLINT" => CanonicalType::Short,
        "INTEGER" => CanonicalType::Int,
        "BIGINT" => CanonicalType::Long,
        "FLOAT" | "REAL" => CanonicalType::Float,
        "DOUBLE" => CanonicalType::Double,
        "DATE" => CanonicalType::LocalDate,
        "TIME" => CanonicalType::LocalTime,
        "TIMESTAMP" => CanonicalType::LocalDateTime,
        "TIMESTAMP WITH TIME ZONE" | "TIMESTAMPTZ" => CanonicalType::Instant,
        "JSON" => CanonicalType::Json,
        "BLOB" => CanonicalType::Binary,
        _ => CanonicalType::String,
    }
}

/// Type of a staging table column, mirroring the Arrow type one to one so the
/// appender never has to convert.
pub fn staging_type(data_type: &DataType) -> String {
    match data_type {
        DataType::Boolean => "BOOLEAN".into(),
        DataType::Int16 => "SMALLINT".into(),
        DataType::Int32 => "INTEGER".into(),
        DataType::Int64 => "BIGINT".into(),
        DataType::Float32 => "FLOAT".into(),
        DataType::Float64 => "DOUBLE".into(),
        DataType::Date32 => "DATE".into(),
        DataType::Time64(TimeUnit::Microsecond) => "TIME".into(),
        DataType::Timestamp(TimeUnit::Microsecond, None) => "TIMESTAMP".into(),
        DataType::Timestamp(TimeUnit::Microsecond, Some(_)) => "TIMESTAMPTZ".into(),
        DataType::Binary => "BLOB".into(),
        _ => "VARCHAR".into(),
    }
}

/// Expression that casts a staged column into the target column type.
pub(crate) fn cast_expression(quoted_column: &str, canonical: &CanonicalType, json_supported: bool) -> String {
    match canonical {
        CanonicalType::Json if json_supported => format!("{quoted_column}::JSON"),
        CanonicalType::BigDecimal { .. } => {
            let target = duckdb_type(canonical, json_supported);
            if target == "VARCHAR" {
                quoted_column.to_string()
            } else {
                format!("{quoted_column}::{target}")
            }
        }
        _ => quoted_column.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decimals_need_both_precision_and_scale() {
        let known = CanonicalType::BigDecimal {
            precision: Some(10),
            scale: Some(2),
        };
        assert_eq!(duckdb_type(&known, true), "DECIMAL(10,2)");
        assert_eq!(cast_expression("\"c\"", &known, true), "\"c\"::DECIMAL(10,2)");
        let unknown = CanonicalType::BigDecimal {
            precision: None,
            scale: None,
        };
        assert_eq!(duckdb_type(&unknown, true), "VARCHAR");
        assert_eq!(cast_expression("\"c\"", &unknown, true), "\"c\"");
    }

    #[test]
    fn json_falls_back_to_varchar() {
        assert_eq!(duckdb_type(&CanonicalType::Json, true), "JSON");
        assert_eq!(duckdb_type(&CanonicalType::Json, false), "VARCHAR");
    }

    #[test]
    fn staging_mirrors_arrow() {
        assert_eq!(
            staging_type(&DataType::Timestamp(TimeUnit::Microsecond, Some("+00:00".into()))),
            "TIMESTAMPTZ"
        );
        assert_eq!(staging_type(&DataType::Utf8), "VARCHAR");
    }

    #[test]
    fn duckdb_types_round_trip_to_canonical() {
        for canonical in [
            CanonicalType::Boolean,
            CanonicalType::Short,
            CanonicalType::Int,
            CanonicalType::Long,
            CanonicalType::Double,
            CanonicalType::String,
            CanonicalType::LocalDate,
            CanonicalType::LocalDateTime,
            CanonicalType::Instant,
            CanonicalType::Json,
            CanonicalType::Binary,
            CanonicalType::BigDecimal {
                precision: Some(12),
                scale: Some(4),
            },
        ] {
            let ddl = duckdb_type(&canonical, true).replace("TIMESTAMPTZ", "TIMESTAMP WITH TIME ZONE");
            assert_eq!(canonical_from_duckdb(&ddl), canonical, "{ddl}");
        }
    }
}
