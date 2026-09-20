//! The canonical type system every source maps into and every destination maps
//! out of. A small warehouse-neutral set, so a table lands with the same shape
//! from any source, plus the Arrow representation used in flight.
//!
//! Arrow alone cannot say "this Utf8 column holds JSON" or "this Utf8 column is
//! a decimal(12,4)", so every field built with [`field`] carries its canonical
//! type in metadata, and [`canonical_of`] reads it back on the other side.

use std::collections::HashMap;

use arrow::datatypes::{DataType, Field, TimeUnit};
use serde::{Deserialize, Serialize};

/// Time zone string carried by every instant column. The offset form is
/// understood by every Arrow implementation without a time zone database,
/// where the name `UTC` is not.
pub const UTC: &str = "+00:00";

/// Arrow field metadata key holding the canonical type as JSON.
pub const CANONICAL_METADATA_KEY: &str = "haul.canonical";

/// Source-independent column type.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum CanonicalType {
    /// True or false.
    Boolean,
    /// 16-bit signed integer.
    Short,
    /// 32-bit signed integer.
    Int,
    /// 64-bit signed integer.
    Long,
    /// Arbitrary precision decimal. Unknown precision or scale means the source
    /// did not constrain them; the value travels as text so nothing is lost.
    BigDecimal {
        /// Total digits, when the source fixes them.
        precision: Option<u8>,
        /// Digits after the decimal point, when the source fixes them.
        scale: Option<i8>,
    },
    /// 32-bit floating point.
    Float,
    /// 64-bit floating point.
    Double,
    /// Text. Also where types that cannot widen into each other meet.
    String,
    /// Calendar date, no time zone.
    LocalDate,
    /// Time of day in microseconds, no date or time zone.
    LocalTime,
    /// Timestamp without a time zone.
    LocalDateTime,
    /// Timestamp with a time zone, normalized to UTC.
    Instant,
    /// A JSON document, carried as text. Nested objects and arrays land here.
    Json,
    /// Raw bytes.
    Binary,
    /// An XML document, carried as text.
    Xml,
}

/// What kind of cursor a column can drive.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CursorKind {
    /// An integer that grows with new rows, such as a serial id.
    Integer,
    /// A calendar date.
    Date,
    /// A timestamp, with or without a time zone.
    Timestamp,
}

impl CanonicalType {
    /// Arrow type used while the data is in flight.
    ///
    /// Decimals travel as UTF-8 in this version: the extractor renders them as
    /// text and the destination casts them back to DECIMAL, so no precision is
    /// lost and no source has to agree on a decimal encoding yet.
    pub fn arrow(&self) -> DataType {
        match self {
            CanonicalType::Boolean => DataType::Boolean,
            CanonicalType::Short => DataType::Int16,
            CanonicalType::Int => DataType::Int32,
            CanonicalType::Long => DataType::Int64,
            CanonicalType::BigDecimal { .. } => DataType::Utf8,
            CanonicalType::Float => DataType::Float32,
            CanonicalType::Double => DataType::Float64,
            CanonicalType::String | CanonicalType::Json | CanonicalType::Xml => DataType::Utf8,
            CanonicalType::LocalDate => DataType::Date32,
            CanonicalType::LocalTime => DataType::Time64(TimeUnit::Microsecond),
            CanonicalType::LocalDateTime => DataType::Timestamp(TimeUnit::Microsecond, None),
            CanonicalType::Instant => DataType::Timestamp(TimeUnit::Microsecond, Some(UTC.into())),
            CanonicalType::Binary => DataType::Binary,
        }
    }

    /// Best canonical type for a bare Arrow type, used when a field carries no
    /// metadata. Utf8 maps to String, since JSON cannot be told apart.
    pub fn from_arrow(data_type: &DataType) -> CanonicalType {
        match data_type {
            DataType::Boolean => CanonicalType::Boolean,
            DataType::Int8 | DataType::Int16 | DataType::UInt8 => CanonicalType::Short,
            DataType::Int32 | DataType::UInt16 => CanonicalType::Int,
            DataType::Int64 | DataType::UInt32 | DataType::UInt64 => CanonicalType::Long,
            DataType::Float16 | DataType::Float32 => CanonicalType::Float,
            DataType::Float64 => CanonicalType::Double,
            DataType::Decimal128(p, s) | DataType::Decimal256(p, s) => CanonicalType::BigDecimal {
                precision: Some(*p),
                scale: Some(*s),
            },
            DataType::Date32 | DataType::Date64 => CanonicalType::LocalDate,
            DataType::Time32(_) | DataType::Time64(_) => CanonicalType::LocalTime,
            DataType::Timestamp(_, None) => CanonicalType::LocalDateTime,
            DataType::Timestamp(_, Some(_)) => CanonicalType::Instant,
            DataType::Binary | DataType::LargeBinary | DataType::FixedSizeBinary(_) => CanonicalType::Binary,
            _ => CanonicalType::String,
        }
    }

    /// Whether a column of this type can be an incremental cursor, and which
    /// kind of cursor it would be.
    pub fn cursor_kind(&self) -> Option<CursorKind> {
        match self {
            CanonicalType::Short | CanonicalType::Int | CanonicalType::Long => Some(CursorKind::Integer),
            CanonicalType::LocalDate => Some(CursorKind::Date),
            CanonicalType::LocalDateTime | CanonicalType::Instant => Some(CursorKind::Timestamp),
            _ => None,
        }
    }

    /// The narrowest type that holds values of both. Types only ever widen, so
    /// a column never loses data when a source starts sending something new.
    ///
    /// Integers widen to the larger integer, mixed numbers to Double, dates to
    /// timestamps to instants, JSON absorbs numbers and booleans, and anything
    /// else meets at String.
    pub fn widen(&self, other: &CanonicalType) -> CanonicalType {
        use CanonicalType::*;
        if self == other {
            return self.clone();
        }
        match (self, other) {
            (a, b) if a.integer_rank().is_some() && b.integer_rank().is_some() => {
                if a.integer_rank() >= b.integer_rank() {
                    a.clone()
                } else {
                    b.clone()
                }
            }
            (a, b) if a.is_binary_number() && b.is_binary_number() => Double,
            (BigDecimal { .. }, b) | (b, BigDecimal { .. }) if b.is_number() => BigDecimal {
                precision: None,
                scale: None,
            },
            (LocalDate, LocalDateTime) | (LocalDateTime, LocalDate) => LocalDateTime,
            (LocalDate | LocalDateTime, Instant) | (Instant, LocalDate | LocalDateTime) => Instant,
            (Json, b) | (b, Json) if b.is_binary_number() || *b == Boolean => Json,
            _ => String,
        }
    }

    fn integer_rank(&self) -> Option<u8> {
        match self {
            CanonicalType::Short => Some(1),
            CanonicalType::Int => Some(2),
            CanonicalType::Long => Some(3),
            _ => None,
        }
    }

    /// Integers and binary floating point.
    fn is_binary_number(&self) -> bool {
        self.integer_rank().is_some() || matches!(self, CanonicalType::Float | CanonicalType::Double)
    }

    fn is_number(&self) -> bool {
        self.is_binary_number() || matches!(self, CanonicalType::BigDecimal { .. })
    }

    /// Short lowercase name, stable across versions, used in plans and JSON output.
    pub fn name(&self) -> &'static str {
        match self {
            CanonicalType::Boolean => "boolean",
            CanonicalType::Short => "short",
            CanonicalType::Int => "int",
            CanonicalType::Long => "long",
            CanonicalType::BigDecimal { .. } => "big_decimal",
            CanonicalType::Float => "float",
            CanonicalType::Double => "double",
            CanonicalType::String => "string",
            CanonicalType::LocalDate => "local_date",
            CanonicalType::LocalTime => "local_time",
            CanonicalType::LocalDateTime => "local_date_time",
            CanonicalType::Instant => "instant",
            CanonicalType::Json => "json",
            CanonicalType::Binary => "binary",
            CanonicalType::Xml => "xml",
        }
    }
}

/// An Arrow field that remembers its canonical type.
pub fn field(name: &str, canonical: &CanonicalType, nullable: bool) -> Field {
    #[expect(
        clippy::expect_used,
        reason = "CanonicalType has only unit variants and integer fields, which serde_json always serializes"
    )]
    let json = serde_json::to_string(canonical).expect("canonical types always serialize");
    let metadata = HashMap::from([(CANONICAL_METADATA_KEY.to_string(), json)]);
    Field::new(name, canonical.arrow(), nullable).with_metadata(metadata)
}

/// The canonical type of a field: from metadata when present, otherwise
/// derived from the Arrow type.
pub fn canonical_of(field: &Field) -> CanonicalType {
    field
        .metadata()
        .get(CANONICAL_METADATA_KEY)
        .and_then(|raw| serde_json::from_str(raw).ok())
        .unwrap_or_else(|| CanonicalType::from_arrow(field.data_type()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use CanonicalType::*;

    #[test]
    fn timestamps_distinguish_zone() {
        assert_eq!(LocalDateTime.arrow(), DataType::Timestamp(TimeUnit::Microsecond, None));
        assert_eq!(
            Instant.arrow(),
            DataType::Timestamp(TimeUnit::Microsecond, Some(UTC.into()))
        );
    }

    #[test]
    fn only_time_and_integer_types_are_cursors() {
        assert_eq!(Long.cursor_kind(), Some(CursorKind::Integer));
        assert_eq!(Instant.cursor_kind(), Some(CursorKind::Timestamp));
        assert_eq!(String.cursor_kind(), None);
        assert_eq!(Json.cursor_kind(), None);
    }

    #[test]
    fn serde_uses_a_type_tag() {
        let json = serde_json::to_string(&BigDecimal {
            precision: Some(10),
            scale: Some(2),
        })
        .unwrap();
        assert_eq!(json, r#"{"type":"big_decimal","precision":10,"scale":2}"#);
    }

    #[test]
    fn widening_never_loses_values() {
        assert_eq!(Int.widen(&Long), Long);
        assert_eq!(Short.widen(&Int), Int);
        assert_eq!(Long.widen(&Double), Double);
        assert_eq!(Float.widen(&Double), Double);
        assert_eq!(LocalDate.widen(&Instant), Instant);
        assert_eq!(Json.widen(&Long), Json);
        assert_eq!(Json.widen(&String), String);
        assert_eq!(Boolean.widen(&Long), String);
        assert_eq!(Instant.widen(&String), String);
        assert_eq!(
            Long.widen(&BigDecimal {
                precision: Some(10),
                scale: Some(2)
            }),
            BigDecimal {
                precision: None,
                scale: None
            }
        );
        assert_eq!(Long.widen(&Long), Long);
    }

    #[test]
    fn widening_is_symmetric() {
        let all = [
            Boolean,
            Short,
            Int,
            Long,
            Float,
            Double,
            String,
            LocalDate,
            LocalDateTime,
            Instant,
            Json,
            Binary,
        ];
        for a in &all {
            for b in &all {
                assert_eq!(a.widen(b), b.widen(a), "{a:?} vs {b:?}");
            }
        }
    }

    #[test]
    fn fields_carry_their_canonical_type() {
        let f = field("payload", &Json, true);
        assert_eq!(f.data_type(), &DataType::Utf8);
        assert_eq!(canonical_of(&f), Json);
        let bare = Field::new("n", DataType::Int64, true);
        assert_eq!(canonical_of(&bare), Long);
    }
}
