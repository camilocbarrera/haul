//! What a CSV column holds, decided from its values.
//!
//! Every value in a CSV file is text, so the type is inferred: each column
//! starts able to be anything and loses the shapes its values do not fit.
//! What survives, in order of how much it says, is the column's type. A column
//! whose values disagree ends as text, which is the only type that holds them
//! all. An empty field is null and narrows nothing.
//!
//! Inference never guesses at a format: only ISO dates and timestamps are
//! recognized, so `03/04/2026` stays text rather than landing as March or
//! April. Numbers with leading zeros stay text too, because a zip code or an
//! account number loses its meaning as an integer.

use chrono::{DateTime, NaiveDate, NaiveDateTime, Utc};
use haul_core::types::CanonicalType;

/// Timestamps written with a space instead of `T`, which spreadsheets and
/// database exports both produce.
const LOCAL_FORMATS: &[&str] = &[
    "%Y-%m-%dT%H:%M:%S%.f",
    "%Y-%m-%d %H:%M:%S%.f",
    "%Y-%m-%dT%H:%M",
    "%Y-%m-%d %H:%M",
];

/// The shapes a column's values still fit. Narrowed one value at a time.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Inference {
    boolean: bool,
    long: bool,
    double: bool,
    date: bool,
    instant: bool,
    local: bool,
    json: bool,
    seen: bool,
}

impl Default for Inference {
    fn default() -> Self {
        Self {
            boolean: true,
            long: true,
            double: true,
            date: true,
            instant: true,
            local: true,
            json: true,
            seen: false,
        }
    }
}

impl Inference {
    /// Narrows the column by one value. An empty field is null and says nothing.
    pub(crate) fn observe(&mut self, value: &str) {
        if value.is_empty() {
            return;
        }
        self.seen = true;
        self.boolean = self.boolean && boolean(value).is_some();
        self.long = self.long && long(value).is_some();
        self.double = self.double && double(value).is_some();
        self.date = self.date && date(value).is_some();
        self.instant = self.instant && instant(value).is_some();
        self.local = self.local && local(value).is_some();
        self.json = self.json && is_json(value);
    }

    /// The type that holds every value seen. A column with no values is text.
    pub(crate) fn finish(&self) -> CanonicalType {
        if !self.seen {
            return CanonicalType::String;
        }
        if self.boolean {
            CanonicalType::Boolean
        } else if self.long {
            CanonicalType::Long
        } else if self.double {
            CanonicalType::Double
        } else if self.date {
            CanonicalType::LocalDate
        } else if self.instant {
            CanonicalType::Instant
        } else if self.local {
            CanonicalType::LocalDateTime
        } else if self.json {
            CanonicalType::Json
        } else {
            CanonicalType::String
        }
    }
}

/// `true` or `false`, in any case. Nothing else: `1`, `yes` and `Y` are an
/// integer and two words, and haul does not decide which.
pub(crate) fn boolean(value: &str) -> Option<bool> {
    match value {
        v if v.eq_ignore_ascii_case("true") => Some(true),
        v if v.eq_ignore_ascii_case("false") => Some(false),
        _ => None,
    }
}

/// A whole number that loses nothing as an integer.
pub(crate) fn long(value: &str) -> Option<i64> {
    if !numeric(value) || keeps_leading_zeros(value) {
        return None;
    }
    value.parse().ok()
}

/// A decimal number. Rejects `inf` and `NaN`, which a warehouse column cannot hold.
pub(crate) fn double(value: &str) -> Option<f64> {
    if !numeric(value) || keeps_leading_zeros(value) {
        return None;
    }
    value.parse().ok().filter(|v: &f64| v.is_finite())
}

/// An ISO calendar date: `2026-09-20`.
pub(crate) fn date(value: &str) -> Option<NaiveDate> {
    NaiveDate::parse_from_str(value, "%Y-%m-%d").ok()
}

/// A timestamp that names its offset, normalized to UTC.
pub(crate) fn instant(value: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(value).ok().map(|v| v.with_timezone(&Utc))
}

/// A timestamp with no offset, taken as written.
pub(crate) fn local(value: &str) -> Option<NaiveDateTime> {
    LOCAL_FORMATS
        .iter()
        .find_map(|format| NaiveDateTime::parse_from_str(value, format).ok())
}

/// A JSON object or array, which lands as a JSON column. A bare number or
/// string is not: those are already types of their own.
fn is_json(value: &str) -> bool {
    let trimmed = value.trim_start();
    (trimmed.starts_with('{') || trimmed.starts_with('[')) && serde_json::from_str::<serde_json::Value>(value).is_ok()
}

/// Whether every character could belong to a number, so words that Rust parses
/// as floats (`inf`, `NaN`) and separators it does not (`1_000`) are excluded
/// before parsing.
fn numeric(value: &str) -> bool {
    value
        .bytes()
        .all(|b| b.is_ascii_digit() || matches!(b, b'+' | b'-' | b'.' | b'e' | b'E'))
}

/// Whether a zero at the front carries meaning, as in `007` or `0123456`.
/// `0`, `0.5` and `0e3` do not.
fn keeps_leading_zeros(value: &str) -> bool {
    let digits = value.strip_prefix(['+', '-']).unwrap_or(value);
    let mut chars = digits.chars();
    matches!((chars.next(), chars.next()), (Some('0'), Some(next)) if next.is_ascii_digit())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn infer(values: &[&str]) -> CanonicalType {
        let mut inference = Inference::default();
        for value in values {
            inference.observe(value);
        }
        inference.finish()
    }

    #[test]
    fn a_column_lands_as_the_type_every_value_fits() {
        assert_eq!(infer(&["1", "2", "3"]), CanonicalType::Long);
        assert_eq!(infer(&["1", "2.5"]), CanonicalType::Double);
        assert_eq!(infer(&["true", "FALSE"]), CanonicalType::Boolean);
        assert_eq!(infer(&["2026-09-20", "2026-09-21"]), CanonicalType::LocalDate);
        assert_eq!(infer(&["2026-09-20T14:02:11Z"]), CanonicalType::Instant);
        assert_eq!(infer(&["2026-09-20 14:02:11"]), CanonicalType::LocalDateTime);
        assert_eq!(infer(&["{\"a\":1}", "[1,2]"]), CanonicalType::Json);
    }

    #[test]
    fn values_that_disagree_meet_at_text() {
        assert_eq!(infer(&["1", "one"]), CanonicalType::String);
        assert_eq!(infer(&["2026-09-20", "yesterday"]), CanonicalType::String);
        assert_eq!(infer(&["true", "1"]), CanonicalType::String);
    }

    #[test]
    fn an_empty_field_is_null_and_narrows_nothing() {
        assert_eq!(infer(&["1", "", "2"]), CanonicalType::Long);
        assert_eq!(infer(&["", ""]), CanonicalType::String);
        assert_eq!(infer(&[]), CanonicalType::String);
    }

    #[test]
    fn numbers_that_would_lose_meaning_stay_text() {
        // A zip code, an account number and a version are not integers.
        assert_eq!(infer(&["02134", "90210"]), CanonicalType::String);
        assert_eq!(infer(&["1_000"]), CanonicalType::String);
        assert_eq!(infer(&["inf", "1"]), CanonicalType::String);
        assert_eq!(infer(&["NaN"]), CanonicalType::String);
        // A leading zero before a decimal point is just a written-out fraction.
        assert_eq!(infer(&["0.5", "0"]), CanonicalType::Double);
        assert_eq!(infer(&["-0.5"]), CanonicalType::Double);
    }

    #[test]
    fn a_date_haul_cannot_read_unambiguously_stays_text() {
        // 3 April or 4 March: the file does not say, so haul does not choose.
        assert_eq!(infer(&["03/04/2026"]), CanonicalType::String);
    }

    #[test]
    fn timestamps_parse_with_and_without_a_fraction() {
        assert!(local("2026-09-20 14:02:11").is_some());
        assert!(local("2026-09-20T14:02:11.250").is_some());
        assert!(local("2026-09-20 14:02").is_some());
        assert!(instant("2026-09-20T14:02:11.250+02:00").is_some());
        assert!(instant("2026-09-20 14:02:11").is_none());
    }
}
