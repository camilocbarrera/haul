//! Five-field cron expressions, and the shorthands `haul.yaml` accepts for
//! them. `schedule: hourly` and `schedule: "0 * * * *"` are the same thing.
//!
//! Times are UTC. A schedule means the same instant wherever it runs, so a
//! laptop and a deployed worker never disagree about when an hour turned.

use std::fmt;

use chrono::{DateTime, Datelike, NaiveDate, TimeZone, Timelike, Utc};
use serde::{Serialize, Serializer};

use crate::error::{HaulError, Result};

/// The shorthands, and the expression each one means.
const SHORTHANDS: &[(&str, &str)] = &[
    ("hourly", "0 * * * *"),
    ("daily", "0 0 * * *"),
    ("weekly", "0 0 * * 0"),
    ("monthly", "0 0 1 * *"),
];

const MONTHS: &[&str] = &[
    "jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec",
];
const WEEKDAYS: &[&str] = &["sun", "mon", "tue", "wed", "thu", "fri", "sat"];

/// How often something runs. Parsed once, then asked when it next fires.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cron {
    /// The five-field form, whatever it was written as.
    expression: String,
    minute: Field,
    hour: Field,
    day: Field,
    month: Field,
    weekday: Field,
}

/// One field of the expression: which values match, and whether it was `*`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Field {
    bits: u64,
    any: bool,
}

impl Field {
    fn has(&self, value: u32) -> bool {
        self.bits & (1 << value) != 0
    }
}

/// Parses a shorthand or a five-field expression.
pub fn parse(text: &str) -> Result<Cron> {
    let trimmed = text.trim();
    let expression = match SHORTHANDS
        .iter()
        .find(|(name, _)| *name == trimmed.trim_start_matches('@'))
    {
        Some((_, expression)) => (*expression).to_string(),
        None => trimmed.to_string(),
    };

    let parts: Vec<&str> = expression.split_whitespace().collect();
    if parts.len() != 5 {
        let names: Vec<&str> = SHORTHANDS.iter().map(|(name, _)| *name).collect();
        return Err(HaulError::validation(format!("{text:?} is not a schedule"))
            .with_fix(format!(
                "Write one of {}, or a five-field cron expression in UTC like \"0 3 * * *\" (minute hour day month weekday).",
                names.join(", ")
            )));
    }

    Ok(Cron {
        minute: field(parts[0], 0, 59, &[], text)?,
        hour: field(parts[1], 0, 23, &[], text)?,
        day: field(parts[2], 1, 31, &[], text)?,
        month: field(parts[3], 1, 12, MONTHS, text)?,
        weekday: field(parts[4], 0, 6, WEEKDAYS, text)?,
        expression,
    })
}

impl Cron {
    /// The five-field form, which is what `--schedule` and the config match on.
    pub fn expression(&self) -> &str {
        &self.expression
    }

    /// The first time strictly after `after` that this fires, to the minute.
    /// `None` only when nothing matches within four years, which means a
    /// combination like February 30th.
    pub fn next_after(&self, after: DateTime<Utc>) -> Option<DateTime<Utc>> {
        let start = (after + chrono::Duration::minutes(1))
            .with_second(0)?
            .with_nanosecond(0)?;
        let first = start.date_naive();
        let mut day = first;
        for _ in 0..(366 * 4) {
            if self.matches_day(day) {
                let from = if day == first {
                    start.hour() * 60 + start.minute()
                } else {
                    0
                };
                for slot in from..(24 * 60) {
                    let (hour, minute) = (slot / 60, slot % 60);
                    if self.hour.has(hour) && self.minute.has(minute) {
                        let naive = day.and_hms_opt(hour, minute, 0)?;
                        return Some(Utc.from_utc_datetime(&naive));
                    }
                }
            }
            day = day.succ_opt()?;
        }
        None
    }

    /// A short name for the cadence, used where a schedule needs one: the
    /// shorthand it matches, or a description of it. Callers that need the
    /// name to be unique disambiguate collisions themselves.
    pub fn name(&self) -> String {
        if let Some((name, _)) = SHORTHANDS.iter().find(|(_, expression)| *expression == self.expression) {
            return (*name).to_string();
        }
        let parts: Vec<&str> = self.expression.split_whitespace().collect();
        let (minute, hour, rest_any) = (
            parts[0],
            parts[1],
            parts[2] == "*" && parts[3] == "*" && parts[4] == "*",
        );
        if rest_any {
            if let (Some(step), "*") = (minute.strip_prefix("*/"), hour) {
                return format!("every-{step}m");
            }
            if let (Some(step), "0") = (hour.strip_prefix("*/"), minute) {
                return format!("every-{step}h");
            }
            match (minute.parse::<u32>(), hour.parse::<u32>()) {
                (Ok(m), Ok(h)) => return format!("daily-{h:02}{m:02}"),
                (Ok(m), Err(_)) if hour == "*" => return format!("hourly-{m:02}"),
                _ => {}
            }
        }
        "cron".to_string()
    }

    /// Cron's day rule: when both day-of-month and day-of-week are restricted,
    /// either one matching is enough. When one is `*`, only the other counts.
    fn matches_day(&self, day: NaiveDate) -> bool {
        if !self.month.has(day.month()) {
            return false;
        }
        let of_month = self.day.has(day.day());
        let of_week = self.weekday.has(day.weekday().num_days_from_sunday());
        match (self.day.any, self.weekday.any) {
            (true, true) => true,
            (false, true) => of_month,
            (true, false) => of_week,
            (false, false) => of_month || of_week,
        }
    }
}

impl fmt::Display for Cron {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.expression)
    }
}

impl Serialize for Cron {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.expression)
    }
}

/// One field: `*`, `*/n`, `a`, `a-b`, `a-b/n`, `a/n`, or a comma-separated list
/// of those. `names` lets months and weekdays be written as words.
fn field(spec: &str, min: u32, max: u32, names: &[&str], whole: &str) -> Result<Field> {
    let invalid = |part: &str| {
        HaulError::validation(format!("{part:?} in the schedule {whole:?} is not a cron field")).with_fix(format!(
            "Use {min}-{max}, a range like {min}-{max}, a step like */2, or a list of those.",
        ))
    };

    let mut bits: u64 = 0;
    let mut any = true;
    for part in spec.split(',') {
        let (values, step) = match part.split_once('/') {
            Some((values, step)) => (values, step.parse::<u32>().map_err(|_| invalid(part))?),
            None => (part, 1),
        };
        if step == 0 {
            return Err(invalid(part));
        }
        let (from, to) = match values {
            "*" => (min, max),
            _ => {
                any = false;
                match values.split_once('-') {
                    Some((from, to)) => (
                        value(from, min, max, names).ok_or_else(|| invalid(part))?,
                        value(to, min, max, names).ok_or_else(|| invalid(part))?,
                    ),
                    // A bare number is one value; with a step it runs to the end.
                    None => {
                        let from = value(values, min, max, names).ok_or_else(|| invalid(part))?;
                        (from, if step > 1 { max } else { from })
                    }
                }
            }
        };
        if from > to {
            return Err(invalid(part));
        }
        let mut value = from;
        while value <= to {
            bits |= 1 << value;
            value += step;
        }
    }
    if bits == 0 {
        return Err(invalid(spec));
    }
    Ok(Field { bits, any })
}

/// One value in a field, as a number or as a name. Sunday is 0 and 7.
fn value(text: &str, min: u32, max: u32, names: &[&str]) -> Option<u32> {
    let lower = text.to_ascii_lowercase();
    if let Some(index) = names.iter().position(|name| *name == lower) {
        return u32::try_from(index).ok().map(|index| index + min);
    }
    let parsed: u32 = text.parse().ok()?;
    // The weekday field takes 7 for Sunday as well as 0.
    if max == 6 && parsed == 7 {
        return Some(0);
    }
    (min..=max).contains(&parsed).then_some(parsed)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(text: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(text)
            .expect("timestamp")
            .with_timezone(&Utc)
    }

    fn next(schedule: &str, from: &str) -> String {
        parse(schedule)
            .expect(schedule)
            .next_after(at(from))
            .expect("fires")
            .to_rfc3339()
    }

    #[test]
    fn a_shorthand_is_the_expression_it_stands_for() {
        assert_eq!(parse("hourly").unwrap().expression(), "0 * * * *");
        assert_eq!(parse("@daily").unwrap().expression(), "0 0 * * *");
        assert_eq!(parse("  weekly ").unwrap(), parse("0 0 * * 0").unwrap());
    }

    #[test]
    fn the_next_time_is_strictly_after_the_one_asked_about() {
        // Exactly on the minute it fires, the answer is the following one.
        assert_eq!(next("hourly", "2026-09-17T14:00:00Z"), "2026-09-17T15:00:00+00:00");
        assert_eq!(next("hourly", "2026-09-17T14:00:01Z"), "2026-09-17T15:00:00+00:00");
        assert_eq!(next("hourly", "2026-09-17T14:59:59Z"), "2026-09-17T15:00:00+00:00");
    }

    #[test]
    fn a_daily_schedule_rolls_to_tomorrow_once_today_has_passed() {
        assert_eq!(next("0 3 * * *", "2026-09-17T02:00:00Z"), "2026-09-17T03:00:00+00:00");
        assert_eq!(next("0 3 * * *", "2026-09-17T04:00:00Z"), "2026-09-18T03:00:00+00:00");
    }

    #[test]
    fn steps_lists_and_ranges_all_select_minutes() {
        assert_eq!(
            next("*/15 * * * *", "2026-09-17T14:02:00Z"),
            "2026-09-17T14:15:00+00:00"
        );
        assert_eq!(
            next("5,35 * * * *", "2026-09-17T14:10:00Z"),
            "2026-09-17T14:35:00+00:00"
        );
        assert_eq!(
            next("0 9-17 * * *", "2026-09-17T18:00:00Z"),
            "2026-09-18T09:00:00+00:00"
        );
    }

    #[test]
    fn a_weekday_can_be_a_name_and_sunday_is_both_0_and_7() {
        // 2026-09-17 is a Thursday, so the next Monday is the 21st.
        assert_eq!(next("0 0 * * mon", "2026-09-17T14:00:00Z"), "2026-09-21T00:00:00+00:00");
        // 7 and 0 both mean Sunday, though each keeps the form it was written in.
        assert_eq!(
            next("0 0 * * 7", "2026-09-17T14:00:00Z"),
            next("0 0 * * 0", "2026-09-17T14:00:00Z")
        );
        assert_eq!(next("0 0 * * sun", "2026-09-17T14:00:00Z"), "2026-09-20T00:00:00+00:00");
    }

    #[test]
    fn a_restricted_day_and_weekday_match_when_either_does() {
        // The 1st, or any Monday, whichever comes first.
        assert_eq!(next("0 0 1 * mon", "2026-09-17T14:00:00Z"), "2026-09-21T00:00:00+00:00");
        assert_eq!(next("0 0 1 * mon", "2026-09-28T12:00:00Z"), "2026-10-01T00:00:00+00:00");
    }

    #[test]
    fn a_day_that_never_comes_says_so_instead_of_looping() {
        assert_eq!(
            parse("0 0 30 2 *").unwrap().next_after(at("2026-09-17T14:00:00Z")),
            None
        );
    }

    #[test]
    fn a_schedule_names_its_cadence() {
        assert_eq!(parse("0 * * * *").unwrap().name(), "hourly");
        assert_eq!(parse("daily").unwrap().name(), "daily");
        assert_eq!(parse("*/15 * * * *").unwrap().name(), "every-15m");
        assert_eq!(parse("0 */6 * * *").unwrap().name(), "every-6h");
        assert_eq!(parse("0 3 * * *").unwrap().name(), "daily-0300");
        assert_eq!(parse("30 * * * *").unwrap().name(), "hourly-30");
        assert_eq!(parse("0 0 1 * mon").unwrap().name(), "cron");
    }

    #[test]
    fn what_is_not_a_schedule_says_what_one_looks_like() {
        for text in ["", "sometimes", "0 3 * *", "0 3 * * * *"] {
            let error = parse(text).expect_err(text);
            assert!(
                error.fix.as_deref().unwrap_or_default().contains("hourly"),
                "{text}: {error:?}"
            );
        }
        for text in [
            "61 * * * *",
            "0 25 * * *",
            "0 3 * * funday",
            "*/0 * * * *",
            "10-5 * * * *",
        ] {
            parse(text).expect_err(text);
        }
    }
}
