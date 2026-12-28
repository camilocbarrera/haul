//! Human durations in config and manifests: `30s`, `5m`, `24h`, `7d`, `1h30m`.

use std::time::Duration;

use crate::error::{HaulError, Result};

/// The longest duration haul accepts: 100 years. Anything longer is a typo,
/// and the cap keeps every later conversion (to seconds, to chrono) in range.
pub const MAX: Duration = Duration::from_secs(100 * 365 * 86_400);

/// Parses a sequence of `<integer><unit>` parts, units `ms`, `s`, `m`, `h`, `d`.
pub fn parse(text: &str) -> Result<Duration> {
    let invalid = || {
        HaulError::validation(format!("invalid duration {text:?}"))
            .with_fix("Use an integer followed by ms, s, m, h or d, for example `30s`, `24h` or `1h30m`.")
    };
    let too_long = || {
        HaulError::validation(format!("duration {text:?} is longer than 100 years"))
            .with_fix("Use a shorter duration, for example `24h` or `30d`.")
    };
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Err(invalid());
    }
    let mut total = Duration::ZERO;
    let mut rest = trimmed;
    while !rest.is_empty() {
        let digits = rest.find(|c: char| !c.is_ascii_digit()).unwrap_or(rest.len());
        if digits == 0 {
            return Err(invalid());
        }
        let value: u64 = rest[..digits].parse().map_err(|_| invalid())?;
        rest = &rest[digits..];
        let unit_len = rest.find(|c: char| c.is_ascii_digit()).unwrap_or(rest.len());
        let unit = &rest[..unit_len];
        rest = &rest[unit_len..];
        let seconds = |per_unit: u64| value.checked_mul(per_unit).map(Duration::from_secs);
        let part = match unit {
            "ms" => Some(Duration::from_millis(value)),
            "s" => seconds(1),
            "m" => seconds(60),
            "h" => seconds(3600),
            "d" => seconds(86_400),
            _ => return Err(invalid()),
        };
        total = part
            .and_then(|part| total.checked_add(part))
            .filter(|total| *total <= MAX)
            .ok_or_else(too_long)?;
    }
    Ok(total)
}

/// Whole seconds the way config writes them, in the largest unit that fits.
pub fn text(seconds: u64) -> String {
    for (size, unit) in [(86_400, "d"), (3600, "h"), (60, "m")] {
        if seconds >= size && seconds.is_multiple_of(size) && !(unit == "d" && seconds == size) {
            return format!("{}{unit}", seconds / size);
        }
    }
    format!("{seconds}s")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_single_and_combined_units() {
        assert_eq!(parse("30s").unwrap(), Duration::from_secs(30));
        assert_eq!(parse("24h").unwrap(), Duration::from_secs(86_400));
        assert_eq!(parse("1h30m").unwrap(), Duration::from_secs(5_400));
        assert_eq!(parse("250ms").unwrap(), Duration::from_millis(250));
        assert_eq!(parse("7d").unwrap(), Duration::from_secs(604_800));
    }

    #[test]
    fn rejects_durations_past_the_cap_instead_of_overflowing() {
        assert_eq!(parse("36500d").unwrap(), MAX);
        for long in ["36501d", "18446744073709551615d", "36500d1s"] {
            let err = parse(long).unwrap_err();
            assert!(err.message.contains("100 years"), "{long}: {}", err.message);
        }
        assert!(parse("99999999999999999999s").is_err(), "more digits than u64 holds");
    }

    #[test]
    fn rejects_garbage_with_a_fix() {
        for bad in ["", "h", "10", "10x", "1.5h"] {
            let err = parse(bad).unwrap_err();
            assert!(err.fix.is_some(), "{bad}");
        }
    }

    #[test]
    fn seconds_read_back_as_they_were_written() {
        for written in ["30s", "5m", "90m", "24h", "36h", "7d"] {
            assert_eq!(text(parse(written).unwrap().as_secs()), written);
        }
    }
}
