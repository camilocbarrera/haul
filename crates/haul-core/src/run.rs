//! Run ids. A run's staging tables are named after its id, and the id starts
//! with the time the run began, so a table left behind says how old it is.

use chrono::{DateTime, NaiveDateTime, Utc};

/// `%Y%m%d%H%M%S`, the start time at the front of every run id.
const TIME_FORMAT: &str = "%Y%m%d%H%M%S";

/// A new run id: the start time (UTC, to the second), then eight random hex
/// digits, for example `20260919021530_1a2b3c4d`. Ids sort by start time and
/// are safe inside a table name.
pub fn new_run_id(started_at: DateTime<Utc>) -> String {
    let random = uuid::Uuid::new_v4().simple().to_string();
    format!(
        "{}_{}",
        started_at.format(TIME_FORMAT),
        random.get(..8).unwrap_or(&random)
    )
}

/// When the run with this id started. `None` for an id that does not start
/// with a time, as ids from haul 0.0.4 and earlier do not.
pub fn run_started_at(run_id: &str) -> Option<DateTime<Utc>> {
    let (time, random) = run_id.split_once('_')?;
    if time.len() != 14 || random.is_empty() {
        return None;
    }
    NaiveDateTime::parse_from_str(time, TIME_FORMAT)
        .ok()
        .map(|naive| naive.and_utc())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_run_id_carries_its_start_time() {
        let started = DateTime::parse_from_rfc3339("2026-09-19T02:15:30Z")
            .unwrap()
            .with_timezone(&Utc);
        let id = new_run_id(started);
        assert!(id.starts_with("20260919021530_"), "{id}");
        assert_eq!(id.len(), 23);
        assert_eq!(run_started_at(&id), Some(started));
        assert_ne!(new_run_id(started), id, "the random part tells two runs apart");
    }

    #[test]
    fn old_and_foreign_ids_have_no_start_time() {
        for id in [
            "3f9c2a1b7d4e",
            "",
            "20260919021530",
            "2026091902153x_ab",
            "20261399021530_ab",
        ] {
            assert_eq!(run_started_at(id), None, "{id}");
        }
    }
}
