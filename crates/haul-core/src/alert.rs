//! What to tell people after a run: what broke, and what works again. Pure
//! functions over run history; `haul_engine::alerts` sends the result.
//!
//! A failure is news once. The history already in the warehouse says how each
//! stream, model and test ended last time, so an hourly sync that keeps failing
//! sends one message when it breaks and one when it is fixed, not 24 a day.

use serde_json::{Value, json};

use crate::config::AlertWhen;
use crate::history::RunRecord;

/// Items a message lists by name. Past that it says how many more there are.
const LISTED: usize = 10;
/// Characters of one error a message carries.
const ERROR_LENGTH: usize = 200;
/// Discord refuses a longer message.
const DISCORD_LENGTH: usize = 2_000;

/// Headings of a message.
const BROKE: &str = "Broke";
const FIXED: &str = "Fixed";

/// What a run changed, next to how the same things ended before it.
#[derive(Debug, Default, PartialEq)]
pub struct News<'a> {
    /// Fails now, and did not before.
    pub broke: Vec<&'a RunRecord>,
    /// Fails now, as it did before.
    pub still_failing: Vec<&'a RunRecord>,
    /// Failed before and works now. The records are the old failures.
    pub fixed: Vec<&'a RunRecord>,
}

/// What a record is about, within its pipeline, the models or the tests. None
/// when it is about the whole of them, as a pipeline that could not start is.
fn item(record: &RunRecord) -> Option<(Option<&str>, Option<&str>, Option<&str>)> {
    match record.kind.as_str() {
        "sync" | "deletes" => record.stream.as_deref().map(|stream| (Some(stream), None, None)),
        "test" => record
            .test
            .as_deref()
            .map(|test| (Some(test), record.schema.as_deref(), record.table.as_deref())),
        _ => record
            .table
            .as_deref()
            .map(|table| (None, record.schema.as_deref(), Some(table))),
    }
}

fn same_scope(a: &RunRecord, b: &RunRecord) -> bool {
    a.kind == b.kind && a.pipeline == b.pipeline
}

fn same_subject(a: &RunRecord, b: &RunRecord) -> bool {
    same_scope(a, b) && item(a) == item(b)
}

fn failed(record: &RunRecord) -> bool {
    record.status == "failed"
}

/// The failure `subject` ended with before, if it did. `before` holds the last
/// record of everything.
fn failing_before<'a>(before: &'a [RunRecord], subject: &RunRecord) -> Option<&'a RunRecord> {
    let last = before.iter().find(|r| same_subject(r, subject) && failed(r))?;
    // Nothing is recorded when a pipeline starts, only what its streams did, so
    // anything later in the same pipeline says that it started since.
    let superseded = item(last).is_none()
        && before
            .iter()
            .any(|r| same_scope(r, last) && r.started_at > last.started_at);
    (!superseded).then_some(last)
}

impl<'a> News<'a> {
    /// Compares what a run did with how everything ended before it. `before`
    /// holds the last record of each thing. Something skipped says nothing: it
    /// neither ran nor failed by itself.
    pub fn new(before: &'a [RunRecord], now: &'a [RunRecord]) -> Self {
        let mut news = Self::default();
        for record in now.iter().filter(|r| failed(r)) {
            let list = match failing_before(before, record) {
                Some(_) => &mut news.still_failing,
                None => &mut news.broke,
            };
            if !list.iter().any(|r| same_subject(r, record)) {
                list.push(record);
            }
        }
        for old in before.iter().filter(|r| failing_before(before, r).is_some()) {
            let works = match item(old) {
                Some(_) => now
                    .iter()
                    .any(|r| same_subject(r, old) && matches!(r.status.as_str(), "ok" | "warned")),
                None => now.iter().any(|r| same_scope(r, old) && item(r).is_some()),
            };
            if works {
                news.fixed.push(old);
            }
        }
        news
    }

    /// Whether to send this.
    pub fn is_worth_sending(&self, when: AlertWhen) -> bool {
        let changed = !self.broke.is_empty() || !self.fixed.is_empty();
        match when {
            AlertWhen::Change => changed,
            AlertWhen::Every => changed || !self.still_failing.is_empty(),
        }
    }

    /// The message, as plain text.
    pub fn text(&self) -> String {
        let count = |n: usize, what: &str| (n > 0).then(|| format!("{n} {what}"));
        let headline: Vec<String> = [
            count(self.broke.len(), "broke"),
            count(self.fixed.len(), "fixed"),
            count(self.still_failing.len(), "still failing"),
        ]
        .into_iter()
        .flatten()
        .collect();
        let mut text = format!("haul: {}", headline.join(", "));
        for (title, records) in [
            (BROKE, &self.broke),
            (FIXED, &self.fixed),
            ("Still failing", &self.still_failing),
        ] {
            if records.is_empty() {
                continue;
            }
            text.push_str(&format!("\n\n{title}:"));
            for record in records.iter().take(LISTED) {
                text.push_str(&format!("\n- {}", name(record, title == FIXED)));
                if title == BROKE
                    && let Some(reason) = reason(record)
                {
                    text.push_str(&format!(": {reason}"));
                }
            }
            if records.len() > LISTED {
                text.push_str(&format!("\n- and {} more", records.len() - LISTED));
            }
        }
        text.push_str("\n\n`haul history --failed` has the details.");
        text
    }

    /// The JSON body for the receiver at `host`: Slack and Discord get what
    /// their webhooks take, anything else gets the text and the records.
    pub fn payload(&self, host: &str) -> Value {
        payload(host, &self.text()).unwrap_or_else(|text| {
            json!({
                "text": text,
                "broke": &self.broke,
                "fixed": &self.fixed,
                "still_failing": &self.still_failing,
            })
        })
    }
}

/// The body for a chat service haul knows, or the text back for one it does not.
/// Errors come from databases and APIs, so nothing in them may ping a channel.
fn payload(host: &str, text: &str) -> Result<Value, String> {
    let is = |domain: &str| host == domain || host.ends_with(&format!(".{domain}"));
    if is("slack.com") || is("slack-gov.com") {
        let escaped = text.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;");
        return Ok(json!({ "text": escaped }));
    }
    if is("discord.com") || is("discordapp.com") {
        return Ok(json!({ "content": shorten(text, DISCORD_LENGTH), "allowed_mentions": { "parse": [] } }));
    }
    Err(text.to_string())
}

/// The body that shows a receiver works, for `haul alerts test`.
pub fn test_payload(host: &str) -> Value {
    let text =
        "haul: this is a test. Alerts arrive here when a sync, a model or a data test breaks, and when it works again.";
    payload(host, text).unwrap_or_else(|text| json!({ "text": text, "broke": [], "fixed": [], "still_failing": [] }))
}

/// What a record is about, in words. When the whole of something could not run,
/// that is all there is to say, so it depends on whether it does again.
fn name(record: &RunRecord, fixed: bool) -> String {
    let pipeline = record.pipeline.as_deref().unwrap_or("a pipeline");
    let table = match (&record.schema, &record.table) {
        (Some(schema), Some(table)) => Some(format!("{schema}.{table}")),
        (None, table) => table.clone(),
        (Some(_), None) => None,
    };
    match record.kind.as_str() {
        "sync" => match &record.stream {
            Some(stream) => format!("{pipeline} / {stream}"),
            None if fixed => format!("{pipeline} starts again"),
            None => format!("{pipeline} did not start"),
        },
        "deletes" => format!(
            "{pipeline} / {}, deletes",
            record.stream.as_deref().unwrap_or("a stream")
        ),
        "test" => match &record.test {
            Some(test) => format!("test {test}"),
            None if fixed => "the data tests run again".into(),
            None => "the data tests could not run".into(),
        },
        _ => match table {
            Some(table) => format!("model {table}"),
            None if fixed => "the models can be built again".into(),
            None => "the models could not be built".into(),
        },
    }
}

fn reason(record: &RunRecord) -> Option<String> {
    if let Some(error) = &record.error {
        let one_line = error.split_whitespace().collect::<Vec<_>>().join(" ");
        return Some(shorten(&one_line, ERROR_LENGTH));
    }
    record.failures.map(|n| format!("found {n}"))
}

fn shorten(text: &str, limit: usize) -> String {
    if text.chars().count() <= limit {
        return text.to_string();
    }
    text.chars().take(limit.saturating_sub(1)).chain(['…']).collect()
}

#[cfg(test)]
mod tests {
    use chrono::{DateTime, TimeDelta, Utc};

    use super::*;
    use crate::error::HaulError;

    fn at(minute: i64) -> DateTime<Utc> {
        DateTime::UNIX_EPOCH + TimeDelta::minutes(minute)
    }

    fn sync(stream: Option<&str>, status: &str, minute: i64) -> RunRecord {
        let error = HaulError::extract("permission denied\nfor table users");
        RunRecord {
            pipeline: Some("app".into()),
            stream: stream.map(str::to_string),
            ..RunRecord::new("r", "sync", status, at(minute))
        }
        .with_error((status == "failed").then_some(&error))
    }

    fn model(name: &str, status: &str, minute: i64) -> RunRecord {
        RunRecord {
            schema: Some("analytics".into()),
            table: Some(name.into()),
            ..RunRecord::new("r", "model", status, at(minute))
        }
    }

    fn sizes(before: &[RunRecord], now: &[RunRecord]) -> [usize; 3] {
        let news = News::new(before, now);
        [news.broke.len(), news.still_failing.len(), news.fixed.len()]
    }

    #[test]
    fn a_failure_is_news_once_and_so_is_its_end() {
        let ok = [sync(Some("users"), "ok", 1)];
        let bad = [sync(Some("users"), "failed", 2)];
        let bad_again = [sync(Some("users"), "failed", 3)];
        let good = [sync(Some("users"), "ok", 4)];
        assert_eq!(sizes(&[], &bad), [1, 0, 0], "a first run counts");
        assert_eq!(sizes(&ok, &bad), [1, 0, 0]);
        assert_eq!(sizes(&bad, &bad_again), [0, 1, 0]);
        assert_eq!(sizes(&bad, &good), [0, 0, 1]);
        assert_eq!(sizes(&ok, &good), [0, 0, 0]);

        let repeated = News::new(&bad, &bad_again);
        assert!(!repeated.is_worth_sending(AlertWhen::Change));
        assert!(repeated.is_worth_sending(AlertWhen::Every));
        assert!(!News::new(&ok, &good).is_worth_sending(AlertWhen::Every));
    }

    #[test]
    fn a_pipeline_that_could_not_start_is_fixed_by_starting() {
        let stopped = [sync(Some("users"), "ok", 1), sync(None, "failed", 2)];
        assert_eq!(sizes(&stopped, &[sync(None, "failed", 3)]), [0, 1, 0]);
        // It starts, and one stream of it fails: one thing fixed, one broken.
        let now = [sync(Some("users"), "ok", 3), sync(Some("orgs"), "failed", 3)];
        assert_eq!(sizes(&stopped, &now), [1, 0, 1]);
        assert!(News::new(&stopped, &now).text().contains("Fixed:\n- app starts again"));
        // It has started since, so the next time it cannot is news again.
        let started_since = [sync(None, "failed", 1), sync(Some("users"), "ok", 2)];
        assert_eq!(sizes(&started_since, &[sync(None, "failed", 3)]), [1, 0, 0]);
        assert_eq!(sizes(&started_since, &[sync(Some("users"), "ok", 3)]), [0, 0, 0]);
    }

    #[test]
    fn a_check_for_deleted_rows_is_news_apart_from_its_stream() {
        let check = |status: &str, minute: i64| RunRecord {
            kind: "deletes".into(),
            ..sync(Some("users"), status, minute)
        };
        let landed = |minute: i64| sync(Some("users"), "ok", minute);
        let failed = [landed(1), check("failed", 1)];
        assert_eq!(sizes(&[landed(0)], &failed), [1, 0, 0]);
        assert_eq!(sizes(&failed, &[landed(2), check("failed", 2)]), [0, 1, 0]);
        assert_eq!(sizes(&failed, &[landed(2), check("ok", 2)]), [0, 0, 1]);
        // It was not looked for, or the rows did not land: nobody knows more.
        assert_eq!(sizes(&failed, &[landed(2)]), [0, 0, 0]);
        assert_eq!(sizes(&failed, &[sync(Some("users"), "failed", 2)]), [1, 0, 0]);
        // The rows land again and the check does not work yet: one of each.
        let down = [sync(Some("users"), "failed", 1)];
        assert_eq!(sizes(&down, &[landed(2), check("failed", 2)]), [1, 0, 1]);

        assert!(
            News::new(&[], &failed)
                .text()
                .contains("Broke:\n- app / users, deletes: permission denied for table users")
        );
        let now = [landed(2), check("ok", 2)];
        assert!(
            News::new(&failed, &now)
                .text()
                .contains("Fixed:\n- app / users, deletes")
        );
    }

    #[test]
    fn what_did_not_run_says_nothing_and_a_stream_counts_once() {
        let before = [model("a", "failed", 1), model("b", "ok", 1)];
        let now = [model("a", "skipped", 2), model("b", "skipped", 2)];
        assert_eq!(sizes(&before, &now), [0, 0, 0]);
        // The same name elsewhere is something else.
        let other = RunRecord {
            pipeline: Some("other".into()),
            ..sync(Some("users"), "failed", 1)
        };
        assert_eq!(sizes(&[other], &[sync(Some("users"), "failed", 2)]), [1, 0, 0]);
        // A stream with child tables has a record for each.
        let tables = [sync(Some("users"), "ok", 2), sync(Some("users"), "ok", 2)];
        assert_eq!(sizes(&[sync(Some("users"), "failed", 1)], &tables), [0, 0, 1]);
    }

    #[test]
    fn the_message_names_what_happened() {
        let failing_test = RunRecord {
            test: Some("unique_app_users_id".into()),
            failures: Some(3),
            ..RunRecord::new("r", "test", "failed", at(2))
        };
        let before = [model("orgs", "failed", 1)];
        let now = [
            sync(Some("public.users"), "failed", 2),
            failing_test,
            model("orgs", "ok", 2),
        ];
        assert_eq!(
            News::new(&before, &now).text(),
            "haul: 2 broke, 1 fixed\n\n\
             Broke:\n\
             - app / public.users: permission denied for table users\n\
             - test unique_app_users_id: found 3\n\n\
             Fixed:\n\
             - model analytics.orgs\n\n\
             `haul history --failed` has the details."
        );
    }

    #[test]
    fn a_receiver_gets_what_it_takes_and_an_error_pings_nobody() {
        let now: Vec<RunRecord> = (0..40)
            .map(|i| {
                sync(Some(&format!("s{i}")), "failed", 1).with_error(Some(&HaulError::extract(format!(
                    "<!channel> @everyone {}",
                    "x".repeat(900)
                ))))
            })
            .collect();
        let news = News::new(&[], &now);
        assert!(news.text().contains("- and 30 more"));

        let slack = news.payload("hooks.slack.com");
        let text = slack["text"].as_str().unwrap();
        assert!(text.contains("&lt;!channel&gt;") && !text.contains('<'), "{text}");
        assert_eq!(slack.as_object().unwrap().len(), 1);

        let discord = news.payload("discord.com");
        assert_eq!(discord["content"].as_str().unwrap().chars().count(), DISCORD_LENGTH);
        assert_eq!(discord["allowed_mentions"], json!({ "parse": [] }));

        let other = news.payload("notslack.com");
        assert_eq!(other["broke"].as_array().unwrap().len(), 40);
        assert_eq!(other["broke"][0]["stream"], "s0");
    }
}
