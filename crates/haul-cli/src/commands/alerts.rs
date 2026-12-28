//! Alerts: what a command saw, compared with how things were, sent when it is
//! news. Also `haul alerts test`.

use std::path::Path;

use chrono::{DateTime, Utc};
use haul_core::alert::{News, test_payload};
use haul_core::config::{AlertsConfig, HaulConfig};
use haul_core::destination::Destination;
use haul_core::error::{HaulError, Result, exit};
use haul_core::history::RunRecord;
use haul_engine::alerts::Receiver;
use haul_engine::{build_destination, history};

use crate::output::Output;

/// Collects what one command ran. Does nothing when haul.yaml has no `alerts:`
/// and in a preview.
pub(crate) struct Watch {
    settings: Option<AlertsConfig>,
    started_at: DateTime<Utc>,
    /// Destinations whose history was read.
    asked: Vec<String>,
    before: Vec<RunRecord>,
    now: Vec<RunRecord>,
}

impl Watch {
    pub(crate) fn new(config: &HaulConfig, preview: bool) -> Self {
        Self {
            settings: config.alerts.clone().filter(|_| !preview),
            started_at: Utc::now(),
            asked: vec![],
            before: vec![],
            now: vec![],
        }
    }

    /// Reads how everything in this destination ended before this command.
    /// History that cannot be read makes every failure news, not none.
    pub(crate) fn look(&mut self, name: &str, destination: &dyn Destination) {
        if self.settings.is_none() || self.asked.iter().any(|asked| asked == name) {
            return;
        }
        self.asked.push(name.to_string());
        let Some(history) = destination.history() else {
            return;
        };
        match tokio::task::block_in_place(|| history.latest(self.started_at)) {
            Ok(records) => self.before.extend(records),
            Err(error) => tracing::warn!(error = %error, "cannot read what failed before, so every failure is sent"),
        }
    }

    /// Notes what ran.
    pub(crate) fn saw(&mut self, records: Vec<RunRecord>) {
        if self.settings.is_some() {
            self.now.extend(records);
        }
    }

    /// Notes that no model or no data test could run, in the history too when
    /// the warehouse opens. Without that record the next run cannot tell that
    /// people know, and tells them again.
    pub(crate) fn stopped(&mut self, config: &HaulConfig, destination: &str, kind: &str, error: &HaulError) {
        let record = history::stopped(kind, error);
        if let Ok(open) = build_destination(config, destination) {
            self.look(destination, open.as_ref());
            history::record(open.as_ref(), std::slice::from_ref(&record));
        }
        self.saw(vec![record]);
    }

    /// Sends what is news. Never changes how the command ends: an alert that
    /// cannot be sent is a warning.
    pub(crate) async fn tell(self) {
        let Some(settings) = &self.settings else {
            return;
        };
        let news = News::new(&self.before, &self.now);
        if !news.is_worth_sending(settings.when) {
            return;
        }
        let sent = async {
            let receiver = Receiver::new(&settings.url)?;
            receiver.send(&news.payload(receiver.host())).await?;
            Ok::<_, HaulError>(receiver)
        }
        .await;
        match sent {
            Ok(receiver) => tracing::info!("sent an alert to {}", receiver.host()),
            Err(error) => tracing::warn!("nobody was told about this run: {}", error.message),
        }
    }
}

/// `haul alerts test`: sends one message, so an alert nobody receives is found
/// before it is needed.
pub(crate) async fn test(output: &Output, config_path: &Path) -> Result<u8> {
    let config = HaulConfig::load(config_path)?;
    let settings = config.alerts.as_ref().ok_or_else(|| {
        HaulError::config("haul.yaml has no `alerts` section")
            .with_fix("Add `alerts: { url: \"${secret:HAUL_ALERTS_URL}\" }` and set the variable to a webhook address.")
    })?;
    let receiver = Receiver::new(&settings.url)?;
    receiver.send(&test_payload(receiver.host())).await?;
    output.emit(&serde_json::json!({ "ok": true, "sent_to": receiver.host() }), || {
        format!("sent a test message to {}", receiver.host())
    });
    Ok(exit::OK)
}
