//! Trying again. A source marks the errors that may clear by themselves
//! ([`HaulError::transient`]); this decides how often, and how long to wait.

use std::time::Duration;

use haul_core::error::HaulError;

/// The wait before each new try: long enough for a server to restart, short
/// enough that a wrong host name is not a long silence.
pub const WAITS: [Duration; 3] = [Duration::from_secs(1), Duration::from_secs(5), Duration::from_secs(20)];

/// Whether to try `what` again after `error`, having tried again `tries` times
/// already. Waits before it says yes.
pub async fn again(what: &str, error: &HaulError, tries: usize, waits: &[Duration]) -> bool {
    let Some(wait) = waits.get(tries).filter(|_| error.transient) else {
        return false;
    };
    tracing::warn!(
        "{what}: {}. Trying again in {} s ({} of {})",
        error.message,
        wait.as_secs(),
        tries + 1,
        waits.len()
    );
    tokio::time::sleep(*wait).await;
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn only_what_may_clear_is_tried_again_and_not_forever() {
        let waits = [Duration::ZERO; 2];
        let dropped = HaulError::connection("connection reset").with_transient(true);
        assert!(again("users", &dropped, 0, &waits).await);
        assert!(again("users", &dropped, 1, &waits).await);
        assert!(!again("users", &dropped, 2, &waits).await);
        assert!(!again("users", &HaulError::auth("wrong password"), 0, &waits).await);
        assert!(!again("users", &dropped, 0, &[]).await, "a preview answers at once");
    }
}
