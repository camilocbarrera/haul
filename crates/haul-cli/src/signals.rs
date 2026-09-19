//! Ctrl-C and SIGTERM. haul reports the interruption on the contract's
//! channels, then ends by the signal itself, so a shell reports 130 (or 143)
//! and a parent process sees how haul stopped.
//!
//! Nothing is rolled back here. Each stream commits its tables and cursor in
//! one transaction, so streams that finished stay committed and the one in
//! flight leaves its targets and cursor as they were. Its scratch tables stay
//! in `haul_stage`, named for the run: a local DuckDB file drops them the next
//! time haul opens it; in MotherDuck they wait to be dropped by hand.

use haul_core::error::{ErrorCode, HaulError};

use crate::output::Output;

/// Starts listening. Until a signal arrives this costs nothing; when one does,
/// the process ends.
#[cfg(unix)]
pub(crate) fn watch(output: Output) {
    use signal_hook::consts::{SIGINT, SIGTERM};
    use tokio::signal::unix::{Signal, SignalKind, signal};

    async fn next(signal: &mut Option<Signal>) {
        match signal {
            Some(signal) => {
                signal.recv().await;
            }
            None => std::future::pending().await,
        }
    }

    // A signal haul cannot listen for keeps its default action, which already
    // ends the process.
    let mut interrupt = signal(SignalKind::interrupt()).ok();
    let mut terminate = signal(SignalKind::terminate()).ok();
    tokio::spawn(async move {
        let (raw, name) = tokio::select! {
            () = next(&mut interrupt) => (SIGINT, "Ctrl-C"),
            () = next(&mut terminate) => (SIGTERM, "SIGTERM"),
        };
        output.error(
            &HaulError::new(ErrorCode::Interrupted, format!("stopped by {name}")).with_fix(
                "Run the command again. A sync commits each stream on its own, \
                 so streams that finished are kept and the rest resume from their cursors.",
            ),
        );
        // Restores the default action and raises the signal again, so haul
        // ends the way an unhandled signal would, without running exit
        // handlers while other threads are mid-write.
        let _ = signal_hook::low_level::emulate_default_handler(raw);
        #[expect(clippy::exit, reason = "only reached if the signal did not end the process")]
        std::process::exit(i32::from(haul_core::error::exit::INTERRUPTED));
    });
}

/// Elsewhere the default Ctrl-C handling stays in place.
#[cfg(not(unix))]
pub fn watch(_output: Output) {}
