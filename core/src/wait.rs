//! The extension's own Tokio runtime, and bounded, interruptible waiting on it.
//!
//! The official driver is async. Every operation runs as a future on this
//! crate's runtime (two worker threads, shared by all clients of the
//! process). The calling thread, one of Okkama's blocking-pool threads,
//! drives the operation with `block_on` and races it against the caller's
//! stop request (the host's cancellation flag, read every [`POLL`]) and the
//! deadline. When either wins, the operation's future is dropped: the driver
//! closes a connection that was in the middle of a command instead of
//! returning it to its pool (`ConnectionClosedReason::Dropped`), and a cursor
//! dropped before its end is killed on the server (`killCursors`).
//!
//! The stop predicate is only called on the calling thread and only while
//! [`Limit::run`] runs, as docs/extensions.md requires of `okk_cancel`.

use crate::failure::{Effect, Failure};
use std::future::Future;
use std::sync::OnceLock;
use std::time::{Duration, Instant};
use tokio::runtime::Runtime;

/// How often the stop request is checked while an operation runs.
pub const POLL: Duration = Duration::from_millis(5);

/// The process-wide runtime of the extension.
pub fn runtime() -> &'static Runtime {
    static RUNTIME: OnceLock<Runtime> = OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("okkama-mongodb")
            .enable_all()
            .build()
            .expect("the okkama-mongodb runtime starts")
    })
}

/// The caller's stop request: true once it gave up.
pub type Stop<'a> = &'a (dyn Fn() -> bool + Sync);

/// Never stops.
pub fn never() -> bool {
    false
}

/// A deadline and a stop request for one call.
#[derive(Clone, Copy)]
pub struct Limit<'a> {
    pub deadline: Option<Instant>,
    pub stop: Stop<'a>,
}

impl<'a> Limit<'a> {
    pub fn new(timeout: Option<Duration>, stop: Stop<'a>) -> Limit<'a> {
        Limit { deadline: timeout.map(|t| Instant::now() + t), stop }
    }

    /// Runs `work` on the calling thread until it ends, the stop request is
    /// seen or the deadline passes. In the last two cases `work` is dropped
    /// unfinished and the failure says what may have happened (`effect`).
    pub fn run<T>(
        &self,
        what: &str,
        effect: Effect,
        work: impl Future<Output = Result<T, Failure>>,
    ) -> Result<T, Failure> {
        if (self.stop)() {
            // Nothing was started.
            return Err(Failure::cancelled(what, Effect::Read));
        }
        let stop = self.stop;
        let deadline = self.deadline;
        runtime().block_on(async move {
            let watch = async {
                loop {
                    if stop() {
                        return Failure::cancelled(what, effect);
                    }
                    let now = Instant::now();
                    let pause = match deadline {
                        Some(deadline) if now >= deadline => return Failure::timeout(what, effect),
                        Some(deadline) => (deadline - now).min(POLL),
                        None => POLL,
                    };
                    tokio::time::sleep(pause).await;
                }
            };
            tokio::select! {
                biased;
                result = work => result,
                failure = watch => Err(failure),
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::failure::{FailureKind, Outcome};
    use std::sync::atomic::{AtomicBool, Ordering};

    #[test]
    fn a_deadline_ends_the_wait_and_drops_the_work() {
        static DROPPED: AtomicBool = AtomicBool::new(false);
        struct Guard;
        impl Drop for Guard {
            fn drop(&mut self) {
                DROPPED.store(true, Ordering::SeqCst);
            }
        }
        let started = Instant::now();
        let limit = Limit::new(Some(Duration::from_millis(30)), &never);
        let failure = limit
            .run("sleep", Effect::Write, async {
                let _guard = Guard;
                tokio::time::sleep(Duration::from_secs(5)).await;
                Ok(())
            })
            .unwrap_err();
        assert_eq!(failure.kind, FailureKind::Timeout);
        assert_eq!(failure.outcome, Outcome::Unknown);
        assert!(started.elapsed() < Duration::from_millis(500));
        assert!(DROPPED.load(Ordering::SeqCst));
    }

    #[test]
    fn a_stop_request_ends_the_wait() {
        static STOP: AtomicBool = AtomicBool::new(false);
        let stop = || STOP.load(Ordering::SeqCst);
        std::thread::spawn(|| {
            std::thread::sleep(Duration::from_millis(40));
            STOP.store(true, Ordering::SeqCst);
        });
        let started = Instant::now();
        let failure = Limit::new(None, &stop)
            .run("sleep", Effect::Read, async {
                tokio::time::sleep(Duration::from_secs(5)).await;
                Ok(())
            })
            .unwrap_err();
        assert_eq!(failure.kind, FailureKind::Cancelled);
        assert!(started.elapsed() < Duration::from_millis(500));
    }

    #[test]
    fn a_stop_before_the_start_runs_nothing() {
        static RAN: AtomicBool = AtomicBool::new(false);
        let failure = Limit::new(None, &|| true)
            .run("x", Effect::Write, async {
                RAN.store(true, Ordering::SeqCst);
                Ok(())
            })
            .unwrap_err();
        assert_eq!(failure.outcome, Outcome::NotApplied);
        assert!(!RAN.load(Ordering::SeqCst));
    }

    #[test]
    fn finished_work_returns_its_value() {
        assert_eq!(
            Limit::new(Some(Duration::from_secs(5)), &never).run("x", Effect::Read, async { Ok(4) }).unwrap(),
            4
        );
    }
}
