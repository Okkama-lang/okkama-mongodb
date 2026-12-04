//! Explicit sessions and transactions.
//!
//! A session is the driver's `ClientSession` behind an async lock, so one
//! operation at a time uses it (the driver requires `&mut`). Transactions are
//! explicit: `start_transaction`, then operations through the session, then
//! `commit` or `abort`. The package never runs the driver's
//! `with_transaction` retry loop, which would run the program's work again
//! after a `TransientTransactionError`.
//!
//! When an operation inside a transaction is cancelled or times out, its
//! future is dropped and the transaction is poisoned: a mark is set before the
//! call returns, and the transaction is aborted in the background (a
//! transaction's writes become visible only on commit, so aborting makes the
//! outcome definite: nothing of it is applied). The mark does not depend on
//! the background abort having run: whichever call takes the session next
//! sees it. `commit` of a poisoned transaction aborts it (if the background
//! abort has not yet) and fails with `transaction`, outcome `not_applied`;
//! operations through the session fail the same way, instead of running
//! outside the aborted transaction. `abort` or `start_transaction` clears the
//! poison. A cancelled or timed-out `commit` is left alone: its outcome is
//! unknown, and the program decides whether to call `commit` again (MongoDB
//! commits are idempotent) or not.

use crate::client::{Mongo, read_concern, read_preference, write_concern};
use crate::failure::{Effect, Failure, FailureKind, Outcome};
use crate::request::Request;
use crate::wait::{Limit, runtime};
use mongodb::ClientSession;
use mongodb::bson::Document;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::Mutex;

pub(crate) struct SessionState {
    pub(crate) session: Option<ClientSession>,
    /// A transaction was started and not yet committed or aborted.
    pub(crate) transaction: bool,
    /// How many transactions were aborted because an operation in them was
    /// cancelled or timed out.
    pub(crate) interrupted: u64,
    /// The transaction (open or already aborted) was poisoned by a cancelled
    /// or timed-out operation: it is never committed, and the session refuses
    /// operations until `abort` or `start_transaction`.
    pub(crate) poisoned: bool,
}

impl SessionState {
    /// Takes the session's interruption mark: if a transaction is open, it is
    /// poisoned from now on. Called by every call that takes the session.
    pub(crate) fn take_mark(&mut self, mark: &AtomicBool) {
        if mark.swap(false, Ordering::SeqCst) && self.transaction {
            self.poisoned = true;
        }
    }

    /// Aborts a poisoned transaction that is still open, waiting at most
    /// `bound` for the server. The driver marks its transaction aborted
    /// before it sends `abortTransaction`, so even an abort cut short leaves
    /// nothing that could be committed; the server ends the transaction at
    /// its lifetime limit then.
    pub(crate) async fn finish_poisoned(&mut self, bound: Duration) {
        if !(self.poisoned && self.transaction) {
            return;
        }
        self.transaction = false;
        self.interrupted += 1;
        if let Some(session) = self.session.as_mut() {
            let _ = tokio::time::timeout(bound, session.abort_transaction()).await;
        }
    }
}

/// The failure of `what` in a poisoned transaction.
pub(crate) fn poisoned(what: &str) -> Failure {
    Failure::new(
        FailureKind::Transaction,
        Outcome::NotApplied,
        format!(
            "{what}: an operation of this transaction was cancelled or timed out, so the transaction was aborted \
             and nothing of it is applied; call abort() or start a new transaction"
        ),
    )
}

#[derive(Clone)]
pub struct Session {
    pub(crate) mongo: Mongo,
    pub(crate) state: Arc<Mutex<SessionState>>,
    /// Set (without the lock) when an operation of the session was cancelled
    /// or timed out; the next call that takes the session poisons an open
    /// transaction (`SessionState::take_mark`).
    pub(crate) mark: Arc<AtomicBool>,
    /// Test hook: while set, background aborts of this session wait.
    hold: Arc<AtomicBool>,
}

impl Session {
    pub fn start(mongo: &Mongo, request: Document, limit: Limit) -> Result<Session, Failure> {
        mongo.open("session")?;
        let request = Request::new(request);
        let causal = request.boolean("causal_consistency")?.unwrap_or(true);
        let client = mongo.client.clone();
        let session = limit.run("session", Effect::Read, async move {
            client
                .start_session()
                .causal_consistency(causal)
                .await
                .map_err(|e| Failure::from_driver("session", &e, Effect::Read, false))
        })?;
        Ok(Session {
            mongo: mongo.clone(),
            state: Arc::new(Mutex::new(SessionState {
                session: Some(session),
                transaction: false,
                interrupted: 0,
                poisoned: false,
            })),
            mark: Arc::new(AtomicBool::new(false)),
            hold: Arc::new(AtomicBool::new(false)),
        })
    }

    pub fn mongo(&self) -> &Mongo {
        &self.mongo
    }

    /// Whether a transaction is open (started, not committed or aborted).
    pub fn in_transaction(&self) -> bool {
        self.state.try_lock().map(|state| state.transaction).unwrap_or(true)
    }

    /// How many transactions were aborted because an operation in them was
    /// cancelled or timed out.
    pub fn interrupted(&self) -> u64 {
        self.state.try_lock().map(|state| state.interrupted).unwrap_or(0)
    }

    /// After an operation of this session was cancelled or timed out (also
    /// when the cancellation came after the native call returned): marks the
    /// session at once, so that an open transaction is poisoned whatever call
    /// takes the session next, and aborts it in the background, bounded.
    pub fn after_interruption(&self) {
        self.mark.store(true, Ordering::SeqCst);
        let state = self.state.clone();
        let mark = self.mark.clone();
        let hold = self.hold.clone();
        let bound = self.mongo.policy.abort_timeout;
        runtime().spawn(async move {
            let held = Instant::now();
            while hold.load(Ordering::SeqCst) && held.elapsed() < Duration::from_secs(10) {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            let mut state = state.lock_owned().await;
            state.take_mark(&mark);
            state.finish_poisoned(bound).await;
        });
    }

    /// Test hook: while `hold` is true, background aborts of this session
    /// wait (at most 10 s) before they take the session, so that a test can
    /// call `commit` first.
    #[doc(hidden)]
    pub fn hold_background_aborts(&self, hold: bool) {
        self.hold.store(hold, Ordering::SeqCst);
    }

    pub fn start_transaction(&self, request: Document, limit: Limit) -> Result<(), Failure> {
        self.mongo.open("start_transaction")?;
        let request = Request::new(request);
        let concern = request.optional_document("write_concern")?.map(|d| write_concern(&d)).transpose()?;
        let level = request.optional_text("read_concern")?.map(|l| read_concern(&l)).transpose()?;
        let preference = request.optional_text("read_preference")?.map(|m| read_preference(&m)).transpose()?;
        let commit_time = request.count("max_commit_time_ms")?.map(Duration::from_millis);
        let state = self.state.clone();
        let mark = self.mark.clone();
        let bound = self.mongo.policy.abort_timeout;
        limit.run("start_transaction", Effect::Read, async move {
            let mut state = state.lock().await;
            // A poisoned transaction ends here: aborted if it is still open.
            state.take_mark(&mark);
            state.finish_poisoned(bound).await;
            state.poisoned = false;
            let open = state.transaction;
            let session = state.session.as_mut().ok_or_else(|| Failure::closed("start_transaction"))?;
            if open {
                return Err(Failure::new(
                    FailureKind::Transaction,
                    Outcome::NotApplied,
                    "start_transaction: a transaction is already open in this session",
                ));
            }
            let mut start = session.start_transaction();
            if let Some(concern) = concern {
                start = start.write_concern(concern);
            }
            if let Some(level) = level {
                start = start.read_concern(level);
            }
            if let Some(preference) = preference {
                start = start.selection_criteria(preference);
            }
            if let Some(time) = commit_time {
                start = start.max_commit_time(time);
            }
            start.await.map_err(|e| Failure::from_driver("start_transaction", &e, Effect::Read, false))?;
            state.transaction = true;
            Ok(())
        })
    }

    /// Commits. A network failure, timeout or cancellation leaves the outcome
    /// unknown (`UnknownTransactionCommitResult`); nothing is resent.
    pub fn commit(&self, limit: Limit) -> Result<(), Failure> {
        self.mongo.open("commit")?;
        let state = self.state.clone();
        let mark = self.mark.clone();
        let bound = self.mongo.policy.abort_timeout;
        let messages = self.mongo.policy.server_messages;
        limit.run("commit", Effect::WriteMany, async move {
            let mut state = state.lock().await;
            // A poisoned transaction is never committed, whether or not the
            // background abort has run yet.
            state.take_mark(&mark);
            if state.poisoned {
                state.finish_poisoned(bound).await;
                return Err(poisoned("commit"));
            }
            let session = state.session.as_mut().ok_or_else(|| Failure::closed("commit"))?;
            let result = session.commit_transaction().await;
            match result {
                Ok(()) => {
                    state.transaction = false;
                    Ok(())
                }
                Err(error) => {
                    let mut failure = Failure::from_driver("commit", &error, Effect::WriteMany, messages);
                    if failure.kind == FailureKind::Server
                        && !failure.has_label("UnknownTransactionCommitResult")
                        && failure.outcome == Outcome::Unknown
                    {
                        // A command error without the unknown-result label:
                        // the server refused the commit, nothing applied.
                        failure.outcome = Outcome::NotApplied;
                    }
                    if failure.has_label("TransientTransactionError") || failure.outcome == Outcome::NotApplied {
                        state.transaction = false;
                    }
                    Err(failure)
                }
            }
        })
    }

    pub fn abort(&self, limit: Limit) -> Result<(), Failure> {
        self.mongo.open("abort")?;
        let state = self.state.clone();
        let mark = self.mark.clone();
        let bound = self.mongo.policy.abort_timeout;
        limit.run("abort", Effect::Write, async move {
            let mut state = state.lock().await;
            state.take_mark(&mark);
            if state.poisoned {
                // Aborted already, or now: the program's abort succeeds.
                state.finish_poisoned(bound).await;
                state.poisoned = false;
                return Ok(());
            }
            let session = state.session.as_mut().ok_or_else(|| Failure::closed("abort"))?;
            let result = session.abort_transaction().await;
            state.transaction = false;
            result.map_err(|e| Failure::from_driver("abort", &e, Effect::Write, false))
        })
    }

    /// Ends the session: an open transaction is aborted by the driver when
    /// the session is returned (in the background). Idempotent.
    pub fn end(&self) {
        let state = self.state.clone();
        runtime().spawn(async move {
            let mut state = state.lock().await;
            state.transaction = false;
            drop(state.session.take());
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn state(transaction: bool) -> SessionState {
        SessionState { session: None, transaction, interrupted: 0, poisoned: false }
    }

    #[test]
    fn a_mark_poisons_only_an_open_transaction() {
        let mark = AtomicBool::new(true);
        let mut idle = state(false);
        idle.take_mark(&mark);
        assert!(!idle.poisoned);
        assert!(!mark.load(Ordering::SeqCst), "the mark is taken");
        let mut open = state(true);
        open.take_mark(&mark);
        assert!(!open.poisoned, "no mark, no poison");
        mark.store(true, Ordering::SeqCst);
        open.take_mark(&mark);
        assert!(open.poisoned);
    }

    #[test]
    fn a_poisoned_transaction_is_aborted_once_and_stays_poisoned() {
        let mut open = state(true);
        open.poisoned = true;
        runtime().block_on(open.finish_poisoned(Duration::from_millis(10)));
        assert!(!open.transaction);
        assert_eq!(open.interrupted, 1);
        assert!(open.poisoned, "until abort or a new transaction");
        runtime().block_on(open.finish_poisoned(Duration::from_millis(10)));
        assert_eq!(open.interrupted, 1);
        let mut clean = state(true);
        runtime().block_on(clean.finish_poisoned(Duration::from_millis(10)));
        assert!(clean.transaction, "a transaction that is not poisoned is left alone");
        let failure = poisoned("commit");
        assert_eq!((failure.kind, failure.outcome), (FailureKind::Transaction, Outcome::NotApplied));
    }
}
