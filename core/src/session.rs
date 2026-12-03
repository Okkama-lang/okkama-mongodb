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
//! future is dropped and the transaction is aborted in the background (a
//! transaction's writes become visible only on commit, so aborting makes the
//! outcome definite: nothing of it is applied). A cancelled or timed-out
//! `commit` is left alone: its outcome is unknown, and the program decides
//! whether to call `commit` again (MongoDB commits are idempotent) or not.

use crate::client::{Mongo, read_concern, read_preference, write_concern};
use crate::failure::{Effect, Failure, FailureKind, Outcome};
use crate::request::Request;
use crate::wait::{Limit, runtime};
use mongodb::ClientSession;
use mongodb::bson::Document;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;

pub(crate) struct SessionState {
    pub(crate) session: Option<ClientSession>,
    /// A transaction was started and not yet committed or aborted.
    pub(crate) transaction: bool,
    /// How many transactions were aborted in the background.
    pub(crate) interrupted: u64,
}

#[derive(Clone)]
pub struct Session {
    pub(crate) mongo: Mongo,
    pub(crate) state: Arc<Mutex<SessionState>>,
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
            state: Arc::new(Mutex::new(SessionState { session: Some(session), transaction: false, interrupted: 0 })),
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

    /// After an operation of this session was cancelled or timed out: if a
    /// transaction is open, abort it in the background, bounded.
    pub(crate) fn after_interruption(&self) {
        let state = self.state.clone();
        let bound = self.mongo.policy.abort_timeout;
        runtime().spawn(async move {
            let mut state = state.lock_owned().await;
            if !state.transaction {
                return;
            }
            state.transaction = false;
            state.interrupted += 1;
            if let Some(session) = state.session.as_mut() {
                let _ = tokio::time::timeout(bound, session.abort_transaction()).await;
            }
        });
    }

    pub fn start_transaction(&self, request: Document, limit: Limit) -> Result<(), Failure> {
        self.mongo.open("start_transaction")?;
        let request = Request::new(request);
        let concern = request.optional_document("write_concern")?.map(|d| write_concern(&d)).transpose()?;
        let level = request.optional_text("read_concern")?.map(|l| read_concern(&l)).transpose()?;
        let preference = request.optional_text("read_preference")?.map(|m| read_preference(&m)).transpose()?;
        let commit_time = request.count("max_commit_time_ms")?.map(Duration::from_millis);
        let state = self.state.clone();
        limit.run("start_transaction", Effect::Read, async move {
            let mut state = state.lock().await;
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
        let messages = self.mongo.policy.server_messages;
        limit.run("commit", Effect::WriteMany, async move {
            let mut state = state.lock().await;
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
        limit.run("abort", Effect::Write, async move {
            let mut state = state.lock().await;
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
