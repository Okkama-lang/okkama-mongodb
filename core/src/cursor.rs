//! Server cursors of find, aggregate and listIndexes.
//!
//! A cursor is read in batches. It ends in one of three ways, and in each the
//! server-side cursor is gone afterwards:
//!
//! - it is read to the end (the server closes an exhausted cursor itself);
//! - `close` (or the release of its native handle) drops the driver cursor,
//!   and the driver sends `killCursors` from its runtime;
//! - a read is cancelled, times out or fails: the driver cursor is dropped
//!   at once (a `getMore` in flight is abandoned together with its
//!   connection) and `killCursors` is sent; later reads fail with
//!   `cursor_closed`.

use crate::failure::{Effect, Failure};
use crate::session::SessionState;
use crate::wait::Limit;
use mongodb::bson::Document;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::Mutex;

pub(crate) enum Inner {
    Plain(mongodb::Cursor<Document>),
    InSession(mongodb::SessionCursor<Document>, Arc<Mutex<SessionState>>),
    Done,
}

pub struct Cursor {
    inner: Mutex<Inner>,
    /// Set by `close`; a read running at that moment ends the cursor when it
    /// finishes.
    closing: AtomicBool,
    server_messages: bool,
    timeout: Option<std::time::Duration>,
}

/// One batch: the documents and whether the cursor has ended.
#[derive(Debug, Default)]
pub struct Batch {
    pub documents: Vec<Document>,
    pub exhausted: bool,
}

impl Cursor {
    pub(crate) fn new(inner: Inner, server_messages: bool, timeout: Option<std::time::Duration>) -> Cursor {
        Cursor { inner: Mutex::new(inner), closing: AtomicBool::new(false), server_messages, timeout }
    }

    /// The client's operation_timeout, the deadline of each batch.
    pub fn timeout(&self) -> Option<std::time::Duration> {
        self.timeout
    }

    /// Up to `max` documents (at least one unless the cursor ended). Reads
    /// buffered documents first and asks the server for more (`getMore`) when
    /// the buffer is empty.
    pub fn next_batch(&self, max: usize, limit: Limit) -> Result<Batch, Failure> {
        let max = max.max(1);
        let messages = self.server_messages;
        let result = limit.run("cursor", Effect::Read, async {
            let mut inner = self.inner.lock().await;
            if self.closing.load(Ordering::SeqCst) {
                *inner = Inner::Done;
            }
            let mut batch = Batch::default();
            let outcome: Result<(), Failure> = async {
                while batch.documents.len() < max {
                    let more = match &mut *inner {
                        Inner::Done => {
                            if batch.documents.is_empty() && !batch.exhausted {
                                return Err(Failure::cursor_closed());
                            }
                            false
                        }
                        Inner::Plain(cursor) => {
                            let more = cursor.advance().await.map_err(|e| read_failure(&e, messages))?;
                            if more {
                                batch.documents.push(current(cursor.current())?);
                            }
                            more
                        }
                        Inner::InSession(cursor, session) => {
                            let mut state = session.lock().await;
                            let session = state.session.as_mut().ok_or_else(|| Failure::closed("cursor"))?;
                            let more = cursor.advance(session).await.map_err(|e| read_failure(&e, messages))?;
                            if more {
                                batch.documents.push(current(cursor.current())?);
                            }
                            more
                        }
                    };
                    if !more {
                        batch.exhausted = true;
                        // An exhausted cursor holds nothing on the server.
                        *inner = Inner::Done;
                        break;
                    }
                }
                Ok(())
            }
            .await;
            if self.closing.load(Ordering::SeqCst) {
                *inner = Inner::Done;
            }
            match outcome {
                Ok(()) => Ok(batch),
                Err(failure) => {
                    // A failed cursor is not read again: drop it (killCursors).
                    *inner = Inner::Done;
                    Err(failure)
                }
            }
        });
        if result.is_err() {
            // Cancelled or timed out while the lock was held: the future, and
            // with it the guard, is gone; end the cursor now.
            self.close();
        }
        result
    }

    /// Ends the cursor; the driver kills it on the server unless it was
    /// exhausted. Idempotent and immediate: a read running at this moment
    /// ends the cursor when it finishes.
    pub fn close(&self) {
        self.closing.store(true, Ordering::SeqCst);
        if let Ok(mut inner) = self.inner.try_lock() {
            let old = std::mem::replace(&mut *inner, Inner::Done);
            // Dropping the driver cursor hands killCursors to its runtime.
            let _entered = crate::wait::runtime().enter();
            drop(old);
        }
    }

    pub fn is_closed(&self) -> bool {
        matches!(self.inner.try_lock().as_deref(), Ok(Inner::Done))
    }
}

fn current(raw: &mongodb::bson::RawDocument) -> Result<Document, Failure> {
    Document::try_from(raw).map_err(|_| {
        Failure::new(
            crate::failure::FailureKind::Internal,
            crate::failure::Outcome::NotApplied,
            "cursor: a document could not be read (invalid UTF-8?)",
        )
    })
}

fn read_failure(error: &mongodb::error::Error, messages: bool) -> Failure {
    Failure::from_driver("cursor", error, Effect::Read, messages)
}

impl Drop for Cursor {
    fn drop(&mut self) {
        let _entered = crate::wait::runtime().enter();
        let inner = std::mem::replace(self.inner.get_mut(), Inner::Done);
        drop(inner);
    }
}
