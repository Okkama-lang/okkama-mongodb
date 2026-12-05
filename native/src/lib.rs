//! `mongodb/native`: the ABI-1 surface of okkama-mongodb.
//!
//! Everything that talks to the server is `#[native(blocking)]`: it runs on
//! Okkama's blocking pool, never on the VM thread, and takes the call's
//! cancellation flag (`cancel: &Cancel`, Okkama #1257). The core drives the
//! driver's future on the extension's own Tokio runtime and drops it as soon
//! as the flag is set (see `mongodb_core::wait`).
//!
//! BSON crosses the boundary as columns (`mongodb_core::flat`): a request is
//! `kinds`, `a`, `b`, `names`, `texts`, `floats` and `blobs` in preorder; a
//! reply is a `Reply` state whose columns the Okkama side reads in
//! breadth-first order (`reply_ints` interleaves kind, a and b). Failures of operations are reply
//! documents (`{error: {...}}`), so that partial results and labels survive;
//! only failures to create a state are `NativeFailure`s.

// A Failure carries labels, write errors and partial results for the Okkama
// side; it is built only on the failure path, so its size does not matter
// (as in mongodb_core).
#![allow(clippy::result_large_err)]

use mongodb_core::{Batch, Cursor as CoreCursor, Failure as CoreFailure, Flat, Limit, Mongo, Session as CoreSession};
use okkama_ext::{Cancel, Failure, Shared, extension, native, state};

/// A client: the driver's connection pool and monitors.
#[state(shared)]
pub struct Client(Mongo);

/// An explicit session.
#[state(shared)]
pub struct Session(CoreSession);

/// A server cursor.
#[state(shared)]
pub struct Cursor(CoreCursor);

/// One reply: a document as columns, and perhaps a cursor to take.
#[state]
pub struct Reply {
    flat: Flat,
    cursor: Option<CoreCursor>,
}

#[allow(clippy::too_many_arguments)]
fn columns(
    kinds: Vec<i64>,
    a: Vec<i64>,
    b: Vec<i64>,
    names: Vec<String>,
    texts: Vec<String>,
    floats: Vec<f64>,
    blobs: Vec<Vec<u8>>,
) -> Flat {
    // Columns of different lengths are refused by the decoder.
    Flat { kinds, a, b, names, texts, floats, blobs }
}

fn reply(result: Result<mongodb_core::Reply, CoreFailure>) -> Reply {
    match result {
        Ok(reply) => Reply { flat: Flat::from_document(&reply.document), cursor: reply.cursor },
        Err(failure) => Reply { flat: Flat::from_document(&failure.to_document()), cursor: None },
    }
}

fn failed(failure: CoreFailure) -> Failure {
    Failure::new(failure.kind.code(), failure.message)
}

/// A client from its settings document and an optional password (UTF-8
/// bytes). Resolves `mongodb+srv` records; does not wait for a server.
#[allow(clippy::too_many_arguments)]
#[native(blocking)]
fn connect(
    kinds: Vec<i64>,
    a: Vec<i64>,
    b: Vec<i64>,
    names: Vec<String>,
    texts: Vec<String>,
    floats: Vec<f64>,
    blobs: Vec<Vec<u8>>,
    password: Option<Vec<u8>>,
    cancel: &Cancel,
) -> Result<Client, Failure> {
    let settings = columns(kinds, a, b, names, texts, floats, blobs).to_document().map_err(failed)?;
    let stop = || cancel.requested();
    Mongo::connect(&settings, password, Limit::new(None, &stop)).map(Client).map_err(failed)
}

/// Runs operation `op` with its request document.
#[allow(clippy::too_many_arguments)]
#[native(blocking)]
fn call(
    client: Shared<Client>,
    op: String,
    kinds: Vec<i64>,
    a: Vec<i64>,
    b: Vec<i64>,
    names: Vec<String>,
    texts: Vec<String>,
    floats: Vec<f64>,
    blobs: Vec<Vec<u8>>,
    cancel: &Cancel,
) -> Reply {
    let stop = || cancel.requested();
    let request = columns(kinds, a, b, names, texts, floats, blobs).to_document();
    reply(request.and_then(|request| mongodb_core::call(&client.0, None, &op, request, &stop)))
}

/// Runs operation `op` through a session.
#[allow(clippy::too_many_arguments)]
#[native(blocking)]
fn call_in(
    session: Shared<Session>,
    op: String,
    kinds: Vec<i64>,
    a: Vec<i64>,
    b: Vec<i64>,
    names: Vec<String>,
    texts: Vec<String>,
    floats: Vec<f64>,
    blobs: Vec<Vec<u8>>,
    cancel: &Cancel,
) -> Reply {
    let stop = || cancel.requested();
    let request = columns(kinds, a, b, names, texts, floats, blobs).to_document();
    reply(request.and_then(|request| mongodb_core::call(session.0.mongo(), Some(&session.0), &op, request, &stop)))
}

/// The reply's kinds, a and b, interleaved, breadth first.
#[native]
fn reply_ints(reply: &Reply) -> Vec<i64> {
    let flat = &reply.flat;
    let mut ints = Vec::with_capacity(flat.len() * 3);
    for at in 0..flat.len() {
        ints.extend([flat.kinds[at], flat.a[at], flat.b[at]]);
    }
    ints
}

#[native]
fn reply_names(reply: &Reply) -> Vec<String> {
    reply.flat.names.clone()
}

#[native]
fn reply_texts(reply: &Reply) -> Vec<String> {
    reply.flat.texts.clone()
}

#[native]
fn reply_floats(reply: &Reply) -> Vec<f64> {
    reply.flat.floats.clone()
}

#[native]
fn reply_blobs(reply: &Reply) -> Vec<Vec<u8>> {
    reply.flat.blobs.clone()
}

/// The reply's cursor, taken out of it. Failures: no_cursor.
#[native]
fn reply_cursor(reply: &mut Reply) -> Result<Cursor, Failure> {
    reply.cursor.take().map(Cursor).ok_or_else(|| Failure::new("no_cursor", "this reply has no cursor"))
}

/// Releases the reply; a cursor still in it is closed (killCursors).
#[native]
fn reply_release(reply: Reply) {
    if let Some(cursor) = reply.cursor {
        cursor.close();
    }
}

/// Up to `max` documents: `{documents, exhausted}` or `{error}`.
#[native(blocking)]
fn cursor_next(cursor: Shared<Cursor>, max: i64, cancel: &Cancel) -> Reply {
    let stop = || cancel.requested();
    let limit = Limit::new(cursor.0.timeout(), &stop);
    let max = usize::try_from(max).unwrap_or(1).clamp(1, 1 << 20);
    let batch = cursor.0.next_batch(max, limit).map(|Batch { documents, exhausted }| mongodb_core::Reply {
        document: mongodb_core::mongodb::bson::doc! { "documents": documents, "exhausted": exhausted },
        cursor: None,
    });
    reply(batch)
}

/// Closes the cursor (killCursors unless exhausted) and releases the handle.
#[native(release)]
fn cursor_close(cursor: Shared<Cursor>) {
    cursor.0.close();
}

/// A session; request `{causal_consistency}`.
#[allow(clippy::too_many_arguments)]
#[native(blocking)]
fn session_start(
    client: Shared<Client>,
    kinds: Vec<i64>,
    a: Vec<i64>,
    b: Vec<i64>,
    names: Vec<String>,
    texts: Vec<String>,
    floats: Vec<f64>,
    blobs: Vec<Vec<u8>>,
    cancel: &Cancel,
) -> Result<Session, Failure> {
    let stop = || cancel.requested();
    let request = columns(kinds, a, b, names, texts, floats, blobs).to_document().map_err(failed)?;
    let limit = Limit::new(client.0.policy().operation_timeout, &stop);
    CoreSession::start(&client.0, request, limit).map(Session).map_err(failed)
}

/// Starts a transaction; request `{write_concern, read_concern,
/// read_preference, max_commit_time_ms}`. `{}` or `{error}`.
#[allow(clippy::too_many_arguments)]
#[native(blocking)]
fn transaction_start(
    session: Shared<Session>,
    kinds: Vec<i64>,
    a: Vec<i64>,
    b: Vec<i64>,
    names: Vec<String>,
    texts: Vec<String>,
    floats: Vec<f64>,
    blobs: Vec<Vec<u8>>,
    cancel: &Cancel,
) -> Reply {
    let stop = || cancel.requested();
    let limit = Limit::new(session.0.mongo().policy().operation_timeout, &stop);
    let result = columns(kinds, a, b, names, texts, floats, blobs).to_document().and_then(|request| {
        session
            .0
            .start_transaction(request, limit)
            .map(|()| mongodb_core::Reply { document: Default::default(), cursor: None })
    });
    reply(result)
}

/// Commits the transaction: `{}` or `{error}`.
#[native(blocking)]
fn transaction_commit(session: Shared<Session>, cancel: &Cancel) -> Reply {
    let stop = || cancel.requested();
    let limit = Limit::new(session.0.mongo().policy().operation_timeout, &stop);
    reply(session.0.commit(limit).map(|()| mongodb_core::Reply { document: Default::default(), cursor: None }))
}

/// Aborts the transaction: `{}` or `{error}`.
#[native(blocking)]
fn transaction_abort(session: Shared<Session>, cancel: &Cancel) -> Reply {
    let stop = || cancel.requested();
    let limit = Limit::new(session.0.mongo().policy().operation_timeout, &stop);
    reply(session.0.abort(limit).map(|()| mongodb_core::Reply { document: Default::default(), cursor: None }))
}

/// Whether a transaction is open in the session.
#[native]
fn session_in_transaction(session: &Session) -> bool {
    session.0.in_transaction()
}

/// How many of the session's transactions were aborted because an operation
/// in them was cancelled or timed out.
#[native]
fn session_interrupted(session: &Session) -> i64 {
    i64::try_from(session.0.interrupted()).unwrap_or(i64::MAX)
}

/// An operation through the session was cancelled, perhaps after its native
/// call returned (the host then discards the reply): poisons the session's
/// open transaction at once, so that commit() cannot apply it without that
/// operation, and aborts it in the background.
#[native]
fn session_cancelled(session: &Session) {
    session.0.after_interruption();
}

/// Ends the session (an open transaction is aborted) and releases the handle.
#[native(release)]
fn session_end(session: Shared<Session>) {
    session.0.end();
}

/// Closes the client, bounded by its close_timeout; later calls fail with
/// closed. Idempotent.
#[native(blocking)]
fn close(client: Shared<Client>) {
    client.0.close();
}

/// Releases the client handle. Without close() first, the driver ends its
/// sessions and closes its connections in the background.
#[native(release)]
fn client_release(client: Shared<Client>) {
    drop(client);
}

/// How many abandoned writes the client stopped on the server.
#[native]
fn client_interrupts(client: &Client) -> i64 {
    i64::try_from(client.0.interrupts()).unwrap_or(i64::MAX)
}

/// The 12 bytes of a new ObjectId (time, process-unique random, counter).
#[native]
fn object_id() -> Vec<u8> {
    mongodb_core::mongodb::bson::oid::ObjectId::new().bytes().to_vec()
}

extension!(
    "mongodb/native",
    [
        connect,
        call,
        call_in,
        reply_ints,
        reply_names,
        reply_texts,
        reply_floats,
        reply_blobs,
        reply_cursor,
        reply_release,
        cursor_next,
        cursor_close,
        session_start,
        transaction_start,
        transaction_commit,
        transaction_abort,
        session_in_transaction,
        session_interrupted,
        session_cancelled,
        session_end,
        close,
        client_release,
        client_interrupts,
        object_id
    ],
    states: [Client, Session, Cursor, Reply]
);
