//! Live tests against the test deployment of scripts/mongo-up.sh: a
//! single-node replica set with authentication and TLS, and (optionally) a
//! standalone server. Without a server the tests pass vacuously, unless
//! MONGODB_TEST_REQUIRED=1 makes that a failure.
//!
//! Settings: MONGODB_TEST_HOST (127.0.0.1), MONGODB_TEST_PORT (37017),
//! MONGODB_TEST_PASSWORD (the test-only default of scripts/mongo-up.sh),
//! MONGODB_TEST_CERTS (.test/certs), MONGODB_TEST_STANDALONE_PORT (37018,
//! checked only when MONGODB_TEST_STANDALONE=1).

#![allow(clippy::result_large_err)]

use mongodb_core::failure::{FailureKind, Outcome};
use mongodb_core::mongodb::bson::{
    Binary, Bson, Decimal128, Document, JavaScriptCodeWithScope, RawDocumentBuf, Regex, Timestamp, doc, oid::ObjectId,
    spec::BinarySubtype,
};
use mongodb_core::{Cursor, Failure, Flat, Limit, Mongo, Session, call, never};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

fn env(key: &str, default: &str) -> String {
    std::env::var(key).unwrap_or_else(|_| default.to_owned())
}

fn host() -> String {
    env("MONGODB_TEST_HOST", "127.0.0.1")
}

fn port() -> String {
    env("MONGODB_TEST_PORT", "37017")
}

fn password() -> String {
    env("MONGODB_TEST_PASSWORD", "okkama-test-only")
}

fn certs() -> String {
    std::env::var("MONGODB_TEST_CERTS").unwrap_or_else(|_| format!("{}/../.test/certs", env!("CARGO_MANIFEST_DIR")))
}

fn uri() -> String {
    format!("mongodb://{}:{}/?replicaSet=rs0", host(), port())
}

/// Whether the server is there; panics when it must be.
fn available() -> bool {
    static UP: OnceLock<bool> = OnceLock::new();
    *UP.get_or_init(|| {
        let up = std::net::TcpStream::connect_timeout(
            &format!("{}:{}", host(), port()).parse().unwrap(),
            Duration::from_secs(2),
        )
        .is_ok();
        if !up && std::env::var("MONGODB_TEST_REQUIRED").as_deref() == Ok("1") {
            panic!("MONGODB_TEST_REQUIRED=1 but no server on {}:{}", host(), port());
        }
        up
    })
}

fn settings(extra: Document) -> Document {
    let mut settings = doc! {
        "uri": uri(),
        "user": "okkama",
        "source": "admin",
        "server_selection_timeout_ms": 5000_i64,
        "connect_timeout_ms": 5000_i64,
        "app_name": "okkama-mongodb-live",
    };
    settings.extend(extra);
    settings
}

fn open(extra: Document) -> Result<Mongo, Failure> {
    let limit = Limit::new(Some(Duration::from_secs(10)), &never);
    Mongo::connect(&settings(extra), Some(password().into_bytes()), limit)
}

fn client() -> Mongo {
    open(doc! {}).expect("connect")
}

fn run(mongo: &Mongo, op: &str, request: Document) -> Result<Document, Failure> {
    call(mongo, None, op, request, &never).map(|reply| reply.document)
}

fn run_in(mongo: &Mongo, session: &Session, op: &str, request: Document) -> Result<Document, Failure> {
    call(mongo, Some(session), op, request, &never).map(|reply| reply.document)
}

fn cursor(mongo: &Mongo, session: Option<&Session>, op: &str, request: Document) -> Cursor {
    call(mongo, session, op, request, &never).expect(op).cursor.expect("a cursor")
}

fn read_all(cursor: &Cursor) -> Vec<Document> {
    let mut all = Vec::new();
    loop {
        let batch = cursor.next_batch(100, Limit::new(None, &never)).expect("batch");
        all.extend(batch.documents);
        if batch.exhausted {
            return all;
        }
    }
}

/// A fresh collection name per test.
fn fresh(prefix: &str) -> String {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    format!("{prefix}_{}_{}", std::process::id(), NEXT.fetch_add(1, Ordering::SeqCst))
}

fn ns(collection: &str) -> Document {
    doc! { "db": "okkama_test", "collection": collection }
}

fn with(mut base: Document, extra: Document) -> Document {
    base.extend(extra);
    base
}

fn bytes(document: &Document) -> Vec<u8> {
    RawDocumentBuf::try_from(document).unwrap().into_bytes()
}

/// Server-side operations and cursors that carry `comment`.
fn current_ops(mongo: &Mongo, comment: &str) -> (usize, usize) {
    let reply = run(
        mongo,
        "command",
        doc! { "db": "admin", "command": {
            "aggregate": 1,
            "pipeline": [
                { "$currentOp": { "allUsers": true, "idleCursors": true } },
                { "$match": { "$or": [
                    { "command.comment": comment },
                    { "cursor.originatingCommand.comment": comment },
                    { "originatingCommand.comment": comment },
                ] } },
            ],
            "cursor": {},
        } },
    )
    .expect("currentOp");
    let batch = reply.get_document("reply").unwrap().get_document("cursor").unwrap().get_array("firstBatch").unwrap();
    let idle =
        batch.iter().filter(|op| op.as_document().and_then(|d| d.get_str("type").ok()) == Some("idleCursor")).count();
    (batch.len() - idle, idle)
}

fn wait_until(what: &str, bound: Duration, mut check: impl FnMut() -> bool) -> Duration {
    let started = Instant::now();
    while !check() {
        assert!(started.elapsed() < bound, "{what}: not within {bound:?}");
        std::thread::sleep(Duration::from_millis(10));
    }
    started.elapsed()
}

#[test]
fn every_bson_type_round_trips_through_the_server() {
    if !available() {
        return;
    }
    let mongo = client();
    let collection = fresh("types");
    let original = doc! {
        "_id": ObjectId::from_bytes([1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12]),
        "double": 1.5,
        "negative_zero": -0.0,
        "nan": f64::NAN,
        "inf": f64::INFINITY,
        "ninf": f64::NEG_INFINITY,
        "string": "café ☕",
        "document": { "inner": { "deep": [1_i32, { "x": "y" }] } },
        "array": [1_i32, 2_i64, "three", [], {}],
        "binary": Binary { subtype: BinarySubtype::Generic, bytes: vec![0, 255, 7] },
        "uuid": Binary { subtype: BinarySubtype::Uuid, bytes: vec![9; 16] },
        "user_defined": Binary { subtype: BinarySubtype::UserDefined(0x80), bytes: vec![1] },
        "yes": true,
        "when": mongodb_core::mongodb::bson::DateTime::from_millis(1_700_000_000_123),
        "before_epoch": mongodb_core::mongodb::bson::DateTime::from_millis(-1),
        "null": Bson::Null,
        "regex": Regex { pattern: "^a.c$".to_owned().try_into().unwrap(), options: "i".to_owned().try_into().unwrap() },
        "js": Bson::JavaScriptCode("return 1".into()),
        "scoped": JavaScriptCodeWithScope { code: "x".into(), scope: doc! { "x": 1_i32 } },
        "int32_min": i32::MIN,
        "int32_max": i32::MAX,
        "int64_min": i64::MIN,
        "int64_max": i64::MAX,
        "ts": Timestamp { time: 1_700_000_000, increment: 7 },
        "dec": "1.10".parse::<Decimal128>().unwrap(),
        "dec_big": "-9.999999999999999999999999999999999E+6144".parse::<Decimal128>().unwrap(),
        "dec_nan": "NaN".parse::<Decimal128>().unwrap(),
        "max": Bson::MaxKey,
        "min": Bson::MinKey,
    };
    // Through the request encoding, as the Okkama side sends it.
    let sent = Flat::preorder(&doc! { "document": original.clone() }).to_document().unwrap();
    let inserted = run(&mongo, "insert_one", with(ns(&collection), sent)).unwrap();
    assert_eq!(inserted.get("id"), original.get("_id"));
    let found =
        run(&mongo, "find_one", with(ns(&collection), doc! { "filter": { "_id": original.get("_id").unwrap() } }))
            .unwrap();
    let back = found.get_document("document").unwrap();
    assert_eq!(bytes(back), bytes(&original), "{back:?}");
    // And back through the reply encoding.
    let reply = Flat::from_document(&found).from_bfs().unwrap();
    assert_eq!(bytes(reply.get_document("document").unwrap()), bytes(&original));
    // Widths are kept: int32 is not widened, int64 not narrowed.
    let typed = run(
        &mongo,
        "find_one",
        with(ns(&collection), doc! { "filter": { "int32_max": { "$type": "int" }, "int64_max": { "$type": "long" }, "dec": { "$type": "decimal" } } }),
    )
    .unwrap();
    assert!(typed.contains_key("document"));
    // null and missing differ.
    let null = run(&mongo, "count", with(ns(&collection), doc! { "filter": { "null": { "$type": "null" } } })).unwrap();
    assert_eq!(null.get_i64("count").unwrap(), 1);
    let missing = run(
        &mongo,
        "count",
        with(ns(&collection), doc! { "filter": { "absent": { "$exists": false }, "null": { "$exists": true } } }),
    )
    .unwrap();
    assert_eq!(missing.get_i64("count").unwrap(), 1);
}

#[test]
fn crud_and_counts() {
    if !available() {
        return;
    }
    let mongo = client();
    let c = fresh("crud");
    let ids = run(
        &mongo,
        "insert_many",
        with(ns(&c), doc! { "documents": [{ "name": "Ada", "n": 1_i32 }, { "name": "Grace", "n": 2_i32 }, { "_id": 7_i64, "name": "Edsger", "n": 3_i32 }] }),
    )
    .unwrap();
    let ids = ids.get_array("ids").unwrap();
    assert_eq!(ids.len(), 3);
    assert_eq!(ids[2], Bson::Int64(7));
    assert!(matches!(ids[0], Bson::ObjectId(_)));
    let one = run(&mongo, "find_one", with(ns(&c), doc! { "filter": { "name": "Grace" }, "projection": { "_id": 0 } }))
        .unwrap();
    assert_eq!(one.get_document("document").unwrap(), &doc! { "name": "Grace", "n": 2_i32 });
    let none = run(&mongo, "find_one", with(ns(&c), doc! { "filter": { "name": "nobody" } })).unwrap();
    assert!(!none.contains_key("document"));
    let updated = run(
        &mongo,
        "update_one",
        with(ns(&c), doc! { "filter": { "name": "Ada" }, "update": { "$inc": { "n": 10_i32 } } }),
    )
    .unwrap();
    assert_eq!((updated.get_i64("matched").unwrap(), updated.get_i64("modified").unwrap()), (1, 1));
    let many =
        run(&mongo, "update_many", with(ns(&c), doc! { "filter": {}, "update": [{ "$set": { "seen": true } }] }))
            .unwrap();
    assert_eq!(many.get_i64("modified").unwrap(), 3);
    let upserted = run(
        &mongo,
        "update_one",
        with(ns(&c), doc! { "filter": { "name": "Barbara" }, "update": { "$set": { "n": 4_i32 } }, "upsert": true }),
    )
    .unwrap();
    assert!(upserted.contains_key("upserted_id"));
    let replaced = run(
        &mongo,
        "replace_one",
        with(ns(&c), doc! { "filter": { "_id": 7_i64 }, "replacement": { "name": "Dijkstra" } }),
    )
    .unwrap();
    assert_eq!(replaced.get_i64("modified").unwrap(), 1);
    let after = run(
        &mongo,
        "find_one_and_update",
        with(ns(&c), doc! { "filter": { "name": "Ada" }, "update": { "$inc": { "n": 1_i32 } }, "return_after": true }),
    )
    .unwrap();
    assert_eq!(after.get_document("document").unwrap().get_i32("n").unwrap(), 12);
    // Edsger lost "seen" to the replacement; Barbara came after the update.
    let count = run(&mongo, "count", with(ns(&c), doc! { "filter": { "seen": true } })).unwrap();
    assert_eq!(count.get_i64("count").unwrap(), 2);
    let distinct = run(&mongo, "distinct", with(ns(&c), doc! { "field": "name", "filter": {} })).unwrap();
    assert_eq!(distinct.get_array("values").unwrap().len(), 4);
    let sorted = cursor(
        &mongo,
        None,
        "find",
        with(ns(&c), doc! { "filter": {}, "sort": { "n": -1 }, "limit": 2_i64, "projection": { "n": 1, "_id": 0 } }),
    );
    let top = read_all(&sorted);
    assert_eq!(top.len(), 2);
    assert_eq!(top[0].get_i32("n").unwrap(), 12);
    let grouped = cursor(
        &mongo,
        None,
        "aggregate",
        with(ns(&c), doc! { "pipeline": [{ "$group": { "_id": null, "total": { "$sum": "$n" } } }] }),
    );
    let total = read_all(&grouped);
    assert_eq!(total[0].get_i32("total").unwrap(), 12 + 2 + 4);
    let deleted = run(&mongo, "delete_many", with(ns(&c), doc! { "filter": { "n": { "$lt": 5_i32 } } })).unwrap();
    assert_eq!(deleted.get_i64("deleted").unwrap(), 2);
    let gone = run(&mongo, "find_one_and_delete", with(ns(&c), doc! { "filter": { "name": "Ada" } })).unwrap();
    assert!(gone.contains_key("document"));
    let one_left = run(&mongo, "delete_one", with(ns(&c), doc! { "filter": {} })).unwrap();
    assert_eq!(one_left.get_i64("deleted").unwrap(), 1);
    let names = run(&mongo, "collection_names", doc! { "db": "okkama_test" }).unwrap();
    assert!(names.get_array("names").unwrap().contains(&Bson::String(c.clone())));
    run(&mongo, "drop_collection", ns(&c)).unwrap();
}

#[test]
fn partial_failures_say_what_went_in() {
    if !available() {
        return;
    }
    let mongo = client();
    let c = fresh("partial");
    run(&mongo, "insert_one", with(ns(&c), doc! { "document": { "_id": 2_i32 } })).unwrap();
    let documents = doc! { "documents": [{ "_id": 1_i32 }, { "_id": 2_i32 }, { "_id": 3_i32 }, { "_id": 2_i32 }, { "_id": 4_i32 }] };
    let ordered = run(&mongo, "insert_many", with(ns(&c), documents.clone())).unwrap_err();
    assert_eq!((ordered.kind, ordered.outcome), (FailureKind::Write, Outcome::Partial));
    assert_eq!(ordered.code, 11000);
    assert_eq!(ordered.details.get_array("inserted").unwrap(), &vec![Bson::Int64(0)]);
    let errors = ordered.details.get_array("write_errors").unwrap();
    assert_eq!(errors.len(), 1);
    assert_eq!(errors[0].as_document().unwrap().get_i64("index").unwrap(), 1);
    assert!(!format!("{ordered:?}").contains("dup key"), "server text leaked");
    run(&mongo, "delete_many", with(ns(&c), doc! { "filter": { "_id": { "$ne": 2_i32 } } })).unwrap();
    let unordered = run(&mongo, "insert_many", with(ns(&c), with(documents, doc! { "ordered": false }))).unwrap_err();
    assert_eq!(unordered.details.get_array("inserted").unwrap(), &vec![Bson::Int64(0), Bson::Int64(2), Bson::Int64(4)]);
    assert_eq!(unordered.details.get_array("write_errors").unwrap().len(), 2);
    let count = run(&mongo, "count", ns(&c)).unwrap();
    assert_eq!(count.get_i64("count").unwrap(), 4);
    // A single write error: nothing applied.
    let duplicate = run(&mongo, "insert_one", with(ns(&c), doc! { "document": { "_id": 2_i32 } })).unwrap_err();
    assert_eq!(
        (duplicate.kind, duplicate.outcome, duplicate.code_name.as_str()),
        (FailureKind::Write, Outcome::NotApplied, "")
    );
    assert_eq!(duplicate.details.get_array("ids").unwrap(), &vec![Bson::Int32(2)]);
    // Server text only when asked for.
    let verbose = open(doc! { "server_messages": true }).unwrap();
    let told = run(&verbose, "insert_one", with(ns(&c), doc! { "document": { "_id": 2_i32 } })).unwrap_err();
    assert!(told.server_message.unwrap().contains("dup key"));
}

#[test]
fn bulk_writes_ordered_and_unordered() {
    if !available() {
        return;
    }
    let mongo = client();
    let c = fresh("bulk");
    let ns_doc = ns(&c);
    let w = |kind: &str, extra: Document| with(with(doc! { "kind": kind }, ns_doc.clone()), extra);
    let ok = run(
        &mongo,
        "bulk_write",
        doc! { "writes": [
            w("insert_one", doc! { "document": { "_id": 1_i32, "n": 1_i32 } }),
            w("insert_one", doc! { "document": { "n": 2_i32 } }),
            w("update_one", doc! { "filter": { "_id": 1_i32 }, "update": { "$inc": { "n": 5_i32 } } }),
            w("update_many", doc! { "filter": {}, "update": { "$set": { "b": true } } }),
            w("replace_one", doc! { "filter": { "_id": 9_i32 }, "replacement": { "n": 9_i32 }, "upsert": true }),
            w("delete_one", doc! { "filter": { "n": 2_i32 } }),
        ] },
    )
    .unwrap();
    assert_eq!(
        (
            ok.get_i64("inserted").unwrap(),
            ok.get_i64("matched").unwrap(),
            ok.get_i64("upserted").unwrap(),
            ok.get_i64("deleted").unwrap()
        ),
        (2, 3, 1, 1)
    );
    assert_eq!(ok.get_array("results").unwrap().len(), 6);
    let failing = |ordered: bool| {
        run(
            &mongo,
            "bulk_write",
            doc! { "ordered": ordered, "writes": [
                w("insert_one", doc! { "document": { "_id": 20_i32 } }),
                w("insert_one", doc! { "document": { "_id": 1_i32 } }),
                w("insert_one", doc! { "document": { "_id": 21_i32 } }),
            ] },
        )
        .unwrap_err()
    };
    let ordered = failing(true);
    assert_eq!((ordered.kind, ordered.outcome, ordered.code), (FailureKind::Write, Outcome::Partial, 11000));
    let partial = ordered.details.get_document("partial").unwrap();
    assert_eq!(partial.get_i64("inserted").unwrap(), 1);
    assert_eq!(
        ordered.details.get_array("write_errors").unwrap()[0].as_document().unwrap().get_i64("index").unwrap(),
        1
    );
    let unordered = failing(false);
    assert_eq!(
        unordered.details.get_document("partial").unwrap().get_i64("inserted").unwrap(),
        1,
        "20 exists now; 21 goes in"
    );
    assert_eq!(unordered.details.get_array("write_errors").unwrap().len(), 2);
}

#[test]
fn indexes() {
    if !available() {
        return;
    }
    let mongo = client();
    let c = fresh("idx");
    let name = run(
        &mongo,
        "create_index",
        with(ns(&c), doc! { "keys": { "email": 1_i32 }, "options": { "unique": true, "name": "email_unique" } }),
    )
    .unwrap();
    assert_eq!(name.get_str("name").unwrap(), "email_unique");
    run(
        &mongo,
        "create_index",
        with(ns(&c), doc! { "keys": { "at": 1_i32 }, "options": { "expire_after_seconds": 3600_i64 } }),
    )
    .unwrap();
    let list = run(&mongo, "list_indexes", ns(&c)).unwrap();
    let indexes = list.get_array("indexes").unwrap();
    assert_eq!(indexes.len(), 3);
    let unique =
        indexes.iter().filter_map(Bson::as_document).find(|i| i.get_str("name").ok() == Some("email_unique")).unwrap();
    assert_eq!(unique.get_bool("unique").ok(), Some(true));
    run(&mongo, "insert_one", with(ns(&c), doc! { "document": { "email": "a@example.com" } })).unwrap();
    let dup = run(&mongo, "insert_one", with(ns(&c), doc! { "document": { "email": "a@example.com" } })).unwrap_err();
    assert_eq!(dup.code, 11000);
    run(&mongo, "drop_index", with(ns(&c), doc! { "name": "email_unique" })).unwrap();
    run(&mongo, "insert_one", with(ns(&c), doc! { "document": { "email": "a@example.com" } })).unwrap();
    run(&mongo, "drop_indexes", ns(&c)).unwrap();
    assert_eq!(run(&mongo, "list_indexes", ns(&c)).unwrap().get_array("indexes").unwrap().len(), 1);
}

#[test]
fn transactions_commit_abort_and_conflict() {
    if !available() {
        return;
    }
    let mongo = client();
    let c = fresh("txn");
    run(&mongo, "insert_one", with(ns(&c), doc! { "document": { "_id": "account", "balance": 100_i64 } })).unwrap();
    let limit = || Limit::new(Some(Duration::from_secs(10)), &never);
    let session = Session::start(&mongo, doc! {}, limit()).unwrap();
    session.start_transaction(doc! { "write_concern": { "w": "majority" } }, limit()).unwrap();
    assert!(session.in_transaction());
    run_in(
        &mongo,
        &session,
        "update_one",
        with(ns(&c), doc! { "filter": { "_id": "account" }, "update": { "$inc": { "balance": -30_i64 } } }),
    )
    .unwrap();
    run_in(&mongo, &session, "insert_one", with(ns(&c), doc! { "document": { "_id": "entry", "amount": 30_i64 } }))
        .unwrap();
    // Read your own writes inside, nothing outside.
    let inside = run_in(&mongo, &session, "count", ns(&c)).unwrap();
    assert_eq!(inside.get_i64("count").unwrap(), 2);
    let outside = run(&mongo, "count", ns(&c)).unwrap();
    assert_eq!(outside.get_i64("count").unwrap(), 1);
    let in_txn_cursor =
        cursor(&mongo, Some(&session), "find", with(ns(&c), doc! { "filter": {}, "batch_size": 1_i64 }));
    assert_eq!(read_all(&in_txn_cursor).len(), 2);
    session.commit(limit()).unwrap();
    assert!(!session.in_transaction());
    let balance = run(&mongo, "find_one", with(ns(&c), doc! { "filter": { "_id": "account" } })).unwrap();
    assert_eq!(balance.get_document("document").unwrap().get_i64("balance").unwrap(), 70);

    session.start_transaction(doc! {}, limit()).unwrap();
    run_in(&mongo, &session, "insert_one", with(ns(&c), doc! { "document": { "_id": "rolled back" } })).unwrap();
    session.abort(limit()).unwrap();
    assert_eq!(run(&mongo, "count", ns(&c)).unwrap().get_i64("count").unwrap(), 2);

    // A write conflict: the second writer gets TransientTransactionError and
    // its transaction is over; nothing is retried.
    let other = Session::start(&mongo, doc! {}, limit()).unwrap();
    session.start_transaction(doc! {}, limit()).unwrap();
    other.start_transaction(doc! {}, limit()).unwrap();
    run_in(
        &mongo,
        &session,
        "update_one",
        with(ns(&c), doc! { "filter": { "_id": "account" }, "update": { "$inc": { "balance": 1_i64 } } }),
    )
    .unwrap();
    let conflict = run_in(
        &mongo,
        &other,
        "update_one",
        with(ns(&c), doc! { "filter": { "_id": "account" }, "update": { "$inc": { "balance": 1_i64 } } }),
    )
    .unwrap_err();
    assert_eq!(conflict.code_name, "WriteConflict");
    assert!(conflict.has_label("TransientTransactionError"), "{:?}", conflict.labels);
    other.abort(limit()).unwrap();
    session.commit(limit()).unwrap();
    // Commit after abort is a transaction error, and so is commit in a
    // session that never started one. (Commit after commit is allowed: the
    // program may resend it after an unknown outcome; the server answers
    // with the first result.)
    let aborted = other.commit(limit()).unwrap_err();
    assert_eq!(aborted.kind, FailureKind::Transaction);
    session.commit(limit()).unwrap();
    let fresh_session = Session::start(&mongo, doc! {}, limit()).unwrap();
    assert_eq!(fresh_session.commit(limit()).unwrap_err().kind, FailureKind::Transaction);
    session.end();
    other.end();
}

#[test]
fn a_cancelled_operation_aborts_its_transaction() {
    if !available() {
        return;
    }
    let mongo = client();
    let c = fresh("txncancel");
    run(&mongo, "insert_one", with(ns(&c), doc! { "document": { "_id": 1_i32 } })).unwrap();
    let limit = || Limit::new(Some(Duration::from_secs(10)), &never);
    let session = Session::start(&mongo, doc! {}, limit()).unwrap();
    session.start_transaction(doc! {}, limit()).unwrap();
    run_in(&mongo, &session, "insert_one", with(ns(&c), doc! { "document": { "_id": 2_i32 } })).unwrap();
    static STOP: AtomicBool = AtomicBool::new(false);
    std::thread::spawn(|| {
        std::thread::sleep(Duration::from_millis(150));
        STOP.store(true, Ordering::SeqCst);
    });
    let started = Instant::now();
    let slow = with(ns(&c), doc! { "filter": { "$where": "sleep(3000) || true" } });
    let failure = call(&mongo, Some(&session), "find_one", slow, &|| STOP.load(Ordering::SeqCst)).err().unwrap();
    assert_eq!(failure.kind, FailureKind::Cancelled);
    assert!(started.elapsed() < Duration::from_millis(1000), "{:?}", started.elapsed());
    wait_until("background abort", Duration::from_secs(5), || session.interrupted() == 1);
    assert!(!session.in_transaction());
    let commit = session.commit(limit()).unwrap_err();
    assert_eq!(commit.kind, FailureKind::Transaction);
    assert_eq!(run(&mongo, "count", ns(&c)).unwrap().get_i64("count").unwrap(), 1, "the transaction's insert is gone");
}

#[test]
fn commit_right_after_a_cancelled_write_commits_nothing() {
    if !available() {
        return;
    }
    let mongo = client();
    let c = fresh("txnrace");
    run(&mongo, "insert_one", with(ns(&c), doc! { "document": { "_id": 1_i32 } })).unwrap();
    let limit = || Limit::new(Some(Duration::from_secs(10)), &never);
    let session = Session::start(&mongo, doc! {}, limit()).unwrap();
    session.start_transaction(doc! {}, limit()).unwrap();
    run_in(&mongo, &session, "insert_one", with(ns(&c), doc! { "document": { "_id": 2_i32 } })).unwrap();
    // The background abort waits, so commit takes the session first: the
    // order that a busy runtime can produce.
    session.hold_background_aborts(true);
    // The second write of the transaction is cancelled before it is sent
    // (a Within that ends at the call). A write cancelled in flight is
    // killed on the server, which aborts the transaction itself; one that
    // never left must not let commit apply the first write alone.
    let second = with(ns(&c), doc! { "document": { "_id": 3_i32 } });
    let failure = call(&mongo, Some(&session), "insert_one", second, &|| true).err().unwrap();
    assert_eq!(failure.kind, FailureKind::Cancelled);
    // No waiting for the background abort: commit must not commit.
    let commit = session.commit(limit()).unwrap_err();
    assert_eq!((commit.kind, commit.outcome), (FailureKind::Transaction, Outcome::NotApplied), "{commit:?}");
    assert!(!session.in_transaction());
    // Nor does a later write run outside the aborted transaction.
    let after = run_in(&mongo, &session, "insert_one", with(ns(&c), doc! { "document": { "_id": 4_i32 } }));
    assert_eq!(after.unwrap_err().kind, FailureKind::Transaction);
    assert_eq!(session.commit(limit()).unwrap_err().kind, FailureKind::Transaction, "still poisoned");
    session.hold_background_aborts(false);
    assert_eq!(session.interrupted(), 1);
    let count = run(&mongo, "count", ns(&c)).unwrap().get_i64("count").unwrap();
    assert_eq!(count, 1, "neither the transaction's insert nor the later one is applied");
    // abort() ends the poisoned transaction; the session is usable again.
    session.abort(limit()).unwrap();
    session.start_transaction(doc! {}, limit()).unwrap();
    run_in(&mongo, &session, "insert_one", with(ns(&c), doc! { "document": { "_id": 5_i32 } })).unwrap();
    session.commit(limit()).unwrap();
    assert_eq!(run(&mongo, "count", ns(&c)).unwrap().get_i64("count").unwrap(), 2);
    assert_eq!(session.interrupted(), 1, "the background abort found nothing left to do");
    session.end();
}

#[test]
fn closing_a_cursor_kills_it_on_the_server() {
    if !available() {
        return;
    }
    let mongo = client();
    let c = fresh("cursor");
    let documents: Vec<Bson> = (0..50).map(|i| Bson::Document(doc! { "i": i })).collect();
    run(&mongo, "insert_many", with(ns(&c), doc! { "documents": documents })).unwrap();
    let comment = fresh("close");
    let open = cursor(
        &mongo,
        None,
        "find",
        with(ns(&c), doc! { "filter": {}, "batch_size": 5_i64, "comment": comment.as_str() }),
    );
    let first = open.next_batch(5, Limit::new(None, &never)).unwrap();
    assert_eq!((first.documents.len(), first.exhausted), (5, false));
    assert_eq!(current_ops(&mongo, &comment).1, 1, "one idle cursor on the server");
    open.close();
    let took = wait_until("killCursors", Duration::from_secs(3), || current_ops(&mongo, &comment).1 == 0);
    eprintln!("cursor gone {took:?} after close");
    let after = open.next_batch(5, Limit::new(None, &never)).unwrap_err();
    assert_eq!(after.kind, FailureKind::CursorClosed);
    // Dropping the handle does the same.
    let comment = fresh("drop");
    let dropped = cursor(
        &mongo,
        None,
        "find",
        with(ns(&c), doc! { "filter": {}, "batch_size": 5_i64, "comment": comment.as_str() }),
    );
    dropped.next_batch(1, Limit::new(None, &never)).unwrap();
    assert_eq!(current_ops(&mongo, &comment).1, 1);
    drop(dropped);
    wait_until("killCursors on drop", Duration::from_secs(3), || current_ops(&mongo, &comment).1 == 0);
    // Reading to the end leaves nothing behind either.
    let comment = fresh("end");
    let whole = cursor(
        &mongo,
        None,
        "find",
        with(ns(&c), doc! { "filter": {}, "batch_size": 7_i64, "comment": comment.as_str() }),
    );
    assert_eq!(read_all(&whole).len(), 50);
    assert_eq!(current_ops(&mongo, &comment).1, 0);
}

#[test]
fn a_cancelled_get_more_kills_the_cursor_and_the_operation() {
    if !available() {
        return;
    }
    let mongo = client();
    let c = fresh("getmore");
    let documents: Vec<Bson> = (0..20).map(|i| Bson::Document(doc! { "i": i })).collect();
    run(&mongo, "insert_many", with(ns(&c), doc! { "documents": documents })).unwrap();
    let comment = fresh("slow");
    // Each document costs 200 ms on the server, so a getMore of 5 takes ~1 s.
    let slow = cursor(
        &mongo,
        None,
        "find",
        with(
            ns(&c),
            doc! { "filter": { "$where": "sleep(200) || true" }, "batch_size": 1_i64, "comment": comment.as_str() },
        ),
    );
    let stop = AtomicBool::new(false);
    // The first batch (one document) costs 200 ms.
    let first = slow.next_batch(1, Limit::new(None, &never)).unwrap();
    assert_eq!(first.documents.len(), 1);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            // Cancel once the server shows the getMore running.
            wait_until("getMore visible", Duration::from_secs(5), || current_ops(&mongo, &comment).0 == 1);
            stop.store(true, Ordering::SeqCst);
        });
        let started = Instant::now();
        let stop_fn = || stop.load(Ordering::SeqCst);
        let failure = slow.next_batch(10, Limit::new(None, &stop_fn)).unwrap_err();
        assert_eq!(failure.kind, FailureKind::Cancelled);
        assert!(started.elapsed() < Duration::from_millis(1500), "released after {:?}", started.elapsed());
    });
    let took =
        wait_until("cursor and getMore gone", Duration::from_secs(5), || current_ops(&mongo, &comment) == (0, 0));
    eprintln!("server clean {took:?} after the cancellation");
    assert_eq!(slow.next_batch(1, Limit::new(None, &never)).unwrap_err().kind, FailureKind::CursorClosed);
}

#[test]
fn deadlines_and_cancellation_of_single_operations() {
    if !available() {
        return;
    }
    let mongo = open(doc! { "operation_timeout_ms": 300_i64 }).unwrap();
    let c = fresh("deadline");
    // The first call also connects and authenticates: give it more time.
    run(&mongo, "insert_one", with(ns(&c), doc! { "document": { "_id": 1_i32 }, "timeout_ms": 10000_i64 })).unwrap();
    let started = Instant::now();
    let failure = run(
        &mongo,
        "update_many",
        with(ns(&c), doc! { "filter": { "$where": "sleep(1500) || true" }, "update": { "$set": { "x": 1_i32 } } }),
    )
    .unwrap_err();
    let waited = started.elapsed();
    assert_eq!((failure.kind, failure.outcome), (FailureKind::Timeout, Outcome::Unknown));
    assert!(waited < Duration::from_millis(900), "{waited:?}");
    eprintln!("timeout after {waited:?}");
    // The abandoned write is stopped on the server (killOp), not left running.
    let took = wait_until("update_many stopped", Duration::from_secs(3), || mongo.interrupts() == 1);
    eprintln!("killOp sent {took:?} after the timeout");
    // Past the time the write would have needed, it has still changed nothing.
    std::thread::sleep(Duration::from_millis(2000).saturating_sub(started.elapsed()));
    let found =
        run(&mongo, "find_one", with(ns(&c), doc! { "filter": { "x": 1_i32 }, "timeout_ms": 5000_i64 })).unwrap();
    assert!(!found.contains_key("document"), "the write stopped before it changed the document");
    // A read's own deadline overrides the client's.
    let read = run(
        &mongo,
        "find_one",
        with(ns(&c), doc! { "filter": { "$where": "sleep(500) || true" }, "timeout_ms": 2000_i64 }),
    )
    .unwrap();
    assert!(read.contains_key("document"));
    // Server-side limit: max_time_ms.
    let server = run(
        &mongo,
        "find_one",
        with(
            ns(&c),
            doc! { "filter": { "$where": "sleep(1000) || true" }, "max_time_ms": 100_i64, "timeout_ms": 5000_i64 },
        ),
    )
    .unwrap_err();
    assert_eq!((server.kind, server.code_name.as_str()), (FailureKind::Server, "MaxTimeMSExpired"));
    // The client is still usable.
    assert_eq!(run(&mongo, "count", ns(&c)).unwrap().get_i64("count").unwrap(), 1);
}

#[test]
fn a_cancelled_read_stops_on_the_server() {
    if !available() {
        return;
    }
    let mongo = client();
    let c = fresh("killread");
    run(&mongo, "insert_one", with(ns(&c), doc! { "document": { "_id": 1_i32 } })).unwrap();
    let comment = fresh("read");
    let stop = AtomicBool::new(false);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            // Cancel once the server shows the find running.
            wait_until("find visible", Duration::from_secs(5), || current_ops(&mongo, &comment).0 == 1);
            stop.store(true, Ordering::SeqCst);
        });
        let started = Instant::now();
        let failure = call(
            &mongo,
            None,
            "find_one",
            with(ns(&c), doc! { "filter": { "$where": "sleep(5000) || true" }, "comment": comment.as_str() }),
            &|| stop.load(Ordering::SeqCst),
        )
        .err()
        .unwrap();
        assert_eq!(failure.kind, FailureKind::Cancelled);
        assert!(started.elapsed() < Duration::from_millis(1500));
    });
    let took = wait_until("server-side find gone", Duration::from_secs(5), || current_ops(&mongo, &comment).0 == 0);
    eprintln!("find gone on the server {took:?} after the cancellation");
}

#[test]
fn tls_verification_and_x509() {
    if !available() {
        return;
    }
    let certs = certs();
    let tls = |ca: &str| doc! { "tls": { "mode": "enabled", "ca_file": format!("{certs}/{ca}") } };
    let verified = open(tls("ca.pem")).unwrap();
    run(&verified, "ping", doc! {}).unwrap();
    let status = run(&verified, "command", doc! { "db": "admin", "command": { "connectionStatus": 1 } }).unwrap();
    assert!(status.get_document("reply").is_ok());
    // An unrelated CA: refused, and the failure says why without the topology text.
    let refused = open(with(tls("other-ca.pem"), doc! { "server_selection_timeout_ms": 1500_i64 })).unwrap();
    let failure = run(&refused, "ping", doc! {}).unwrap_err();
    assert_eq!(failure.kind, FailureKind::Connect);
    assert!(failure.message.contains("TLS"), "{}", failure.message);
    assert!(!failure.message.contains("37017"));
    // By host name too (the certificate names localhost and 127.0.0.1).
    let named = Mongo::connect(
        &doc! {
            "uri": format!("mongodb://localhost:{}/?replicaSet=rs0&directConnection=true", port()),
            "user": "okkama", "source": "admin", "server_selection_timeout_ms": 5000_i64,
            "tls": { "mode": "enabled", "ca_file": format!("{certs}/ca.pem") },
        },
        Some(password().into_bytes()),
        Limit::new(None, &never),
    )
    .unwrap();
    run(&named, "ping", doc! {}).unwrap();
    // X.509: the client certificate is the identity.
    let x509 = Mongo::connect(
        &doc! {
            "uri": uri(),
            "mechanism": "MONGODB-X509",
            "server_selection_timeout_ms": 5000_i64,
            "tls": { "mode": "enabled", "ca_file": format!("{certs}/ca.pem"), "certificate_key_file": format!("{certs}/client.pem") },
        },
        None,
        Limit::new(None, &never),
    )
    .unwrap();
    let c = fresh("x509");
    run(&x509, "insert_one", with(ns(&c), doc! { "document": { "by": "certificate" } })).unwrap();
}

#[test]
fn authentication_and_permissions() {
    if !available() {
        return;
    }
    let wrong =
        Mongo::connect(&settings(doc! {}), Some(b"not-the-password".to_vec()), Limit::new(None, &never)).unwrap();
    let failure = run(&wrong, "ping", doc! {}).unwrap_err();
    assert_eq!(failure.kind, FailureKind::Auth, "{failure:?}");
    assert!(!failure.message.contains("not-the-password"));
    let ro = Mongo::connect(
        &settings(doc! { "user": "okkama_ro" }),
        Some(password().into_bytes()),
        Limit::new(None, &never),
    )
    .unwrap();
    let denied = run(&ro, "insert_one", with(ns("anything"), doc! { "document": {} })).unwrap_err();
    assert_eq!((denied.kind, denied.code, denied.code_name.as_str()), (FailureKind::Server, 13, "Unauthorized"));
    // A URI with a password is never echoed.
    let bad =
        Mongo::connect(&doc! { "uri": "mongodb://u:secret-pw@[::1" }, None, Limit::new(None, &never)).err().unwrap();
    assert_eq!(bad.kind, FailureKind::Config);
    assert!(!bad.message.contains("secret-pw"));
}

#[test]
fn a_closed_client_refuses_work() {
    if !available() {
        return;
    }
    let mongo = client();
    run(&mongo, "ping", doc! {}).unwrap();
    let started = Instant::now();
    mongo.close();
    assert!(started.elapsed() < Duration::from_secs(6));
    assert_eq!(run(&mongo, "ping", doc! {}).unwrap_err().kind, FailureKind::Closed);
    mongo.close();
}

#[test]
fn standalone_server_crud_and_transactions_refused() {
    if !available() || std::env::var("MONGODB_TEST_STANDALONE").as_deref() != Ok("1") {
        return;
    }
    let port = env("MONGODB_TEST_STANDALONE_PORT", "37018");
    let mongo = Mongo::connect(
        &doc! { "uri": format!("mongodb://{}:{port}/", host()), "server_selection_timeout_ms": 5000_i64 },
        None,
        Limit::new(None, &never),
    )
    .unwrap();
    let c = fresh("standalone");
    run(&mongo, "insert_one", with(ns(&c), doc! { "document": { "_id": 1_i32, "n": 1_i32 } })).unwrap();
    run(&mongo, "update_one", with(ns(&c), doc! { "filter": { "_id": 1_i32 }, "update": { "$inc": { "n": 1_i32 } } }))
        .unwrap();
    let found = run(&mongo, "find_one", with(ns(&c), doc! { "filter": {} })).unwrap();
    assert_eq!(found.get_document("document").unwrap().get_i32("n").unwrap(), 2);
    let session = Session::start(&mongo, doc! {}, Limit::new(None, &never)).unwrap();
    session.start_transaction(doc! {}, Limit::new(None, &never)).unwrap();
    let refused =
        run_in(&mongo, &session, "insert_one", with(ns(&c), doc! { "document": { "_id": 2_i32 } })).unwrap_err();
    assert_eq!(refused.outcome, Outcome::NotApplied, "{refused:?}");
    eprintln!("standalone transaction: {:?} {} {}", refused.kind, refused.code, refused.code_name);
    run(&mongo, "drop_collection", ns(&c)).unwrap();
}
