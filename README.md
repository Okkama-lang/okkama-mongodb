# okkama-mongodb

A MongoDB driver for [Okkama](https://github.com/Okkama-lang/okkama). It is a Blade package: the
Okkama module in `src/` gives typed BSON, CRUD, find and aggregation cursors, bulk writes, indexes,
sessions and transactions, and a native extension (C ABI 1, built with the Okkama Rust SDK) wraps
the official MongoDB Rust driver, [mongodb](https://crates.io/crates/mongodb) 3.10.2.

Status: 0.1.0, work in progress on branch `work/mongodb-package`. CI:
[Actions](https://github.com/Okkama-lang/okkama-mongodb/actions/workflows/ci.yml). Read
[What CI can and cannot check](#what-ci-can-and-cannot-check) first: building the native library
needs the unpublished Rust SDK, so CI cannot run those jobs yet.

## Requirements and compatibility

| Component | Version | Notes |
|---|---|---|
| Okkama / Blade | 0.7.2 (release archives) | Native extensions need ABI 1, which loads on Unix only. macOS arm64 is fully verified; for Linux x86_64 see [docs/verification.md](docs/verification.md). |
| Native ABI | 1 (`OKKAMA_EXT_ABI`) | Matched exactly by the host. |
| Okkama Rust SDK | `okkama-ext` 0.1.0 with blocking cancellation (#1257), revision d79ec7cc4 | **Not published** yet (no crates.io release, not in a public repository). See [Installation](#installation). |
| Rust | 1.97 or newer, edition 2024 | Blade runs `cargo build --release --locked`. |
| MongoDB server | 8.0 (tested 8.0.38) | Replica sets and standalone servers. `bulk_write` needs 8.0 (the `bulkWrite` command). Transactions need a replica set or a sharded cluster. Sharded clusters were not tested. |
| Driver | mongodb 3.10.2 with bson 3, rustls 0.23 with ring, hickory DNS | No OpenSSL. `mongodb+srv://` URIs are resolved. |

## Installation

The SDK is not on crates.io yet. The package's `native/Cargo.toml` asks for it as it will be
published (`okkama-ext = "0.1.0"`) and ships no SDK code. Until it is published, the
*application* tells Cargo where an SDK copy is. Steps from a clean checkout:

1. Install Okkama 0.7.2 from the [release page](https://github.com/Okkama-lang/okkama/releases/tag/v0.7.2).
   Check the `.sha256`, then run `./install.sh --prefix DIR` and put `DIR/bin` on `PATH`
   (`scripts/install-okkama.sh DIR` does both).
2. Get an SDK copy: the crates `okkama-ext`, `okkama-ext-macros` and `okkama-ext-abi` of
   Okkama's `okkama-rs/crates` at `31325422a` (the SDK under MIT OR Apache-2.0, #1238, with
   #1257; Okkama PR #1342) or later, for example
   `git archive 31325422a okkama-rs/crates/okkama-ext okkama-rs/crates/okkama-ext-macros okkama-rs/crates/okkama-ext-abi`.
   From that revision on their `Cargo.toml` files state `edition`, `rust-version` and
   `license = "MIT OR Apache-2.0"` themselves, so a standalone copy builds as it is (older
   revisions inherit them from the Okkama workspace and are GPL-3.0-only). To build from the
   `.crate` files a release would publish instead, run `python3 tools/sdk/check.py OUT --commit
   31325422a` in that Okkama checkout, check the sha256 of `OUT/pkg/crates/*.crate`
   (`okkama-ext-abi-0.1.0.crate` `c533945a0625fbe190828c546fcd93926c19a720cbaece9ae8633aafdd38da04`,
   `okkama-ext-macros-0.1.0.crate` `b1371e19eeb31fb8c5aaf4041851a30177547e755dd6796b9afdad059e141f2b`,
   `okkama-ext-0.1.0.crate` `033bca715b17d61834896c485557afe2df77c81c0700fd43a541d7c9f2c2c4ff`),
   unpack the three and patch all three in step 3, not only `okkama-ext`.
3. In your project, depend on this package with a pinned version, allow its native code, and
   point Cargo at the SDK:

   ```toml
   # blade.toml
   [dependencies]
   mongodb = { path = "../okkama-mongodb", version = "0.1.0" }   # or a git URL once tagged

   [native]
   allow = ["mongodb"]
   ```

   ```toml
   # .cargo/config.toml in the project root (keep it out of version control)
   [patch.crates-io]
   okkama-ext = { path = "/ABSOLUTE/PATH/TO/SDK/okkama-ext" }
   ```

4. `blade sync` copies the package into `pkg/mongodb`, records it in `blade.lock` and runs no
   Cargo. `blade build` builds the library into `target/native/mongodb` (about a minute the first
   time) and the program. `blade run` passes the library to `okkama exec --ext`.

`scripts/consumer-smoke.sh` does all of this in a fresh directory, from `git archive HEAD`.

## Quickstart

This program connects with TLS (verified against `MONGODB_CA`, a PEM file of trusted roots) and
SCRAM credentials, writes typed BSON, moves money in a transaction and sums it with an
aggregation. It reads `MONGODB_URI`, `MONGODB_USER`, `MONGODB_PASSWORD` and `MONGODB_CA`.
`scripts/readme-examples.sh` extracts it from this README. CI compiles it in an independent Blade
project, and `scripts/consumer-smoke.sh` builds and runs it against the test deployment, but only
where the SDK is available. It prints `Ada has 100.00`, `Ada 74.50, Grace 75.50` and
`total 150.00`.

<!-- example: quickstart -->
```okkama
module app;

import "pkg/mongodb/src/mongodb" take Mongo, MongoCredentials, MongoTls, MongoError, MongoErrorInfo,
    Bson, BsonDocument, BsonField, Decimal128, ObjectId;
import "crypto/secret" take SecretBytes;
import "os/environment" take Environment;
import "io/stdout" take Stdout;

async main() is int {
    let env = Environment();
    let client = await Mongo(
        uri: env.text("MONGODB_URI"),
        credentials: MongoCredentials(
            user: env.text("MONGODB_USER"),
            password: SecretBytes(env.text("MONGODB_PASSWORD"))
        ),
        tls: MongoTls(authority: env.text("MONGODB_CA"))
    ).client();
    defer client.close();
    let accounts = client.database("okkama_readme").collection("accounts");
    await accounts.drop();

    // Typed BSON: our own ObjectId, decimal128 money, an int32 counter.
    let ada = ObjectId();
    await accounts.insert_many(documents: [
        BsonDocument(
            BsonField("_id", ada),
            BsonField("name", "Ada"),
            BsonField("balance", Decimal128("100.00")),
            BsonField("visits", Bson.int32(0))
        ),
        BsonDocument(
            BsonField("name", "Grace"),
            BsonField("balance", Decimal128("50.00")),
            BsonField("visits", Bson.int32(0))
        )
    ]);
    let found = await accounts.find_one(filter: BsonDocument(BsonField("_id", ada)));
    match found {
        case Maybe.some(account): Stdout().writeln(
            account.text("name") + " has " + account.decimal128("balance").string()
        );
        case Maybe.none: Stdout().writeln("not found");
    }

    // A transaction: both updates or neither.
    let session = await client.session();
    defer session.close();
    await session.start_transaction();
    try {
        let inside = accounts.through(session);
        await inside.update_one(
            filter: BsonDocument(BsonField("name", "Ada")),
            update: BsonDocument(BsonField("$inc", BsonDocument(BsonField("balance", Decimal128("-25.50")))))
        );
        await inside.update_one(
            filter: BsonDocument(BsonField("name", "Grace")),
            update: BsonDocument(BsonField("$inc", BsonDocument(BsonField("balance", Decimal128("25.50")))))
        );
        await session.commit();
    }
    catch failure is MongoError {
        // After an unknown commit outcome the transaction may be applied: no abort then.
        if session.in_transaction() && !MongoErrorInfo(failure).unknown_commit() {
            await session.abort();
        }
        throw;
    }

    let sorted = await accounts.find(sort: BsonDocument(BsonField("name", 1)));
    let both = await sorted.all();
    Stdout().writeln(
        both[0].text("name") + " " + both[0].decimal128("balance").string() + ", " + both[1].text("name") + " "
            + both[1].decimal128("balance").string()
    );
    let total = await (await accounts.aggregate(pipeline: [
        BsonDocument(BsonField(
            "$group",
            BsonDocument(BsonField("_id", Bson.null_value), BsonField("total", BsonDocument(BsonField("$sum", "$balance"))))
        ))
    ])).all();
    Stdout().writeln("total " + total[0].decimal128("total").string());
    0;
}
```

Partial failures, a deadline and a cursor (prints `inserted [0, 2]`, `duplicate at 1 (11000)`,
`timed out` and `3 documents in batches`):

<!-- example: deadlines -->
```okkama
module app;

import "pkg/mongodb/src/mongodb" take Mongo, MongoCredentials, MongoTls, MongoOptions, BsonDocument,
    BsonField;
import "crypto/secret" take SecretBytes;
import "async/timeout" take Within, TimedOut;
import "time/clock" take SystemClock;
import "time/duration" take Duration;
import "os/environment" take Environment;
import "io/stdout" take Stdout;

async main() is int {
    let env = Environment();
    let client = await Mongo(
        uri: env.text("MONGODB_URI"),
        credentials: MongoCredentials(
            user: env.text("MONGODB_USER"),
            password: SecretBytes(env.text("MONGODB_PASSWORD"))
        ),
        tls: MongoTls(authority: env.text("MONGODB_CA")),
        options: MongoOptions(operation_timeout: Duration(seconds: 10.rat()))
    ).client();
    defer client.close();
    let users = client.database("okkama_readme").collection("users");
    await users.drop();
    await users.create_index(keys: BsonDocument(BsonField("email", 1)), unique: true);

    // Unordered: every document is tried; the report says which went in.
    let report = await users.insert_many_report(
        documents: [
            BsonDocument(BsonField("email", "ada@example.com")),
            BsonDocument(BsonField("email", "ada@example.com")),
            BsonDocument(BsonField("email", "grace@example.com"))
        ],
        ordered: false
    );
    let went_in = report.inserted().map() -> index {
        index.string();
    };
    Stdout().writeln("inserted [" + went_in.join(", ") + "]");
    let failed = report.write_errors()[0];
    Stdout().writeln("duplicate at " + failed.index().string() + " (" + failed.code().string() + ")");

    // A deadline: the caller is released, and the server stops the query.
    let slow is Within<Maybe<BsonDocument>> = Within(
        origin: users.find_one(filter: BsonDocument(BsonField("$where", "sleep(2000) || true"))),
        limit: Duration(seconds: 1 / 2),
        clock: SystemClock()
    );
    let outcome = try {
        await slow.outcome();
        "finished";
    }
    catch failure is TimedOut {
        "timed out";
    };
    Stdout().writeln(outcome);

    // A cursor read in batches of one; the end of its scope closes it (and
    // kills it on the server) even when it was not read to the end.
    await users.insert_one(document: BsonDocument(BsonField("email", "edsger@example.com")));
    let cursor = await users.find(batch_size: 1);
    let all = await cursor.all();
    Stdout().writeln(all.size().string() + " documents in batches");
    0;
}
```

## BSON

Every value carries its BSON type, and nothing is converted behind the program's back.

| BSON | Okkama | Notes |
|---|---|---|
| double | `Bson.double(float)`, `Bson.special_double(SpecialDouble)` | NaN and ±infinity are `special_double` (an Okkama float is always finite). |
| string | `Bson.string(string)` | UTF-8. |
| document, array | `Bson.document(BsonDocument)`, `Bson.array(@Bson)` | Field order is kept; names are unique; at most 100 levels. |
| binary | `Bson.binary(BsonBinary)` | Subtype 0..255 kept (0 generic, 4 UUID, 128..255 user defined). |
| ObjectId | `Bson.object_id(ObjectId)` | `ObjectId()` makes a new one; also `ObjectId(hex)`, `bytes()`, `seconds()`. |
| boolean, null | `Bson.boolean(bool)`, `Bson.null_value` | |
| UTC datetime | `Bson.datetime(BsonDateTime)` | Signed 64-bit milliseconds; `BsonDateTime(instant)` and `instant()`. |
| regular expression | `Bson.regex(pattern, options)` | Options come back sorted, as BSON requires. |
| int32, int64 | `Bson.int32(int)`, `Bson.int64(int)` | Range checked before sending. `BsonField(name, n)` with an `int` is int64. |
| timestamp | `Bson.timestamp(time, increment)` | |
| decimal128 | `Bson.decimal128(Decimal128)` | Kept as its text (`"1.10"` stays `"1.10"`); `decimal()` converts to `math/decimal`. |
| MinKey, MaxKey | `Bson.min_key`, `Bson.max_key` | |
| JavaScript, with scope, symbol, undefined, DBPointer | `Bson.javascript`, `Bson.javascript_with_scope`, `Bson.symbol`, `Bson.undefined`, `Bson.db_pointer` | Deprecated by MongoDB; read and written unchanged. |

`BsonDocument` reads: `get(name)` (`missing_field` when absent), `maybe(name)` (none when the
field is **missing**, `some(Bson.null_value)` when it is **null**), `is_null`, `has`, and typed
reads `text`, `int32`, `int64`, `int` (either width), `double`, `boolean`, `document`, `list`,
`object_id`, `datetime`, `decimal128`, `binary`, each throwing `wrong_type(name, expected,
actual)` with MongoDB's `$type` names. `put` and `removed` give new documents. `json()` writes
relaxed Extended JSON for logs.

## API

| Object | What it is |
|---|---|
| `Mongo(uri, credentials, tls, options)` | A deployment; `client()` makes a `MongoClient`. `uri` is a connection string (`mongodb://`, `mongodb+srv://`). |
| `MongoCredentials(user, password is SecretBytes, source = "admin", mechanism)`, `MongoCredentials(MongoMechanism.x509)` | SCRAM-SHA-256/1 (negotiated by default), X.509, PLAIN. |
| `MongoTls()`, `(authority, certificate = "")`, `(enabled is bool)` | As the URI says; on, verifying against a PEM file (`""` = bundled Mozilla roots), optionally with a client certificate+key PEM; or on/off. Certificates and host names are always verified. |
| `MongoOptions(...)` | `app_name`, `connect_timeout` (10 s), `server_selection_timeout` (30 s), `operation_timeout` (30 s, 0 = none), `close_timeout` (5 s), `max_pool_size` (10), `min_pool_size`, `batch` (101), `retry_writes` (**false**), `retry_reads` (true), `server_messages` (false), `read_preference`, `read_concern`, `write_concern`. |
| `MongoClient` | The driver's pool, shared by everything made from it and safe for many tasks. `database`, `session`, `bulk_write`, `bulk_write_report`, `ping`, `database_names`, `interrupts`, `close`, `shutdown`. |
| `MongoDatabase` | `collection`, `command`, `aggregate` (database-level pipelines such as `$currentOp`), `collection_names`, `create_collection`, `drop`. |
| `MongoCollection` | `insert_one`, `insert_many`, `insert_many_report`, `find_one`, `find`, `aggregate`, `update_one`, `update_many` (operators or a pipeline), `replace_one`, `delete_one`, `delete_many`, `count`, `estimated_count`, `distinct`, `find_one_and_update`/`_replace`/`_delete`, `create_index`, `indexes`, `drop_index`, `drop_indexes`, `drop`, and `through(session)`. Every call takes an optional `timeout`; writes take `write_concern`; queries take `max_time` (a server-side limit) and `comment`. |
| `MongoCursor` | `next()`, `batch()`, `all()`, `close()`. |
| `MongoSession` | `start_transaction`, `commit`, `abort`, `database`, `bulk_write`, `in_transaction`, `interrupted`, `close`. |
| `MongoWrite` | One write of a bulk write: `insert_one`, `update_one`, `update_many`, `replace_one`, `delete_one`, `delete_many`, on any collection. |

Okkama calls cannot mix positional and named arguments, so a call that passes an option names
every argument: `find_one(filter: ..., comment: "audit")`.

## Errors and outcomes

Everything that fails is a `MongoError`:

- before sending: `invalid_argument` (with the field path, such as `document.x: an int32 is
  -2^31..2^31-1`), `config`, `missing_field`, `wrong_type`;
- reaching the server: `connect` (no suitable server within `server_selection_timeout`, with a
  short cause such as `TLS handshake failed` or `connection refused`), `auth`;
- during an operation: `timeout(outcome, message)`, `network(outcome, message)`,
  `server(code, code_name, outcome, labels, message)`, `write(code, code_name, outcome, failed,
  labels, message)`, `transaction`, `closed`, `cursor_closed`, `unsupported`, `internal`.

`MongoErrorInfo(error)` reads `outcome()`, `code()`, `labels()`, `transient()` (the server
aborted the transaction: it may be run again from the start) and `unknown_commit()`.

**Outcomes.** `MongoOutcome` says whether a failed operation may have changed data:

- `not_applied`: refused before sending, any read, or a server error that rejects a
  single-document write;
- `applied`: applied on the primary, but the write concern was not confirmed;
- `partial`: some writes of a multi-document write went in (`insert_many_report` and
  `bulk_write_report` say which);
- `unknown`: a write whose answer did not arrive (client timeout, cancellation, broken
  connection), or a multi-document write that failed part way.

**No automatic replay.** The package never sends an operation twice:

- The driver's retryable writes are **off** by default (`retry_writes: false`). A write that may
  have taken effect fails with `unknown` instead of being resent. Turning them on lets the driver
  resend a retryable write once after a network error; the server deduplicates it by session and
  transaction number (replica sets and sharded clusters only, not `update_many`/`delete_many`).
- Retryable reads stay on: reads change nothing.
- The driver's `with_transaction` loop is not used: a `TransientTransactionError` is thrown
  (`MongoErrorInfo.transient()`), and running the transaction again is the program's decision.
- A commit with an unknown outcome is not resent. Calling `commit()` again is safe on the server
  (it answers with the first commit's result), but the program decides. One exception is in the
  driver and cannot be switched off: it retries `commitTransaction` and `abortTransaction` once
  after a retryable error. The server identifies a commit by session and transaction number, so
  this cannot apply a transaction twice.
- To check an unknown insert, give documents your own `_id` (`ObjectId()`) and look it up.

**Redaction.** Messages are written by the package. They never contain the connection string,
the password, document values, or the server's own error text (which can quote values, as in
`E11000 duplicate key ... dup key: { email: "..." }`). With `server_messages: true` the server's
text is appended to messages and kept in each `MongoWriteError`. Driver texts that list the
topology (addresses, last errors) are reduced to a short cause.

## Lifetime, deadlines and cancellation

- **Client.** `client()` creates the driver's client, which connects to and monitors servers in
  the background; the first operation (or `ping()`) waits for a suitable server. `close()` (or the
  end of the client's scope) releases it at once: the driver ends its server sessions and closes
  connections in the background. `shutdown()` waits for that, at most `close_timeout`. Calls
  after either throw `closed`.
- **Deadlines.** `operation_timeout` (30 s) bounds every call on the client side; each call can
  pass its own `timeout`. `max_time` on queries is a server-side limit (`MaxTimeMSExpired`).
  Okkama's `Within`, `Before` and task cancellation work too: every native call watches the host's
  cancellation flag every 5 ms, so the caller is released a few milliseconds after the deadline
  (measured: 306–312 ms for a 300 ms `Within`).
- **What happens on the server** when the caller gives up:
  - the driver drops the operation, and the connection it was using is closed, never reused;
  - reads (`find`, `aggregate`, `count`, `getMore`, ...) are stopped by the server when it notices
    the closed connection (measured: gone within 2–20 ms);
  - writes keep running on the server after a disconnect, so the client stops them with `killOp`.
    It finds them by the comment it tags every write with, among the user's own operations
    (`interrupts()` counts them; measured: sent about 15 ms after the timeout). A write that the
    program gave its own `comment` is not tagged and keeps running. Either way the outcome is
    `unknown`: part of a multi-document write may have been applied before it stopped;
  - a cursor read that is cancelled, times out or fails ends the cursor (killed on the server),
    also when the cancellation arrives after the read took its batch from the server, which the
    host then discards: `closed()` is true and the next read throws `cursor_closed` instead of
    going on after the lost documents;
  - an operation inside a transaction that is cancelled or times out poisons the transaction
    (also when the cancellation arrives after the operation finished), and the client aborts it
    in the background (`interrupted()` counts them): none of its writes are applied. `commit()`
    of a poisoned transaction throws `transaction` right away, without waiting for that abort,
    and so does any operation through the session (after an abort, the driver would run it
    outside a transaction), until `abort()` (which then succeeds) or `start_transaction()`.
    A cancelled `commit` is left alone: its outcome is unknown.
- **Cursors.** `close()` or the end of the cursor's scope kills it on the server (`killCursors`,
  measured: gone within 3 ms) unless it was read to its end. A cursor in a session holds the
  session for each read.
- **Sessions.** `close()` or the end of its scope ends the session; an open transaction is
  aborted.

## TLS and authentication

TLS runs inside the native library with rustls (TLS 1.2 and 1.3, ring). The server's chain and
host name are always verified, against a PEM file (`MongoTls(authority)`) or the bundled Mozilla
roots; there is no option to skip verification. A connection string that tries to
(`tlsInsecure=true`, `tlsAllowInvalidCertificates=true`) is refused with `config`;
`tlsAllowInvalidHostnames` and the OCSP and revocation options are unknown to the driver with
rustls and refused as well. A client certificate (PEM with its key) is supported for X.509
authentication or servers that require one; encrypted private keys are not.
Authentication: SCRAM-SHA-256 and SCRAM-SHA-1 (negotiated), MONGODB-X509 and PLAIN. PLAIN sends
the password as it is, so it is refused with `config` unless TLS is on. Not built in: AWS,
Kerberos (GSSAPI) and OIDC. The tests cover SCRAM over plain TCP and TLS, verified TLS by IP
address and by host name, an unrelated CA refused, a wrong password, X.509, and the refused
insecure TLS options and PLAIN without TLS.

## Limitations

- **SDK not published.** Building needs an SDK copy and a `[patch.crates-io]` entry (see
  [Installation](#installation)), and hosted CI cannot build the native library (below). The
  package's `native/Cargo.lock` records the SDK as a path dependency; when the SDK is published,
  the patch goes away and the lock is regenerated.
- **No prebuilt libraries.** ABI 1 has no binary distribution, so every application builds the
  library with Rust (about a minute; 15 MB on macOS arm64).
- **Not covered:** change streams, GridFS, client-side field level encryption, Atlas Search index
  management, collations, `explain`, compression; sharded clusters and MongoDB before 8.0 are
  untested (`bulk_write` needs 8.0).
- **Cancellation is polled.** Each running call checks the host's flag every 5 ms; ABI 1 has no
  notification (Okkama-lang/okkama#1289).
- **Values.** Strings must be valid UTF-8 (the driver refuses documents with invalid UTF-8).
  `Decimal128(Decimal)` writes `math/decimal`'s canonical text (`1.999e1`); the server keeps the
  value exactly. Documents travel as columns across the extension boundary and are rebuilt on the
  Okkama side, which costs time for very large results.
- **Cursors** are read by one task at a time.
- **macOS release builds** keep line tables (`debug = "line-tables-only"`): with no debug info the
  Xcode 27 linker writes a dylib that dyld refuses.
- **Unix only**, as ABI 1.

## Tests

| What | Command | Needs |
|---|---|---|
| Test deployment: a single-node replica set `rs0` with keyFile auth and TLS offered (`preferTLS`), test users and an X.509 user; optionally a standalone server | `scripts/mongo-up.sh` (`MONGODB_STANDALONE=1` adds the standalone on 37018); `scripts/mongo-down.sh [--remove]` | Docker |
| Rust unit tests: BSON columns for every type, failures, waiting and cancellation, poisoned transactions, refused insecure TLS options and PLAIN without TLS | `cargo test --locked --manifest-path core/Cargo.toml --lib` | Rust |
| Rust integration tests (16): every BSON type through the server, CRUD, partial failures, bulk writes, indexes, transactions (commit, abort, conflict, cancelled operation, commit right after a cancelled one), cursor kill on close, drop and cancelled `getMore` (checked with `$currentOp`), deadlines and `killOp`, server-side stop of a cancelled read, TLS and X.509, auth, close, standalone CRUD | `cargo test --locked --manifest-path core/Cargo.toml --test live` (`MONGODB_TEST_REQUIRED=1` makes a missing server fail; `MONGODB_TEST_STANDALONE=1` adds the standalone) | the test deployment |
| Okkama module tests | `okkama run -t src/mongodb.ok` | Okkama 0.7.2 |
| Okkama end-to-end through the native library: 14 checks | `okkama run --ext native/target/release/libokkama_mongodb.{dylib,so} tests/live.ok` | SDK copy, the test deployment |
| Independent Blade project (`blade sync/build/run`) running the README examples | `scripts/readme-examples.sh` and then `scripts/consumer-smoke.sh .test/readme/quickstart.ok tests/readme/quickstart.out` | SDK copy (`OKKAMA_EXT_PATCH`), the test deployment |

The test settings are `MONGODB_TEST_HOST`, `MONGODB_TEST_PORT` (37017), `MONGODB_TEST_PASSWORD`
and `MONGODB_TEST_CERTS`. Their defaults are test-only placeholders for a throwaway container.

### What CI can and cannot check

[`.github/workflows/ci.yml`](.github/workflows/ci.yml) runs on pull requests with
`contents: read` permissions:

- **okkama**: released Okkama 0.7.2 (sha256 checked). It runs `okkama fmt --check`, `okkama lint`
  and `okkama check` on the modules, tests and README examples, plus the module tests.
- **core**: rustfmt, clippy `-D warnings`, `cargo build --locked`, unit tests, and integration
  tests against a real MongoDB 8.0 replica set with auth and TLS, plus a standalone server. A
  missing server fails the job.
- **native-and-smoke**: syncs and compiles an independent Blade project made from the README
  examples. It then **fails on purpose with `BLOCKED`**, because the native library cannot be
  built without a public SDK. Its end-to-end tests and the Blade build and run never show as
  green. Once the SDK is reachable, set the repository variable `OKKAMA_EXT_PATCH` to
  `git=URL,rev=REV` and the same job builds and runs everything.

## Layout

| Path | Contents |
|---|---|
| `src/mongodb.ok` | The public Okkama module `mongodb`. |
| `src/native.ok` | `mongodb/native`: the native declarations (`okkama ext declare`, documented). |
| `native/` | The cdylib: SDK glue only (`native/src/lib.rs`). |
| `core/` | The adapter over the driver: client, operations, cursors, sessions, BSON columns, failures. It does not use the SDK. |
| `tests/` | `live.ok` and the expected README output. |
| `scripts/` | The test deployment, test certificates, the consumer smoke and README extraction. |
| `docs/design.md` | Client choice, threading, BSON transfer and cancellation design. |
| `docs/verification.md` | What was run where, with results. |

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or
  <https://www.apache.org/licenses/LICENSE-2.0>)
- MIT license ([LICENSE-MIT](LICENSE-MIT) or <https://opensource.org/licenses/MIT>)

at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in
this package by you, as defined in the Apache-2.0 license, shall be dual licensed as above, without
any additional terms or conditions.

The native library is built from `native/` and `core/` together with the Rust crates pinned in
`native/Cargo.lock` and the Okkama Rust SDK. Those keep their own licenses, and whoever
distributes a built library has to follow them too. The SDK crates (`okkama-ext`,
`okkama-ext-abi`, `okkama-ext-macros`) are MIT OR Apache-2.0 from Okkama `31325422a` (#1238) on;
SDK revisions before it, such as d79ec7cc4, are GPL-3.0-only, and a distributed library built
with one of those may have to meet GPL-3.0 terms.

The MongoDB Rust driver it uses is Apache-2.0.
