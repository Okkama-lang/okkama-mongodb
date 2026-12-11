# Design

## Choosing the client

The brief asks for an established Rust client under the local SDK, not a new protocol
implementation. Candidates, compared on 2026-12-04 with `cargo info` and `cargo tree`:

| | mongodb 3.10.2 (async API) | mongodb 3.10.2 (`sync` feature) | community crates (`wither`, `mongod`, old 0.x `mongodb`) |
|---|---|---|---|
| Maintainer | MongoDB, Inc. (the official driver) | the same driver | individuals; ODMs on top of the official driver, or unmaintained protocol code |
| Model | async, Tokio | blocking wrappers that `block_on` the async driver on an internal runtime | — |
| Specs | CRUD, SDAM, CMAP, sessions, transactions, retryable reads/writes, `bulkWrite`, SCRAM/X.509/PLAIN | the same | partial |
| Cancellation | an operation's future can be dropped: a connection in the middle of a command is closed, never returned to the pool (`ConnectionClosedReason::Dropped`); a cursor dropped early is killed (`killCursors` through an async drop task) | a blocking call cannot be abandoned | — |
| TLS | rustls (ring or aws-lc) or OpenSSL: CA file, client certificate, always verified unless told otherwise | the same | — |
| License | Apache-2.0 (bson: MIT) | the same | various |
| Distinct crates (normal deps, rustls + DNS) | about 220 | the same | — |

The **async official driver** is the only maintained choice, and its async API is the one that
fits: Okkama's cancellation has to stop waiting at once, which needs a future that can be
dropped. The `sync` feature would hold every Okkama timeout until the server answered. The
community crates are object mappers over the same driver, or abandoned protocol code.

Features: `rustls-tls` with ring (no OpenSSL; the same TLS stack as the MySQL package),
`dns-resolver` (hickory, for `mongodb+srv://`), `bson-3` and `compat-3-3-0`. Not enabled:
compression (zstd, zlib, snappy), AWS/GSSAPI/OIDC authentication, in-use encryption, OpenTelemetry.

## Layers

```
src/mongodb.ok      Okkama: BSON values, client, collections, cursors, sessions, errors (module mongodb)
src/native.ok       Okkama: native declarations (module mongodb/native)
native/src/lib.rs   SDK glue: states, columns in and out, nothing else
core/               driver adapter: Mongo, call (operations), Cursor, Session, Flat (BSON columns), Failure
```

`core` does not depend on the SDK. It builds and tests on its own, with unit tests and
integration tests against a real deployment, which is also what hosted CI can run while the SDK
is unpublished (Okkama-lang/okkama#1238).

## Threads, waiting and cancellation

Every native function that talks to the server is `#[native(blocking)]` with a trailing
`cancel: &Cancel` (SDK revision with Okkama-lang/okkama#1257). It runs on Okkama's blocking
pool. There it drives the driver's future with `block_on` on the extension's own Tokio runtime
(two worker threads per process, shared by every client), raced against a watcher that reads the
host's cancellation flag every 5 ms and the call's deadline (`core::wait::Limit`). The flag is
read only on the calling thread and only while the call runs, as docs/extensions.md requires;
no thread that reads it outlives the call. When the watcher wins, the operation's future is
dropped and the call returns at once; the host discards the result.

What dropping means, per operation, and what the package adds so that the server ends up in a
known state:

| Operation | Driver on drop | Server | The package adds |
|---|---|---|---|
| any command | the connection, mid-command, is closed instead of being returned to the pool | — | — |
| reads (`find`, `aggregate`, `count`, `distinct`, `getMore`) | as above | stops the operation when it sees the client gone (measured 2–20 ms) | — |
| writes | as above | keeps running | `killOp` of the write, found by the comment tag every write carries, among the user's own operations (`$currentOp` with `allUsers: false`, no extra privilege); the outcome stays `unknown` |
| cursor read | the cursor is dropped and killed (`killCursors`) | the cursor is gone (measured within 3 ms) | later reads throw `cursor_closed` |
| operation in a transaction | as above | the transaction stays open until it times out | abort of the transaction in the background (bounded, 5 s) |
| `commit` | as above | may or may not commit | nothing: the outcome is unknown, the program decides |

The Okkama side cannot see any of this: the host discards a cancelled call's result. The client
counts the stopped writes (`interrupts()`) and the aborted transactions (`interrupted()`), and the
tests read them.

A polled flag costs one timer wake-up every 5 ms per running call; ABI 1 has no notification
(Okkama-lang/okkama#1289).

## BSON across the boundary

ABI 1 carries scalars, strings, byte strings and arrays of one element shape, not trees. A BSON
document crosses as seven columns, one entry per node in each: kind (the BSON type number), two
integers, the field name, a text, a double and bytes (`core/src/flat.rs` has the exact payload
of each kind). Requests list nodes in preorder with child counts, which the Okkama side builds
with `reduce` over the tree (appending one node at a time is amortized constant). Replies list
nodes breadth first with each container's first child and child count, so that the children of
every container are contiguous and the Okkama side rebuilds the tree with `map` over ranges,
without mutable state. The Rust side checks every request (int32 range, 12-byte ObjectIds,
decimal128 syntax, regular expression NULs, repeated names, 100 levels) and names the field path
in `invalid_argument`; the Okkama side checks integer ranges before sending, since an ABI int is
64-bit.

The alternative, the BSON bytes themselves, would need a BSON codec written in Okkama, run byte
by byte in the VM; native nodes kept as states (as std's `json` and `cbor` do) would need a
native call per field read and give no Okkama values to match on. The columns keep `Bson` an
ordinary Okkama enum: values compare with `==`, match by case, and need no release.

A reply is a `Reply` state read through five sync getters and released at once
(`MongoAnswer`'s `destroy`). Operation failures are reply documents `{error: {...}}`, not
`NativeFailure`s, so that labels, write errors and partial results survive; Okkama error enums
take only scalar payloads, so `MongoError` carries the code, code name, outcome, number of failed
writes and labels, and the `*_report` operations return the per-write details instead of
throwing.

## Retries and replay

The driver's retryable writes resend a write once after a network error or a primary change,
and the server deduplicates by logical session and transaction number. The brief asks for no
automatic replay of operations that may already have taken effect, so `retry_writes` is off by
default and the failure says `unknown`; a program can turn it on. Retryable reads stay on. The
package never uses `with_transaction`, whose loop runs the program's work again after a
`TransientTransactionError`; transactions are explicit, and the error's labels go to the
program. Commit is never resent by the package.

One resend cannot be turned off: the driver retries `commitTransaction` and `abortTransaction`
once after a retryable error, whatever `retry_writes` says (`operation/commit_transaction.rs`:
"commitTransaction is retryable regardless of the value of retryWrites"). The server identifies
a commit by the session and transaction number, so a repeated commit answers with the first
commit's result and cannot apply the transaction twice. When the retry also fails, the error
carries `UnknownTransactionCommitResult`.

## Ids and partial results

`insert_one`, `insert_many` and bulk inserts give a document without `_id` a new ObjectId
before sending, as the driver would, so that a failure can still say which documents went in:
the driver keeps `InsertManyError`'s inserted ids private, and the package derives them from the
write errors' indexes (ordered: before the first error; unordered: all but the failed). Bulk
writes use the `bulkWrite` command (`Client::bulk_write`, MongoDB 8.0) with verbose results, so a
failure carries the partial per-write results.
