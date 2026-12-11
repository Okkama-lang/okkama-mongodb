# Verification record

## 2026-12-11: Okkama 0.7.5 and `okkama-ext` 0.1.0 from crates.io

- **macOS arm64** (locally): released Okkama/Blade 0.7.5 (archive checked against its `.sha256`),
  the SDK from crates.io (`--locked`, a fresh `CARGO_HOME`), the replica set from
  `scripts/mongo-up.sh`: format and check of the modules, `scripts/readme-examples.sh`,
  `scripts/consumer-smoke.sh` for `quickstart` and `deadlines` (independent project,
  `blade sync/build/run`, output compared, `--no-native` refused), and `tests/live.ok` through the
  library the smoke built: all passed.
- **Linux x86_64** (CI, native runner): the same steps in the `native-and-smoke` job, plus the
  `okkama` and `core` jobs, all green on Okkama 0.7.5 and the crates.io SDK
  ([runs](https://github.com/Okkama-lang/okkama-mongodb/actions/workflows/ci.yml)).

The record below (2026-12-04) is the earlier verification with Okkama 0.7.2 and an unpublished SDK
copy.

Results of the checks run on 2026-12-04 for 0.1.0 on `work/mongodb-package`, with released
Okkama/Blade 0.7.2 (release archives checked against their published sha256) and the Rust SDK
`okkama-ext` 0.1.0 at d79ec7cc4 (branch with #1256 and #1257, unpublished). Hosted CI is
described in the README under "What CI can and cannot check".

## Deployment

Throwaway Docker containers started by `scripts/mongo-up.sh`, with TLS certificates from
`scripts/test-certs.sh` (a private CA, a server certificate for `localhost`/`127.0.0.1`, a
client certificate for X.509, and an unrelated CA for negative tests):

| Server | Version | Setup |
|---|---|---|
| replica set `rs0`, one member | MongoDB 8.0.38 (`mongo:8.0`) | keyFile authentication, `--tlsMode preferTLS`, users `okkama` (readWriteAnyDatabase, dbAdminAnyDatabase, clusterMonitor), `okkama_ro` (read on `okkama_test`), an X.509 user in `$external` |
| standalone | MongoDB 8.0.38 | no replication, TLS or authentication |

## macOS arm64 (host; macOS 27.2.1, rustc 1.97.1)

| Check | Result |
|---|---|
| core unit tests (`cargo test --lib`): BSON columns of every type both ways, request validation, failure classes, waiting and cancellation, poisoned transactions, refused insecure TLS options and PLAIN without TLS | 18 (the 4 new ones run locally by filter; the whole suite in hosted CI) |
| core integration tests (`core/tests/live.rs`) against the replica set and the standalone server | 16/16 |
| Okkama module tests (`okkama run -t src/mongodb.ok`) | 10/10 |
| `okkama fmt --check`, `okkama lint` (no warnings), `okkama check` of modules, tests and README examples | pass |
| `okkama ext declare` of the dylib | the same 28 declarations as `src/native.ok` (4 native objects, 24 functions) |
| Okkama end-to-end through the native library (`tests/live.ok`, 14 checks), also under `OKKAMA_EXT_CHECK=1` | 14/14 |
| Independent Blade project from `git archive HEAD`, pinned path dependency, `blade sync` / `blade build` (about 77 s from clean) / `blade run`, both README examples, output compared, `blade run --no-native` refuses | pass |

## Linux x86_64 (Docker `linux/amd64` under emulation on the same host)

Run on 48fd508, before the poisoned-transaction and connect-refusal changes (27 declarations
and 13 end-to-end checks then); not repeated since.

The library was cross-built in a native arm64 `rust:1.97-bookworm` container
(`cargo build --release --locked --target x86_64-unknown-linux-gnu` with the Debian cross gcc,
which ring's C code also uses). The result is an ELF x86-64 shared object. The released Linux
Okkama 0.7.2 ran it in a `debian:12-slim` `linux/amd64` container that shares the MongoDB
container's network, so TLS to 127.0.0.1 is verified against the certificate.

| Check | Result |
|---|---|
| `okkama ext declare` of the `.so` | the same 27 declarations as `src/native.ok` of that revision |
| `okkama run -t src/mongodb.ok` | 10/10 |
| `tests/live.ok` through the native library, under `OKKAMA_EXT_CHECK=1` | 13/13 (`Within` released in 338 ms under emulation) |
| Independent Blade project: `blade sync`, `okkama check` and `okkama run --ext` of both README examples | same output as on macOS |
| `blade build` / `blade run` on Linux | **not run**: Blade runs Cargo, and rustc crashes under qemu emulation (reported by the sibling MySQL and Kafka packages). The CI job runs it natively on x86_64 once the SDK is reachable. |

The Rust core's unit and integration tests also run natively on x86_64 in hosted CI
(ubuntu-24.04, MongoDB 8.0 replica set with auth and TLS, and a standalone server).

## What the checks cover

- **Typed BSON**: all 21 BSON types including the deprecated ones, NaN and infinities, int32 and
  int64 extremes, decimal128 extremes and NaN, binary subtypes 0, 4 and 128, datetimes before
  1970, regular expressions, JavaScript with scope; the server's `$type` confirms int, long and
  decimal widths; `null` and missing fields differ in reads and in queries; out-of-range values
  are refused before sending, with the field path.
- **CRUD**: insert one and many (ids chosen client side), find with sort, projection, limit and
  batch size, `find_one`, update with operators and with a pipeline, upsert, replace,
  `find_one_and_update/delete`, count, distinct, aggregation, delete one and many.
- **Partial failures**: ordered and unordered `insert_many` with duplicate keys (which indexes
  went in: `[0]` ordered, `[0, 2, 4]` unordered), ordered and unordered `bulkWrite` with partial
  results; the server's text (`dup key: {...}`) is not in errors unless `server_messages`.
- **Indexes**: unique and TTL indexes created, listed with their options, duplicate key 11000,
  dropped one by one and all.
- **Transactions**: commit, abort, reading own writes inside, invisibility outside, a cursor in a
  transaction, write conflict (112, `TransientTransactionError`, not retried), commit after
  abort refused, commit without a transaction refused; on the standalone server a transaction's
  write is refused (20 IllegalOperation) with outcome `not_applied`.
- **Cursor cleanup** (checked with `$currentOp` and `idleCursors`): `close()` and dropping the
  handle kill the server cursor (gone in 0–3 ms); a cursor read to its end leaves nothing; a
  `getMore` cancelled mid-flight ends both the operation and the cursor on the server (gone in
  6–20 ms); later reads throw `cursor_closed`.
- **Cancellation and deadlines**:
  - `Within` 300 ms around a 5 s server-side find releases the caller in 306–312 ms; the find is
    gone from the server within 2–16 ms;
  - core: a stop request during a `find_one` releases the caller at once; the server stops the
    find within 3–18 ms of the cancellation;
  - `operation_timeout` 300 ms on `update_many` (100 ms per document on the server): `timeout`
    with outcome `unknown` after 302 ms; `killOp` sent about 15 ms later; 2 of 50 documents were
    changed, and none more after another second;
  - a cancelled operation inside a transaction: `commit()` right after the `Within` timed out is
    refused (`transaction`), the transaction is aborted, and its earlier insert never becomes
    visible;
  - core: a write of a transaction cancelled before it is sent, with the background abort held
    back: `commit()` right after it throws `transaction` (`not_applied`) instead of committing
    the earlier write, a later write through the session is refused instead of running outside
    the transaction, and `abort()` then makes the session usable again;
  - `max_time` gives `MaxTimeMSExpired` from the server; a call's own `timeout` overrides the
    client's.
- **Concurrency**: four Okkama tasks, 400 ms of server time each, finish in 413–427 ms on one
  client.
- **TLS and authentication**: verified TLS by IP address and by host name, an unrelated CA
  refused (`connect`, "TLS handshake failed", without the address), SCRAM over TLS and plain
  TCP, a wrong password (`auth`, not echoed), a read-only user's write (13 Unauthorized), X.509
  login with the client certificate, a connection string with a password that does not parse
  (`config`, the password not echoed); `tlsInsecure`, `tlsAllowInvalidCertificates`,
  `tlsAllowInvalidHostnames` and the OCSP and revocation options refused (`config`), and PLAIN
  without TLS refused (`config`).
- **Close**: `shutdown()` returns in 2–4 ms; calls after it throw `closed`.
