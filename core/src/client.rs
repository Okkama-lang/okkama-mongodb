//! A client: the driver's `Client` (its own connection pool and server
//! monitoring), the settings this package adds, and closing.

use crate::failure::{Effect, Failure};
use crate::request::Request;
use crate::wait::{Limit, runtime};
use mongodb::bson::{Document, doc};
use mongodb::options::{
    Acknowledgment, AuthMechanism, ClientOptions, ReadConcern, ReadPreference, SelectionCriteria, Tls, TlsOptions,
    WriteConcern,
};
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

/// What the package itself enforces, beyond the driver's options.
#[derive(Debug, Clone)]
pub struct Policy {
    /// The client-side deadline of each call; None waits as long as the
    /// caller does.
    pub operation_timeout: Option<Duration>,
    /// How long `close` waits for the driver to end sessions and kill
    /// cursors before it stops waiting.
    pub close_timeout: Duration,
    /// Forward the server's error text (it can quote document values).
    pub server_messages: bool,
    /// How long a background abort of an interrupted transaction may take.
    pub abort_timeout: Duration,
}

/// One client. Cheap to clone; clones share the driver client.
#[derive(Clone)]
pub struct Mongo {
    pub(crate) client: mongodb::Client,
    pub(crate) policy: Arc<Policy>,
    closed: Arc<AtomicBool>,
    /// Writes stopped on the server after their caller gave up.
    interrupts: Arc<AtomicU64>,
}

fn millis(request: &Request, key: &str) -> Result<Option<Duration>, Failure> {
    match request.int(key)? {
        None | Some(0) => Ok(None),
        Some(ms) if ms > 0 => Ok(Some(Duration::from_millis(ms as u64))),
        Some(_) => Err(Failure::config(format!("{key} must not be negative"))),
    }
}

/// A write concern from `{w, journal, timeout_ms}`.
pub fn write_concern(document: &Document) -> Result<WriteConcern, Failure> {
    let request = Request::new(document.clone());
    let mut concern = WriteConcern::default();
    if let Some(w) = document.get("w") {
        concern.w = Some(match w {
            mongodb::bson::Bson::String(s) if s == "majority" => Acknowledgment::Majority,
            mongodb::bson::Bson::String(s) => Acknowledgment::Custom(s.clone()),
            mongodb::bson::Bson::Int32(n) => Acknowledgment::Nodes(
                u32::try_from(*n).map_err(|_| Failure::argument("write concern w must not be negative"))?,
            ),
            mongodb::bson::Bson::Int64(n) => Acknowledgment::Nodes(
                u32::try_from(*n).map_err(|_| Failure::argument("write concern w must not be negative"))?,
            ),
            _ => return Err(Failure::argument("write concern w is a number or a tag name")),
        });
    }
    concern.journal = request.boolean("journal")?;
    concern.w_timeout = millis(&request, "timeout_ms")?;
    Ok(concern)
}

/// A read preference from its mode name (`primary`, `primaryPreferred`,
/// `secondary`, `secondaryPreferred`, `nearest`).
pub fn read_preference(mode: &str) -> Result<SelectionCriteria, Failure> {
    let preference = match mode {
        "primary" => ReadPreference::Primary,
        "primaryPreferred" => ReadPreference::PrimaryPreferred { options: None },
        "secondary" => ReadPreference::Secondary { options: None },
        "secondaryPreferred" => ReadPreference::SecondaryPreferred { options: None },
        "nearest" => ReadPreference::Nearest { options: None },
        _ => return Err(Failure::argument("an unknown read preference mode")),
    };
    Ok(SelectionCriteria::ReadPreference(preference))
}

pub fn read_concern(level: &str) -> Result<ReadConcern, Failure> {
    match level {
        "local" | "available" | "majority" | "linearizable" | "snapshot" => Ok(ReadConcern::custom(level)),
        _ => Err(Failure::argument("an unknown read concern level")),
    }
}

impl Mongo {
    /// Parses the URI (resolving `mongodb+srv` records), applies the
    /// settings and creates the driver client. Nothing else connects here:
    /// the driver connects in the background, and the first operation (or
    /// `ping`) waits for a server.
    pub fn connect(settings: &Document, password: Option<Vec<u8>>, limit: Limit) -> Result<Mongo, Failure> {
        let request = Request::new(settings.clone());
        let uri = request.text("uri")?;
        let user = request.optional_text("user")?;
        let source = request.optional_text("source")?;
        let mechanism = request.optional_text("mechanism")?;
        let app_name = request.optional_text("app_name")?;
        let tls = request.optional_document("tls")?;
        let policy = Policy {
            operation_timeout: millis(&request, "operation_timeout_ms")?,
            close_timeout: millis(&request, "close_timeout_ms")?.unwrap_or(Duration::from_secs(5)),
            server_messages: request.boolean("server_messages")?.unwrap_or(false),
            abort_timeout: Duration::from_secs(5),
        };
        let connect_timeout = millis(&request, "connect_timeout_ms")?;
        let selection_timeout = millis(&request, "server_selection_timeout_ms")?;
        let max_pool = request.int("max_pool_size")?;
        let min_pool = request.int("min_pool_size")?;
        let retry_writes = request.boolean("retry_writes")?.unwrap_or(false);
        let retry_reads = request.boolean("retry_reads")?.unwrap_or(true);
        let preference = request.optional_text("read_preference")?;
        let concern = request.optional_document("write_concern")?;
        let level = request.optional_text("read_concern")?;
        let replica_set = request.optional_text("replica_set")?;
        let direct = request.boolean("direct_connection")?;
        let password = match password {
            None => None,
            Some(bytes) => Some(String::from_utf8(bytes).map_err(|_| Failure::config("the password must be UTF-8"))?),
        };

        let parse = async {
            ClientOptions::parse(uri.as_str()).await.map_err(|error| {
                // Never echo the URI: it may hold a password.
                let mut failure = Failure::from_driver("connect", &error, Effect::Read, false);
                if failure.kind == crate::failure::FailureKind::InvalidArgument {
                    failure = Failure::config("connect: the connection string is not valid");
                }
                failure
            })
        };
        let mut options = limit.run("connect", Effect::Read, parse)?;
        // The driver would honour tlsInsecure and tlsAllowInvalidCertificates
        // from the URI and accept any server certificate. Verification is not
        // something a connection string may switch off. (The driver itself
        // refuses tlsAllowInvalidHostnames and the OCSP and revocation options
        // with rustls: they are unknown options there.)
        if let Some(Tls::Enabled(tls)) = &options.tls
            && tls.allow_invalid_certificates == Some(true)
        {
            return Err(Failure::config(
                "connect: the connection string turns off TLS certificate verification \
                 (tlsInsecure or tlsAllowInvalidCertificates), which the package does not allow",
            ));
        }

        if user.is_some() || password.is_some() || mechanism.is_some() || source.is_some() {
            let mut credential = options.credential.take().unwrap_or_default();
            if let Some(user) = user {
                credential.username = Some(user);
            }
            if let Some(password) = password {
                credential.password = Some(password);
            }
            if let Some(source) = source {
                credential.source = Some(source);
            }
            if let Some(mechanism) = mechanism {
                credential.mechanism = Some(
                    AuthMechanism::from_str(&mechanism)
                        .map_err(|_| Failure::config("an unknown authentication mechanism"))?,
                );
            }
            options.credential = Some(credential);
        }
        if let Some(tls) = tls {
            let tls = Request::new(tls);
            match tls.optional_text("mode")?.as_deref() {
                None | Some("default") => {}
                Some("disabled") => options.tls = Some(Tls::Disabled),
                Some("enabled") => {
                    let mut tls_options = TlsOptions::default();
                    tls_options.ca_file_path = tls.optional_text("ca_file")?.map(PathBuf::from);
                    tls_options.cert_key_file_path = tls.optional_text("certificate_key_file")?.map(PathBuf::from);
                    options.tls = Some(Tls::Enabled(tls_options));
                }
                Some(_) => return Err(Failure::config("an unknown TLS mode")),
            }
        }
        // PLAIN sends the password as it is: only inside TLS.
        let plain = options.credential.as_ref().is_some_and(|c| c.mechanism == Some(AuthMechanism::Plain));
        if plain && !matches!(options.tls, Some(Tls::Enabled(_))) {
            return Err(Failure::config("connect: PLAIN authentication sends the password in the clear; it needs TLS"));
        }
        if let Some(name) = app_name {
            options.app_name = Some(name);
        }
        if connect_timeout.is_some() {
            options.connect_timeout = connect_timeout;
        }
        if selection_timeout.is_some() {
            options.server_selection_timeout = selection_timeout;
        }
        if let Some(max) = max_pool {
            options.max_pool_size =
                Some(u32::try_from(max).map_err(|_| Failure::config("max_pool_size out of range"))?);
        }
        if let Some(min) = min_pool {
            options.min_pool_size =
                Some(u32::try_from(min).map_err(|_| Failure::config("min_pool_size out of range"))?);
        }
        // Retryable writes resend a write after a network error. The server
        // deduplicates them by session and transaction number, but the package
        // promises never to resend on its own, so they are off unless asked for.
        options.retry_writes = Some(retry_writes);
        options.retry_reads = Some(retry_reads);
        if let Some(mode) = preference {
            options.selection_criteria = Some(read_preference(&mode)?);
        }
        if let Some(concern) = concern {
            options.write_concern = Some(write_concern(&concern)?);
        }
        if let Some(level) = level {
            options.read_concern = Some(read_concern(&level)?);
        }
        if let Some(name) = replica_set {
            options.repl_set_name = Some(name);
        }
        if direct.is_some() {
            options.direct_connection = direct;
        }
        let client = {
            // The driver starts its monitors on the current runtime.
            let _entered = runtime().enter();
            mongodb::Client::with_options(options).map_err(|error| {
                let mut failure = Failure::from_driver("connect", &error, Effect::Read, false);
                if failure.kind == crate::failure::FailureKind::InvalidArgument {
                    failure = Failure::config("connect: the options are not valid");
                }
                failure
            })?
        };
        Ok(Mongo {
            client,
            policy: Arc::new(policy),
            closed: Arc::new(AtomicBool::new(false)),
            interrupts: Arc::new(AtomicU64::new(0)),
        })
    }

    pub fn policy(&self) -> &Policy {
        &self.policy
    }

    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }

    pub(crate) fn open(&self, what: &str) -> Result<(), Failure> {
        if self.is_closed() { Err(Failure::closed(what)) } else { Ok(()) }
    }

    /// The deadline of one call: `timeout_ms` from the request, else the
    /// client's operation_timeout.
    pub(crate) fn limit<'a>(
        &self,
        request: Option<&Request>,
        stop: crate::wait::Stop<'a>,
    ) -> Result<Limit<'a>, Failure> {
        let own = match request {
            Some(request) => millis(request, "timeout_ms")?,
            None => None,
        };
        Ok(Limit::new(own.or(self.policy.operation_timeout), stop))
    }

    /// How many abandoned writes were stopped on the server.
    pub fn interrupts(&self) -> u64 {
        self.interrupts.load(Ordering::SeqCst)
    }

    /// Stops, in the background, the server-side operations tagged `tag` (a
    /// write whose caller gave up: its future was dropped, but the server
    /// keeps running a write whose client disconnected). It looks for them
    /// with `$currentOp` (the user's own operations, no extra privilege) a few
    /// times over 300 ms, since the command may still be on its way, and
    /// sends `killOp`. The write's outcome stays unknown: it may have been
    /// applied in whole or in part before it stopped.
    pub(crate) fn interrupt(&self, tag: String) {
        let client = self.client.clone();
        let interrupts = self.interrupts.clone();
        let bound = self.policy.abort_timeout;
        runtime().spawn(async move {
            let work = async {
                let admin = client.database("admin");
                for _ in 0..6 {
                    let pipeline = vec![
                        doc! { "$currentOp": { "allUsers": false } },
                        doc! { "$match": { "command.comment": &tag } },
                        doc! { "$project": { "opid": 1 } },
                    ];
                    let mut found = Vec::new();
                    if let Ok(mut cursor) = admin.aggregate(pipeline).await {
                        while let Ok(true) = cursor.advance().await {
                            if let Ok(op) = Document::try_from(cursor.current())
                                && let Some(opid) = op.get("opid")
                            {
                                found.push(opid.clone());
                            }
                        }
                    }
                    if !found.is_empty() {
                        for opid in found {
                            let _ = admin.run_command(doc! { "killOp": 1, "op": opid }).await;
                        }
                        interrupts.fetch_add(1, Ordering::SeqCst);
                        return;
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            };
            let _ = tokio::time::timeout(bound, work).await;
        });
    }

    /// Closes the client: later calls fail with `closed`; the driver ends its
    /// sessions, kills the cursors that were dropped and closes its
    /// connections, waiting at most `close_timeout`, then it stops waiting and
    /// shuts down at once. Idempotent.
    pub fn close(&self) {
        if self.closed.swap(true, Ordering::SeqCst) {
            return;
        }
        let client = self.client.clone();
        let bound = self.policy.close_timeout;
        runtime().block_on(async move {
            if tokio::time::timeout(bound, client.clone().shutdown()).await.is_err() {
                client.shutdown().immediate(true).await;
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::failure::FailureKind;
    use crate::wait::never;

    fn connect(uri: &str, extra: Document) -> Result<Mongo, Failure> {
        let mut settings = doc! { "uri": uri, "user": "u", "server_selection_timeout_ms": 100_i64 };
        settings.extend(extra);
        Mongo::connect(&settings, Some(b"secret".to_vec()), Limit::new(Some(Duration::from_secs(5)), &never))
    }

    fn refused(uri: &str, extra: Document) -> String {
        match connect(uri, extra) {
            Ok(_) => panic!("{uri} was accepted"),
            Err(failure) => {
                assert_eq!(failure.kind, FailureKind::Config, "{uri}: {failure:?}");
                assert!(!failure.message.contains("127.0.0.1"), "the URI is not echoed");
                failure.message
            }
        }
    }

    #[test]
    fn a_connection_string_cannot_turn_off_certificate_verification() {
        let base = "mongodb://127.0.0.1:1/?";
        for options in
            ["tlsInsecure=true", "tlsAllowInvalidCertificates=true", "tls=true&tlsAllowInvalidCertificates=true"]
        {
            let message = refused(&format!("{base}{options}"), doc! {});
            assert!(message.contains("certificate verification"), "{options}: {message}");
            // Also when the settings enable TLS themselves.
            refused(&format!("{base}{options}"), doc! { "tls": { "mode": "enabled" } });
        }
        // Options the driver does not know with rustls are refused by it.
        for options in [
            "tls=true&tlsAllowInvalidHostnames=true",
            "tls=true&tlsDisableOCSPEndpointCheck=true",
            "tls=true&tlsDisableCertificateRevocationCheck=true",
        ] {
            refused(&format!("{base}{options}"), doc! {});
        }
        // Verification left on is fine.
        assert!(connect(&format!("{base}tls=true&tlsAllowInvalidCertificates=false"), doc! {}).is_ok());
        assert!(connect(&format!("{base}tls=true&tlsInsecure=false"), doc! {}).is_ok());
    }

    #[test]
    fn plain_authentication_needs_tls() {
        let uri = "mongodb://127.0.0.1:1/";
        let message = refused(uri, doc! { "mechanism": "PLAIN" });
        assert!(message.contains("PLAIN"), "{message}");
        let in_uri = "mongodb://u:p@127.0.0.1:1/?authMechanism=PLAIN";
        let m = refused(in_uri, doc! {});
        assert!(m.contains("PLAIN"), "{m}");
        let disabled =
            refused(&format!("{uri}?tls=true"), doc! { "mechanism": "PLAIN", "tls": { "mode": "disabled" } });
        assert!(disabled.contains("PLAIN"));
        assert!(connect(uri, doc! { "mechanism": "PLAIN", "tls": { "mode": "enabled" } }).is_ok());
        assert!(connect(&format!("{in_uri}&tls=true"), doc! {}).is_ok());
        // SCRAM never sends the password, with or without TLS.
        assert!(connect(uri, doc! { "mechanism": "SCRAM-SHA-256" }).is_ok());
        assert!(connect(uri, doc! {}).is_ok());
    }
}
