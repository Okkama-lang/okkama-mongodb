//! Failures: what went wrong, whether the operation may have taken effect,
//! and the server's code. Messages are written here; the server's own error
//! text (which can quote document values) and the driver's (which can quote
//! the topology) are never forwarded unless the client opted in with
//! `server_messages` (then only the server's `errmsg` of command and write
//! errors).

use mongodb::bson::{Bson, Document, doc};
use mongodb::error::{Error, ErrorKind, WriteFailure};

/// The class of a failure. `code()` is the name the Okkama side matches.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureKind {
    /// A request the package refuses before sending anything.
    InvalidArgument,
    /// The URI or an option is not usable (also TLS files).
    Config,
    /// No server could be reached or selected in time.
    Connect,
    /// The server refused the credentials.
    Auth,
    /// The client-side deadline ended the wait.
    Timeout,
    /// The caller cancelled; the host discards this failure.
    Cancelled,
    /// The connection failed while the operation ran.
    Network,
    /// The server answered with a command error.
    Server,
    /// Write errors or write concern errors.
    Write,
    /// A transaction state error of the driver (for example, commit without a
    /// transaction).
    Transaction,
    /// The client or session was closed.
    Closed,
    /// The cursor was closed, exhausted or ended by a failure.
    CursorClosed,
    /// The server does not support the operation.
    Unsupported,
    /// A reply the driver could not read, or an internal driver error.
    Internal,
}

impl FailureKind {
    pub fn code(self) -> &'static str {
        match self {
            FailureKind::InvalidArgument => "invalid_argument",
            FailureKind::Config => "config",
            FailureKind::Connect => "connect",
            FailureKind::Auth => "auth",
            FailureKind::Timeout => "timeout",
            FailureKind::Cancelled => "cancelled",
            FailureKind::Network => "network",
            FailureKind::Server => "server",
            FailureKind::Write => "write",
            FailureKind::Transaction => "transaction",
            FailureKind::Closed => "closed",
            FailureKind::CursorClosed => "cursor_closed",
            FailureKind::Unsupported => "unsupported",
            FailureKind::Internal => "internal",
        }
    }
}

/// Whether the operation may have changed data.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// Nothing was applied: refused before sending, a read, or a server error
    /// that rejects the whole single-document operation.
    NotApplied,
    /// Applied on the primary, but the write concern was not confirmed.
    Applied,
    /// Some writes were applied: see the per-index details.
    Partial,
    /// It may or may not have been applied, in whole or in part.
    Unknown,
}

impl Outcome {
    pub fn code(self) -> &'static str {
        match self {
            Outcome::NotApplied => "not_applied",
            Outcome::Applied => "applied",
            Outcome::Partial => "partial",
            Outcome::Unknown => "unknown",
        }
    }
}

/// What an operation can do to data; it decides the outcome of a failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Effect {
    /// Reads and commands that change nothing.
    Read,
    /// A write of at most one document, or an index or collection change.
    Write,
    /// A write that can touch many documents (update_many, delete_many,
    /// insert_many, bulk writes): a failure part way leaves some applied.
    WriteMany,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Failure {
    pub kind: FailureKind,
    pub outcome: Outcome,
    /// The server's error code, 0 when there is none.
    pub code: i64,
    /// The server's code name, "" when there is none.
    pub code_name: String,
    pub labels: Vec<String>,
    pub message: String,
    /// The server's own text, only kept when the client opted in.
    pub server_message: Option<String>,
    /// Write errors, write concern errors and partial results.
    pub details: Document,
}

impl Failure {
    pub fn new(kind: FailureKind, outcome: Outcome, message: impl Into<String>) -> Failure {
        Failure {
            kind,
            outcome,
            code: 0,
            code_name: String::new(),
            labels: Vec::new(),
            message: message.into(),
            server_message: None,
            details: Document::new(),
        }
    }

    pub fn argument(message: impl Into<String>) -> Failure {
        Failure::new(FailureKind::InvalidArgument, Outcome::NotApplied, message)
    }

    pub fn config(message: impl Into<String>) -> Failure {
        Failure::new(FailureKind::Config, Outcome::NotApplied, message)
    }

    pub fn closed(what: &str) -> Failure {
        Failure::new(FailureKind::Closed, Outcome::NotApplied, format!("{what}: closed"))
    }

    pub fn cursor_closed() -> Failure {
        Failure::new(FailureKind::CursorClosed, Outcome::NotApplied, "the cursor is closed")
    }

    fn sent(effect: Effect) -> Outcome {
        match effect {
            Effect::Read => Outcome::NotApplied,
            Effect::Write | Effect::WriteMany => Outcome::Unknown,
        }
    }

    /// The caller gave up; whatever was sent may still run.
    pub fn cancelled(what: &str, effect: Effect) -> Failure {
        Failure::new(FailureKind::Cancelled, Failure::sent(effect), format!("{what}: cancelled"))
    }

    /// The client-side deadline passed; whatever was sent may still run.
    pub fn timeout(what: &str, effect: Effect) -> Failure {
        Failure::new(FailureKind::Timeout, Failure::sent(effect), format!("{what}: no answer within the deadline"))
    }

    pub fn has_label(&self, label: &str) -> bool {
        self.labels.iter().any(|l| l == label)
    }

    /// A driver error, classified. `server_messages` keeps the server's text.
    pub fn from_driver(what: &str, error: &Error, effect: Effect, server_messages: bool) -> Failure {
        let mut labels: Vec<String> = error.labels().iter().cloned().collect();
        labels.sort();
        let unknown_commit = labels.iter().any(|l| l == "UnknownTransactionCommitResult");
        let mut failure = match error.kind.as_ref() {
            ErrorKind::InvalidArgument { .. } => {
                Failure::argument(format!("{what}: the driver refused an argument (nothing was sent)"))
            }
            ErrorKind::InvalidTlsConfig { .. } => Failure::config(format!("{what}: the TLS settings are not usable")),
            ErrorKind::Authentication { .. } => {
                Failure::new(FailureKind::Auth, Outcome::NotApplied, format!("{what}: authentication failed"))
            }
            ErrorKind::DnsResolve { .. } => {
                Failure::new(FailureKind::Connect, Outcome::NotApplied, format!("{what}: DNS resolution failed"))
            }
            ErrorKind::ServerSelection { message, .. } => Failure::new(
                FailureKind::Connect,
                Outcome::NotApplied,
                format!("{what}: no suitable server within server_selection_timeout{}", selection_hint(message)),
            ),
            ErrorKind::ConnectionPoolCleared { .. } => Failure::new(
                FailureKind::Network,
                Outcome::NotApplied,
                format!("{what}: the connection pool was cleared after a network error; nothing was sent"),
            ),
            ErrorKind::Io(io) => Failure::new(
                FailureKind::Network,
                Failure::sent(effect),
                format!("{what}: network error ({})", io_hint(io.kind())),
            ),
            ErrorKind::Command(command) => {
                let mut f = Failure::new(
                    FailureKind::Server,
                    if effect == Effect::WriteMany { Outcome::Unknown } else { Outcome::NotApplied },
                    format!("{what}: the server refused it (error {} {})", command.code, command.code_name),
                );
                f.code = i64::from(command.code);
                f.code_name = command.code_name.clone();
                if server_messages {
                    f.server_message = Some(command.message.clone());
                }
                f
            }
            ErrorKind::Write(WriteFailure::WriteError(write)) => {
                let name = write.code_name.clone().unwrap_or_default();
                let mut f = Failure::new(
                    FailureKind::Write,
                    if effect == Effect::WriteMany { Outcome::Partial } else { Outcome::NotApplied },
                    format!("{what}: write error {} {name}", write.code),
                );
                f.code = i64::from(write.code);
                f.code_name = name;
                if server_messages {
                    f.server_message = Some(write.message.clone());
                }
                f
            }
            ErrorKind::Write(WriteFailure::WriteConcernError(concern)) => {
                let mut f = Failure::new(
                    FailureKind::Write,
                    Outcome::Applied,
                    format!(
                        "{what}: applied, but the write concern was not satisfied (error {} {})",
                        concern.code, concern.code_name
                    ),
                );
                f.code = i64::from(concern.code);
                f.code_name = concern.code_name.clone();
                f.details.insert("write_concern_errors", vec![concern_doc(concern.code, &concern.code_name)]);
                if server_messages {
                    f.server_message = Some(concern.message.clone());
                }
                f
            }
            ErrorKind::InsertMany(many) => {
                let mut f = Failure::new(FailureKind::Write, Outcome::Partial, format!("{what}: some writes failed"));
                let errors: Vec<Bson> = many
                    .write_errors
                    .iter()
                    .flatten()
                    .map(|e| write_error_doc(e.index, e.code, e.code_name.as_deref(), &e.message, server_messages))
                    .collect();
                if let Some(first) = many.write_errors.as_ref().and_then(|e| e.first()) {
                    f.code = i64::from(first.code);
                    f.code_name = first.code_name.clone().unwrap_or_default();
                }
                f.details.insert("write_errors", errors);
                if let Some(concern) = &many.write_concern_error {
                    f.details.insert("write_concern_errors", vec![concern_doc(concern.code, &concern.code_name)]);
                    if f.code == 0 {
                        f.code = i64::from(concern.code);
                        f.code_name = concern.code_name.clone();
                    }
                }
                f
            }
            ErrorKind::BulkWrite(bulk) => {
                let mut f = Failure::new(FailureKind::Write, Outcome::Partial, format!("{what}: some writes failed"));
                let mut indexes: Vec<&usize> = bulk.write_errors.keys().collect();
                indexes.sort();
                let errors: Vec<Bson> = indexes
                    .into_iter()
                    .map(|index| {
                        let e = &bulk.write_errors[index];
                        write_error_doc(*index, e.code, e.code_name.as_deref(), &e.message, server_messages)
                    })
                    .collect();
                if let Some(Bson::Document(first)) = errors.first() {
                    f.code = first.get_i64("code").unwrap_or(0);
                    f.code_name = first.get_str("code_name").unwrap_or("").to_owned();
                }
                f.details.insert("write_errors", errors);
                let concerns: Vec<Bson> =
                    bulk.write_concern_errors.iter().map(|c| concern_doc(c.code, &c.code_name)).collect();
                f.details.insert("write_concern_errors", concerns);
                if bulk.write_errors.is_empty() && bulk.write_concern_errors.is_empty() {
                    // A top-level error ended the bulk write; part of it may have run.
                    f.outcome = Outcome::Unknown;
                    if let Some(source) = std::error::Error::source(error).and_then(|s| s.downcast_ref::<Error>()) {
                        let inner = Failure::from_driver(what, source, Effect::WriteMany, server_messages);
                        f.message = format!("{what}: stopped part way: {}", inner.message);
                        f.code = inner.code;
                        f.code_name = inner.code_name;
                    }
                }
                f
            }
            ErrorKind::Transaction { .. } => Failure::new(
                FailureKind::Transaction,
                Outcome::NotApplied,
                format!("{what}: not allowed in the session's transaction state"),
            ),
            ErrorKind::Shutdown => Failure::closed(what),
            ErrorKind::IncompatibleServer { .. } => Failure::new(
                FailureKind::Unsupported,
                Outcome::NotApplied,
                format!("{what}: the server version does not support this"),
            ),
            ErrorKind::SessionsNotSupported => Failure::new(
                FailureKind::Unsupported,
                Outcome::NotApplied,
                format!("{what}: the deployment does not support sessions"),
            ),
            ErrorKind::BsonSerialization(_) | ErrorKind::Bson(_) => {
                Failure::argument(format!("{what}: a value could not be encoded as BSON (nothing was sent)"))
            }
            ErrorKind::BsonDeserialization(_) | ErrorKind::InvalidResponse { .. } => Failure::new(
                FailureKind::Internal,
                Failure::sent(effect),
                format!("{what}: the server's reply could not be read"),
            ),
            _ => Failure::new(FailureKind::Internal, Failure::sent(effect), format!("{what}: internal driver error")),
        };
        if unknown_commit {
            failure.outcome = Outcome::Unknown;
        }
        failure.labels = labels;
        failure
    }

    /// The failure as a reply document under `error` (see the Okkama side).
    pub fn to_document(&self) -> Document {
        let mut error = doc! {
            "kind": self.kind.code(),
            "outcome": self.outcome.code(),
            "code": self.code,
            "code_name": self.code_name.as_str(),
            "labels": self.labels.iter().map(|l| Bson::String(l.clone())).collect::<Vec<_>>(),
            "message": self.message.as_str(),
        };
        if let Some(text) = &self.server_message {
            error.insert("server_message", text.as_str());
        }
        error.insert("details", self.details.clone());
        doc! { "error": error }
    }
}

fn concern_doc(code: i32, code_name: &str) -> Bson {
    Bson::Document(doc! { "code": i64::from(code), "code_name": code_name })
}

fn write_error_doc(index: usize, code: i32, code_name: Option<&str>, message: &str, server_messages: bool) -> Bson {
    let mut d = doc! { "index": index as i64, "code": i64::from(code), "code_name": code_name.unwrap_or("") };
    if server_messages {
        d.insert("server_message", message);
    }
    Bson::Document(d)
}

/// A short cause for a server selection failure, from the driver's topology
/// text, without addresses or server text.
fn selection_hint(message: &str) -> &'static str {
    let lower = message.to_ascii_lowercase();
    if lower.contains("certificate") || lower.contains("tls") || lower.contains("handshake") {
        " (TLS handshake failed)"
    } else if lower.contains("refused") {
        " (connection refused)"
    } else if lower.contains("authentication") {
        " (authentication failed)"
    } else if lower.contains("timed out") || lower.contains("timeout") {
        " (connect timed out)"
    } else if lower.contains("dns") || lower.contains("resolve") || lower.contains("lookup") {
        " (name resolution failed)"
    } else if lower.contains("replicasetnoprimary") || lower.contains("no primary") {
        " (no primary)"
    } else {
        ""
    }
}

fn io_hint(kind: std::io::ErrorKind) -> &'static str {
    use std::io::ErrorKind as K;
    match kind {
        K::ConnectionRefused => "connection refused",
        K::ConnectionReset => "connection reset",
        K::ConnectionAborted => "connection aborted",
        K::TimedOut => "timed out",
        K::UnexpectedEof => "connection closed by the server",
        K::BrokenPipe => "broken pipe",
        K::InvalidData => "invalid data (TLS?)",
        _ => "I/O error",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hints_never_carry_the_driver_text() {
        let text = "Server selection timeout: Topology: { Servers: [ { Address: secret-host:27017, Error: Connection refused } ] }";
        assert_eq!(selection_hint(text), " (connection refused)");
        assert_eq!(selection_hint("invalid peer certificate: UnknownIssuer"), " (TLS handshake failed)");
        assert_eq!(selection_hint("something else"), "");
    }

    #[test]
    fn io_errors_leave_writes_unknown_and_reads_not_applied() {
        let io = || Error::from(std::io::Error::new(std::io::ErrorKind::ConnectionReset, "reset"));
        assert_eq!(Failure::from_driver("w", &io(), Effect::Write, false).outcome, Outcome::Unknown);
        assert_eq!(Failure::from_driver("r", &io(), Effect::Read, false).outcome, Outcome::NotApplied);
        assert_eq!(Failure::cancelled("w", Effect::WriteMany).outcome, Outcome::Unknown);
        assert_eq!(Failure::timeout("r", Effect::Read).outcome, Outcome::NotApplied);
    }

    #[test]
    fn reply_document_has_every_field() {
        let document = Failure::argument("x").to_document();
        let error = document.get_document("error").unwrap();
        for key in ["kind", "outcome", "code", "code_name", "labels", "message", "details"] {
            assert!(error.contains_key(key), "{key}");
        }
        assert!(!error.contains_key("server_message"));
        assert_eq!(error.get_str("kind").unwrap(), "invalid_argument");
    }
}
