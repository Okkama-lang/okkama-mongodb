//! okkama-mongodb's adapter over the official MongoDB Rust driver: clients,
//! operations, cursors, sessions and transactions, BSON transfer across the
//! extension boundary, and failures. It does not use the Okkama SDK: the
//! native crate glues it to ABI 1, and this crate builds and tests alone.

// A Failure carries labels, write errors and partial results for the Okkama
// side; it is built only on the failure path, so its size does not matter.
#![allow(clippy::result_large_err)]

pub mod client;
pub mod cursor;
pub mod failure;
pub mod flat;
pub mod ops;
pub mod request;
pub mod session;
pub mod wait;

pub use client::Mongo;
pub use cursor::{Batch, Cursor};
pub use failure::{Effect, Failure, FailureKind, Outcome};
pub use flat::Flat;
pub use mongodb;
pub use ops::{Reply, call};
pub use session::Session;
pub use wait::{Limit, Stop, never};
