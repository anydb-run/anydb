//! Deterministic standalone anydb daemon.
//!
//! The crate serves every enabled protocol engine over one in-process cluster.
//! The binary only resolves the command line; the test suites drive the same
//! [`run_until`] entry point directly.

#[cfg(feature = "mariadb")]
pub mod mariadb;
pub mod module;
pub mod pg;
mod run;
#[cfg(feature = "valkey")]
pub mod valkey;

pub use run::{run, run_until};
