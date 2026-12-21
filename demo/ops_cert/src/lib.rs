//! End-to-end AnyDB demo application for automated TLS certificate lifecycle.
//!
//! Wires relational state tables, distributed cron scanning, object-store
//! hosted ESM JS workers executed by `anydb_worker_v8`, transactional path
//! triggers (`anydb.invoke`), in-process D1-style SQL (`env.OPS`), in-process
//! R2-style object storage (`env.CERTS`), outbound `fetch`/`cloudflare:sockets`
//! egress, and a summary error table driving alert notifications.

pub mod mem_kv;
pub mod mock_ext;
pub mod pipeline;
pub mod schema;
pub mod state;
pub mod worker_src;

use thiserror::Error;

/// Compact error type returned by the `ops_cert` demo orchestrator (`<= 96` bytes).
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum OpsCertErr {
  /// Worker bundle deployment failed.
  #[error("deploy error: {0}")]
  Deploy(Box<str>),
  /// Cron scheduling or execution failed.
  #[error("cron error: {0}")]
  Cron(Box<str>),
  /// Trigger outbox or dispatcher failed.
  #[error("trigger error: {0}")]
  Trigger(Box<str>),
  /// V8 runtime compilation or execution failed.
  #[error("v8 error: {0}")]
  V8(Box<str>),
  /// In-process SQL state machine operation failed.
  #[error("db error: {0}")]
  Db(Box<str>),
  /// Object storage operation failed.
  #[error("obj error: {0}")]
  Obj(Box<str>),
  /// Runtime initialization or I/O error.
  #[error("io error: {0}")]
  Io(Box<str>),
}

/// Convenience result alias for `anydb_demo_ops_cert`.
pub type OpsCertResult<T> = Result<T, OpsCertErr>;
