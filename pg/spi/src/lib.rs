//! Static-dispatch boundary between the PostgreSQL front end and the engine.
//!
//! This crate sits below `pg/repl`, `pg/server`, `app/embed` and `app/srv`, so
//! those crates compile and run their own tests without depending on each
//! other. Every trait is implemented by one concrete `!Send` type and resolved
//! statically: there is no `dyn` dispatch, no lock, no atomic and no `Arc`.
//!
//! Result types borrow their column names and row payloads from the owning
//! session or replication stream. A caller encodes the batch to the wire and
//! drops it before the owner mutates again, which keeps the executor buffers
//! zero-copy.
//!
//! ```text
//! core/base, pg/proto, engine/catalog
//!                 |
//!               pg/spi
//!                 |
//!   pg/repl, pg/server, app/embed, app/srv
//! ```

mod auth;
mod exec;
mod repl;

use anydb_pg_err::PgDiag;

/// Result carrying the PostgreSQL wire diagnostic used across the boundary.
pub type PgResult<T> = Result<T, PgDiag>;

pub use auth::{
  AuthLookup, AuthLookupSpi, ConnSlotGuard, LoginReq, LoginRoute, ResolvedLogin, SYS_META_ROLE,
  SessionAuth, conn_limit_exceeded,
};
pub use exec::{
  ExecOutput, GucDelta, GucSetting, NotificationItem, RowBatch, SqlSessionSpi, StmtDescription,
  TxnState,
};
pub use repl::{ReplFrame, ReplHandlerSpi, ReplOutcome, ReplStreamSpi, is_repl_cmd};
