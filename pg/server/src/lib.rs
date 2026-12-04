//! PostgreSQL 19 session state machine, SCRAM authentication and replication
//! dispatch.
//!
//! The crate sits below the application between `anydb_pg_net` and the engine
//! boundary in `anydb_pg_spi`. One [`Server`] belongs to one `hio` core, accepts
//! connections from that core's listener and runs every session inline, so no
//! session state crosses a lock or an atomic.
//!
//! ```text
//! pg/net listener
//!       |
//!    pg/server  -- AuthLookupSpi -> tenant, database and role metadata
//!       |
//!   SqlSessionSpi / ReplHandlerSpi
//! ```
//!
//! The session layer owns four concerns:
//!
//! * login routing (`SNI` > `options -c tenant=...` > `user@tenant` > default),
//!   SCRAM-SHA-256 and the PostgreSQL 19 parameter burst;
//! * simple and extended query processing, including the error state that skips
//!   messages until `Sync`;
//! * per-frame mixed routing of `replication=database` connections between SQL
//!   and the replication handler;
//! * the five timeouts resolved through
//!   [`anydb_base::EffectiveTimeout::resolve`] without a global runtime cap.
//!
//! Idle connections leave the reactor entirely: their socket and metadata move
//! into one [`anydb_net::IdleConnPool`], and a one-hertz sweep enforces
//! `idle_session_timeout` and coldens the overlay after a longer quiet period.

mod auth;
mod cancel;
mod encode;
mod error;
mod guc;
mod idle;
mod query;
mod scratch;
mod server;
mod session;
mod startup;
mod timeout;

pub use anydb_pg_net::TlsMode;
pub use cancel::CancelCfg;
#[doc(hidden)]
pub use cancel::CancelSecret;
pub use error::{Error, Result};
pub use idle::{IdleConn, OVERLAY_INITIAL_CAPACITY, PgIdleSession};
#[doc(hidden)]
pub use query::{PrepEntry, PrepTable};
#[doc(hidden)]
pub use scratch::WireScratch;
pub use server::{Server, ServerStat, SessionOpenSpi};
#[doc(hidden)]
pub use session::ActiveSession;
#[doc(hidden)]
pub use session::prep_upsert;
pub use startup::ServerCfg;
