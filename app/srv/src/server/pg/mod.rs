//! Per-core daemon assembly: PostgreSQL listeners, admin endpoint and drain.
//!
//! One daemon process runs one dedicated Infra core plus `worker_core_cnt` SQL
//! worker cores. Every worker owns an `SO_REUSEPORT` PostgreSQL listener, a
//! cancel inbox of its own and a per-worker session opener, so a connection
//! stays on the core that accepted it.

mod opener;
mod serve;
mod topology;
mod worker;

pub use opener::TikvOpener;
pub use serve::serve_instance;
pub(crate) use serve::serve_with_plugin_set;
pub(crate) use topology::topology_until_with_plugin_set;
#[doc(hidden)]
pub use worker::wait_local_db_sessions_zero;
