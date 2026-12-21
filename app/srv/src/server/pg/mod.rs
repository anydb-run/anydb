//! Per-core daemon assembly: PostgreSQL listeners, admin endpoint and drain.
//!
//! One daemon process runs one dedicated Infra core plus `worker_core_cnt` SQL
//! worker cores. Every worker owns an `SO_REUSEPORT` PostgreSQL listener, a
//! cancel inbox of its own and a per-worker session opener, so a connection
//! stays on the core that accepted it.

mod node_lease;
mod opener;
mod org_destroy;
mod org_destroy_resume;
pub(crate) mod sched;
mod serve;
mod topology;
mod worker;

pub use opener::TikvOpener;
#[doc(hidden)]
pub use org_destroy_resume::{
  GC_RECOVERY_IDLE_MAX, GC_RECOVERY_IDLE_MIN, ORG_DESTROY_RESUME_BACKOFF_MAX,
  ORG_DESTROY_RESUME_BACKOFF_MIN, next_gc_idle_delay, resume_org_destroy_loop,
  spawn_gc_recovery_task, spawn_org_destroy_resume_task,
};
pub use serve::serve_instance;
pub(crate) use serve::serve_with_plugin_set;
pub(crate) use topology::topology_until_with_plugin_set;
#[doc(hidden)]
pub use worker::wait_local_db_sessions_zero;
