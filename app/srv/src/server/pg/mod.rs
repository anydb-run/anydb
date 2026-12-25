//! Per-core daemon assembly: PostgreSQL listeners, admin endpoint and drain.
//!
//! One daemon process runs one dedicated Infra core plus `worker_core_cnt` SQL
//! worker cores. Every worker owns an `SO_REUSEPORT` PostgreSQL listener, a
//! cancel inbox of its own and a per-worker session opener, so a connection
//! stays on the core that accepted it.

use core::time::Duration;

mod org_destroy;
mod org_destroy_resume;
pub(crate) mod sched;
mod serve;
mod topology;
mod worker;

/// Bounded wait granted to shutdown lease drains.
pub(crate) const NODE_LEASE_STOP_TIMEOUT: Duration = Duration::from_secs(5);

#[doc(hidden)]
pub use org_destroy_resume::{
  GC_RECOVERY_IDLE_MAX, GC_RECOVERY_IDLE_MIN, ORG_DESTROY_RESUME_BACKOFF_MAX,
  ORG_DESTROY_RESUME_BACKOFF_MIN, OrgDestroyResumeGuard, next_gc_idle_delay,
  resume_org_destroy_loop, spawn_gc_recovery_task, spawn_org_destroy_resume_task,
};
pub use serve::serve_instance;
pub(crate) use serve::serve_with_plugin_set;
#[doc(hidden)]
pub use topology::{cancel_server_cnt, check_cancel_core_cnt};
pub(crate) use topology::{
  topology_until_with_modules_and_roles, topology_until_with_modules_unpinned,
  topology_until_with_plugin_set,
};
#[doc(hidden)]
pub use worker::wait_local_db_sessions_zero;
