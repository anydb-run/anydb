//! Per-core daemon assembly: PostgreSQL listeners, admin endpoint and drain.
//!
//! One daemon process runs one dedicated Infra core plus `worker_core_cnt` SQL
//! worker cores. Every worker owns an `SO_REUSEPORT` PostgreSQL listener, a
//! cancel inbox of its own and a per-worker session opener, so a connection
//! stays on the core that accepted it.

use core::time::Duration;

#[cfg(feature = "dns")]
mod dns_sql;
mod org_destroy;
mod org_destroy_resume;
#[cfg(feature = "role-s3")]
pub(crate) mod s3_cred;
pub(crate) mod sched;
mod serve;
#[cfg(feature = "mail_send")]
pub(crate) mod tls_cert;
mod topology;
pub(crate) mod trigger;
mod valkey;
mod worker;
mod worker_bg;

/// Bounded wait granted to shutdown lease drains.
pub(crate) const NODE_LEASE_STOP_TIMEOUT: Duration = Duration::from_secs(5);

#[doc(hidden)]
pub use org_destroy_resume::{
  GC_RECOVERY_IDLE_MAX, GC_RECOVERY_IDLE_MIN, ORG_DESTROY_RESUME_BACKOFF_MAX,
  ORG_DESTROY_RESUME_BACKOFF_MIN, ORG_DESTROY_RESUME_PASS_TIMEOUT_MS, OrgDestroyResumeGuard,
  deadline_after_ms, recovery_deadline, resume_org_destroy_loop, spawn_gc_recovery_task,
  spawn_org_destroy_resume_task,
};
#[doc(hidden)]
pub use serve::ensure_root_default_pg_database;
pub use serve::serve_instance;
pub(super) use serve::serve_with_plugin_set;
#[doc(hidden)]
pub use topology::{cancel_server_cnt, check_cancel_core_cnt};
pub(crate) use topology::{
  topology_until_with_modules_and_roles, topology_until_with_modules_unpinned,
  topology_until_with_plugin_set,
};
pub(in crate::server) use worker_bg::PgAuthInvalCtrl;
#[doc(hidden)]
pub use worker_bg::{BACKGROUND_DRAIN_TIMEOUT, drain_worker_background_tasks};
