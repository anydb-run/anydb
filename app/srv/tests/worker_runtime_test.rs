#![cfg(feature = "worker_workerd")]

#[path = "worker_runtime_test/dispatch_and_deploy.rs"]
mod dispatch_and_deploy;
#[path = "worker_runtime_test/if231_events.rs"]
mod if231_events;
#[path = "worker_runtime_test/if257_commit_timeout.rs"]
mod if257_commit_timeout;
#[path = "worker_runtime_test/loop_and_host.rs"]
mod loop_and_host;
#[path = "worker_runtime_test/s14_pg_invoke_loop.rs"]
mod s14_pg_invoke_loop;
#[path = "worker_runtime_test/support.rs"]
mod support;
#[path = "worker_runtime_test/wake_and_cancel.rs"]
mod wake_and_cancel;
