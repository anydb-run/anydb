//! Lifecycle, single-stop-bridge, readiness gate, graceful reload, and RPC drain tests (`IF125`).

mod common;
mod lifecycle;
mod reload_watcher;
#[cfg(feature = "role-obj")]
mod rpc_drain;
#[cfg(all(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-consensus",
  feature = "role-s3",
  feature = "role-compact"
))]
mod startup_gate;
