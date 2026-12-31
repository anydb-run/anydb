#![recursion_limit = "256"]
#[cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-consensus"))]
mod assembly;
mod common;
#[cfg(all(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-consensus",
  feature = "worker_workerd"
))]
mod if175_wake;
#[cfg(feature = "role-kv")]
mod if185_budget;
mod worker_validation;
