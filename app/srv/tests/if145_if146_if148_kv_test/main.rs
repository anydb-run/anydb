#![recursion_limit = "256"]
#![cfg(all(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-consensus",
  feature = "role-compact"
))]

mod common;
mod if158_fenced_drain;
mod lease_renew;
mod lock_fast_lane;
mod quorum;
mod sharding;
