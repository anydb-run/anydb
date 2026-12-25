#![cfg(all(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-consensus",
  feature = "role-compact"
))]

mod common;
mod lease_renew;
mod lock_fast_lane;
mod quorum;
mod sharding;
