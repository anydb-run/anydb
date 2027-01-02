#![recursion_limit = "256"]
#![cfg(all(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-compact",
  feature = "role-cron",
  feature = "role-consensus",
  feature = "role-s3"
))]

#[path = "sy1_42_compact_gc_and_dir_services_test/support.rs"]
mod support;

#[path = "sy1_42_compact_gc_and_dir_services_test/compact_gc.rs"]
mod compact_gc;

#[path = "sy1_42_compact_gc_and_dir_services_test/cron_lease_and_reject.rs"]
mod cron_lease_and_reject;

#[path = "sy1_42_compact_gc_and_dir_services_test/small_ttl.rs"]
mod small_ttl;
