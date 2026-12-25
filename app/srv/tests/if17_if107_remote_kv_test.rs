#![cfg(all(feature = "role-kv", feature = "role-sql"))]

#[path = "if17_if107_remote_kv_test/conformance_and_scan.rs"]
mod conformance_and_scan;
#[path = "if17_if107_remote_kv_test/locks_and_epoch.rs"]
mod locks_and_epoch;
#[path = "if17_if107_remote_kv_test/support.rs"]
mod support;
