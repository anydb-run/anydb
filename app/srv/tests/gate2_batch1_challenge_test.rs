#![cfg(all(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-consensus",
  feature = "role-compact"
))]

mod common;
mod fenced_and_lock;
mod multi_witness;
