#![cfg(all(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-consensus",
  feature = "role-sql"
))]

mod common;
mod e2e_loop;
mod if37_drain_kill;
mod if37_three_kv;
