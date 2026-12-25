#![cfg(all(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-consensus",
  feature = "role-sql"
))]

mod cdc_multicore;
mod cdc_single_core;
mod common;
mod node_layout;
mod topo_leases;
mod witness_reconfig;
