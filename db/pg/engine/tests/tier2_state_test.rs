//! Tier-2 catalog cell invariants: disjoint borrows and replication sharing.

use anydb_kv::TiKvClient;
use anydb_pg_engine::tier2::Tier2State;

#[test]
fn disjoint_catalog_maps_borrow_concurrently() {
  let state = Tier2State::<TiKvClient>::default();
  // Two disjoint catalog cells accept simultaneous mutable borrows; a shared
  // cell would panic inside the probe.
  assert_eq!(state.disjoint_map_entry_cnt(), 0);
}

#[test]
fn replication_handle_shares_partition_and_gin_maps() {
  let state = Tier2State::<TiKvClient>::default();
  let handle = state.clone_repl_handle();
  assert!(state.shares_repl_map(&handle));
}
