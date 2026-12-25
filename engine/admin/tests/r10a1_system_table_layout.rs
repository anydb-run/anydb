//! R03 static control-plane table ID uniqueness and bounded scan range regression.

mod support;
#[path = "support/trace.rs"]
mod trace;

use anydb_admin_core::KvAdminPlane;
use anydb_base::{KeyBound, KeyRange, OrgId, TimeoutBudget};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_rel_sys::CONTROL_PLANE_SCHEMA_LI;
use anydb_spi_kv::{KvStore, KvTxn};
use hlc_clock::HlcTs;
use support::block_on;
use trace::TraceKvStore;

#[test]
fn system_table_ids_are_unique_across_r03_schemas() {
  for (i, left) in CONTROL_PLANE_SCHEMA_LI.iter().enumerate() {
    for right in CONTROL_PLANE_SCHEMA_LI.iter().skip(i + 1) {
      assert_ne!(left.table_id, right.table_id);
    }
  }
  assert!(CONTROL_PLANE_SCHEMA_LI.len() >= 19);
}

#[test]
fn admin_scan_range_preserves_endpoints_and_skips_empty_ranges() {
  block_on(async {
    let cluster = MockKvCluster::new();
    let client = TraceKvStore::new(cluster.scoped_by_name("anydb").expect("scoped store"));
    let plane = KvAdminPlane::new(client.clone(), OrgId::new(1), "sys");
    let budget = TimeoutBudget::empty();
    let key_li: [&[u8]; 3] = [b"a", b"b", b"c"];
    let mut ts = HlcTs::ZERO;
    for key in key_li {
      let fence = client.shard_fence(key).expect("fence");
      let mut txn = client.begin(None).await.expect("begin seed");
      txn.put(key.to_vec(), key.to_vec()).expect("put seed");
      ts = txn
        .commit(&[fence], None)
        .await
        .expect("seed row")
        .commit_ts;
    }

    let closed = plane
      .scan_range_at(
        KeyRange::with_bound(
          KeyBound::Included(b"b".to_vec()),
          KeyBound::Included(b"b".to_vec()),
        ),
        10,
        ts,
        budget,
      )
      .await
      .expect("closed scan");
    assert_eq!(closed, vec![(b"b".to_vec(), b"b".to_vec())]);

    let excluded = plane
      .scan_range_at(
        KeyRange::with_bound(
          KeyBound::Excluded(b"a".to_vec()),
          KeyBound::Included(b"c".to_vec()),
        ),
        10,
        ts,
        budget,
      )
      .await
      .expect("excluded scan");
    assert_eq!(
      excluded.into_iter().map(|(key, _)| key).collect::<Vec<_>>(),
      vec![b"b".to_vec(), b"c".to_vec()]
    );

    let empty = KeyRange::with_bound(
      KeyBound::Included(b"a".to_vec()),
      KeyBound::Excluded(Vec::new()),
    );
    let before = client.scan_call_cnt();
    let rows = plane
      .scan_range_at(empty, 10, ts, budget)
      .await
      .expect("empty scan");
    assert!(rows.is_empty());
    assert_eq!(
      client.scan_call_cnt(),
      before,
      "empty range must not issue a backing scan"
    );
  });
}
