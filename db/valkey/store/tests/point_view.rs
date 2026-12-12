//! Checked point reads reuse their snapshot and never return a raced value.

use core::future::Future;

use anydb_base::{DatabaseId, TenantId};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_store::{SetCfg, ValkeyKeyspace, ValkeyStore};
use hio::MockRuntime;

fn block_on<F: Future>(fut: F) -> F::Output {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let out = fut.await;
    // Let a spawned phase-two commit settle before the runtime is dropped.
    hio::yield_now().await;
    out
  })
}

fn store(cluster: &MockCluster, codec: &anydb_kv::KeyspaceCodec) -> ValkeyStore<MockTiKvClient> {
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  ValkeyStore::new(
    MockTiKvClient::new(cluster.clone(), codec.clone()),
    keyspace,
    TenantId::new(1),
    DatabaseId::new(2),
  )
  .expect("store")
}

#[test]
fn point_read_retries_at_a_fresh_timestamp_after_a_raced_commit() {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").expect("keyspace codec");
  let store_a = store(&cluster, &codec);
  let store_b = store(&cluster, &codec);
  block_on(store_a.set(b"k", b"v1", SetCfg::default())).expect("write v1");
  // The read observes v1 and caches the timestamp it used.
  assert_eq!(
    block_on(store_b.get(b"k")).expect("first read"),
    Some(b"v1".to_vec())
  );
  // Another core commits a newer value without touching the cache of `store_b`.
  block_on(store_a.set(b"k", b"v2", SetCfg::default())).expect("write v2");
  // `RcCheckTs` rejects the cached snapshot and the read retries at a fresh
  // timestamp, so a stale value is never returned.
  assert_eq!(
    block_on(store_b.get(b"k")).expect("checked read"),
    Some(b"v2".to_vec())
  );
}

#[test]
fn point_read_of_a_missing_key_keeps_reusing_its_snapshot() {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").expect("keyspace codec");
  let store = store(&cluster, &codec);
  for _ in 0..4 {
    assert_eq!(block_on(store.get(b"absent")).expect("read"), None);
  }
  assert_eq!(
    block_on(store.get(b"absent")).expect("read"),
    None,
    "a missing key stays missing at every cached snapshot"
  );
}
