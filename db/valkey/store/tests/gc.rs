use core::{
  cell::Cell,
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_base::{DatabaseId, TenantId, TimeoutBudget};
use anydb_kv::{MockCluster, MockTiKvClient, TiKvTxn, TxnCfg};
use anydb_valkey_store::{
  Expire, GC_RANGE_SCAN_LIMIT, GcDrain, STRING_CHUNK_BYTES, SetCfg, ValkeyKeyspace, ValkeyStore,
  chunk_key, decode_meta, gc_key, meta_key,
};

thread_local! {
  static NOW_MS: Cell<u64> = const { Cell::new(1_700_000_000_000) };
}

fn now_ms() -> u64 {
  NOW_MS.with(Cell::get)
}

fn set_now(ms: u64) {
  NOW_MS.with(|cell| cell.set(ms));
}

fn block_on<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(value) = fut.as_mut().poll(&mut cx) {
      return value;
    }
  }
}

fn tenant() -> TenantId {
  TenantId::new(1)
}

fn db() -> DatabaseId {
  DatabaseId::new(2)
}

fn store() -> (ValkeyStore<MockTiKvClient>, MockCluster, ValkeyKeyspace) {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster.clone(), codec);
  let store = ValkeyStore::new(client, keyspace.clone(), tenant(), db())
    .unwrap()
    .with_clock(now_ms);
  (store, cluster, keyspace)
}

fn chunk_value(
  cluster: &MockCluster,
  keyspace: &ValkeyKeyspace,
  version: u64,
  idx: u32,
) -> Option<Vec<u8>> {
  let physical = keyspace.pack(&chunk_key(tenant(), db(), version, idx));
  cluster.get_value(&physical, cluster.tso_one())
}

fn version_of(cluster: &MockCluster, keyspace: &ValkeyKeyspace, key: &[u8]) -> u64 {
  let physical = keyspace.pack(&meta_key(tenant(), db(), key));
  let raw = cluster.get_value(&physical, cluster.tso_one()).unwrap();
  decode_meta(&raw).unwrap().version
}

fn large(byte: u8) -> Vec<u8> {
  vec![byte; 140_000]
}

#[test]
fn overwrite_queues_and_drains_the_old_version() {
  let (store, cluster, keyspace) = store();
  block_on(store.set(b"k", &large(b'a'), SetCfg::default())).unwrap();
  let first = version_of(&cluster, &keyspace, b"k");
  block_on(store.set(b"k", &large(b'b'), SetCfg::default())).unwrap();
  let second = version_of(&cluster, &keyspace, b"k");
  assert_ne!(first, second);
  assert!(chunk_value(&cluster, &keyspace, first, 0).is_some());

  let drain = block_on(store.drain_gc(16)).unwrap();
  assert_eq!(drain.task_cnt, 1);
  assert!(drain.key_cnt >= 3);
  assert!(chunk_value(&cluster, &keyspace, first, 0).is_none());
  assert!(chunk_value(&cluster, &keyspace, second, 0).is_some());
  assert_eq!(block_on(store.get(b"k")).unwrap(), Some(large(b'b')));

  let empty = block_on(store.drain_gc(16)).unwrap();
  assert_eq!(empty, GcDrain::default());
}

#[test]
fn del_enqueues_gc_without_a_foreground_sweep() {
  let (store, cluster, keyspace) = store();
  block_on(store.set(b"k", &large(b'a'), SetCfg::default())).unwrap();
  let version = version_of(&cluster, &keyspace, b"k");
  assert_eq!(block_on(store.del(&[b"k".to_vec()])).unwrap(), 1);
  assert_eq!(block_on(store.get(b"k")).unwrap(), None);
  assert!(chunk_value(&cluster, &keyspace, version, 0).is_some());

  let drain = block_on(store.drain_gc(8)).unwrap();
  assert_eq!(drain.task_cnt, 1);
  assert!(drain.key_cnt >= 3);
  assert!(chunk_value(&cluster, &keyspace, version, 0).is_none());
}

#[test]
fn unlink_uses_the_same_lazy_path() {
  let (store, cluster, keyspace) = store();
  block_on(store.set(b"k", &large(b'a'), SetCfg::default())).unwrap();
  let version = version_of(&cluster, &keyspace, b"k");
  assert_eq!(block_on(store.unlink(&[b"k".to_vec()])).unwrap(), 1);
  assert_eq!(block_on(store.get(b"k")).unwrap(), None);
  block_on(store.drain_gc(8)).unwrap();
  assert!(chunk_value(&cluster, &keyspace, version, 0).is_none());
}

#[test]
fn flush_db_queues_every_external_version() {
  let (store, cluster, keyspace) = store();
  block_on(store.set(b"inline", b"small", SetCfg::default())).unwrap();
  block_on(store.set(b"big", &large(b'a'), SetCfg::default())).unwrap();
  let version = version_of(&cluster, &keyspace, b"big");
  assert_eq!(block_on(store.flush_db()).unwrap(), 2);
  assert_eq!(block_on(store.get(b"inline")).unwrap(), None);
  assert_eq!(block_on(store.get(b"big")).unwrap(), None);
  assert!(chunk_value(&cluster, &keyspace, version, 0).is_some());

  let drain = block_on(store.drain_gc(8)).unwrap();
  assert_eq!(drain.task_cnt, 1);
  assert!(chunk_value(&cluster, &keyspace, version, 0).is_none());
}

#[test]
fn lazy_expiry_of_a_chunked_string_queues_gc() {
  let (store, cluster, keyspace) = store();
  let base = now_ms();
  block_on(store.set(
    b"k",
    &large(b'a'),
    SetCfg {
      expire: Some(Expire::Px(1_000)),
      ..SetCfg::default()
    },
  ))
  .unwrap();
  let version = version_of(&cluster, &keyspace, b"k");
  set_now(base + 1_001);
  assert_eq!(block_on(store.get(b"k")).unwrap(), None);
  assert!(chunk_value(&cluster, &keyspace, version, 0).is_some());

  let drain = block_on(store.drain_gc(8)).unwrap();
  assert_eq!(drain.task_cnt, 1);
  assert!(chunk_value(&cluster, &keyspace, version, 0).is_none());
}

#[test]
fn gc_of_one_container_keeps_another_version() {
  let (store, cluster, keyspace) = store();
  block_on(store.set(b"a", &large(b'a'), SetCfg::default())).unwrap();
  block_on(store.set(b"b", &large(b'b'), SetCfg::default())).unwrap();
  let version_a = version_of(&cluster, &keyspace, b"a");
  let version_b = version_of(&cluster, &keyspace, b"b");
  assert_ne!(version_a, version_b);

  block_on(store.del(&[b"a".to_vec()])).unwrap();
  block_on(store.drain_gc(8)).unwrap();
  assert!(chunk_value(&cluster, &keyspace, version_a, 0).is_none());
  assert!(chunk_value(&cluster, &keyspace, version_b, 0).is_some());
  assert_eq!(block_on(store.get(b"b")).unwrap(), Some(large(b'b')));
}

#[test]
fn partial_gc_keeps_the_task_until_the_version_is_empty() {
  let (store, cluster, keyspace) = store();
  let value = vec![b'a'; (GC_RANGE_SCAN_LIMIT + 1) * STRING_CHUNK_BYTES];
  block_on(store.set(b"k", &value, SetCfg::default())).unwrap();
  let version = version_of(&cluster, &keyspace, b"k");
  block_on(store.del(&[b"k".to_vec()])).unwrap();

  let first = block_on(store.drain_gc(1)).unwrap();
  assert_eq!(first.task_cnt, 0);
  assert_eq!(first.key_cnt, GC_RANGE_SCAN_LIMIT);

  let second = block_on(store.drain_gc(1)).unwrap();
  assert_eq!(second.task_cnt, 1);
  assert_eq!(second.key_cnt, 1);
  assert!(chunk_value(&cluster, &keyspace, version, GC_RANGE_SCAN_LIMIT as u32).is_none());
}

#[test]
fn drain_ignores_foreign_queue() {
  let (store, cluster, keyspace) = store();
  let codec = cluster.codec("anydb").unwrap();
  let mut txn = block_on(TiKvTxn::begin_mock(
    cluster.clone(),
    codec,
    TxnCfg::new(),
    TimeoutBudget::empty(),
  ))
  .unwrap();
  let foreign = gc_key(TenantId::new(9), db(), 123);
  txn.put(&foreign, &[0_u8; 24]).unwrap();
  block_on(txn.commit()).unwrap();

  block_on(store.set(b"k", &large(b'a'), SetCfg::default())).unwrap();
  block_on(store.del(&[b"k".to_vec()])).unwrap();
  let drain = block_on(store.drain_gc(1)).unwrap();
  assert_eq!(drain.task_cnt, 1);

  let physical = keyspace.pack(&foreign);
  assert!(cluster.get_value(&physical, cluster.tso_one()).is_some());
}

#[test]
fn flush_db_deletes_more_than_one_batch() {
  let (store, ..) = store();
  let key_li: Vec<Vec<u8>> = (0..260).map(|idx| format!("k{idx}").into_bytes()).collect();
  for key in &key_li {
    block_on(store.set(key, b"v", SetCfg::default())).unwrap();
  }
  assert_eq!(block_on(store.flush_db()).unwrap(), 260);
  assert_eq!(block_on(store.get(b"k0")).unwrap(), None);
  assert_eq!(block_on(store.get(b"k259")).unwrap(), None);
}

#[test]
fn drain_with_zero_budget_is_a_noop() {
  let (store, cluster, keyspace) = store();
  block_on(store.set(b"k", &large(b'a'), SetCfg::default())).unwrap();
  let version = version_of(&cluster, &keyspace, b"k");
  block_on(store.del(&[b"k".to_vec()])).unwrap();
  let drain = block_on(store.drain_gc(0)).unwrap();
  assert_eq!(drain, GcDrain::default());
  assert!(chunk_value(&cluster, &keyspace, version, 0).is_some());
}
