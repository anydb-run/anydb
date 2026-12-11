use core::{cell::Cell, future::Future};

use anydb_base::{DatabaseId, TenantId};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_queue::{QueueCfg, ValkeyQueue, chunk_key};
use anydb_valkey_store::{
  LIST_ENC_CHUNKED, LIST_ENC_INLINE, PhysDb, STRING_CHUNK_BYTES, ValkeyKeyspace, ValkeyMeta,
  ValkeyStore, decode_meta, meta_key,
};
use hio::{MockRuntime, yield_now};

thread_local! {
  static NOW_MS: Cell<u64> = const { Cell::new(1_700_000_000_000) };
}

fn now_ms() -> u64 {
  NOW_MS.with(Cell::get)
}

fn block_on<F: Future>(fut: F) -> F::Output {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let out = fut.await;
    yield_now().await;
    out
  })
}

fn tenant() -> TenantId {
  TenantId::new(1)
}

fn db() -> DatabaseId {
  DatabaseId::new(2)
}

fn phys() -> PhysDb {
  PhysDb::identity(db().get())
}

struct Fixture {
  queue: ValkeyQueue<MockTiKvClient>,
  store: ValkeyStore<MockTiKvClient>,
  cluster: MockCluster,
  keyspace: ValkeyKeyspace,
}

fn setup() -> Fixture {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster.clone(), codec);
  let queue = ValkeyQueue::new(
    client,
    keyspace.clone(),
    tenant(),
    db(),
    QueueCfg::default(),
  )
  .unwrap()
  .with_clock(now_ms);
  let codec = cluster.codec("anydb").unwrap();
  let client = MockTiKvClient::new(cluster.clone(), codec);
  let store = ValkeyStore::new(client, keyspace.clone(), tenant(), db())
    .unwrap()
    .with_clock(now_ms);
  Fixture {
    queue,
    store,
    cluster,
    keyspace,
  }
}

fn meta_of(fixture: &Fixture, key: &[u8]) -> Option<ValkeyMeta> {
  let physical = fixture.keyspace.pack(&meta_key(tenant(), phys(), key));
  fixture
    .cluster
    .get_value(&physical, fixture.cluster.tso_one())
    .map(|raw| decode_meta(&raw).unwrap())
}

fn chunk_value(fixture: &Fixture, version: u64, seq: i64) -> Option<Vec<u8>> {
  let physical = chunk_key(&fixture.keyspace, tenant(), phys(), version, seq);
  fixture
    .cluster
    .get_value(&physical, fixture.cluster.tso_one())
}

fn item(idx: usize) -> Vec<u8> {
  format!("v{idx}").into_bytes()
}

#[test]
fn pop_and_move_only_touch_the_boundary_chunks() {
  let fixture = setup();
  let queue = &fixture.queue;
  let item_li: Vec<Vec<u8>> = (0..200).map(item).collect();
  assert_eq!(block_on(queue.rpush(b"l", &item_li)).unwrap(), 200);
  let dst_item_li: Vec<Vec<u8>> = (0..100).map(item).collect();
  assert_eq!(block_on(queue.rpush(b"m", &dst_item_li)).unwrap(), 100);
  let version = meta_of(&fixture, b"l").unwrap().version;
  let dst_version = meta_of(&fixture, b"m").unwrap().version;
  assert_eq!(block_on(queue.lpop(b"l", 1)).unwrap(), vec![item(0)]);
  assert_eq!(block_on(queue.rpop(b"l", 1)).unwrap(), vec![item(199)]);
  // The interior chunks stay untouched by a single-element pop.
  assert!(chunk_value(&fixture, version, 1).is_some());
  let moved = block_on(queue.lmove(b"l", b"m", true, false)).unwrap();
  assert_eq!(moved, Some(item(1)));
  // A chunked move rewrites only the boundary chunks and keeps both versions.
  let src_after = meta_of(&fixture, b"l").unwrap();
  let dst_after = meta_of(&fixture, b"m").unwrap();
  assert_eq!(src_after.version, version);
  assert_eq!(dst_after.version, dst_version);
  assert!(chunk_value(&fixture, version, 1).is_some());
  assert!(chunk_value(&fixture, dst_version, 0).is_some());
  assert_eq!(
    block_on(queue.lrange(b"l", 0, 1)).unwrap(),
    vec![item(2), item(3)]
  );
  let dst_all = block_on(queue.lrange(b"m", 0, -1)).unwrap();
  assert_eq!(dst_all.len(), 101);
  assert_eq!(dst_all.last(), Some(&item(1)));
  assert_eq!(block_on(queue.llen(b"l")).unwrap(), 197);
  assert_eq!(block_on(queue.llen(b"m")).unwrap(), 101);
}

#[test]
fn self_move_rotates_in_place_without_changing_the_version() {
  let fixture = setup();
  let queue = &fixture.queue;
  let item_li: Vec<Vec<u8>> = (0..150).map(item).collect();
  assert_eq!(block_on(queue.rpush(b"l", &item_li)).unwrap(), 150);
  let version = meta_of(&fixture, b"l").unwrap().version;
  assert_eq!(
    block_on(queue.lmove(b"l", b"l", true, false)).unwrap(),
    Some(item(0))
  );
  assert_eq!(meta_of(&fixture, b"l").unwrap().version, version);
  let all = block_on(queue.lrange(b"l", 0, -1)).unwrap();
  assert_eq!(all.len(), 150);
  assert_eq!(all.first(), Some(&item(1)));
  assert_eq!(all.last(), Some(&item(0)));

  assert_eq!(
    block_on(queue.lmove(b"l", b"l", false, true)).unwrap(),
    Some(item(0))
  );
  assert_eq!(meta_of(&fixture, b"l").unwrap().version, version);
  let all = block_on(queue.lrange(b"l", 0, -1)).unwrap();
  assert_eq!(all.first(), Some(&item(0)));
  assert_eq!(all.last(), Some(&item(149)));
}

#[test]
fn large_ltrim_hands_the_old_version_to_gc() {
  let fixture = setup();
  let queue = &fixture.queue;
  let item_li: Vec<Vec<u8>> = (0..5_000).map(item).collect();
  assert_eq!(block_on(queue.rpush(b"l", &item_li)).unwrap(), 5_000);
  let old_version = meta_of(&fixture, b"l").unwrap().version;
  assert!(chunk_value(&fixture, old_version, 0).is_some());
  block_on(queue.ltrim(b"l", 4_800, -1)).unwrap();
  let next = meta_of(&fixture, b"l").unwrap();
  assert_ne!(next.version, old_version);
  assert_eq!(next.encoding_tag(), LIST_ENC_CHUNKED);
  let kept = block_on(queue.lrange(b"l", 0, -1)).unwrap();
  assert_eq!(kept.len(), 200);
  assert_eq!(kept.first(), Some(&item(4_800)));
  assert_eq!(kept.last(), Some(&item(4_999)));
  let drain = block_on(fixture.store.drain_gc(16)).unwrap();
  assert!(drain.task_cnt >= 1);
  assert!(chunk_value(&fixture, old_version, 0).is_none());
}

#[test]
fn inline_lset_over_the_ceiling_migrates_to_chunks() {
  let fixture = setup();
  let queue = &fixture.queue;
  let item_li = vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()];
  assert_eq!(block_on(queue.rpush(b"l", &item_li)).unwrap(), 3);
  assert_eq!(
    meta_of(&fixture, b"l").unwrap().encoding_tag(),
    LIST_ENC_INLINE
  );
  let large = vec![b'x'; STRING_CHUNK_BYTES + 1];
  assert!(block_on(queue.lset(b"l", 0, &large)).unwrap());
  let meta = meta_of(&fixture, b"l").unwrap();
  assert_eq!(meta.encoding_tag(), LIST_ENC_CHUNKED);
  assert_eq!(
    block_on(queue.lindex(b"l", 0)).unwrap(),
    Some(large.clone())
  );
  assert_eq!(
    block_on(queue.lrange(b"l", 1, -1)).unwrap(),
    vec![b"b".to_vec(), b"c".to_vec()]
  );
  assert!(block_on(queue.lset(b"l", 1, &large)).unwrap());
  assert_eq!(block_on(queue.lindex(b"l", 1)).unwrap(), Some(large));
}
