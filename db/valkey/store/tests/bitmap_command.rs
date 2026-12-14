use core::{cell::Cell, future::Future};

use anydb_base::{DatabaseId, TenantId};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_store::{
  BITMAP_MAX_BITS, BitUnit, Error, PhysDb, STRING_CHUNK_BYTES, SetCfg, ValkeyKeyspace, ValkeyMeta,
  ValkeyStore, ValkeyType, chunk_key, decode_meta, meta_key,
};
use hio::MockRuntime;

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
    // Let spawned phase-two commits settle before the runtime is dropped.
    hio::yield_now().await;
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

fn meta_of(cluster: &MockCluster, keyspace: &ValkeyKeyspace, key: &[u8]) -> Option<ValkeyMeta> {
  let physical = keyspace.pack(&meta_key(tenant(), phys(), key));
  cluster
    .get_value(&physical, cluster.tso_one())
    .map(|raw| decode_meta(&raw).unwrap())
}

fn chunk_value(
  cluster: &MockCluster,
  keyspace: &ValkeyKeyspace,
  version: u64,
  idx: u32,
) -> Option<Vec<u8>> {
  let physical = keyspace.pack(&chunk_key(tenant(), phys(), version, idx));
  cluster.get_value(&physical, cluster.tso_one())
}

fn version_of(cluster: &MockCluster, keyspace: &ValkeyKeyspace, key: &[u8]) -> u64 {
  meta_of(cluster, keyspace, key).unwrap().version
}

#[test]
fn set_get_roundtrip_uses_msb_bit_order() {
  let (store, cluster, keyspace) = store();
  assert!(!block_on(store.get_bit(b"k", 0)).unwrap());
  assert!(!block_on(store.set_bit(b"k", 0, true)).unwrap());
  assert!(!block_on(store.set_bit(b"k", 7, true)).unwrap());
  assert!(!block_on(store.set_bit(b"k", 8, true)).unwrap());
  assert!(block_on(store.get_bit(b"k", 0)).unwrap());
  assert!(block_on(store.get_bit(b"k", 7)).unwrap());
  assert!(block_on(store.get_bit(b"k", 8)).unwrap());
  assert!(!block_on(store.get_bit(b"k", 1)).unwrap());
  assert!(!block_on(store.get_bit(b"k", 1_000)).unwrap());
  let meta = meta_of(&cluster, &keyspace, b"k").unwrap();
  assert_eq!(meta.kind, ValkeyType::String);
  assert_eq!(meta.exact_len, 2);
  assert_eq!(meta.ext_header, vec![0b1000_0001, 0b1000_0000]);
  assert_eq!(
    block_on(store.get(b"k")).unwrap(),
    Some(vec![0b1000_0001, 0b1000_0000])
  );
  assert!(block_on(store.set_bit(b"k", 0, false)).unwrap());
  assert!(!block_on(store.get_bit(b"k", 0)).unwrap());
}

#[test]
fn far_writes_keep_zero_chunks_sparse() {
  let (store, cluster, keyspace) = store();
  let far = 3 * STRING_CHUNK_BYTES as u64 * 8;
  block_on(store.set_bit(b"k", 0, true)).unwrap();
  block_on(store.set_bit(b"k", far, true)).unwrap();
  let meta = meta_of(&cluster, &keyspace, b"k").unwrap();
  assert_eq!(meta.exact_len, 3 * STRING_CHUNK_BYTES as i64 + 1);
  assert!(chunk_value(&cluster, &keyspace, meta.version, 0).is_some());
  assert!(chunk_value(&cluster, &keyspace, meta.version, 1).is_none());
  assert!(chunk_value(&cluster, &keyspace, meta.version, 2).is_none());
  let tail = chunk_value(&cluster, &keyspace, meta.version, 3).unwrap();
  assert_eq!(tail, vec![0b1000_0000]);
  block_on(store.set_bit(b"k", 0, false)).unwrap();
  block_on(store.set_bit(b"k", far, false)).unwrap();
  assert_eq!(
    meta_of(&cluster, &keyspace, b"k").unwrap().exact_len,
    3 * STRING_CHUNK_BYTES as i64 + 1
  );
  assert!(!block_on(store.get_bit(b"k", 0)).unwrap());
  assert!(!block_on(store.get_bit(b"k", far)).unwrap());
  assert!(chunk_value(&cluster, &keyspace, meta.version, 0).is_none());
  assert!(chunk_value(&cluster, &keyspace, meta.version, 3).is_none());
}

#[test]
fn offset_limit_is_enforced() {
  let (store, ..) = store();
  assert!(matches!(
    block_on(store.set_bit(b"k", BITMAP_MAX_BITS, true)),
    Err(Error::BitOffset)
  ));
  assert!(matches!(
    block_on(store.get_bit(b"k", BITMAP_MAX_BITS)),
    Err(Error::BitOffset)
  ));
  let last = BITMAP_MAX_BITS - 1;
  block_on(store.set_bit(b"k", last, true)).unwrap();
  assert!(block_on(store.get_bit(b"k", last)).unwrap());
  assert!(!block_on(store.get_bit(b"k", last - 1)).unwrap());
}

#[test]
fn bitcount_supports_byte_and_bit_units() {
  let (store, ..) = store();
  for offset in [0_u64, 1, 8, 15] {
    block_on(store.set_bit(b"k", offset, true)).unwrap();
  }
  assert_eq!(
    block_on(store.bit_count(b"k", None, BitUnit::Byte)).unwrap(),
    4
  );
  assert_eq!(
    block_on(store.bit_count(b"k", Some((0, 0)), BitUnit::Byte)).unwrap(),
    2
  );
  assert_eq!(
    block_on(store.bit_count(b"k", Some((1, 1)), BitUnit::Byte)).unwrap(),
    2
  );
  assert_eq!(
    block_on(store.bit_count(b"k", Some((-1, -1)), BitUnit::Byte)).unwrap(),
    2
  );
  assert_eq!(
    block_on(store.bit_count(b"k", Some((0, 1)), BitUnit::Bit)).unwrap(),
    2
  );
  assert_eq!(
    block_on(store.bit_count(b"k", Some((8, 8)), BitUnit::Bit)).unwrap(),
    1
  );
  assert_eq!(
    block_on(store.bit_count(b"k", Some((100, 200)), BitUnit::Byte)).unwrap(),
    0
  );
  assert_eq!(
    block_on(store.bit_count(b"k", Some((0, -100)), BitUnit::Byte)).unwrap(),
    2
  );
  assert_eq!(
    block_on(store.bit_count(b"k", Some((-100, 1)), BitUnit::Byte)).unwrap(),
    4
  );
  assert_eq!(
    block_on(store.bit_count(b"k", None, BitUnit::Byte)).unwrap(),
    4
  );
}

#[test]
fn bit_commands_interoperate_with_plain_strings() {
  let (store, ..) = store();
  assert_eq!(
    block_on(store.bit_count(b"absent", None, BitUnit::Byte)).unwrap(),
    0
  );
  block_on(store.set(b"text", b"hello", SetCfg::default())).unwrap();
  assert_eq!(
    block_on(store.bit_count(b"text", None, BitUnit::Byte)).unwrap(),
    21
  );
  assert!(!block_on(store.get_bit(b"text", 0)).unwrap());
  assert!(!block_on(store.set_bit(b"text", 0, true)).unwrap());
  assert!(block_on(store.get_bit(b"text", 0)).unwrap());
  assert_eq!(
    block_on(store.get(b"text")).unwrap(),
    Some(vec![0b1110_1000, b'e', b'l', b'l', b'o'])
  );
  assert_eq!(
    block_on(store.bit_count(b"text", None, BitUnit::Byte)).unwrap(),
    22
  );
  assert_eq!(
    block_on(store.bit_pos(b"text", true, None, BitUnit::Byte)).unwrap(),
    0
  );
}

#[test]
fn bitpos_covers_unbounded_and_bounded_ranges() {
  let (store, ..) = store();
  assert_eq!(
    block_on(store.bit_pos(b"absent", false, None, BitUnit::Byte)).unwrap(),
    0
  );
  assert_eq!(
    block_on(store.bit_pos(b"absent", true, None, BitUnit::Byte)).unwrap(),
    -1
  );
  for offset in [0_u64, 9] {
    block_on(store.set_bit(b"k", offset, true)).unwrap();
  }
  assert_eq!(
    block_on(store.bit_pos(b"k", true, None, BitUnit::Byte)).unwrap(),
    0
  );
  assert_eq!(
    block_on(store.bit_pos(b"k", false, None, BitUnit::Byte)).unwrap(),
    1
  );
  assert_eq!(
    block_on(store.bit_pos(b"k", true, Some((1, Some(2))), BitUnit::Byte)).unwrap(),
    9
  );
  assert_eq!(
    block_on(store.bit_pos(b"k", true, Some((1, Some(2))), BitUnit::Bit)).unwrap(),
    -1
  );
  assert_eq!(
    block_on(store.bit_pos(b"k", true, Some((9, Some(9))), BitUnit::Bit)).unwrap(),
    9
  );
  assert_eq!(
    block_on(store.bit_pos(b"k", true, Some((10, Some(10))), BitUnit::Bit)).unwrap(),
    -1
  );
  assert_eq!(
    block_on(store.bit_pos(b"k", false, Some((0, Some(0))), BitUnit::Bit)).unwrap(),
    -1
  );
  assert_eq!(
    block_on(store.bit_pos(b"k", false, Some((1, Some(1))), BitUnit::Bit)).unwrap(),
    1
  );
  assert_eq!(
    block_on(store.bit_pos(b"k", true, Some((-7, Some(-7))), BitUnit::Bit)).unwrap(),
    9
  );
  assert_eq!(
    block_on(store.bit_pos(b"k", true, Some((-1, Some(-1))), BitUnit::Bit)).unwrap(),
    -1
  );
}

#[test]
fn bitpos_returns_padding_bit_after_all_ones() {
  let (store, ..) = store();
  for offset in 0..16_u64 {
    block_on(store.set_bit(b"k", offset, true)).unwrap();
  }
  assert_eq!(
    block_on(store.bit_pos(b"k", false, None, BitUnit::Byte)).unwrap(),
    16
  );
  assert_eq!(
    block_on(store.bit_pos(b"k", true, None, BitUnit::Byte)).unwrap(),
    0
  );
  assert_eq!(
    block_on(store.bit_pos(b"k", false, Some((0, Some(15))), BitUnit::Bit)).unwrap(),
    -1
  );
  // An omitted end searches to the end of the string and reports len * 8,
  // while an explicit `-1` end reports `-1` when every searched bit is one.
  assert_eq!(
    block_on(store.bit_pos(b"k", false, Some((0, None)), BitUnit::Bit)).unwrap(),
    16
  );
  assert_eq!(
    block_on(store.bit_pos(b"k", false, Some((-1, None)), BitUnit::Bit)).unwrap(),
    16
  );
  assert_eq!(
    block_on(store.bit_pos(b"k", false, Some((0, Some(-1))), BitUnit::Bit)).unwrap(),
    -1
  );
  // A reversed negative range is empty instead of collapsing onto byte zero.
  assert_eq!(
    block_on(store.bit_pos(b"k", false, Some((-1, Some(-2))), BitUnit::Bit)).unwrap(),
    -1
  );
}

#[test]
fn del_queues_the_whole_bitmap_version() {
  let (store, cluster, keyspace) = store();
  block_on(store.set_bit(b"k", 0, true)).unwrap();
  block_on(store.set_bit(b"k", 3 * STRING_CHUNK_BYTES as u64 * 8, true)).unwrap();
  let version = version_of(&cluster, &keyspace, b"k");
  assert_eq!(block_on(store.del(&[b"k".to_vec()])).unwrap(), 1);
  assert!(chunk_value(&cluster, &keyspace, version, 0).is_some());
  assert!(chunk_value(&cluster, &keyspace, version, 3).is_some());
  let drain = block_on(store.drain_gc(8)).unwrap();
  assert_eq!(drain.task_cnt, 1);
  assert!(chunk_value(&cluster, &keyspace, version, 0).is_none());
  assert!(chunk_value(&cluster, &keyspace, version, 3).is_none());
}
