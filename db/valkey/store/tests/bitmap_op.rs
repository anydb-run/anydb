use core::{
  cell::Cell,
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_base::{DatabaseId, TenantId};
use anydb_kv::{MockCluster, MockTiKvClient};
use anydb_valkey_store::{
  BitOp, BitUnit, Error, SetCfg, ValkeyKeyspace, ValkeyMeta, ValkeyStore, ValkeyType, chunk_key,
  decode_meta, meta_key,
};

thread_local! {
  static NOW_MS: Cell<u64> = const { Cell::new(1_700_000_000_000) };
}

fn now_ms() -> u64 {
  NOW_MS.with(Cell::get)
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

fn meta_of(cluster: &MockCluster, keyspace: &ValkeyKeyspace, key: &[u8]) -> Option<ValkeyMeta> {
  let physical = keyspace.pack(&meta_key(tenant(), db(), key));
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
  let physical = keyspace.pack(&chunk_key(tenant(), db(), version, idx));
  cluster.get_value(&physical, cluster.tso_one())
}

fn fill(store: &ValkeyStore<MockTiKvClient>, key: &[u8], bit_li: &[u64]) {
  for offset in bit_li {
    block_on(store.set_bit(key, *offset, true)).unwrap();
  }
}

fn count(store: &ValkeyStore<MockTiKvClient>, key: &[u8]) -> u64 {
  block_on(store.bit_count(key, None, BitUnit::Bit)).unwrap()
}

#[test]
fn boolean_operations_combine_source_bits() {
  let (store, ..) = store();
  fill(&store, b"left", &[0, 1, 2]);
  fill(&store, b"right", &[1, 2, 3]);
  let left = vec![b"left".to_vec()];
  let right = vec![b"right".to_vec()];
  let both = vec![b"left".to_vec(), b"right".to_vec()];

  assert_eq!(
    block_on(store.bit_op(BitOp::And, b"and", &both)).unwrap(),
    1
  );
  assert_eq!(count(&store, b"and"), 2);
  assert!(block_on(store.get_bit(b"and", 1)).unwrap());
  assert!(block_on(store.get_bit(b"and", 2)).unwrap());

  assert_eq!(block_on(store.bit_op(BitOp::Or, b"or", &both)).unwrap(), 1);
  assert_eq!(count(&store, b"or"), 4);

  assert_eq!(
    block_on(store.bit_op(BitOp::Xor, b"xor", &both)).unwrap(),
    1
  );
  assert_eq!(count(&store, b"xor"), 2);
  assert!(block_on(store.get_bit(b"xor", 0)).unwrap());
  assert!(block_on(store.get_bit(b"xor", 3)).unwrap());
  assert!(!block_on(store.get_bit(b"xor", 1)).unwrap());

  assert_eq!(
    block_on(store.bit_op(BitOp::Not, b"not", &left)).unwrap(),
    1
  );
  assert_eq!(count(&store, b"not"), 5);
  assert!(!block_on(store.get_bit(b"not", 0)).unwrap());
  assert!(block_on(store.get_bit(b"not", 3)).unwrap());
  assert!(block_on(store.get_bit(b"not", 7)).unwrap());
  assert_eq!(
    block_on(store.bit_op(BitOp::Not, b"not2", &right)).unwrap(),
    1
  );
  assert_eq!(count(&store, b"not2"), 5);
}

#[test]
fn result_length_is_the_longest_source() {
  let (store, cluster, keyspace) = store();
  fill(&store, b"short", &[7]);
  fill(&store, b"long", &[15]);
  let src_li = vec![b"short".to_vec(), b"long".to_vec()];
  assert_eq!(
    block_on(store.bit_op(BitOp::And, b"dst", &src_li)).unwrap(),
    2
  );
  assert_eq!(count(&store, b"dst"), 0);
  assert_eq!(meta_of(&cluster, &keyspace, b"dst").unwrap().exact_len, 2);
  assert_eq!(
    block_on(store.bit_op(BitOp::Or, b"dst", &src_li)).unwrap(),
    2
  );
  assert_eq!(count(&store, b"dst"), 2);
}

#[test]
fn missing_sources_are_empty_and_delete_the_destination() {
  let (store, cluster, keyspace) = store();
  fill(&store, b"dst", &[0]);
  assert_eq!(
    block_on(store.bit_op(BitOp::Or, b"dst", &[b"absent".to_vec()])).unwrap(),
    0
  );
  assert!(meta_of(&cluster, &keyspace, b"dst").is_none());
  assert_eq!(count(&store, b"absent"), 0);
}

#[test]
fn non_bitmap_destination_is_overwritten() {
  let (store, cluster, keyspace) = store();
  block_on(store.set(b"dst", b"plain", SetCfg::default())).unwrap();
  fill(&store, b"src", &[0, 4]);
  assert_eq!(
    block_on(store.bit_op(BitOp::Or, b"dst", &[b"src".to_vec()])).unwrap(),
    1
  );
  let meta = meta_of(&cluster, &keyspace, b"dst").unwrap();
  assert_eq!(meta.kind, ValkeyType::Bitmap);
  assert!(block_on(store.get_bit(b"dst", 0)).unwrap());
  assert!(block_on(store.get_bit(b"dst", 4)).unwrap());
  assert!(matches!(block_on(store.get(b"dst")), Err(Error::WrongType)));
}

#[test]
fn non_bitmap_source_is_a_wrong_type() {
  let (store, ..) = store();
  block_on(store.set(b"src", b"plain", SetCfg::default())).unwrap();
  assert!(matches!(
    block_on(store.bit_op(BitOp::Or, b"dst", &[b"src".to_vec()])),
    Err(Error::WrongType)
  ));
  fill(&store, b"src2", &[0]);
  block_on(store.set(b"plain", b"x", SetCfg::default())).unwrap();
  assert!(matches!(
    block_on(store.bit_op(BitOp::Or, b"dst", &[b"src2".to_vec(), b"plain".to_vec()])),
    Err(Error::WrongType)
  ));
}

#[test]
fn not_requires_exactly_one_source() {
  let (store, ..) = store();
  fill(&store, b"a", &[0]);
  fill(&store, b"b", &[1]);
  assert!(matches!(
    block_on(store.bit_op(BitOp::Not, b"dst", &[])),
    Err(Error::BadOption)
  ));
  assert!(matches!(
    block_on(store.bit_op(BitOp::Not, b"dst", &[b"a".to_vec(), b"b".to_vec()])),
    Err(Error::BadOption)
  ));
}

#[test]
fn destination_may_also_be_a_source() {
  let (store, ..) = store();
  fill(&store, b"dst", &[0, 2]);
  assert_eq!(
    block_on(store.bit_op(BitOp::Not, b"dst", &[b"dst".to_vec()])).unwrap(),
    1
  );
  assert!(!block_on(store.get_bit(b"dst", 0)).unwrap());
  assert!(!block_on(store.get_bit(b"dst", 2)).unwrap());
  assert!(block_on(store.get_bit(b"dst", 1)).unwrap());
}

#[test]
fn all_zero_result_keeps_a_logical_length() {
  let (store, cluster, keyspace) = store();
  fill(&store, b"a", &[0]);
  fill(&store, b"b", &[1]);
  assert_eq!(
    block_on(store.bit_op(BitOp::And, b"dst", &[b"a".to_vec(), b"b".to_vec()])).unwrap(),
    1
  );
  let meta = meta_of(&cluster, &keyspace, b"dst").unwrap();
  assert_eq!(meta.exact_len, 1);
  assert_eq!(count(&store, b"dst"), 0);
  assert!(chunk_value(&cluster, &keyspace, meta.version, 0).is_none());
}

#[test]
fn sparse_high_offset_operations_touch_only_populated_chunks() {
  let (store, cluster, keyspace) = store();
  let first = 3_000_000_000_u64;
  fill(&store, b"left", &[first, first + 1]);
  fill(&store, b"right", &[first + 1, first + 2]);
  let both = vec![b"left".to_vec(), b"right".to_vec()];
  let expected_len = (first + 2) / 8 + 1;
  assert_eq!(expected_len, 375_000_001);

  assert_eq!(
    block_on(store.bit_op(BitOp::And, b"and", &both)).unwrap(),
    expected_len
  );
  assert_eq!(count(&store, b"and"), 1);
  assert!(block_on(store.get_bit(b"and", first + 1)).unwrap());
  assert!(!block_on(store.get_bit(b"and", first)).unwrap());
  assert!(!block_on(store.get_bit(b"and", first + 2)).unwrap());

  assert_eq!(
    block_on(store.bit_op(BitOp::Or, b"or", &both)).unwrap(),
    expected_len
  );
  assert_eq!(count(&store, b"or"), 3);
  assert!(block_on(store.get_bit(b"or", first)).unwrap());
  assert!(block_on(store.get_bit(b"or", first + 1)).unwrap());
  assert!(block_on(store.get_bit(b"or", first + 2)).unwrap());

  assert_eq!(
    block_on(store.bit_op(BitOp::Xor, b"xor", &both)).unwrap(),
    expected_len
  );
  assert_eq!(count(&store, b"xor"), 2);
  assert!(block_on(store.get_bit(b"xor", first)).unwrap());
  assert!(!block_on(store.get_bit(b"xor", first + 1)).unwrap());
  assert!(block_on(store.get_bit(b"xor", first + 2)).unwrap());

  let chunk = first / 32_768;
  assert_eq!(chunk, 91_552);
  for key in [b"and".as_slice(), b"or".as_slice(), b"xor".as_slice()] {
    let meta = meta_of(&cluster, &keyspace, key).unwrap();
    assert!(chunk_value(&cluster, &keyspace, meta.version, chunk as u32).is_some());
    assert!(chunk_value(&cluster, &keyspace, meta.version, 0).is_none());
    assert!(chunk_value(&cluster, &keyspace, meta.version, chunk as u32 - 1).is_none());
    assert!(chunk_value(&cluster, &keyspace, meta.version, chunk as u32 + 1).is_none());
  }
}

#[test]
fn overwriting_a_bitmap_queues_the_old_version() {
  let (store, cluster, keyspace) = store();
  fill(&store, b"dst", &[0]);
  let old_version = meta_of(&cluster, &keyspace, b"dst").unwrap().version;
  fill(&store, b"src", &[9]);
  assert_eq!(
    block_on(store.bit_op(BitOp::Or, b"dst", &[b"src".to_vec()])).unwrap(),
    2
  );
  let new_version = meta_of(&cluster, &keyspace, b"dst").unwrap().version;
  assert_ne!(old_version, new_version);
  assert!(chunk_value(&cluster, &keyspace, old_version, 0).is_some());
  let drain = block_on(store.drain_gc(8)).unwrap();
  assert_eq!(drain.task_cnt, 1);
  assert!(chunk_value(&cluster, &keyspace, old_version, 0).is_none());
  assert!(chunk_value(&cluster, &keyspace, new_version, 0).is_some());
}
