use core::{
  cell::Cell,
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_base::{DatabaseId, TenantId};
use anydb_kv::{MockCluster, MockTiKvClient};
use anydb_valkey_store::{
  BITMAP_MAX_BITS, BitFieldOffset, BitFieldOp, BitFieldType, BitOverflow, Error, SetCfg,
  ValkeyKeyspace, ValkeyMeta, ValkeyStore, decode_meta, meta_key,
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

fn signed(width: u8) -> BitFieldType {
  BitFieldType::new(true, width).unwrap()
}

fn unsigned(width: u8) -> BitFieldType {
  BitFieldType::new(false, width).unwrap()
}

fn get(kind: BitFieldType, offset: BitFieldOffset) -> BitFieldOp {
  BitFieldOp::Get { kind, offset }
}

fn set(
  kind: BitFieldType,
  offset: BitFieldOffset,
  value: i64,
  overflow: BitOverflow,
) -> BitFieldOp {
  BitFieldOp::Set {
    kind,
    offset,
    value,
    overflow,
  }
}

fn incr(
  kind: BitFieldType,
  offset: BitFieldOffset,
  increment: i64,
  overflow: BitOverflow,
) -> BitFieldOp {
  BitFieldOp::IncrBy {
    kind,
    offset,
    increment,
    overflow,
  }
}

#[test]
fn get_set_and_increment_are_sequential() {
  let (store, ..) = store();
  let op_li = [
    set(unsigned(8), BitFieldOffset::Index(0), 1, BitOverflow::Wrap),
    get(unsigned(8), BitFieldOffset::Index(0)),
    incr(unsigned(8), BitFieldOffset::Index(0), 2, BitOverflow::Wrap),
    get(unsigned(8), BitFieldOffset::Index(0)),
  ];
  let out = block_on(store.bit_field(b"k", &op_li)).unwrap();
  assert_eq!(out, vec![Some(0), Some(1), Some(3), Some(3)]);
  assert!(block_on(store.get_bit(b"k", 7)).unwrap());
}

#[test]
fn missing_key_get_reads_zero_without_creating_it() {
  let (store, cluster, keyspace) = store();
  let op_li = [get(signed(8), BitFieldOffset::Index(0))];
  assert_eq!(
    block_on(store.bit_field(b"k", &op_li)).unwrap(),
    vec![Some(0)]
  );
  assert!(meta_of(&cluster, &keyspace, b"k").is_none());
  assert_eq!(
    block_on(store.bit_field_ro(b"k", &op_li)).unwrap(),
    vec![Some(0)]
  );
  assert!(meta_of(&cluster, &keyspace, b"k").is_none());
}

#[test]
fn signed_fields_roundtrip_negative_values() {
  let (store, ..) = store();
  let op_li = [
    set(signed(8), BitFieldOffset::Index(0), -5, BitOverflow::Wrap),
    get(signed(8), BitFieldOffset::Index(0)),
    set(
      signed(64),
      BitFieldOffset::Index(64),
      i64::MIN,
      BitOverflow::Wrap,
    ),
    get(signed(64), BitFieldOffset::Index(64)),
  ];
  let out = block_on(store.bit_field(b"k", &op_li)).unwrap();
  assert_eq!(out, vec![Some(0), Some(-5), Some(0), Some(i64::MIN)]);
}

#[test]
fn unsigned_fields_support_full_width() {
  let (store, ..) = store();
  let op_li = [
    set(
      unsigned(63),
      BitFieldOffset::Index(0),
      i64::MAX,
      BitOverflow::Wrap,
    ),
    get(unsigned(63), BitFieldOffset::Index(0)),
  ];
  assert_eq!(
    block_on(store.bit_field(b"k", &op_li)).unwrap(),
    vec![Some(0), Some(i64::MAX)]
  );
}

#[test]
fn hash_offset_multiplies_by_width() {
  let (store, ..) = store();
  let op_li = [
    set(unsigned(8), BitFieldOffset::Mul(1), 1, BitOverflow::Wrap),
    get(unsigned(8), BitFieldOffset::Index(0)),
    get(unsigned(8), BitFieldOffset::Mul(1)),
  ];
  assert_eq!(
    block_on(store.bit_field(b"k", &op_li)).unwrap(),
    vec![Some(0), Some(0), Some(1)]
  );
}

#[test]
fn wrap_saturate_and_fail_apply_to_increments() {
  let (store, ..) = store();
  let wrap_li = [
    set(
      unsigned(8),
      BitFieldOffset::Index(0),
      255,
      BitOverflow::Wrap,
    ),
    incr(unsigned(8), BitFieldOffset::Index(0), 1, BitOverflow::Wrap),
    get(unsigned(8), BitFieldOffset::Index(0)),
  ];
  assert_eq!(
    block_on(store.bit_field(b"k", &wrap_li)).unwrap(),
    vec![Some(0), Some(0), Some(0)]
  );
  let sat_li = [
    set(unsigned(8), BitFieldOffset::Index(0), 255, BitOverflow::Sat),
    incr(unsigned(8), BitFieldOffset::Index(0), 1, BitOverflow::Sat),
    get(unsigned(8), BitFieldOffset::Index(0)),
  ];
  assert_eq!(
    block_on(store.bit_field(b"k", &sat_li)).unwrap(),
    vec![Some(0), Some(255), Some(255)]
  );
  let fail_li = [
    set(
      unsigned(8),
      BitFieldOffset::Index(0),
      255,
      BitOverflow::Wrap,
    ),
    incr(unsigned(8), BitFieldOffset::Index(0), 1, BitOverflow::Fail),
    get(unsigned(8), BitFieldOffset::Index(0)),
  ];
  assert_eq!(
    block_on(store.bit_field(b"k", &fail_li)).unwrap(),
    vec![Some(255), None, Some(255)]
  );
}

#[test]
fn signed_overflow_policies_match_twos_complement() {
  let (store, ..) = store();
  let wrap_li = [
    set(signed(8), BitFieldOffset::Index(0), 127, BitOverflow::Wrap),
    incr(signed(8), BitFieldOffset::Index(0), 1, BitOverflow::Wrap),
    incr(signed(8), BitFieldOffset::Index(0), -1, BitOverflow::Wrap),
  ];
  assert_eq!(
    block_on(store.bit_field(b"k", &wrap_li)).unwrap(),
    vec![Some(0), Some(-128), Some(127)]
  );
  let sat_li = [
    set(signed(8), BitFieldOffset::Index(0), 127, BitOverflow::Sat),
    incr(signed(8), BitFieldOffset::Index(0), 1, BitOverflow::Sat),
    set(signed(8), BitFieldOffset::Index(0), -128, BitOverflow::Sat),
    incr(signed(8), BitFieldOffset::Index(0), -1, BitOverflow::Sat),
  ];
  assert_eq!(
    block_on(store.bit_field(b"k", &sat_li)).unwrap(),
    vec![Some(127), Some(127), Some(127), Some(-128)]
  );
}

#[test]
fn set_honors_the_selected_overflow_policy() {
  let (store, ..) = store();
  let op_li = [
    set(
      unsigned(8),
      BitFieldOffset::Index(0),
      300,
      BitOverflow::Wrap,
    ),
    get(unsigned(8), BitFieldOffset::Index(0)),
    set(unsigned(8), BitFieldOffset::Index(0), 300, BitOverflow::Sat),
    get(unsigned(8), BitFieldOffset::Index(0)),
    set(
      unsigned(8),
      BitFieldOffset::Index(0),
      300,
      BitOverflow::Fail,
    ),
    get(unsigned(8), BitFieldOffset::Index(0)),
  ];
  assert_eq!(
    block_on(store.bit_field(b"k", &op_li)).unwrap(),
    vec![Some(0), Some(44), Some(44), Some(255), None, Some(255)]
  );
}

#[test]
fn read_only_form_rejects_writes() {
  let (store, ..) = store();
  let op_li = [set(
    unsigned(8),
    BitFieldOffset::Index(0),
    1,
    BitOverflow::Wrap,
  )];
  assert!(matches!(
    block_on(store.bit_field_ro(b"k", &op_li)),
    Err(Error::BadOption)
  ));
}

#[test]
fn invalid_type_offset_and_wrong_type_are_rejected() {
  let (store, ..) = store();
  assert!(BitFieldType::new(true, 0).is_err());
  assert!(BitFieldType::new(true, 65).is_err());
  assert!(BitFieldType::new(false, 64).is_err());
  let op_li = [get(unsigned(8), BitFieldOffset::Index(BITMAP_MAX_BITS))];
  assert!(matches!(
    block_on(store.bit_field(b"k", &op_li)),
    Err(Error::BitOffset)
  ));
  block_on(store.set(b"text", b"x", SetCfg::default())).unwrap();
  assert!(matches!(
    block_on(store.bit_field(b"text", &[get(unsigned(8), BitFieldOffset::Index(0))])),
    Err(Error::WrongType)
  ));
  assert!(matches!(
    block_on(store.bit_field_ro(b"text", &[get(unsigned(8), BitFieldOffset::Index(0))])),
    Err(Error::WrongType)
  ));
}

#[test]
fn failed_write_still_grows_the_logical_length() {
  let (store, cluster, keyspace) = store();
  let op_li = [set(
    unsigned(8),
    BitFieldOffset::Index(64),
    300,
    BitOverflow::Fail,
  )];
  let out = block_on(store.bit_field(b"k", &op_li)).unwrap();
  assert_eq!(out, vec![None]);
  let meta = meta_of(&cluster, &keyspace, b"k").unwrap();
  assert_eq!(meta.exact_len, 9);
  let follow_li = [
    set(unsigned(8), BitFieldOffset::Index(0), 1, BitOverflow::Wrap),
    incr(
      unsigned(8),
      BitFieldOffset::Index(0),
      255,
      BitOverflow::Fail,
    ),
  ];
  assert_eq!(
    block_on(store.bit_field(b"k", &follow_li)).unwrap(),
    vec![Some(0), None]
  );
}
