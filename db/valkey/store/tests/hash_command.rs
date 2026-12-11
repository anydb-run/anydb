use core::{cell::Cell, future::Future};

use anydb_base::{DatabaseId, TenantId};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_store::{
  COUNTER_SHARD_CNT, CounterDelta, Error, GcDrain, KeyValue, PhysDb, SetCfg, ValkeyKeyspace,
  ValkeyMeta, ValkeyStore, ValkeyType, counter_slot_key, decode_meta, hash_field_key, meta_key,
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

struct Fixture {
  store: ValkeyStore<MockTiKvClient>,
  cluster: MockCluster,
  keyspace: ValkeyKeyspace,
}

fn fixture() -> Fixture {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster.clone(), codec);
  let store = ValkeyStore::new(client, keyspace.clone(), tenant(), db())
    .unwrap()
    .with_clock(now_ms);
  Fixture {
    store,
    cluster,
    keyspace,
  }
}

impl Fixture {
  fn meta(&self, key: &[u8]) -> Option<ValkeyMeta> {
    let physical = self.keyspace.pack(&meta_key(tenant(), phys(), key));
    self
      .cluster
      .get_value(&physical, self.cluster.tso_one())
      .map(|raw| decode_meta(&raw).unwrap())
  }

  fn row(&self, version: u64, field: &[u8]) -> Option<Vec<u8>> {
    let physical = self
      .keyspace
      .pack(&hash_field_key(tenant(), phys(), version, field));
    self.cluster.get_value(&physical, self.cluster.tso_one())
  }

  fn counter_li(&self, version: u64) -> Vec<i64> {
    (0..COUNTER_SHARD_CNT)
      .map(|slot| {
        let physical = self
          .keyspace
          .pack(&counter_slot_key(tenant(), phys(), version, slot));
        self
          .cluster
          .get_value(&physical, self.cluster.tso_one())
          .map(|raw| CounterDelta::decode(&raw).unwrap())
          .unwrap_or(0)
      })
      .collect()
  }
}

fn pair(field: &[u8], value: &[u8]) -> KeyValue {
  (field.to_vec(), value.to_vec())
}

fn field_pair_li(prefix: &str, cnt: usize) -> Vec<KeyValue> {
  (0..cnt)
    .map(|idx| pair(format!("{prefix}{idx:02}").into_bytes().as_slice(), b"v"))
    .collect()
}

#[test]
fn hset_hget_and_multi_field_commands() {
  let f = fixture();
  assert_eq!(
    block_on(f.store.hset(b"h", &[pair(b"a", b"1"), pair(b"b", b"2")])).unwrap(),
    2
  );
  assert_eq!(
    block_on(f.store.hset(b"h", &[pair(b"a", b"9"), pair(b"c", b"3")])).unwrap(),
    1
  );
  assert_eq!(
    block_on(f.store.hget(b"h", b"a")).unwrap(),
    Some(b"9".to_vec())
  );
  assert_eq!(block_on(f.store.hget(b"h", b"missing")).unwrap(), None);
  assert_eq!(
    block_on(
      f.store
        .hmget(b"h", &[b"a".to_vec(), b"x".to_vec(), b"c".to_vec()])
    )
    .unwrap(),
    vec![Some(b"9".to_vec()), None, Some(b"3".to_vec())]
  );
  assert!(!block_on(f.store.hsetnx(b"h", b"a", b"0")).unwrap());
  assert!(block_on(f.store.hsetnx(b"h", b"d", b"4")).unwrap());
  assert!(block_on(f.store.hexists(b"h", b"c")).unwrap());
  assert!(!block_on(f.store.hexists(b"h", b"x")).unwrap());
  assert_eq!(block_on(f.store.hlen(b"h")).unwrap(), 4);
  assert_eq!(
    block_on(f.store.hkeys(b"h")).unwrap(),
    vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec(), b"d".to_vec()]
  );
  assert_eq!(
    block_on(f.store.hvals(b"h")).unwrap(),
    vec![b"9".to_vec(), b"2".to_vec(), b"3".to_vec(), b"4".to_vec()]
  );
  assert_eq!(
    block_on(f.store.hgetall(b"h")).unwrap(),
    vec![
      pair(b"a", b"9"),
      pair(b"b", b"2"),
      pair(b"c", b"3"),
      pair(b"d", b"4")
    ]
  );

  assert_eq!(block_on(f.store.hlen(b"missing")).unwrap(), 0);
  assert!(block_on(f.store.hkeys(b"missing")).unwrap().is_empty());
  assert_eq!(block_on(f.store.hget(b"missing", b"a")).unwrap(), None);
}

#[test]
fn hset_counts_only_new_fields_and_keeps_the_last_value() {
  let f = fixture();
  assert_eq!(
    block_on(f.store.hset(b"h", &[pair(b"a", b"1"), pair(b"a", b"2")])).unwrap(),
    1
  );
  assert_eq!(
    block_on(f.store.hget(b"h", b"a")).unwrap(),
    Some(b"2".to_vec())
  );
  assert_eq!(block_on(f.store.hlen(b"h")).unwrap(), 1);
}

#[test]
fn inline_hash_promotes_at_the_metadata_byte_limit() {
  let f = fixture();
  // Each inline entry costs 12 header bytes plus field and value bytes. 63
  // three-byte fields with a 1024-byte value serialize to 65,459 bytes and fit
  // the 64 KiB metadata extension; the 64th entry pushes it over the cap.
  let value = vec![b'x'; 1024];
  let first: Vec<KeyValue> = (0..63)
    .map(|idx| (format!("f{idx:02}").into_bytes(), value.clone()))
    .collect();
  assert_eq!(block_on(f.store.hset(b"h", &first)).unwrap(), 63);
  let inline = f.meta(b"h").unwrap();
  assert_eq!(inline.exact_len, 63);
  assert!(f.row(inline.version, b"f00").is_none());

  assert_eq!(
    block_on(f.store.hset(b"h", &[pair(b"f63", &[b'v'; 100])])).unwrap(),
    1
  );
  let external = f.meta(b"h").unwrap();
  // Promotion moves the field rows out but keeps the cardinality inline until
  // the writer conflict or the split threshold promotes it.
  assert_eq!(external.exact_len, 64);
  assert_eq!(external.len_mode, 0);
  assert_ne!(external.version, inline.version);
  assert!(f.row(external.version, b"f00").is_some());
  assert!(f.row(external.version, b"f63").is_some());
  assert_eq!(
    f.counter_li(external.version),
    vec![0; usize::from(COUNTER_SHARD_CNT)]
  );
  assert_eq!(block_on(f.store.hlen(b"h")).unwrap(), 64);
}

#[test]
fn inline_hash_promotes_at_the_value_byte_limit() {
  let f = fixture();
  // A one-byte field and a 64 KiB value exceed the metadata extension cap once
  // the 12-byte entry header is added.
  let value = vec![b'x'; 65_536];
  assert_eq!(
    block_on(f.store.hset(b"h", &[pair(b"a", &value)])).unwrap(),
    1
  );
  let external = f.meta(b"h").unwrap();
  assert_eq!(external.exact_len, 1);
  assert_eq!(external.len_mode, 0);
  assert!(f.row(external.version, b"a").is_some());
  assert_eq!(f.counter_li(external.version).iter().sum::<i64>(), 0);
}

#[test]
fn oversized_field_and_value_promote_to_external_rows() {
  let f = fixture();
  // Both the field and the value exceed the u16 inline length limit, so a new
  // hash must promote straight to external rows instead of failing.
  let field = vec![b'f'; 65_537];
  let value = vec![b'v'; 65_537];
  assert_eq!(
    block_on(f.store.hset(b"h", &[pair(&field, &value)])).unwrap(),
    1
  );
  let external = f.meta(b"h").unwrap();
  assert_eq!(external.exact_len, 1);
  assert_eq!(external.len_mode, 0);
  assert!(f.row(external.version, &field).is_some());
  assert_eq!(
    block_on(f.store.hget(b"h", &field)).unwrap(),
    Some(value.clone())
  );
  assert_eq!(block_on(f.store.hlen(b"h")).unwrap(), 1);
}

#[test]
fn hdel_drops_the_empty_container_and_drains_gc() {
  let f = fixture();
  let pair_li = field_pair_li("f", 65);
  block_on(f.store.hset(b"h", &pair_li)).unwrap();
  let version = f.meta(b"h").unwrap().version;
  assert!(f.row(version, b"f00").is_some());

  let field_li: Vec<Vec<u8>> = pair_li.into_iter().map(|(field, _)| field).collect();
  assert_eq!(block_on(f.store.hdel(b"h", &field_li)).unwrap(), 65);
  assert!(f.meta(b"h").is_none());
  assert_eq!(block_on(f.store.hlen(b"h")).unwrap(), 0);

  for _ in 0..4 {
    if block_on(f.store.drain_gc(8)).unwrap() == GcDrain::default() {
      break;
    }
  }
  assert!(f.row(version, b"f00").is_none());
  assert_eq!(
    f.counter_li(version),
    vec![0; usize::from(COUNTER_SHARD_CNT)]
  );
}

#[test]
fn hdel_keeps_the_container_while_fields_remain() {
  let f = fixture();
  block_on(f.store.hset(b"h", &[pair(b"a", b"1"), pair(b"b", b"2")])).unwrap();
  assert_eq!(block_on(f.store.hdel(b"h", &[b"a".to_vec()])).unwrap(), 1);
  assert_eq!(block_on(f.store.hlen(b"h")).unwrap(), 1);
  assert_eq!(
    block_on(f.store.hget(b"h", b"b")).unwrap(),
    Some(b"2".to_vec())
  );
}

#[test]
fn hincrby_and_hincrbyfloat() {
  let f = fixture();
  assert_eq!(block_on(f.store.hincrby(b"h", b"n", 5)).unwrap(), 5);
  assert_eq!(block_on(f.store.hincrby(b"h", b"n", 10)).unwrap(), 15);
  assert_eq!(block_on(f.store.hincrby(b"h", b"n", -20)).unwrap(), -5);
  assert_eq!(
    block_on(f.store.hget(b"h", b"n")).unwrap(),
    Some(b"-5".to_vec())
  );

  let float = block_on(f.store.hincrbyfloat(b"h", b"f", 1.5)).unwrap();
  assert!((float - 1.5).abs() < f64::EPSILON);
  let float = block_on(f.store.hincrbyfloat(b"h", b"f", 0.25)).unwrap();
  assert!((float - 1.75).abs() < f64::EPSILON);
  assert_eq!(
    block_on(f.store.hget(b"h", b"f")).unwrap(),
    Some(b"1.75".to_vec())
  );

  block_on(f.store.hset(b"h", &[pair(b"bad", b"12x")])).unwrap();
  assert!(matches!(
    block_on(f.store.hincrby(b"h", b"bad", 1)),
    Err(Error::BadInteger)
  ));
  block_on(
    f.store
      .hset(b"h", &[pair(b"max", i64::MAX.to_string().as_bytes())]),
  )
  .unwrap();
  assert!(matches!(
    block_on(f.store.hincrby(b"h", b"max", 1)),
    Err(Error::Overflow)
  ));
  assert!(matches!(
    block_on(f.store.hincrbyfloat(b"h", b"f", f64::NAN)),
    Err(Error::BadFloat)
  ));
  assert!(matches!(
    block_on(f.store.hincrbyfloat(b"h", b"f", f64::INFINITY)),
    Err(Error::BadFloat)
  ));
  block_on(f.store.hset(b"h", &[pair(b"nope", b"text")])).unwrap();
  assert!(matches!(
    block_on(f.store.hincrbyfloat(b"h", b"nope", 1.0)),
    Err(Error::BadFloat)
  ));
}

#[test]
fn external_hash_updates_survive_and_keep_counters() {
  let f = fixture();
  let first = field_pair_li("f", 70);
  block_on(f.store.hset(b"h", &first)).unwrap();
  let version = f.meta(b"h").unwrap().version;
  assert_eq!(
    block_on(
      f.store
        .hset(b"h", &[pair(b"f00", b"new"), pair(b"f70", b"v")])
    )
    .unwrap(),
    1
  );
  assert_eq!(
    block_on(f.store.hget(b"h", b"f00")).unwrap(),
    Some(b"new".to_vec())
  );
  assert_eq!(block_on(f.store.hlen(b"h")).unwrap(), 71);
  assert_eq!(f.meta(b"h").unwrap().exact_len, 71);
  assert_eq!(f.counter_li(version).iter().sum::<i64>(), 0);
  assert_eq!(block_on(f.store.hdel(b"h", &[b"f70".to_vec()])).unwrap(), 1);
  assert_eq!(block_on(f.store.hlen(b"h")).unwrap(), 70);
  assert_eq!(f.meta(b"h").unwrap().exact_len, 70);
}

#[test]
fn hash_commands_reject_other_types_and_zero_tenants() {
  let f = fixture();
  block_on(f.store.set(b"str", b"v", SetCfg::default())).unwrap();
  assert!(matches!(
    block_on(f.store.hget(b"str", b"a")),
    Err(Error::WrongType)
  ));
  assert!(matches!(
    block_on(f.store.hset(b"str", &[pair(b"a", b"1")])),
    Err(Error::WrongType)
  ));
  assert!(matches!(
    block_on(f.store.hdel(b"str", &[b"a".to_vec()])),
    Err(Error::WrongType)
  ));
  assert!(matches!(
    block_on(f.store.hlen(b"str")),
    Err(Error::WrongType)
  ));
  assert!(matches!(
    block_on(f.store.hkeys(b"str")),
    Err(Error::WrongType)
  ));

  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster, codec);
  assert!(matches!(
    ValkeyStore::new(client, keyspace, TenantId::new(0), db()),
    Err(Error::ZeroTenant)
  ));
}

#[test]
fn hincrbyfloat_normalizes_negative_zero() {
  let f = fixture();
  let inline = block_on(f.store.hincrbyfloat(b"h", b"z", -0.0)).unwrap();
  assert_eq!(inline.to_bits(), 0.0_f64.to_bits());

  block_on(f.store.hset(b"h", &field_pair_li("f", 65))).unwrap();
  let external = block_on(f.store.hincrbyfloat(b"h", b"z2", -0.0)).unwrap();
  assert_eq!(external.to_bits(), 0.0_f64.to_bits());
}

#[test]
fn string_overwrite_of_external_hash_queues_gc() {
  let f = fixture();
  block_on(f.store.hset(b"h", &field_pair_li("f", 65))).unwrap();
  let version = f.meta(b"h").unwrap().version;
  block_on(f.store.set(b"h", b"text", SetCfg::default())).unwrap();
  assert_eq!(f.meta(b"h").unwrap().kind, ValkeyType::String);
  for _ in 0..4 {
    if block_on(f.store.drain_gc(8)).unwrap() == GcDrain::default() {
      break;
    }
  }
  assert!(f.row(version, b"f00").is_none());
}
