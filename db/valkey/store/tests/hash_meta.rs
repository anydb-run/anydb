use core::{cell::Cell, future::Future};

use anydb_base::{DatabaseId, TenantId, TimeoutBudget};
use anydb_kv::TxnCfg;
use anydb_kv_mock::{MockCluster, MockTiKvClient, begin_mock};
use anydb_valkey_store::{
  Error, FieldExpireCond, HRandField, HRandFieldCfg, KeyValue, PhysDb, ValkeyKeyspace, ValkeyMeta,
  ValkeyStore, ValkeyType, decode_meta, encode_meta, hash_meta_empty, meta_key,
};
use hio::MockRuntime;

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

  fn scan_call_cnt(&self) -> u64 {
    self.cluster.scan_call_cnt()
  }
}

fn pair_li(prefix: &str, cnt: usize, value: &[u8]) -> Vec<KeyValue> {
  (0..cnt)
    .map(|idx| (format!("{prefix}{idx:04}").into_bytes(), value.to_vec()))
    .collect()
}

#[test]
fn external_hlen_is_constant_with_future_field_expire() {
  let f = fixture();
  let pair_li = pair_li("f", 200, b"v");
  block_on(f.store.hset(b"h", &pair_li)).unwrap();
  let field_li: Vec<Vec<u8>> = pair_li.iter().map(|(field, _)| field.clone()).collect();
  // A persistent external hash answers from the counter alone.
  let before = f.scan_call_cnt();
  assert_eq!(block_on(f.store.hlen(b"h")).unwrap(), 200);
  assert_eq!(f.scan_call_cnt(), before);
  // Every deadline is in the future, so the expiry index is not consulted.
  assert_eq!(
    block_on(
      f.store
        .hpexpire(b"h", &field_li, 86_400_000, FieldExpireCond::Always)
    )
    .unwrap(),
    vec![1; 200]
  );
  let before = f.scan_call_cnt();
  assert_eq!(block_on(f.store.hlen(b"h")).unwrap(), 200);
  assert_eq!(f.scan_call_cnt(), before);
}

#[test]
fn all_fields_expired_hide_exists_and_type() {
  let f = fixture();
  let base = now_ms();
  block_on(f.store.hset(b"i", &pair_li("a", 2, b"v"))).unwrap();
  block_on(f.store.hset(b"e", &pair_li("b", 200, b"v"))).unwrap();
  let i_field_li = [b"a0000".to_vec(), b"a0001".to_vec()];
  assert_eq!(
    block_on(
      f.store
        .hpexpire(b"i", &i_field_li, 1_000, FieldExpireCond::Always)
    )
    .unwrap(),
    vec![1, 1]
  );
  let e_field_li: Vec<Vec<u8>> = pair_li("b", 200, b"v")
    .into_iter()
    .map(|(field, _)| field)
    .collect();
  assert_eq!(
    block_on(
      f.store
        .hpexpire(b"e", &e_field_li, 1_000, FieldExpireCond::Always)
    )
    .unwrap(),
    vec![1; 200]
  );
  set_now(base + 1_001);
  for (key, field) in [(b"i".as_slice(), b"a0000"), (b"e".as_slice(), b"b0000")] {
    assert_eq!(block_on(f.store.exists(&[key.to_vec()])).unwrap(), 0);
    assert_eq!(block_on(f.store.type_of(key)).unwrap(), None);
    assert_eq!(block_on(f.store.hlen(key)).unwrap(), 0);
    assert!(block_on(f.store.hgetall(key)).unwrap().is_empty());
    assert!(!block_on(f.store.hexists(key, field)).unwrap());
  }
  assert!(matches!(
    block_on(f.store.hrandfield(b"e", &HRandFieldCfg::default())).unwrap(),
    HRandField::Field(None)
  ));
}

#[test]
fn hrandfield_cost_stays_bounded_by_the_requested_count() {
  let f = fixture();
  block_on(f.store.hset(b"h", &pair_li("f", 2_048, b"v"))).unwrap();
  let before = f.scan_call_cnt();
  let HRandField::FieldList(field_li) = block_on(f.store.hrandfield(
    b"h",
    &HRandFieldCfg {
      count: Some(5),
      with_value: false,
    },
  ))
  .unwrap() else {
    panic!("expected a field list");
  };
  assert_eq!(field_li.len(), 5);
  let mut field_li = field_li;
  field_li.sort();
  assert!(field_li.windows(2).all(|pair| pair[0] != pair[1]));
  assert!(
    field_li
      .iter()
      .all(|field| field.starts_with(b"f") && field.len() == 5)
  );
  let delta = f.scan_call_cnt().saturating_sub(before);
  assert!(delta <= 80, "sampling issued {delta} scans");

  let HRandField::FieldList(repeat_li) = block_on(f.store.hrandfield(
    b"h",
    &HRandFieldCfg {
      count: Some(-5),
      with_value: false,
    },
  ))
  .unwrap() else {
    panic!("expected a field list");
  };
  assert_eq!(repeat_li.len(), 5);

  assert!(matches!(
    block_on(f.store.hrandfield(b"h", &HRandFieldCfg::default())).unwrap(),
    HRandField::Field(Some(_))
  ));
}

#[test]
fn interior_deadline_removal_skips_the_bound_index_scan() {
  let f = fixture();
  block_on(f.store.hset(b"h", &pair_li("f", 200, b"v"))).unwrap();
  for (field, milli) in [
    (b"f0000".as_slice(), 1_000_i64),
    (b"f0001".as_slice(), 2_000),
    (b"f0002".as_slice(), 3_000),
  ] {
    assert_eq!(
      block_on(
        f.store
          .hpexpire(b"h", &[field.to_vec()], milli, FieldExpireCond::Always)
      )
      .unwrap(),
      vec![1]
    );
  }
  // An interior deadline never becomes a recorded bound, so removing it must
  // not scan either direction of the expiry index.
  let before = f.scan_call_cnt();
  assert_eq!(
    block_on(f.store.hpersist(b"h", &[b"f0001".to_vec()])).unwrap(),
    vec![1]
  );
  assert_eq!(
    f.scan_call_cnt(),
    before,
    "interior deadline removal scanned the bound index"
  );
  // Dropping the minimum and then the maximum deadline must rescan that side.
  let before = f.scan_call_cnt();
  assert_eq!(
    block_on(f.store.hpersist(b"h", &[b"f0000".to_vec()])).unwrap(),
    vec![1]
  );
  assert!(f.scan_call_cnt() > before);
  let before = f.scan_call_cnt();
  assert_eq!(
    block_on(f.store.hpersist(b"h", &[b"f0002".to_vec()])).unwrap(),
    vec![1]
  );
  assert!(f.scan_call_cnt() > before);
}

#[test]
fn corrupt_external_hash_metadata_is_reported() {
  let f = fixture();
  block_on(f.store.hset(b"h", &pair_li("f", 200, b"v"))).unwrap();
  let mut meta = f.meta(b"h").unwrap();
  assert!(meta.owns_external_rows());
  // A present but truncated fixed record is corruption, not an absent hash.
  meta.ext_header.truncate(4);
  let key = meta_key(tenant(), phys(), b"h");
  let mut txn = block_on(begin_mock(
    f.cluster.clone(),
    f.cluster.codec("anydb").unwrap(),
    TxnCfg::new(),
    TimeoutBudget::empty(),
  ))
  .unwrap();
  txn.put(&key, &encode_meta(&meta).unwrap()).unwrap();
  block_on(txn.commit()).unwrap();

  assert!(matches!(
    block_on(f.store.exists(&[b"h".to_vec()])),
    Err(Error::CorruptHash)
  ));
}

#[test]
fn persistent_count_underflow_is_reported() {
  let f = fixture();
  block_on(f.store.hset(b"h", &pair_li("f", 200, b"v"))).unwrap();
  let mut meta = f.meta(b"h").unwrap();
  assert!(meta.owns_external_rows());
  // A stored count below the fields actually present would underflow when the
  // next persistent field is removed.
  meta.ext_header = hash_meta_empty();
  let key = meta_key(tenant(), phys(), b"h");
  let mut txn = block_on(begin_mock(
    f.cluster.clone(),
    f.cluster.codec("anydb").unwrap(),
    TxnCfg::new(),
    TimeoutBudget::empty(),
  ))
  .unwrap();
  txn.put(&key, &encode_meta(&meta).unwrap()).unwrap();
  block_on(txn.commit()).unwrap();

  assert!(matches!(
    block_on(f.store.hdel(b"h", &[b"f0000".to_vec()])),
    Err(Error::Overflow)
  ));
}

#[test]
fn corrupt_inline_hash_body_is_reported() {
  let f = fixture();
  block_on(f.store.hset(b"i", &pair_li("a", 2, b"v"))).unwrap();
  let mut meta = f.meta(b"i").unwrap();
  assert_eq!(meta.encoding_tag(), 0);
  meta.ext_header.truncate(1);
  let key = meta_key(tenant(), phys(), b"i");
  let mut txn = block_on(begin_mock(
    f.cluster.clone(),
    f.cluster.codec("anydb").unwrap(),
    TxnCfg::new(),
    TimeoutBudget::empty(),
  ))
  .unwrap();
  txn.put(&key, &encode_meta(&meta).unwrap()).unwrap();
  block_on(txn.commit()).unwrap();

  assert!(matches!(
    block_on(f.store.exists(&[b"i".to_vec()])),
    Err(Error::CorruptHash)
  ));
}

#[test]
fn hexists_tracks_liveness_without_reading_values() {
  let f = fixture();
  let base = now_ms();
  block_on(f.store.hset(b"h", &pair_li("f", 200, b"v"))).unwrap();
  assert_eq!(f.meta(b"h").unwrap().kind, ValkeyType::Hash);
  assert!(block_on(f.store.hexists(b"h", b"f0000")).unwrap());
  assert!(!block_on(f.store.hexists(b"h", b"missing")).unwrap());
  assert_eq!(
    block_on(
      f.store
        .hpexpire(b"h", &[b"f0000".to_vec()], 1_000, FieldExpireCond::Always)
    )
    .unwrap(),
    vec![1]
  );
  set_now(base + 1_001);
  assert!(!block_on(f.store.hexists(b"h", b"f0000")).unwrap());
  assert_eq!(block_on(f.store.hlen(b"h")).unwrap(), 199);
}
