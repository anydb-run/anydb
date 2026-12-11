use core::{cell::Cell, future::Future};

use anydb_base::{DatabaseId, TenantId};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_store::{
  Error, FieldExpireCond, HRandField, HRandFieldCfg, HScanCfg, HScanCursor, KeyValue, PhysDb,
  SetCfg, ValkeyKeyspace, ValkeyStore, decode_meta, hash_field_key, meta_key,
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
  fn version(&self, key: &[u8]) -> u64 {
    let physical = self.keyspace.pack(&meta_key(tenant(), phys(), key));
    let raw = self
      .cluster
      .get_value(&physical, self.cluster.tso_one())
      .unwrap();
    decode_meta(&raw).unwrap().version
  }

  fn row(&self, version: u64, field: &[u8]) -> Option<Vec<u8>> {
    let physical = self
      .keyspace
      .pack(&hash_field_key(tenant(), phys(), version, field));
    self.cluster.get_value(&physical, self.cluster.tso_one())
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

fn collect(f: &Fixture, key: &[u8], cfg: &HScanCfg) -> Vec<KeyValue> {
  let mut cursor = HScanCursor::start();
  let mut out = Vec::new();
  for _ in 0..10_000 {
    let page = block_on(f.store.hscan(key, &cursor, cfg)).unwrap();
    out.extend(page.pair_li);
    if page.cursor.is_start() {
      return out;
    }
    cursor = page.cursor;
  }
  panic!("hscan did not finish");
}

fn sorted(mut pair_li: Vec<KeyValue>) -> Vec<KeyValue> {
  pair_li.sort();
  pair_li
}

#[test]
fn hscan_pages_every_external_field_once() {
  let f = fixture();
  let pair_li = field_pair_li("f", 65);
  block_on(f.store.hset(b"h", &pair_li)).unwrap();
  let cfg = HScanCfg {
    pattern: None,
    count: 7,
    no_value: false,
  };
  assert_eq!(sorted(collect(&f, b"h", &cfg)), pair_li);

  let key_only = HScanCfg {
    pattern: None,
    count: 100,
    no_value: true,
  };
  let page = block_on(f.store.hscan(b"h", &HScanCursor::start(), &key_only)).unwrap();
  assert_eq!(page.pair_li.len(), 65);
  assert!(page.pair_li.iter().all(|(_, value)| value.is_empty()));
}

#[test]
fn hscan_match_and_count_on_inline_hash() {
  let f = fixture();
  let pair_li = vec![
    pair(b"user:1", b"a"),
    pair(b"user:2", b"b"),
    pair(b"user:abc", b"c"),
    pair(b"order:1", b"d"),
  ];
  block_on(f.store.hset(b"h", &pair_li)).unwrap();

  let matched = collect(
    &f,
    b"h",
    &HScanCfg {
      pattern: Some(b"user:[0-9]".to_vec()),
      count: 1,
      no_value: false,
    },
  );
  assert_eq!(
    sorted(matched),
    vec![pair(b"user:1", b"a"), pair(b"user:2", b"b")]
  );

  let star = collect(
    &f,
    b"h",
    &HScanCfg {
      pattern: Some(b"user:*".to_vec()),
      count: 64,
      no_value: false,
    },
  );
  assert_eq!(star.len(), 3);
}

#[test]
fn hscan_selective_match_is_bounded_and_resumes() {
  let f = fixture();
  let mut pair_li: Vec<KeyValue> = (0..64)
    .map(|idx| pair(format!("noise:{idx:03}").into_bytes().as_slice(), b"v"))
    .collect();
  pair_li.push(pair(b"target:1", b"v"));
  block_on(f.store.hset(b"h", &pair_li)).unwrap();

  let absent = HScanCfg {
    pattern: Some(b"absent:*".to_vec()),
    count: 2,
    no_value: false,
  };
  let page = block_on(f.store.hscan(b"h", &HScanCursor::start(), &absent)).unwrap();
  assert!(page.pair_li.is_empty());
  assert!(!page.cursor.is_start());

  let target = HScanCfg {
    pattern: Some(b"target:*".to_vec()),
    count: 2,
    no_value: false,
  };
  assert_eq!(collect(&f, b"h", &target), vec![pair(b"target:1", b"v")]);
}

#[test]
fn hscan_skips_expired_fields() {
  let f = fixture();
  let base = now_ms();
  let pair_li = field_pair_li("f", 65);
  block_on(f.store.hset(b"h", &pair_li)).unwrap();
  let version = f.version(b"h");
  block_on(
    f.store
      .hpexpire(b"h", &[b"f00".to_vec()], 1_000, FieldExpireCond::Always),
  )
  .unwrap();
  set_now(base + 1_001);
  let cfg = HScanCfg {
    pattern: None,
    count: 16,
    no_value: false,
  };
  let scanned = collect(&f, b"h", &cfg);
  assert_eq!(scanned.len(), 64);
  assert!(!scanned.iter().any(|(field, _)| field == b"f00"));
  assert!(f.row(version, b"f00").is_none());
  assert_eq!(block_on(f.store.hlen(b"h")).unwrap(), 64);
}

#[test]
fn hrandfield_returns_valid_samples() {
  let f = fixture();
  let pair_li = field_pair_li("f", 10);
  block_on(f.store.hset(b"h", &pair_li)).unwrap();
  let field_set: Vec<&[u8]> = pair_li.iter().map(|(field, _)| field.as_slice()).collect();

  let single = block_on(f.store.hrandfield(
    b"h",
    &HRandFieldCfg {
      count: None,
      with_value: false,
    },
  ))
  .unwrap();
  let HRandField::Field(Some(field)) = single else {
    panic!("expected one field");
  };
  assert!(field_set.contains(&field.as_slice()));

  let distinct = block_on(f.store.hrandfield(
    b"h",
    &HRandFieldCfg {
      count: Some(3),
      with_value: false,
    },
  ))
  .unwrap();
  let HRandField::FieldList(field_li) = distinct else {
    panic!("expected a field list");
  };
  assert_eq!(field_li.len(), 3);
  let mut sorted_field_li = field_li;
  sorted_field_li.sort();
  assert!(sorted_field_li.windows(2).all(|pair| pair[0] != pair[1]));
  assert!(
    sorted_field_li
      .iter()
      .all(|field| field_set.contains(&field.as_slice()))
  );

  let repeated = block_on(f.store.hrandfield(
    b"h",
    &HRandFieldCfg {
      count: Some(-5),
      with_value: false,
    },
  ))
  .unwrap();
  let HRandField::FieldList(field_li) = repeated else {
    panic!("expected a field list");
  };
  assert_eq!(field_li.len(), 5);
  assert!(
    field_li
      .iter()
      .all(|field| field_set.contains(&field.as_slice()))
  );

  let with_value = block_on(f.store.hrandfield(
    b"h",
    &HRandFieldCfg {
      count: Some(4),
      with_value: true,
    },
  ))
  .unwrap();
  let HRandField::PairList(pair_li) = with_value else {
    panic!("expected a pair list");
  };
  assert_eq!(pair_li.len(), 4);
  for (field, value) in pair_li {
    assert_eq!(block_on(f.store.hget(b"h", &field)).unwrap(), Some(value));
  }

  assert_eq!(
    block_on(f.store.hrandfield(
      b"h",
      &HRandFieldCfg {
        count: Some(0),
        with_value: false,
      }
    ))
    .unwrap(),
    HRandField::FieldList(Vec::new())
  );
  let once = block_on(f.store.hrandfield(
    b"h",
    &HRandFieldCfg {
      count: None,
      with_value: false,
    },
  ))
  .unwrap();
  let HRandField::Field(Some(field)) = once else {
    panic!("expected one field");
  };
  assert!(field_set.contains(&field.as_slice()));
}

#[test]
fn hrandfield_missing_key_and_bad_options() {
  let f = fixture();
  assert_eq!(
    block_on(f.store.hrandfield(
      b"missing",
      &HRandFieldCfg {
        count: None,
        with_value: false,
      }
    ))
    .unwrap(),
    HRandField::Field(None)
  );
  assert_eq!(
    block_on(f.store.hrandfield(
      b"missing",
      &HRandFieldCfg {
        count: Some(3),
        with_value: false,
      }
    ))
    .unwrap(),
    HRandField::FieldList(Vec::new())
  );
  assert!(matches!(
    block_on(f.store.hrandfield(
      b"missing",
      &HRandFieldCfg {
        count: None,
        with_value: true,
      }
    )),
    Err(Error::BadOption)
  ));
}

#[test]
fn hrandfield_samples_external_hash() {
  let f = fixture();
  let pair_li = field_pair_li("f", 65);
  block_on(f.store.hset(b"h", &pair_li)).unwrap();
  let field_set: Vec<&[u8]> = pair_li.iter().map(|(field, _)| field.as_slice()).collect();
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
      .all(|field| field_set.contains(&field.as_slice()))
  );
}

#[test]
fn hrandfield_large_distinct_sample_reaches_the_dictionary_tail() {
  let f = fixture();
  let pair_li = field_pair_li("f", 80);
  block_on(f.store.hset(b"h", &pair_li)).unwrap();
  // With a reply of half the cardinality the sweep path materializes every
  // field; the truncation must not always keep the dictionary-order prefix.
  let mut saw_tail = false;
  for _ in 0..8 {
    let HRandField::FieldList(field_li) = block_on(f.store.hrandfield(
      b"h",
      &HRandFieldCfg {
        count: Some(40),
        with_value: false,
      },
    ))
    .unwrap() else {
      panic!("expected a field list");
    };
    assert_eq!(field_li.len(), 40);
    if field_li
      .iter()
      .any(|field| field.as_slice() > b"f39".as_slice())
    {
      saw_tail = true;
    }
  }
  assert!(
    saw_tail,
    "large samples never reached the dictionary-order tail"
  );
}

#[test]
fn hscan_and_hrandfield_reject_other_types() {
  let f = fixture();
  block_on(f.store.set(b"str", b"v", SetCfg::default())).unwrap();
  assert!(matches!(
    block_on(
      f.store
        .hscan(b"str", &HScanCursor::start(), &HScanCfg::default())
    ),
    Err(Error::WrongType)
  ));
  assert!(matches!(
    block_on(f.store.hrandfield(
      b"str",
      &HRandFieldCfg {
        count: None,
        with_value: false,
      }
    )),
    Err(Error::WrongType)
  ));
}
