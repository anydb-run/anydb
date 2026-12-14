use core::{cell::Cell, future::Future};

use anydb_base::{DatabaseId, TenantId, TimeoutBudget};
use anydb_kv::{KvError, TiKvTxn, TxnCfg, TxnMode};
use anydb_kv_mock::{MockCluster, MockTiKvClient, begin_mock};
use anydb_valkey_store::{
  COUNTER_SHARD_CNT, CounterDelta, Error, FieldExpireCond, GcDrain, HRandField, HRandFieldCfg,
  KeyValue, PhysDb, SetCfg, ValkeyKeyspace, ValkeyMeta, ValkeyStore, counter_slot_key, decode_meta,
  encode_meta, hash_field_key, meta_key,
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

  fn row(&self, version: u64, field: &[u8]) -> Option<Vec<u8>> {
    let physical = self
      .keyspace
      .pack(&hash_field_key(tenant(), phys(), version, field));
    self.cluster.get_value(&physical, self.cluster.tso_one())
  }

  /// Rewrites the metadata row into the sharded counter representation.
  fn promote_sharded(&self, key: &[u8]) {
    let mut meta = self.meta(key).unwrap();
    meta.len_mode = 1;
    meta.exact_len = -1;
    let physical = self.keyspace.pack(&meta_key(tenant(), phys(), key));
    let start_ts = self.cluster.tso_one();
    let commit_ts = self.cluster.tso_one();
    self.cluster.commit_write(
      vec![(physical, Some(encode_meta(&meta).unwrap()))],
      start_ts,
      commit_ts,
      0,
    );
  }

  fn counter_sum(&self, version: u64) -> i64 {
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
      .sum()
  }
}

/// Holds the exclusive metadata lock of one key until rolled back.
fn hold_meta_lock(f: &Fixture, key: &[u8]) -> TiKvTxn<MockTiKvClient> {
  let codec = f.cluster.codec("anydb").unwrap();
  let guard_key = meta_key(tenant(), phys(), key);
  let mut guard = block_on(begin_mock(
    f.cluster.clone(),
    codec,
    TxnCfg {
      mode: TxnMode::Pessimistic,
      ..TxnCfg::new()
    },
    TimeoutBudget::empty(),
  ))
  .unwrap();
  guard.ensure_primary(&guard_key);
  block_on(guard.lock(&[guard_key], false)).unwrap();
  guard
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
fn field_ttl_status_codes_and_reads() {
  let f = fixture();
  let base = now_ms();
  block_on(f.store.hset(b"h", &[pair(b"a", b"1"), pair(b"b", b"2")])).unwrap();
  assert_eq!(
    block_on(f.store.hexpire(
      b"h",
      &[b"a".to_vec(), b"b".to_vec()],
      100,
      FieldExpireCond::Always
    ))
    .unwrap(),
    vec![1, 1]
  );
  assert_eq!(
    block_on(f.store.hpttl(b"h", &[b"a".to_vec()])).unwrap(),
    vec![100_000]
  );
  assert_eq!(
    block_on(f.store.httl(b"h", &[b"a".to_vec()])).unwrap(),
    vec![100]
  );
  assert_eq!(
    block_on(f.store.hpexpiretime(b"h", &[b"a".to_vec()])).unwrap(),
    vec![(base + 100_000) as i64]
  );
  assert_eq!(
    block_on(f.store.hexpiretime(b"h", &[b"a".to_vec()])).unwrap(),
    vec![((base + 100_000) / 1_000) as i64]
  );
  assert_eq!(
    block_on(
      f.store
        .hpersist(b"h", &[b"a".to_vec(), b"missing".to_vec()])
    )
    .unwrap(),
    vec![1, -2]
  );
  assert_eq!(
    block_on(f.store.hpersist(b"h", &[b"a".to_vec()])).unwrap(),
    vec![-1]
  );
  assert_eq!(
    block_on(f.store.hpttl(b"h", &[b"a".to_vec()])).unwrap(),
    vec![-1]
  );
  assert_eq!(
    block_on(f.store.hpttl(b"h", &[b"b".to_vec()])).unwrap(),
    vec![100_000]
  );
}

#[test]
fn expire_conditions_nx_xx_gt_lt() {
  let f = fixture();
  let base = now_ms();
  block_on(f.store.hset(b"h", &[pair(b"a", b"1")])).unwrap();
  let field = [b"a".to_vec()];
  assert_eq!(
    block_on(f.store.hpexpire(b"h", &field, 10_000, FieldExpireCond::Nx)).unwrap(),
    vec![1]
  );
  assert_eq!(
    block_on(f.store.hpexpire(b"h", &field, 20_000, FieldExpireCond::Nx)).unwrap(),
    vec![0]
  );
  assert_eq!(
    block_on(f.store.hpexpire(b"h", &field, 20_000, FieldExpireCond::Xx)).unwrap(),
    vec![1]
  );
  assert_eq!(
    block_on(f.store.hpexpire(b"h", &field, 15_000, FieldExpireCond::Gt)).unwrap(),
    vec![0]
  );
  assert_eq!(
    block_on(f.store.hpexpire(b"h", &field, 25_000, FieldExpireCond::Gt)).unwrap(),
    vec![1]
  );
  assert_eq!(
    block_on(f.store.hpexpire(b"h", &field, 20_000, FieldExpireCond::Lt)).unwrap(),
    vec![1]
  );
  assert_eq!(
    block_on(f.store.hpexpire(b"h", &field, 30_000, FieldExpireCond::Lt)).unwrap(),
    vec![0]
  );
  assert_eq!(
    block_on(f.store.hpexpiretime(b"h", &field)).unwrap(),
    vec![(base + 20_000) as i64]
  );

  block_on(f.store.hpersist(b"h", &field)).unwrap();
  assert_eq!(
    block_on(f.store.hpexpire(b"h", &field, 10_000, FieldExpireCond::Nx)).unwrap(),
    vec![1]
  );
  block_on(f.store.hpersist(b"h", &field)).unwrap();
  assert_eq!(
    block_on(f.store.hpexpire(b"h", &field, 10_000, FieldExpireCond::Gt)).unwrap(),
    vec![0]
  );
  assert_eq!(
    block_on(f.store.hpexpire(b"h", &field, 10_000, FieldExpireCond::Lt)).unwrap(),
    vec![1]
  );
}

#[test]
fn past_deadline_deletes_the_field() {
  let f = fixture();
  block_on(f.store.hset(b"h", &[pair(b"a", b"1"), pair(b"b", b"2")])).unwrap();
  assert_eq!(
    block_on(
      f.store
        .hexpire(b"h", &[b"a".to_vec()], 0, FieldExpireCond::Always)
    )
    .unwrap(),
    vec![2]
  );
  assert_eq!(block_on(f.store.hget(b"h", b"a")).unwrap(), None);
  assert_eq!(block_on(f.store.hlen(b"h")).unwrap(), 1);
  assert!(block_on(f.store.hexists(b"h", b"b")).unwrap());
  assert_eq!(
    block_on(
      f.store
        .hexpire_at(b"h", &[b"b".to_vec()], 0, FieldExpireCond::Always)
    )
    .unwrap(),
    vec![2]
  );
  assert_eq!(block_on(f.store.hlen(b"h")).unwrap(), 0);
  assert!(f.meta(b"h").is_none());
}

#[test]
fn external_past_deadline_updates_counters() {
  let f = fixture();
  let pair_li = field_pair_li("f", 65);
  block_on(f.store.hset(b"h", &pair_li)).unwrap();
  let version = f.meta(b"h").unwrap().version;
  assert_eq!(
    block_on(
      f.store
        .hexpire(b"h", &[b"f00".to_vec()], -1, FieldExpireCond::Always)
    )
    .unwrap(),
    vec![2]
  );
  assert!(f.row(version, b"f00").is_none());
  assert_eq!(f.meta(b"h").unwrap().exact_len, 64);
  assert_eq!(f.counter_sum(version), 0);
  assert_eq!(block_on(f.store.hlen(b"h")).unwrap(), 64);

  block_on(
    f.store
      .hset(b"big", &[pair(b"only", vec![b'x'; 300].as_slice())]),
  )
  .unwrap();
  let big_version = f.meta(b"big").unwrap().version;
  assert_eq!(
    block_on(
      f.store
        .hpexpire(b"big", &[b"only".to_vec()], 1, FieldExpireCond::Always)
    )
    .unwrap(),
    vec![1]
  );
  set_now(now_ms() + 2);
  // A read filters the expired field without committing a delete.
  assert_eq!(block_on(f.store.hlen(b"big")).unwrap(), 0);
  assert!(f.meta(b"big").is_some());
  // A later write removes the expired field, drops the container and queues GC.
  assert_eq!(
    block_on(f.store.hdel(b"big", &[b"only".to_vec()])).unwrap(),
    0
  );
  assert!(f.meta(b"big").is_none());
  for _ in 0..4 {
    if block_on(f.store.drain_gc(8)).unwrap() == GcDrain::default() {
      break;
    }
  }
  assert!(f.row(big_version, b"only").is_none());
}

#[test]
fn ttl_commands_on_missing_key_report_minus_two() {
  let f = fixture();
  let field = [b"a".to_vec()];
  assert_eq!(
    block_on(
      f.store
        .hexpire(b"missing", &field, 10, FieldExpireCond::Always)
    )
    .unwrap(),
    vec![-2]
  );
  assert_eq!(
    block_on(
      f.store
        .hpexpire(b"missing", &field, 10, FieldExpireCond::Always)
    )
    .unwrap(),
    vec![-2]
  );
  assert_eq!(
    block_on(
      f.store
        .hexpire_at(b"missing", &field, 10, FieldExpireCond::Always)
    )
    .unwrap(),
    vec![-2]
  );
  assert_eq!(
    block_on(
      f.store
        .hpexpire_at(b"missing", &field, 10, FieldExpireCond::Always)
    )
    .unwrap(),
    vec![-2]
  );
  assert_eq!(
    block_on(f.store.httl(b"missing", &field)).unwrap(),
    vec![-2]
  );
  assert_eq!(
    block_on(f.store.hpttl(b"missing", &field)).unwrap(),
    vec![-2]
  );
  assert_eq!(
    block_on(f.store.hexpiretime(b"missing", &field)).unwrap(),
    vec![-2]
  );
  assert_eq!(
    block_on(f.store.hpexpiretime(b"missing", &field)).unwrap(),
    vec![-2]
  );
  assert_eq!(
    block_on(f.store.hpersist(b"missing", &field)).unwrap(),
    vec![-2]
  );
}

#[test]
fn absolute_deadline_commands() {
  let f = fixture();
  let base = now_ms();
  block_on(f.store.hset(b"h", &[pair(b"a", b"1")])).unwrap();
  let field = [b"a".to_vec()];
  assert_eq!(
    block_on(
      f.store
        .hpexpire_at(b"h", &field, (base + 5_000) as i64, FieldExpireCond::Always)
    )
    .unwrap(),
    vec![1]
  );
  assert_eq!(
    block_on(f.store.hpexpiretime(b"h", &field)).unwrap(),
    vec![(base + 5_000) as i64]
  );
  assert_eq!(
    block_on(f.store.hexpire_at(
      b"h",
      &field,
      ((base + 9_000) / 1_000) as i64,
      FieldExpireCond::Always
    ))
    .unwrap(),
    vec![1]
  );
  assert_eq!(
    block_on(f.store.hpexpiretime(b"h", &field)).unwrap(),
    vec![(base + 9_000) as i64]
  );
}

#[test]
fn lazy_expiry_filters_inline_fields() {
  let f = fixture();
  let base = now_ms();
  block_on(f.store.hset(b"h", &[pair(b"a", b"1"), pair(b"b", b"2")])).unwrap();
  assert_eq!(
    block_on(
      f.store
        .hpexpire(b"h", &[b"a".to_vec()], 1_000, FieldExpireCond::Always)
    )
    .unwrap(),
    vec![1]
  );
  set_now(base + 1_001);
  assert_eq!(block_on(f.store.hget(b"h", b"a")).unwrap(), None);
  assert_eq!(block_on(f.store.hkeys(b"h")).unwrap(), vec![b"b".to_vec()]);
  assert_eq!(block_on(f.store.hlen(b"h")).unwrap(), 1);
  assert_eq!(
    block_on(f.store.hpttl(b"h", &[b"a".to_vec()])).unwrap(),
    vec![-2]
  );
  assert_eq!(
    block_on(
      f.store
        .hpexpire(b"h", &[b"b".to_vec()], 1_000, FieldExpireCond::Always)
    )
    .unwrap(),
    vec![1]
  );
  set_now(base + 2_002);
  // Reads filter every expired field but leave the container for a writer.
  assert_eq!(block_on(f.store.hlen(b"h")).unwrap(), 0);
  assert!(f.meta(b"h").is_some());
  // The next write rewrites the inline payload and drops the empty container.
  assert_eq!(block_on(f.store.hdel(b"h", &[b"b".to_vec()])).unwrap(), 0);
  assert!(f.meta(b"h").is_none());
}

#[test]
fn lazy_expiry_filters_external_fields() {
  let f = fixture();
  let base = now_ms();
  let pair_li = field_pair_li("f", 65);
  block_on(f.store.hset(b"h", &pair_li)).unwrap();
  let version = f.meta(b"h").unwrap().version;
  assert_eq!(
    block_on(
      f.store
        .hpexpire(b"h", &[b"f00".to_vec()], 1_000, FieldExpireCond::Always)
    )
    .unwrap(),
    vec![1]
  );
  set_now(base + 1_001);
  assert_eq!(block_on(f.store.hget(b"h", b"f00")).unwrap(), None);
  // The read path filters the expired field without deleting its row.
  assert!(f.row(version, b"f00").is_some());
  assert_eq!(f.meta(b"h").unwrap().exact_len, 65);
  assert_eq!(f.counter_sum(version), 0);
  let pair_li = block_on(f.store.hgetall(b"h")).unwrap();
  assert_eq!(pair_li.len(), 64);
  assert!(!pair_li.iter().any(|(field, _)| field == b"f00"));
  assert_eq!(block_on(f.store.hlen(b"h")).unwrap(), 64);
}

#[test]
fn hrandfield_prunes_expired_external_fields_and_updates_the_counter() {
  let f = fixture();
  let base = now_ms();
  block_on(f.store.hset(b"h", &field_pair_li("f", 65))).unwrap();
  let version = f.meta(b"h").unwrap().version;
  assert_eq!(
    block_on(f.store.hpexpire(
      b"h",
      &[b"f00".to_vec(), b"f01".to_vec()],
      1_000,
      FieldExpireCond::Always
    ))
    .unwrap(),
    vec![1, 1]
  );
  set_now(base + 1_001);
  // Sampling reads O(count) random slots instead of sweeping the whole hash,
  // so it returns one live field without promising to prune every expired row.
  let HRandField::Field(Some(field)) =
    block_on(f.store.hrandfield(b"h", &HRandFieldCfg::default())).unwrap()
  else {
    panic!("expected one live field");
  };
  assert_ne!(field, b"f00".to_vec());
  assert_ne!(field, b"f01".to_vec());
  assert_eq!(block_on(f.store.hlen(b"h")).unwrap(), 63);
  // A full read lazily removes both expired rows and settles the metadata.
  assert_eq!(block_on(f.store.hgetall(b"h")).unwrap().len(), 63);
  assert!(f.row(version, b"f00").is_none());
  assert_eq!(f.meta(b"h").unwrap().exact_len, 63);
  assert_eq!(block_on(f.store.hlen(b"h")).unwrap(), 63);
}

#[test]
fn hrandfield_drops_an_external_hash_whose_fields_all_expired() {
  let f = fixture();
  let base = now_ms();
  let pair_li = field_pair_li("f", 65);
  block_on(f.store.hset(b"h", &pair_li)).unwrap();
  let field_li: Vec<Vec<u8>> = pair_li.iter().map(|(field, _)| field.clone()).collect();
  assert_eq!(
    block_on(
      f.store
        .hpexpire(b"h", &field_li, 1_000, FieldExpireCond::Always)
    )
    .unwrap(),
    vec![1; 65]
  );
  set_now(base + 1_001);
  // The write path must drop the now-empty container instead of leaving a meta
  // row whose counter still reports the pre-expiry length.
  assert!(matches!(
    block_on(f.store.hrandfield(b"h", &HRandFieldCfg::default())).unwrap(),
    HRandField::Field(None)
  ));
  assert!(f.meta(b"h").is_none());
  assert_eq!(block_on(f.store.hlen(b"h")).unwrap(), 0);
}

#[test]
fn hpersist_reports_status_codes_on_external_hash() {
  let f = fixture();
  block_on(f.store.hset(b"h", &field_pair_li("f", 65))).unwrap();
  assert_eq!(
    block_on(
      f.store
        .hpexpire(b"h", &[b"f00".to_vec()], 10_000, FieldExpireCond::Always)
    )
    .unwrap(),
    vec![1]
  );
  assert_eq!(
    block_on(
      f.store
        .hpersist(b"h", &[b"f00".to_vec(), b"missing".to_vec()])
    )
    .unwrap(),
    vec![1, -2]
  );
  assert_eq!(
    block_on(f.store.hpersist(b"h", &[b"f00".to_vec()])).unwrap(),
    vec![-1]
  );
  assert_eq!(
    block_on(f.store.hpttl(b"h", &[b"f00".to_vec()])).unwrap(),
    vec![-1]
  );
}

#[test]
fn field_ttl_commands_reject_other_types() {
  let f = fixture();
  block_on(f.store.set(b"str", b"v", SetCfg::default())).unwrap();
  let field = [b"a".to_vec()];
  assert!(matches!(
    block_on(f.store.hexpire(b"str", &field, 1, FieldExpireCond::Always)),
    Err(Error::WrongType)
  ));
  assert!(matches!(
    block_on(f.store.httl(b"str", &field)),
    Err(Error::WrongType)
  ));
  assert!(matches!(
    block_on(f.store.hpersist(b"str", &field)),
    Err(Error::WrongType)
  ));
}

#[test]
fn full_reads_prune_an_expired_tail_field() {
  let f = fixture();
  let base = now_ms();
  block_on(f.store.hset(b"h", &field_pair_li("f", 65))).unwrap();
  let version = f.meta(b"h").unwrap().version;
  assert_eq!(
    block_on(
      f.store
        .hpexpire(b"h", &[b"f64".to_vec()], 1_000, FieldExpireCond::Always)
    )
    .unwrap(),
    vec![1]
  );
  set_now(base + 1_001);
  // The tail field of the scan order is expired; every full read filters it and
  // the sweep removes its row and settles the metadata record.
  let pair_li = block_on(f.store.hgetall(b"h")).unwrap();
  assert_eq!(pair_li.len(), 64);
  assert!(!pair_li.iter().any(|(field, _)| field == b"f64"));
  assert!(f.row(version, b"f64").is_none());
  assert_eq!(f.meta(b"h").unwrap().exact_len, 64);
  assert_eq!(block_on(f.store.hkeys(b"h")).unwrap().len(), 64);
  assert_eq!(block_on(f.store.hvals(b"h")).unwrap().len(), 64);
}

#[test]
fn sharded_ttl_query_reads_past_a_held_metadata_lock() {
  let f = fixture();
  block_on(f.store.hset(b"h", &field_pair_li("f", 65))).unwrap();
  f.promote_sharded(b"h");
  let field = [b"f00".to_vec()];
  let guard = hold_meta_lock(&f, b"h");
  // The field-TTL read is a standalone leader snapshot: it neither stages the
  // exclusive metadata lock nor conflicts with a writer that holds it, so a
  // hot sharded hash never serializes sub-row writes behind a TTL read.
  assert_eq!(block_on(f.store.httl(b"h", &field)).unwrap(), vec![-1]);
  // Sampling without expired rows also avoids writing the metadata row.
  assert!(block_on(f.store.hrandfield(b"h", &HRandFieldCfg::default())).is_ok());
  // A pure value overwrite (`delta_by_slot.is_empty()`) and container delete
  // still conflict on the metadata row.
  assert!(matches!(
    block_on(f.store.hset(b"h", &[pair(b"f00", b"updated")])),
    Err(Error::Kv(KvError::Conflict))
  ));
  assert!(matches!(
    block_on(f.store.del(&[b"h".to_vec()])),
    Err(Error::Kv(KvError::Conflict))
  ));
  block_on(guard.rollback()).unwrap();
  assert_eq!(
    block_on(f.store.hset(b"h", &[pair(b"f00", b"updated")])).unwrap(),
    0
  );
}

#[test]
fn hset_overwrite_clears_field_ttl() {
  let f = fixture();
  let base = now_ms();

  block_on(f.store.hset(b"h", &[pair(b"a", b"1")])).unwrap();
  assert_eq!(
    block_on(
      f.store
        .hpexpire(b"h", &[b"a".to_vec()], 2_000, FieldExpireCond::Always)
    )
    .unwrap(),
    vec![1]
  );
  assert_eq!(
    block_on(f.store.hset(b"h", &[pair(b"a", b"2")])).unwrap(),
    0
  );
  assert_eq!(
    block_on(f.store.hpttl(b"h", &[b"a".to_vec()])).unwrap(),
    vec![-1]
  );
  set_now(base + 2_001);
  assert_eq!(
    block_on(f.store.hget(b"h", b"a")).unwrap(),
    Some(b"2".to_vec())
  );
  assert_eq!(block_on(f.store.hlen(b"h")).unwrap(), 1);

  set_now(base);
  block_on(f.store.hset(b"e", &field_pair_li("f", 65))).unwrap();
  let version = f.meta(b"e").unwrap().version;
  assert_eq!(
    block_on(
      f.store
        .hpexpire(b"e", &[b"f00".to_vec()], 2_000, FieldExpireCond::Always)
    )
    .unwrap(),
    vec![1]
  );
  assert_eq!(
    block_on(f.store.hset(b"e", &[pair(b"f00", b"new")])).unwrap(),
    0
  );
  assert_eq!(
    block_on(f.store.hpttl(b"e", &[b"f00".to_vec()])).unwrap(),
    vec![-1]
  );
  set_now(base + 2_001);
  assert_eq!(
    block_on(f.store.hget(b"e", b"f00")).unwrap(),
    Some(b"new".to_vec())
  );
  // The cleared deadline must also disappear from the expiry index, otherwise
  // `HLEN` would subtract the field twice.
  assert_eq!(block_on(f.store.hlen(b"e")).unwrap(), 65);
  assert_eq!(f.meta(b"e").unwrap().exact_len, 65);
  assert_eq!(f.counter_sum(version), 0);
}

#[test]
fn hdel_ttl_hash_touches_only_requested_rows() {
  let f = fixture();
  let base = now_ms();
  block_on(f.store.hset(b"h", &field_pair_li("f", 65))).unwrap();
  let version = f.meta(b"h").unwrap().version;
  assert_eq!(
    block_on(
      f.store
        .hpexpire(b"h", &[b"f00".to_vec()], 1_000, FieldExpireCond::Always)
    )
    .unwrap(),
    vec![1]
  );
  set_now(base + 1_001);
  // Counting the expired index entry keeps `HLEN` O(1) and leaves data rows.
  assert_eq!(block_on(f.store.hlen(b"h")).unwrap(), 64);
  assert!(f.row(version, b"f00").is_some());

  // The expired field is removed physically but does not count toward the reply.
  assert_eq!(block_on(f.store.hdel(b"h", &[b"f00".to_vec()])).unwrap(), 0);
  assert!(f.row(version, b"f00").is_none());
  assert_eq!(f.meta(b"h").unwrap().exact_len, 64);
  assert_eq!(f.counter_sum(version), 0);
  assert_eq!(block_on(f.store.hlen(b"h")).unwrap(), 64);

  assert_eq!(block_on(f.store.hdel(b"h", &[b"f01".to_vec()])).unwrap(), 1);
  assert_eq!(f.meta(b"h").unwrap().exact_len, 63);
  assert_eq!(block_on(f.store.hlen(b"h")).unwrap(), 63);
}

#[test]
fn promotion_preserves_field_ttl() {
  let f = fixture();
  let base = now_ms();
  block_on(f.store.hset(b"h", &[pair(b"a", b"1")])).unwrap();
  assert_eq!(
    block_on(
      f.store
        .hpexpire(b"h", &[b"a".to_vec()], 5_000, FieldExpireCond::Always)
    )
    .unwrap(),
    vec![1]
  );
  block_on(f.store.hset(b"h", &field_pair_li("f", 64))).unwrap();
  assert_eq!(f.meta(b"h").unwrap().exact_len, 65);
  assert_eq!(
    block_on(f.store.hpttl(b"h", &[b"a".to_vec()])).unwrap(),
    vec![5_000]
  );
  set_now(base + 5_001);
  assert_eq!(block_on(f.store.hget(b"h", b"a")).unwrap(), None);
  assert_eq!(block_on(f.store.hlen(b"h")).unwrap(), 64);
}

#[test]
fn ttl_reads_on_a_sharded_external_hash_stay_read_only() {
  let f = fixture();
  let pair_li = field_pair_li("f", 65);
  block_on(f.store.hset(b"h", &pair_li)).unwrap();
  f.promote_sharded(b"h");
  let field_li: Vec<Vec<u8>> = pair_li.iter().map(|(field, _)| field.clone()).collect();
  let commit_before = f.cluster.commit_call_cnt();
  let prewrite_before = f.cluster.prewrite_call_cnt();
  assert_eq!(
    block_on(f.store.httl(b"h", &field_li)).unwrap(),
    vec![-1; 65]
  );
  assert_eq!(
    block_on(f.store.hpttl(b"h", &field_li)).unwrap(),
    vec![-1; 65]
  );
  assert_eq!(
    f.cluster.prewrite_call_cnt(),
    prewrite_before,
    "a field TTL read must not stage an exclusive metadata lock transaction"
  );
  assert_eq!(
    f.cluster.commit_call_cnt(),
    commit_before,
    "a field TTL read must not commit a lock-only transaction"
  );
}
