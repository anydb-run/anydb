//! Post-commit maintenance fencing and alerting for large sorted sets.
//!
//! Every test here observes the window between the primary transaction commit
//! and the separate maintenance transaction: a replaced key must be left alone,
//! a committed reply must never become an error, and a failed pass must surface
//! as an out-of-band alert with a bounded recovery.

use core::{
  cell::Cell,
  future::Future,
  pin::Pin,
  task::{Context, Poll, Waker},
};

use anydb_base::{DatabaseId, TenantId, TimeoutBudget};
use anydb_kv::{KvError, TiKvTxn, TxnCfg};
use anydb_kv_mock::{MockCluster, MockTiKvClient, begin_mock};
use anydb_valkey_store::{
  Error, KeyValue, PhysDb, SetCfg, SubTag, ValkeyKeyspace, ValkeyMeta, ValkeyStore, ValkeyType,
  ZAddCfg, ZItem, decode_meta, encode_meta, meta_key, sub_key, version_end, zset_index_start,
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

/// Polls one future once with a no-op waker.
fn poll_once<F: Future>(fut: &mut Pin<Box<F>>) -> Poll<F::Output> {
  let mut cx = Context::from_waker(Waker::noop());
  fut.as_mut().poll(&mut cx)
}

/// Polls a command until its post-commit maintenance pass reaches the pause
/// seam, which must happen before the command completes.
fn poll_until_paused<F: Future>(fut: &mut Pin<Box<F>>, f: &Fixture) {
  for _ in 0..64 {
    if f.store.zset_bct_pause_observed() {
      return;
    }
    match poll_once(fut) {
      Poll::Pending => {}
      Poll::Ready(_) => panic!("command finished before the maintenance pause"),
    }
  }
  panic!("maintenance pause was not observed");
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

  fn tag_pair_li(&self, version: u64, tag: SubTag) -> Vec<KeyValue> {
    let begin = sub_key(tenant(), phys(), version, tag, b"");
    let end = version_end(tenant(), phys(), version);
    let physical_begin = self.keyspace.pack(&begin);
    let physical_end = self.keyspace.pack(&end);
    self
      .cluster
      .scan_range(
        &physical_begin,
        &physical_end,
        self.cluster.tso_one(),
        1_000_000,
      )
      .into_iter()
      .map(|(key, value)| (self.keyspace.strip(&key).unwrap().to_vec(), value))
      .filter(|(key, _)| key.get(35) == Some(&tag.tag()))
      .collect()
  }
}

fn scale_li(cnt: usize) -> Vec<ZItem> {
  (0..cnt)
    .map(|idx| ZItem::new(idx as f64, format!("q{idx:05}").into_bytes()))
    .collect()
}

fn direct_txn(f: &Fixture) -> TiKvTxn<MockTiKvClient> {
  block_on(begin_mock(
    f.cluster.clone(),
    f.cluster.codec("anydb").unwrap(),
    TxnCfg::new(),
    TimeoutBudget::empty(),
  ))
  .unwrap()
}

fn commit_put(f: &Fixture, key: &[u8], value: &[u8]) {
  let mut txn = direct_txn(f);
  txn.put(key, value).unwrap();
  block_on(txn.commit()).unwrap();
}

fn commit_delete(f: &Fixture, key: &[u8]) {
  let mut txn = direct_txn(f);
  txn.delete(key).unwrap();
  block_on(txn.commit()).unwrap();
}

#[test]
fn maintain_reports_corruption_without_overriding_the_committed_add() {
  let f = fixture();
  block_on(f.store.zadd(b"z", &scale_li(8_200), ZAddCfg::default())).unwrap();
  let mut meta = f.meta(b"z").unwrap();
  assert!(!meta.bct_enabled());
  // Claim a materialized tree whose anchor level is empty, so the primary write
  // succeeds and only the post-commit maintenance pass rebuilds the tree.
  meta.set_bct_enabled(true);
  let key = meta_key(tenant(), phys(), b"z");
  let broken = zset_index_start(tenant(), phys(), meta.version);
  commit_put(&f, &key, &encode_meta(&meta).unwrap());
  commit_put(&f, &broken, &[]);

  let out = block_on(f.store.zadd(
    b"z",
    &[ZItem::new(9_000.0, b"fresh".to_vec())],
    ZAddCfg::default(),
  ))
  .unwrap();
  // The primary write committed before the rebuild hit the malformed index row;
  // the corruption is reported out of band and never rewrites the reply.
  assert_eq!(out.added, 1);
  assert_eq!(
    block_on(f.store.zscore(b"z", b"fresh")).unwrap(),
    Some(9_000.0)
  );
  let alert_li = f.store.zset_bct_alert_take();
  assert!(
    alert_li
      .iter()
      .any(|(alert_key, alert_version, kind)| alert_key == b"z"
        && *alert_version == meta.version
        && *kind == "corrupt"),
    "missing corruption alert: {alert_li:?}"
  );
  // The untrusted tree is disabled so a rank query can never trust its counts.
  assert!(!f.meta(b"z").unwrap().bct_enabled());

  commit_delete(&f, &broken);
  assert_eq!(
    block_on(f.store.zrank(b"z", b"fresh"))
      .unwrap()
      .unwrap()
      .rank,
    8_200
  );
  assert!(f.meta(b"z").unwrap().bct_enabled());
}

#[test]
fn post_commit_set_fences_off_the_old_maintenance() {
  let f = fixture();
  block_on(f.store.zadd(b"z", &scale_li(8_200), ZAddCfg::default())).unwrap();
  block_on(f.store.zrank(b"z", b"q00001")).unwrap();
  let old_meta = f.meta(b"z").unwrap();
  assert!(old_meta.bct_enabled());

  f.store.zset_bct_pause_arm();
  let fresh_li = [ZItem::new(9_000.0, b"fresh".to_vec())];
  let mut add = Box::pin(f.store.zadd(b"z", &fresh_li, ZAddCfg::default()));
  poll_until_paused(&mut add, &f);
  // The primary write is already visible while maintenance is still paused.
  assert_eq!(
    block_on(f.store.zscore(b"z", b"fresh")).unwrap(),
    Some(9_000.0)
  );
  let tree_before = f.tag_pair_li(old_meta.version, SubTag::Bct);

  block_on(f.store.set(b"z", b"scalar", SetCfg::default())).unwrap();
  f.store.zset_bct_pause_release();
  let out = block_on(add).unwrap();
  assert_eq!(out.added, 1);

  let new_meta = f.meta(b"z").unwrap();
  assert_eq!(new_meta.kind, ValkeyType::String);
  assert_ne!(new_meta.version, old_meta.version);
  assert_eq!(
    block_on(f.store.get(b"z")).unwrap(),
    Some(b"scalar".to_vec())
  );
  // The fenced old pass never touched the replaced object's rows.
  assert_eq!(f.tag_pair_li(old_meta.version, SubTag::Bct), tree_before);
  assert!(f.store.zset_bct_alert_take().is_empty());
}

#[test]
fn post_commit_delete_and_recreate_keep_the_new_object_intact() {
  let f = fixture();
  block_on(f.store.zadd(b"z", &scale_li(8_200), ZAddCfg::default())).unwrap();
  block_on(f.store.zrank(b"z", b"q00001")).unwrap();
  let old_meta = f.meta(b"z").unwrap();

  f.store.zset_bct_pause_arm();
  let fresh_li = [ZItem::new(9_000.0, b"fresh".to_vec())];
  let mut add = Box::pin(f.store.zadd(b"z", &fresh_li, ZAddCfg::default()));
  poll_until_paused(&mut add, &f);
  let tree_before = f.tag_pair_li(old_meta.version, SubTag::Bct);

  assert_eq!(block_on(f.store.del(&[b"z".to_vec()])).unwrap(), 1);
  let rebuilt = block_on(f.store.zadd(
    b"z",
    &[ZItem::new(1.0, b"new".to_vec())],
    ZAddCfg::default(),
  ))
  .unwrap();
  assert_eq!(rebuilt.added, 1);
  let new_meta = f.meta(b"z").unwrap();
  assert_ne!(new_meta.version, old_meta.version);

  f.store.zset_bct_pause_release();
  let out = block_on(add).unwrap();
  assert_eq!(out.added, 1);
  assert_eq!(block_on(f.store.zscore(b"z", b"new")).unwrap(), Some(1.0));
  assert_eq!(block_on(f.store.zscore(b"z", b"fresh")).unwrap(), None);
  assert_eq!(f.tag_pair_li(old_meta.version, SubTag::Bct), tree_before);
}

#[test]
fn precommit_conflict_keeps_the_score_at_zero_writes() {
  let f = fixture();
  block_on(f.store.zadd(b"z", &scale_li(8_200), ZAddCfg::default())).unwrap();
  block_on(f.store.zrank(b"z", b"q00001")).unwrap();
  let before = block_on(f.store.zscore(b"z", b"q00001")).unwrap();

  f.cluster.inject_prewrite_conflict();
  assert!(matches!(
    block_on(f.store.zincrby(b"z", b"q00001", 10.0)),
    Err(Error::Kv(KvError::Conflict))
  ));
  assert_eq!(block_on(f.store.zscore(b"z", b"q00001")).unwrap(), before);

  assert_eq!(
    block_on(f.store.zincrby(b"z", b"q00001", 10.0)).unwrap(),
    before.unwrap() + 10.0
  );
  assert_eq!(
    block_on(f.store.zscore(b"z", b"q00001")).unwrap(),
    before.map(|score| score + 10.0)
  );
}

#[test]
fn maintenance_read_failure_reports_one_increment_and_recovers() {
  let f = fixture();
  block_on(f.store.zadd(b"z", &scale_li(8_200), ZAddCfg::default())).unwrap();
  block_on(f.store.zrank(b"z", b"q00001")).unwrap();
  let old_meta = f.meta(b"z").unwrap();

  f.store.zset_bct_pause_arm();
  let mut incr = Box::pin(f.store.zincrby(b"z", b"fresh", 9_000.0));
  poll_until_paused(&mut incr, &f);
  // The committed increment is visible exactly once before maintenance runs.
  assert_eq!(
    block_on(f.store.zscore(b"z", b"fresh")).unwrap(),
    Some(9_000.0)
  );
  let broken_key = f
    .tag_pair_li(old_meta.version, SubTag::Bct)
    .first()
    .map(|(key, _)| key.clone())
    .expect("materialized tree rows");
  commit_put(&f, &broken_key, b"bad anchor");

  f.store.zset_bct_pause_release();
  assert_eq!(block_on(incr).unwrap(), 9_000.0);
  assert_eq!(
    block_on(f.store.zscore(b"z", b"fresh")).unwrap(),
    Some(9_000.0)
  );
  let alert_li = f.store.zset_bct_alert_take();
  assert!(
    alert_li
      .iter()
      .any(|(alert_key, alert_version, kind)| alert_key == b"z"
        && *alert_version == old_meta.version
        && *kind == "corrupt"),
    "missing read-failure alert: {alert_li:?}"
  );
  assert!(!f.meta(b"z").unwrap().bct_enabled());

  // The next rank rebuilds the disabled tree from the exact index rows.
  assert_eq!(
    block_on(f.store.zrank(b"z", b"fresh"))
      .unwrap()
      .unwrap()
      .rank,
    8_200
  );
  assert!(f.meta(b"z").unwrap().bct_enabled());
}
