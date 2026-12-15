use core::{cell::Cell, future::Future};

use anydb_base::{DatabaseId, OrgId, TimeoutBudget, tso_physical_ms};
use anydb_kv::{KvError, TxnCfg};
use anydb_kv_mock::{MockCluster, MockTiKvClient, begin_mock};
use anydb_valkey_store::{
  DEFERRED_EXPIRE_MAX, DbMapEntry, DbSpace, Error, Expire, GC_TASK_LEN, GcDrain, GcTask,
  PUBSUB_RETENTION_MS, PhysDb, STRING_CHUNK_BYTES, SetCfg, ValkeyKeyspace, ValkeyStore, chunk_key,
  decode_meta, gc_key, meta_key, pubsub_key,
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

fn org() -> OrgId {
  OrgId::new(1)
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
  let store = ValkeyStore::new(client, keyspace.clone(), org(), db())
    .unwrap()
    .with_clock(now_ms);
  (store, cluster, keyspace)
}

/// Store without a deterministic clock, so the GC grace window applies.
fn timed_store() -> (ValkeyStore<MockTiKvClient>, MockCluster, ValkeyKeyspace) {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster.clone(), codec);
  let store = ValkeyStore::new(client, keyspace.clone(), org(), db()).unwrap();
  (store, cluster, keyspace)
}

fn chunk_value(
  cluster: &MockCluster,
  keyspace: &ValkeyKeyspace,
  version: u64,
  idx: u32,
) -> Option<Vec<u8>> {
  let physical = keyspace.pack(&chunk_key(org(), phys(), version, idx));
  cluster.get_value(&physical, cluster.tso_one())
}

fn version_of(cluster: &MockCluster, keyspace: &ValkeyKeyspace, key: &[u8]) -> u64 {
  let physical = keyspace.pack(&meta_key(org(), phys(), key));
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
  for idx in 0..3 {
    assert!(chunk_value(&cluster, &keyspace, first, idx).is_none());
  }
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
  for idx in 0..3 {
    assert!(chunk_value(&cluster, &keyspace, version, idx).is_none());
  }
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

/// Opens a fresh engine bound to one explicit physical database.
fn store_at(
  cluster: &MockCluster,
  keyspace: &ValkeyKeyspace,
  db_id: DatabaseId,
) -> ValkeyStore<MockTiKvClient> {
  let client = MockTiKvClient::new(cluster.clone(), keyspace.codec().clone());
  ValkeyStore::new(client, keyspace.clone(), org(), db_id)
    .unwrap()
    .with_clock(now_ms)
}

#[test]
fn flush_db_rotates_onto_a_fresh_physical_database() {
  let (store, cluster, keyspace) = store();
  block_on(store.set(b"inline", b"small", SetCfg::default())).unwrap();
  block_on(store.set(b"big", &large(b'a'), SetCfg::default())).unwrap();
  let version = version_of(&cluster, &keyspace, b"big");
  block_on(store.flush_db()).unwrap();
  // The engine follows the rotated map, so every old container is invisible
  // immediately, while the discarded version rows wait for the GC drain.
  assert_eq!(block_on(store.get(b"inline")).unwrap(), None);
  assert_eq!(block_on(store.get(b"big")).unwrap(), None);
  assert!(chunk_value(&cluster, &keyspace, version, 0).is_some());

  // The queued whole-database task belongs to the old physical scope, so the
  // drain opens that scope explicitly instead of the rotated engine.
  let old = store_at(&cluster, &keyspace, db());
  let drain = block_on(old.drain_gc(8)).unwrap();
  assert_eq!(drain.task_cnt, 1);
  assert!(chunk_value(&cluster, &keyspace, version, 0).is_none());
}

#[test]
fn flush_db_commit_honors_the_cpu_budget() {
  use core::cell::Cell;
  use std::num::NonZeroU32;

  use anydb_base::{
    Error as BaseError,
    cpu::{CpuClock, CpuMeter},
  };

  struct StepClock;

  thread_local! {
    static TICK: Cell<u64> = const { Cell::new(0) };
  }

  impl CpuClock for StepClock {
    fn thread_ns() -> anydb_base::Result<u64> {
      TICK.with(|tick| {
        let next = tick.get().saturating_add(1_000_000);
        tick.set(next);
        Ok(next)
      })
    }
  }

  let (store, ..) = store();
  block_on(store.set(b"k", b"v", SetCfg::default())).unwrap();
  let mut meter = CpuMeter::with_clock::<StepClock>(NonZeroU32::new(1));
  let err = block_on(async { meter.track(store.flush_db()).await })
    .unwrap()
    .unwrap_err();
  assert!(matches!(err, Error::Base(BaseError::CpuLimit)), "{err:?}");
  assert!(meter.used_ns() >= 1_000_000);
  assert_eq!(
    block_on(store.get(b"k")).unwrap(),
    Some(b"v".to_vec()),
    "a rejected rotation commit must keep the old database visible"
  );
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
fn small_version_is_reclaimed_by_one_range_destroy() {
  let (store, cluster, keyspace) = store();
  // A chunked string below one scan window owns only a few external rows.
  let value = vec![b'a'; STRING_CHUNK_BYTES + 8];
  block_on(store.set(b"k", &value, SetCfg::default())).unwrap();
  let version = version_of(&cluster, &keyspace, b"k");
  block_on(store.del(&[b"k".to_vec()])).unwrap();

  let drain = block_on(store.drain_gc(1)).unwrap();
  assert_eq!(drain.task_cnt, 1);
  // Every version, however small, is reclaimed by one O(1) range destroy.
  assert_eq!(cluster.destroy_li().len(), 1);
  for idx in 0..2 {
    assert!(chunk_value(&cluster, &keyspace, version, idx).is_none());
  }
  assert_eq!(block_on(store.drain_gc(1)).unwrap(), GcDrain::default());
}

#[test]
fn large_version_is_reclaimed_by_one_range_destroy() {
  let (store, cluster, keyspace) = store();
  let chunk_cnt = 129_u32;
  let value = vec![b'a'; chunk_cnt as usize * STRING_CHUNK_BYTES];
  block_on(store.set(b"k", &value, SetCfg::default())).unwrap();
  let version = version_of(&cluster, &keyspace, b"k");
  block_on(store.del(&[b"k".to_vec()])).unwrap();

  // One O(1) range destroy reclaims the whole version without a row pre-scan
  // and removes the task in a single round.
  let drain = block_on(store.drain_gc(1)).unwrap();
  assert_eq!(drain.task_cnt, 1);
  assert_eq!(cluster.destroy_li().len(), 1);
  assert!(chunk_value(&cluster, &keyspace, version, 0).is_none());
  assert!(chunk_value(&cluster, &keyspace, version, chunk_cnt - 1).is_none());
  assert_eq!(block_on(store.drain_gc(1)).unwrap(), GcDrain::default());
}

#[test]
fn a_not_ready_task_ends_the_pass_without_wasting_the_budget() {
  let (store, cluster, keyspace) = timed_store();
  block_on(store.set(b"fresh", &large(b'a'), SetCfg::default())).unwrap();
  let fresh_ver = version_of(&cluster, &keyspace, b"fresh");
  // The only queued task is still inside its lease window.
  let task = GcTask::new(org(), phys(), fresh_ver, cluster.tso_one());
  let codec = cluster.codec("anydb").unwrap();
  let mut txn = block_on(begin_mock(
    cluster.clone(),
    codec,
    TxnCfg::new(),
    TimeoutBudget::empty(),
  ))
  .unwrap();
  txn.put(&task.key().unwrap(), &task.encode()).unwrap();
  block_on(txn.commit()).unwrap();

  let drain = block_on(store.drain_gc(8)).unwrap();
  assert_eq!(drain.task_cnt, 0);
  // The task stays queued for the drain that runs after the window closes.
  assert!(chunk_value(&cluster, &keyspace, fresh_ver, 0).is_some());
}

#[test]
fn drain_ignores_foreign_queue() {
  let (store, cluster, keyspace) = store();
  let codec = cluster.codec("anydb").unwrap();
  let mut txn = block_on(begin_mock(
    cluster.clone(),
    codec,
    TxnCfg::new(),
    TimeoutBudget::empty(),
  ))
  .unwrap();
  let foreign = gc_key(OrgId::new(9), phys(), 0, 123);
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
fn drain_of_a_rotated_physical_store_sweeps_expired_pubsub() {
  let (store, cluster, keyspace) = store();
  block_on(store.set(b"k", b"v", SetCfg::default())).unwrap();
  block_on(store.flush_db()).unwrap();
  let phys = store.phys_db();
  assert_eq!(phys.space(), DbSpace::Rotation);
  // The background pass binds an engine directly to the physical database
  // with no matching logical map row, exactly like the server GC scope scan.
  let client = MockTiKvClient::new(cluster.clone(), keyspace.codec().clone());
  let physical = ValkeyStore::new(client, keyspace.clone(), org(), phys.database())
    .unwrap()
    .with_db_map(DbMapEntry { phys, db_epoch: 0 })
    .with_clock(now_ms);

  let ts = cluster.tso_one();
  let key = pubsub_key(org(), false, b"channel", ts);
  let mut txn = block_on(begin_mock(
    cluster.clone(),
    keyspace.codec().clone(),
    TxnCfg::new(),
    TimeoutBudget::empty(),
  ))
  .unwrap();
  txn.put(&key, b"payload").unwrap();
  block_on(txn.commit()).unwrap();
  set_now(tso_physical_ms(ts) + PUBSUB_RETENTION_MS + 1);

  // Sweeping the org-level registry must not fence a database map row of
  // the rotated physical scope.
  let swept = block_on(physical.drain_gc(8)).unwrap();
  assert_eq!(swept.task_cnt, 0);
  assert!(
    cluster
      .get_value(&keyspace.pack(&key), cluster.tso_one())
      .is_none()
  );
}

#[test]
fn flush_db_empties_a_large_database_in_one_rotation() {
  let (store, ..) = store();
  let key_li: Vec<Vec<u8>> = (0..260).map(|idx| format!("k{idx}").into_bytes()).collect();
  for key in &key_li {
    block_on(store.set(key, b"v", SetCfg::default())).unwrap();
  }
  block_on(store.flush_db()).unwrap();
  assert_eq!(block_on(store.get(b"k0")).unwrap(), None);
  assert_eq!(block_on(store.get(b"k259")).unwrap(), None);
  assert_eq!(block_on(store.db_size()).unwrap(), 0);
  // The rotated database stays writable at its new physical identifier.
  block_on(store.set(b"after", b"v", SetCfg::default())).unwrap();
  assert_eq!(block_on(store.get(b"after")).unwrap(), Some(b"v".to_vec()));
}

#[test]
fn gc_task_codec_carries_every_field() {
  let task = GcTask::new(org(), phys(), 7, 1_234);
  let raw = task.encode();
  assert_eq!(raw.len(), GC_TASK_LEN);
  assert_eq!(GcTask::decode(&raw).unwrap(), task);
  assert_eq!(task.key().unwrap(), gc_key(org(), phys(), 1_234, 7));
  // The key is the ordered index, never a second partial source of truth.
  assert!(GcTask::decode(&raw[..GC_TASK_LEN - 1]).is_err());
  assert!(GcTask::decode(&[raw.as_slice(), &[0_u8]].concat()).is_err());
}

#[test]
fn corrupt_queue_value_reports_instead_of_destroying() {
  let (store, cluster, keyspace) = store();
  block_on(store.set(b"k", &large(b'a'), SetCfg::default())).unwrap();
  let version = version_of(&cluster, &keyspace, b"k");
  let task = GcTask::new(org(), phys(), version, 0);
  let mut txn = block_on(begin_mock(
    cluster.clone(),
    cluster.codec("anydb").unwrap(),
    TxnCfg::new(),
    TimeoutBudget::empty(),
  ))
  .unwrap();
  txn.put(&task.key().unwrap(), &[0_u8; 8]).unwrap();
  block_on(txn.commit()).unwrap();

  assert!(matches!(
    block_on(store.drain_gc(1)),
    Err(Error::CorruptMeta)
  ));
  assert_eq!(cluster.destroy_li().len(), 0);
  assert!(chunk_value(&cluster, &keyspace, version, 0).is_some());
}

#[test]
fn foreign_system_row_is_not_drained() {
  let (store, cluster, keyspace) = store();
  block_on(store.set(b"k", &large(b'a'), SetCfg::default())).unwrap();
  let version = version_of(&cluster, &keyspace, b"k");
  // A system row owned by another subsystem never enters the SYS_VALKEY_GC
  // queue track, so the store leaves it alone.
  let foreign = b"SYS_GC_TASK\x00\x00\x00\x00\x00\x00\x00\x01".to_vec();
  let mut txn = block_on(begin_mock(
    cluster.clone(),
    cluster.codec("anydb").unwrap(),
    TxnCfg::new(),
    TimeoutBudget::empty(),
  ))
  .unwrap();
  txn.put(&foreign, &[0_u8; 24]).unwrap();
  block_on(txn.commit()).unwrap();

  let drain = block_on(store.drain_gc(4)).unwrap();
  assert_eq!(drain.task_cnt, 0);
  assert_eq!(cluster.destroy_li().len(), 0);
  assert!(chunk_value(&cluster, &keyspace, version, 0).is_some());
  let physical = keyspace.pack(&foreign);
  assert!(cluster.get_value(&physical, cluster.tso_one()).is_some());
}

#[test]
fn mismatched_queue_key_and_task_are_rejected() {
  let (store, cluster, keyspace) = store();
  block_on(store.set(b"k", &large(b'a'), SetCfg::default())).unwrap();
  let version = version_of(&cluster, &keyspace, b"k");
  let task = GcTask::new(org(), phys(), version, 0);
  // The ordered key names a different enqueue stamp than the value it carries.
  let queue_key = gc_key(org(), phys(), 1, version);
  let mut txn = block_on(begin_mock(
    cluster.clone(),
    cluster.codec("anydb").unwrap(),
    TxnCfg::new(),
    TimeoutBudget::empty(),
  ))
  .unwrap();
  txn.put(&queue_key, &task.encode()).unwrap();
  block_on(txn.commit()).unwrap();

  assert!(matches!(
    block_on(store.drain_gc(1)),
    Err(Error::CorruptMeta)
  ));
  assert_eq!(cluster.destroy_li().len(), 0);
  assert!(chunk_value(&cluster, &keyspace, version, 0).is_some());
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

#[test]
fn failed_copy_queues_a_fallback_gc_task() {
  let (store, cluster, keyspace) = store();
  let value = vec![b'a'; STRING_CHUNK_BYTES + 8];
  block_on(store.set(b"src", &value, SetCfg::default())).unwrap();
  // The next prewrite fails, so the copy aborts after allocating its target
  // version. The failure path must enqueue that version for GC.
  cluster.inject_prewrite_error(KvError::Conflict);
  assert!(block_on(store.copy(b"src", b"dst", false)).is_err());
  assert!(block_on(store.get(b"dst")).unwrap().is_none());
  let drain = block_on(store.drain_gc(8)).unwrap();
  assert_eq!(drain.task_cnt, 1);
  assert_eq!(block_on(store.get(b"src")).unwrap(), Some(value));
  let _ = keyspace;
}

#[test]
fn deferred_expiry_is_deduplicated_and_bounded() {
  let (store, cluster, ..) = store();
  let base = now_ms();
  let cnt = DEFERRED_EXPIRE_MAX + 76;
  let key_li: Vec<Vec<u8>> = (0..cnt).map(|idx| format!("k{idx}").into_bytes()).collect();
  for key in &key_li {
    block_on(store.set(
      key,
      b"v",
      SetCfg {
        expire: Some(Expire::Px(1)),
        ..SetCfg::default()
      },
    ))
    .unwrap();
  }
  set_now(base + 2);
  // Repeating one key must not enqueue it twice.
  for _ in 0..10 {
    assert!(block_on(store.get(b"k0")).unwrap().is_none());
  }
  for key in &key_li {
    assert!(block_on(store.get(key)).unwrap().is_none());
  }
  let ts = cluster.tso_one();
  let before = cluster
    .key_li()
    .iter()
    .filter(|key| cluster.get_value(key, ts).is_some())
    .count();
  block_on(store.drain_gc(cnt)).unwrap();
  let ts = cluster.tso_one();
  let after = cluster
    .key_li()
    .iter()
    .filter(|key| cluster.get_value(key, ts).is_some())
    .count();
  // Only the bounded queue is purged; the remaining keys wait for a later drain.
  assert_eq!(before - after, DEFERRED_EXPIRE_MAX);
}

#[test]
fn safe_point_lag_keeps_the_version_queued() {
  let (store, cluster, keyspace) = store();
  block_on(store.set(b"k", &large(b'a'), SetCfg::default())).unwrap();
  let version = version_of(&cluster, &keyspace, b"k");

  // Claim the safe point still lags the enqueue snapshot by queueing the
  // discard explicitly with a future timestamp. The grace check is bypassed by
  // the test clock, so only the safe-point gate can hold the range back.
  let task = GcTask::new(org(), phys(), version, u64::MAX);
  let mut txn = block_on(begin_mock(
    cluster.clone(),
    cluster.codec("anydb").unwrap(),
    TxnCfg::new(),
    TimeoutBudget::empty(),
  ))
  .unwrap();
  txn.put(&task.key().unwrap(), &task.encode()).unwrap();
  block_on(txn.commit()).unwrap();

  let drain = block_on(store.drain_gc(1)).unwrap();
  assert_eq!(drain.task_cnt, 0);
  assert_eq!(cluster.destroy_li().len(), 0);
  assert!(chunk_value(&cluster, &keyspace, version, 0).is_some());
  let physical = keyspace.pack(&task.key().unwrap());
  assert!(cluster.get_value(&physical, cluster.tso_one()).is_some());
}

#[test]
fn sync_flush_never_sleeps_out_the_grace_window() {
  use core::time::Duration;
  use std::time::Instant;

  let (store, cluster, keyspace) = timed_store();
  block_on(store.set(b"k", &large(b'a'), SetCfg::default())).unwrap();
  let version = version_of(&cluster, &keyspace, b"k");
  let started = Instant::now();
  block_on(store.flush_db_sync()).unwrap();
  assert!(started.elapsed() < Duration::from_millis(500));
  // The retired range is still inside the grace window, so the queued task
  // stays behind for the background drain instead of blocking the caller.
  assert!(chunk_value(&cluster, &keyspace, version, 0).is_some());
  assert_eq!(block_on(store.drain_gc(1)).unwrap().task_cnt, 0);
}
