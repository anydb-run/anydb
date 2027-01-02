//! Integration tests for single-database `FLUSHDB [(ASYNC | SYNC)]` (VK3_17).

use std::{cell::Cell, error::Error, rc::Rc};

use anydb_base::{DatabaseId, OrgId, UserId};
use anydb_ddl::{
  SYS_VALKEY_DOMAIN_PREFIX, VALKEY_SPACE_IDENTITY, VALKEY_SPACE_ROTATION, ValkeyDbHead,
  valkey_meta_key,
};
use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ScanStop, ShardFence, VersionedVal, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_type::{DeadlineMs, Epoch, HlcTs};
use anydb_valkey_engine::{
  Access, FlushMode, FlushReclaimBlock, FlushReclaimCfg, FlushTaskTarget, Session,
  check_flush_access, list_flush_tasks, load_db_slot, parse_flush_mode, publish_flush_db,
  reclaim_pending_dbs, reclaim_retired_db,
  replica::{GenerationTracker, ReaderLease, reader_owner, save_reader_lease},
  resolve_db_head,
};
use anydb_valkey_lua::ScriptStore;
use anydb_valkey_proto::{CmdArg, RespVersion};
use hio::MockRuntime;
use ihash::fnv1a64;

type TestResult = Result<(), Box<dyn Error>>;

const TAG_STRING: u8 = 0;
const FLUSH_GEN_BASE: u64 = 1_u64 << 63;

struct CountingStore {
  inner: MemKvStore,
  ops: Rc<Cell<u64>>,
  empty_more_once: Rc<Cell<u64>>,
}

struct CountingTxn<T> {
  inner: T,
  ops: Rc<Cell<u64>>,
  empty_more_once: Rc<Cell<u64>>,
}

impl CountingStore {
  fn new() -> Self {
    Self {
      inner: MemKvStore::new(),
      ops: Rc::new(Cell::new(0)),
      empty_more_once: Rc::new(Cell::new(0)),
    }
  }

  fn inject_empty_more(&self, count: u64) {
    self.empty_more_once.set(count);
  }

  fn reset_ops(&self) {
    self.ops.set(0);
  }

  fn op_count(&self) -> u64 {
    self.ops.get()
  }
}

impl<T: KvTxn> KvTxn for CountingTxn<T> {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.ops.set(self.ops.get() + 1);
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.ops.set(self.ops.get() + 1);
    self.inner.batch_get(key_li, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.ops.set(self.ops.get() + 1);
    let left = self.empty_more_once.get();
    if left > 0 && range.start.first() == Some(&b'v') {
      self.empty_more_once.set(left - 1);
      out.clear();
      return Ok(ScanStatus::More(ScanStop::BatchFull));
    }
    self.inner.scan_into(range, out, deadline).await
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.ops.set(self.ops.get() + 1);
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.ops.set(self.ops.get() + 1);
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.ops.set(self.ops.get() + 1);
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.ops.set(self.ops.get() + 1);
    self.inner.delete_cond(key, cond)
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self.ops.set(self.ops.get() + 1);
    self.inner.lock_keys(key_li, mode, wait, deadline).await
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(key_li).await
  }

  async fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    self.ops.set(self.ops.get() + 1);
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for CountingStore {
  type Txn = CountingTxn<<MemKvStore as KvStore>::Txn>;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    self.ops.set(self.ops.get() + 1);
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.ops.set(self.ops.get() + 1);
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.ops.set(self.ops.get() + 1);
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.ops.set(self.ops.get() + 1);
    self.inner.scan_into(range, read_ts, out, deadline).await
  }

  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.ops.set(self.ops.get() + 1);
    self.inner.write_batch(fence_li, item_li, deadline).await
  }

  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self.ops.set(self.ops.get() + 1);
    self
      .inner
      .delete_range(fence_li, start, end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    self.ops.set(self.ops.get() + 1);
    let inner = self.inner.begin(deadline).await?;
    Ok(CountingTxn {
      inner,
      ops: Rc::clone(&self.ops),
      empty_more_once: Rc::clone(&self.empty_more_once),
    })
  }
}

fn db_head(org: u64, org_gen: u64, space: u8, db: u64) -> ValkeyDbHead {
  ValkeyDbHead::new(OrgId::new(org), org_gen, space, db)
}

fn meta_key(head: ValkeyDbHead, raw: &[u8]) -> Vec<u8> {
  valkey_meta_key(head, fnv1a64(raw).to_be_bytes(), raw)
}

fn fn_dir_key(org: OrgId, resource: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(SYS_VALKEY_DOMAIN_PREFIX.len() + 17);
  out.extend_from_slice(SYS_VALKEY_DOMAIN_PREFIX);
  out.extend_from_slice(&org.get().to_be_bytes());
  out.push(b'F');
  out.extend_from_slice(&resource.to_be_bytes());
  out
}

fn pack_string(body: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(9 + body.len());
  out.extend_from_slice(&0_u64.to_le_bytes());
  out.push(TAG_STRING);
  out.extend_from_slice(body);
  out
}

async fn put_raw<K: KvStore>(store: &K, key: Vec<u8>, val: Vec<u8>) -> TestResult {
  let fence = store.shard_fence(&key)?;
  let item = WriteItem {
    key,
    op: WriteOp::Put(val),
    cond: WriteCond::None,
  };
  store.write_batch(&[fence], &[item], None).await?;
  Ok(())
}

async fn seed_keys<K: KvStore>(store: &K, head: ValkeyDbHead, count: usize) -> TestResult {
  for idx in 0..count {
    let raw_key = format!("k:{idx:04}");
    let raw_val = format!("v:{idx:04}");
    put_raw(
      store,
      meta_key(head, raw_key.as_bytes()),
      pack_string(raw_val.as_bytes()),
    )
    .await?;
  }
  Ok(())
}

fn full_access() -> Access {
  Access {
    prefix: Vec::new(),
    read: true,
    write: true,
    script: false,
    replica: false,
  }
}

fn _session_shape(org: u64, resource: u64, db: u64) -> Session {
  Session {
    org: OrgId::new(org),
    resource: DatabaseId::new(resource),
    user: UserId::new(1),
    generation: resource,
    db,
    access: full_access(),
    scripts: ScriptStore::new(),
    version: RespVersion::Resp2,
  }
}

#[test]
fn parse_mode_and_access_checks() -> TestResult {
  assert_eq!(parse_flush_mode(&[])?, FlushMode::Sync);
  assert_eq!(
    parse_flush_mode(&[CmdArg::Borrowed(b"async")])?,
    FlushMode::Async
  );
  assert_eq!(
    parse_flush_mode(&[CmdArg::Borrowed(b"SYNC")])?,
    FlushMode::Sync
  );
  assert!(parse_flush_mode(&[CmdArg::Borrowed(b"INVALID")]).is_err());
  assert!(parse_flush_mode(&[CmdArg::Borrowed(b"ASYNC"), CmdArg::Borrowed(b"SYNC")]).is_err());

  assert!(check_flush_access(&full_access()).is_ok());

  let prefix_user = Access {
    prefix: b"app:".to_vec(),
    ..full_access()
  };
  assert!(check_flush_access(&prefix_user).is_err());

  let ro_user = Access {
    write: false,
    ..full_access()
  };
  assert!(check_flush_access(&ro_user).is_err());

  let replica_user = Access {
    replica: true,
    ..full_access()
  };
  assert!(check_flush_access(&replica_user).is_err());
  Ok(())
}

#[test]
fn async_flush_is_constant_cost_and_isolates_parallel_db() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let store_small = CountingStore::new();
    let store_large = CountingStore::new();
    let org = OrgId::new(1);
    let resource = 10_u64;

    let head_db0 = db_head(1, resource, VALKEY_SPACE_IDENTITY, 0);
    let head_db1 = db_head(1, resource, VALKEY_SPACE_IDENTITY, 1);
    seed_keys(&store_small, head_db0, 5).await?;
    seed_keys(&store_large, head_db0, 200).await?;
    seed_keys(&store_large, head_db1, 3).await?;

    let fn_key = fn_dir_key(org, resource);
    put_raw(&store_large, fn_key.clone(), b"keep-fn".to_vec()).await?;

    store_small.reset_ops();
    let _ = publish_flush_db(&store_small, org, resource, 0, resource).await?;
    let small_ops = store_small.op_count();

    store_large.reset_ops();
    let published = publish_flush_db(&store_large, org, resource, 0, resource).await?;
    let large_ops = store_large.op_count();

    assert_eq!(small_ops, large_ops);
    assert_ne!(published.active_gen, published.retired_gen);

    let new_head_db0 = resolve_db_head(&store_large, head_db0, resource).await?;
    assert_eq!(new_head_db0.org_gen, published.active_gen);
    assert!(
      store_large
        .get(&meta_key(new_head_db0, b"k:0000"), None, None)
        .await?
        .is_none()
    );

    put_raw(
      &store_large,
      meta_key(new_head_db0, b"fresh"),
      pack_string(b"after"),
    )
    .await?;

    let resolved_db1 = resolve_db_head(&store_large, head_db1, resource).await?;
    assert_eq!(resolved_db1.org_gen, resource);
    assert!(
      store_large
        .get(&meta_key(resolved_db1, b"k:0000"), None, None)
        .await?
        .is_some()
    );

    let replica_head = db_head(1, 999, VALKEY_SPACE_ROTATION, 0);
    assert_eq!(
      resolve_db_head(&store_large, replica_head, resource).await?,
      replica_head
    );

    let outcomes = reclaim_pending_dbs(
      &store_large,
      org,
      resource,
      1_000,
      None,
      FlushReclaimCfg {
        batch_keys: 32,
        max_batches: 32,
      },
    )
    .await?;
    assert_eq!(outcomes.len(), 1);
    assert!(outcomes[0].done);

    assert!(
      store_large
        .get(&meta_key(head_db0, b"k:0000"), None, None)
        .await?
        .is_none()
    );
    assert_eq!(
      store_large.get(&fn_key, None, None).await?,
      Some(b"keep-fn".to_vec())
    );
    assert!(
      store_large
        .get(&meta_key(new_head_db0, b"fresh"), None, None)
        .await?
        .is_some()
    );
    assert!(
      store_large
        .get(&meta_key(resolved_db1, b"k:0000"), None, None)
        .await?
        .is_some()
    );
    assert!(
      list_flush_tasks(&store_large, org, resource)
        .await?
        .is_empty()
    );
    Ok::<_, Box<dyn Error>>(())
  })
}

#[test]
fn reader_pin_and_durable_lease_block_reclaim_until_released() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(1);
    let resource = 20_u64;
    let head = db_head(1, resource, VALKEY_SPACE_IDENTITY, 0);
    seed_keys(&store, head, 4).await?;

    let tracker = GenerationTracker::new();
    let guard = tracker.acquire_reader(resource);
    let published = publish_flush_db(&store, org, resource, 0, resource).await?;
    let target = FlushTaskTarget {
      org,
      resource,
      db: 0,
      retired_gen: published.retired_gen,
    };

    let blocked = reclaim_retired_db(
      &store,
      target,
      100,
      Some(&tracker),
      FlushReclaimCfg::default(),
    )
    .await?;
    assert_eq!(blocked.blocked, Some(FlushReclaimBlock::Readers));
    assert!(!blocked.done);
    assert!(
      store
        .get(&meta_key(head, b"k:0000"), None, None)
        .await?
        .is_some()
    );

    drop(guard);
    save_reader_lease(
      &store,
      org,
      resource,
      reader_owner(7, 0),
      &ReaderLease {
        expire_ms: 500,
        generation_li: vec![resource],
      },
    )
    .await?;

    let lease_blocked = reclaim_retired_db(
      &store,
      target,
      200,
      Some(&tracker),
      FlushReclaimCfg::default(),
    )
    .await?;
    assert_eq!(lease_blocked.blocked, Some(FlushReclaimBlock::Readers));
    assert!(
      store
        .get(&meta_key(head, b"k:0000"), None, None)
        .await?
        .is_some()
    );

    let done = reclaim_retired_db(
      &store,
      target,
      600,
      Some(&tracker),
      FlushReclaimCfg::default(),
    )
    .await?;
    assert!(done.done);
    assert!(
      store
        .get(&meta_key(head, b"k:0000"), None, None)
        .await?
        .is_none()
    );
    let slot = load_db_slot(&store, org, resource, 0)
      .await?
      .ok_or(KvErr::Conflict)?;
    assert_eq!(slot.active_gen, published.active_gen);
    assert_eq!(slot.epoch, 1);
    Ok::<_, Box<dyn Error>>(())
  })
}

fn replica_gen_alloc_key(org: OrgId) -> Vec<u8> {
  let mut out = Vec::with_capacity(SYS_VALKEY_DOMAIN_PREFIX.len() + 8 + 1);
  out.extend_from_slice(SYS_VALKEY_DOMAIN_PREFIX);
  out.extend_from_slice(&org.get().to_be_bytes());
  out.push(b'g');
  out
}

#[test]
fn flush_generations_never_collide_across_resources_or_replica_alloc() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(1);
    let res1 = 1_u64;
    let res10 = 10_u64;

    let replica_alloc_k = replica_gen_alloc_key(org);
    put_raw(
      &store,
      replica_alloc_k.clone(),
      42_u64.to_le_bytes().to_vec(),
    )
    .await?;

    let head_r1 = db_head(1, res1, VALKEY_SPACE_IDENTITY, 0);
    let head_r10 = db_head(1, res10, VALKEY_SPACE_IDENTITY, 0);
    seed_keys(&store, head_r1, 3).await?;
    seed_keys(&store, head_r10, 3).await?;

    let fn_r1 = fn_dir_key(org, res1);
    put_raw(&store, fn_r1.clone(), b"r1-fn".to_vec()).await?;

    let fn_r10 = fn_dir_key(org, res10);
    put_raw(&store, fn_r10.clone(), b"r10-fn".to_vec()).await?;

    let p1 = publish_flush_db(&store, org, res10, 0, res10).await?;
    assert!(p1.active_gen > FLUSH_GEN_BASE);
    assert_ne!(p1.active_gen, res1);
    assert_eq!(p1.epoch, 1);

    let p2 = publish_flush_db(&store, org, res10, 0, res10).await?;
    assert!(p2.active_gen > p1.active_gen);
    assert_eq!(p2.retired_gen, p1.active_gen);
    assert_eq!(p2.epoch, 2);

    let cfg = FlushReclaimCfg {
      batch_keys: 16,
      max_batches: 16,
    };
    let outcomes = reclaim_pending_dbs(&store, org, res10, 1_000, None, cfg).await?;
    assert_eq!(outcomes.len(), 2);
    assert!(outcomes.iter().all(|o| o.done));

    assert!(
      store
        .get(&meta_key(head_r1, b"k:0000"), None, None)
        .await?
        .is_some()
    );
    assert_eq!(
      store.get(&fn_r1, None, None).await?,
      Some(b"r1-fn".to_vec())
    );
    assert_eq!(
      store.get(&fn_r10, None, None).await?,
      Some(b"r10-fn".to_vec())
    );
    assert_eq!(
      store.get(&replica_alloc_k, None, None).await?,
      Some(42_u64.to_le_bytes().to_vec())
    );

    assert!(publish_flush_db(&store, org, 0, 0, 1).await.is_err());
    assert!(
      publish_flush_db(&store, org, FLUSH_GEN_BASE, 0, FLUSH_GEN_BASE)
        .await
        .is_err()
    );

    let p3 = publish_flush_db(&store, org, res1, 0, res1).await?;
    assert!(p3.active_gen > p2.active_gen);
    assert_eq!(p3.retired_gen, res1);
    let r1_outcomes = reclaim_pending_dbs(&store, org, res1, 1_000, None, cfg).await?;
    assert_eq!(r1_outcomes.len(), 1);
    assert!(r1_outcomes[0].done);
    assert!(
      store
        .get(&meta_key(head_r1, b"k:0000"), None, None)
        .await?
        .is_none()
    );
    assert_eq!(
      store.get(&fn_r1, None, None).await?,
      Some(b"r1-fn".to_vec())
    );
    Ok::<_, Box<dyn Error>>(())
  })
}

#[test]
fn empty_scan_with_more_does_not_skip_phase_or_keys() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let store = CountingStore::new();
    let org = OrgId::new(1);
    let resource = 30_u64;
    let head = db_head(1, resource, VALKEY_SPACE_IDENTITY, 0);
    seed_keys(&store, head, 4).await?;

    let fn_key = fn_dir_key(org, resource);
    put_raw(&store, fn_key.clone(), b"keep".to_vec()).await?;

    let published = publish_flush_db(&store, org, resource, 0, resource).await?;
    let target = FlushTaskTarget {
      org,
      resource,
      db: 0,
      retired_gen: published.retired_gen,
    };

    store.inject_empty_more(2);
    let stalled = reclaim_retired_db(
      &store,
      target,
      1_000,
      None,
      FlushReclaimCfg {
        batch_keys: 16,
        max_batches: 1,
      },
    )
    .await?;
    assert!(!stalled.done);
    assert_eq!(stalled.batches, 0);
    assert!(stalled.blocked.is_none());

    let tasks = list_flush_tasks(&store, org, resource).await?;
    assert_eq!(tasks.len(), 1);
    assert!(tasks[0].cursor.is_empty());
    assert!(
      store
        .get(&meta_key(head, b"k:0000"), None, None)
        .await?
        .is_some()
    );

    let done = reclaim_retired_db(
      &store,
      target,
      1_000,
      None,
      FlushReclaimCfg {
        batch_keys: 16,
        max_batches: 8,
      },
    )
    .await?;
    assert!(done.done);
    assert_eq!(done.deleted, 4);
    assert!(
      store
        .get(&meta_key(head, b"k:0000"), None, None)
        .await?
        .is_none()
    );
    assert_eq!(
      store.get(&fn_key, None, None).await?,
      Some(b"keep".to_vec())
    );
    Ok::<_, Box<dyn Error>>(())
  })
}
