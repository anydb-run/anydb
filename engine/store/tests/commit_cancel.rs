//! Commit-staging cancellation and lifecycle invariants across staging and commit boundaries.

use core::{
  cell::Cell,
  future::pending,
  task::{Context, Poll, Waker},
};
use std::{error, rc::Rc};

use anydb_base::{LockStrength, LockWait};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::DeadlineMs;
use anydb_store::{Error, IsolationLevel, SqlTxn, SqlTxnCfg, TxnDdlPolicy, TxnStateTag};
use hio::{Either, MockRuntime};
use hlc_clock::HlcTs;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Mock store wrapper that parks specific staging or commit calls on demand.
#[derive(Clone)]
struct PendCommitStore {
  inner: ScopedMemKvStore,
  pend_check_ts: Rc<Cell<bool>>,
  entered_check_ts: Rc<Cell<bool>>,
  pend_stage_lock: Rc<Cell<bool>>,
  entered_stage_lock: Rc<Cell<bool>>,
  lock_before_pend: Rc<Cell<bool>>,
  pend_commit: Rc<Cell<bool>>,
  entered_commit: Rc<Cell<bool>>,
  commit_cnt: Rc<Cell<usize>>,
  lock_call_cnt: Rc<Cell<usize>>,
}

struct PendCommitTxn {
  inner: ScopedMemKvTxn,
  pend_stage_lock: Rc<Cell<bool>>,
  entered_stage_lock: Rc<Cell<bool>>,
  lock_before_pend: Rc<Cell<bool>>,
  pend_commit: Rc<Cell<bool>>,
  entered_commit: Rc<Cell<bool>>,
  commit_cnt: Rc<Cell<usize>>,
  lock_call_cnt: Rc<Cell<usize>>,
}

impl PendCommitStore {
  fn new(cluster: &MockKvCluster) -> Result<Self, Box<dyn error::Error>> {
    let codec = cluster.codec("anydb")?;
    Ok(Self {
      inner: cluster.scoped(codec),
      pend_check_ts: Rc::new(Cell::new(false)),
      entered_check_ts: Rc::new(Cell::new(false)),
      pend_stage_lock: Rc::new(Cell::new(false)),
      entered_stage_lock: Rc::new(Cell::new(false)),
      lock_before_pend: Rc::new(Cell::new(false)),
      pend_commit: Rc::new(Cell::new(false)),
      entered_commit: Rc::new(Cell::new(false)),
      commit_cnt: Rc::new(Cell::new(0)),
      lock_call_cnt: Rc::new(Cell::new(0)),
    })
  }
}

impl KvTxn for PendCommitTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, deadline).await
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, out, deadline).await
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.delete_cond(key, cond)
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self
      .lock_call_cnt
      .set(self.lock_call_cnt.get().saturating_add(1));
    if self.pend_stage_lock.get() {
      if self.lock_before_pend.get() {
        self.inner.lock_keys(key_li, mode, wait, deadline).await?;
      }
      self.entered_stage_lock.set(true);
      pending::<()>().await;
    }
    self.inner.lock_keys(key_li, mode, wait, deadline).await
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(key_li).await
  }

  async fn commit(self, deadline: Option<DeadlineMs>) -> KvResult<CommitRes> {
    if self.pend_commit.get() {
      self.entered_commit.set(true);
      pending::<()>().await;
    }
    self.commit_cnt.set(self.commit_cnt.get().saturating_add(1));
    self.inner.commit(deadline).await
  }

  async fn commit_fenced(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    if self.pend_commit.get() {
      self.entered_commit.set(true);
      pending::<()>().await;
    }
    self.commit_cnt.set(self.commit_cnt.get().saturating_add(1));
    self.inner.commit_fenced(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for PendCommitStore {
  type Txn = PendCommitTxn;

  fn epoch(&self) -> anydb_spi_type::Epoch {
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
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    if read_ts.is_some() && self.pend_check_ts.get() {
      self.entered_check_ts.set(true);
      pending::<()>().await;
    }
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, read_ts, out, deadline).await
  }

  async fn write_batch(&self, batch: &[WriteItem], deadline: Option<DeadlineMs>) -> KvResult<HlcTs> {
    self.inner.write_batch(batch, deadline).await
  }

  async fn write_batch_fenced(
    &self,
    fence_li: &[ShardFence],
    batch: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch_fenced(fence_li, batch, deadline).await
  }

  async fn delete_range(
    &self,
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self.inner.delete_range(start, end, deadline).await
  }

  async fn delete_range_fenced(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .inner
      .delete_range_fenced(fence_li, start, end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    let inner = self.inner.begin(deadline).await?;
    Ok(PendCommitTxn {
      inner,
      pend_stage_lock: Rc::clone(&self.pend_stage_lock),
      entered_stage_lock: Rc::clone(&self.entered_stage_lock),
      lock_before_pend: Rc::clone(&self.lock_before_pend),
      pend_commit: Rc::clone(&self.pend_commit),
      entered_commit: Rc::clone(&self.entered_commit),
      commit_cnt: Rc::clone(&self.commit_cnt),
      lock_call_cnt: Rc::clone(&self.lock_call_cnt),
    })
  }
}

fn two_pc_cfg() -> SqlTxnCfg {
  let mut cfg = SqlTxnCfg::new();
  cfg.forbid_one_pc = true;
  cfg.forbid_async_commit = true;
  cfg
}

fn two_pc_serial_cfg() -> SqlTxnCfg {
  two_pc_cfg()
    .optimistic()
    .with_isolation(IsolationLevel::Serializable)
}

async fn wait_flag(flag: Rc<Cell<bool>>) {
  while !flag.get() {
    hio::yield_now().await;
  }
}

async fn read_key(
  cluster: &MockKvCluster,
  key: &[u8],
) -> Result<Option<Vec<u8>>, Box<dyn error::Error>> {
  let codec = cluster.codec("anydb")?;
  let mut reader = SqlTxn::begin(cluster.scoped(codec), two_pc_cfg()).await?;
  let val = reader.get(key).await?;
  reader.rollback().await?;
  Ok(val)
}

#[test]
fn cancel_before_stage_overlay_keeps_writable_active_state() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let store = PendCommitStore::new(&cluster)?;
    let pend = Rc::clone(&store.pend_check_ts);
    let entered = Rc::clone(&store.entered_check_ts);
    let mut txn = SqlTxn::begin(store, two_pc_serial_cfg()).await?;
    let _ = txn.get(b"read-k").await?;
    txn.put(b"k1", b"v1")?;
    txn.notify(b"n1".to_vec())?;

    pend.set(true);
    let outcome = hio::select(txn.commit(), wait_flag(entered)).await;
    assert!(matches!(outcome, Either::Right(())));

    // Cancellation before `stage_overlay` preserves the overlay and stays writable.
    assert!(txn.overlay().is_some_and(|overlay| overlay.len() == 1));
    txn.put(b"k2", b"v2")?;
    pend.set(false);

    let committed = txn.commit().await?;
    assert!(committed.commit_ts > txn.start_ts());
    assert_eq!(committed.notice_li.len(), 1);
    assert_eq!(txn.state_tag(), TxnStateTag::Idle);
    assert_eq!(read_key(&cluster, b"k1").await?, Some(b"v1".to_vec()));
    assert_eq!(read_key(&cluster, b"k2").await?, Some(b"v2".to_vec()));
    Ok(())
  })
}

#[test]
fn cancel_during_stage_ssi_write_forbids_read_only_fallback_and_write() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let store = PendCommitStore::new(&cluster)?;
    let pend = Rc::clone(&store.pend_stage_lock);
    let entered = Rc::clone(&store.entered_stage_lock);
    let commit_cnt = Rc::clone(&store.commit_cnt);
    let mut txn = SqlTxn::begin(store, two_pc_serial_cfg()).await?;
    let start_ts = txn.start_ts();
    let _ = txn.get(b"k-ssi-guard").await?;
    txn.put(b"k-ssi", b"v-ssi")?;
    txn.note_table_write(4096, b"k-ssi");
    txn.notify(b"n-ssi".to_vec())?;

    pend.set(true);
    let outcome = hio::select(txn.commit(), wait_flag(entered)).await;
    assert!(matches!(outcome, Either::Right(())));

    // Staged writes cannot accept new mutations or emit notices early.
    assert!(txn.put(b"k-late", b"v-late").is_err());
    assert!(txn.delete(b"k-ssi").is_err());
    assert_eq!(txn.notice_li().len(), 1);

    pend.set(false);
    let committed = txn.commit().await?;
    assert!(
      committed.commit_ts > start_ts,
      "retry commit must not fall back to finish_read_only"
    );
    assert_eq!(commit_cnt.get(), 1);
    assert_eq!(committed.notice_li.len(), 1);
    assert_eq!(txn.state_tag(), TxnStateTag::Idle);
    assert!(txn.notice_li().is_empty());
    assert_eq!(read_key(&cluster, b"k-ssi").await?, Some(b"v-ssi".to_vec()));
    assert_eq!(read_key(&cluster, b"k-late").await?, None);
    assert_eq!(cluster.store().active_lock_cnt(), 0);
    Ok(())
  })
}

#[test]
fn cancel_during_stage_ssi_write_resumes_ddl_post_commit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let store = PendCommitStore::new(&cluster)?;
    let pend = Rc::clone(&store.pend_stage_lock);
    let entered = Rc::clone(&store.entered_stage_lock);
    let commit_cnt = Rc::clone(&store.commit_cnt);
    let mut txn = SqlTxn::begin(store, two_pc_serial_cfg()).await?;
    let start_ts = txn.start_ts();
    let _ = txn.get(b"ddl-guard").await?;
    txn.put(b"ddl-k", b"ddl-v")?;
    txn.note_table_write(4096, b"ddl-k");
    txn.notify(b"n-ddl".to_vec())?;

    pend.set(true);
    let outcome = hio::select(
      txn.ddl_post_commit(TxnDdlPolicy::ImplicitCommitBeforeAfter),
      wait_flag(entered),
    )
    .await;
    assert!(matches!(outcome, Either::Right(())));

    assert!(txn.put(b"ddl-late", b"x").is_err());
    assert!(txn.delete(b"ddl-k").is_err());
    pend.set(false);

    let committed = txn
      .ddl_post_commit(TxnDdlPolicy::ImplicitCommitBeforeAfter)
      .await?
      .ok_or("expected committed ddl outcome")?;
    assert!(committed.commit_ts > start_ts);
    assert_eq!(committed.notice_li.len(), 1);
    assert_eq!(commit_cnt.get(), 1);
    assert_eq!(txn.state_tag(), TxnStateTag::Idle);
    assert_eq!(read_key(&cluster, b"ddl-k").await?, Some(b"ddl-v".to_vec()));
    assert!(
      txn
        .ddl_post_commit(TxnDdlPolicy::ImplicitCommitBeforeAfter)
        .await?
        .is_none()
    );
    Ok(())
  })
}

#[test]
fn cancel_during_stage_ssi_write_rollback_clears_lock_and_notice() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let store = PendCommitStore::new(&cluster)?;
    let pend = Rc::clone(&store.pend_stage_lock);
    let entered = Rc::clone(&store.entered_stage_lock);
    let cfg = two_pc_serial_cfg().pessimistic();
    let mut txn = SqlTxn::begin(store, cfg).await?;
    txn
      .lock_key_li(&[b"lock-k".to_vec()], LockStrength::Update, LockWait::Block)
      .await?;
    assert_eq!(cluster.store().active_lock_cnt(), 1);
    let _ = txn.get(b"rb-guard").await?;
    txn.put(b"k-rb", b"v-rb")?;
    txn.note_table_write(4096, b"k-rb");
    txn.notify(b"n-rb".to_vec())?;

    pend.set(true);
    let outcome = hio::select(txn.commit(), wait_flag(entered)).await;
    assert!(matches!(outcome, Either::Right(())));

    txn.rollback().await?;
    assert_eq!(cluster.store().active_lock_cnt(), 0);
    assert_eq!(txn.state_tag(), TxnStateTag::Idle);
    assert!(txn.notice_li().is_empty());
    assert!(txn.overlay().is_none_or(|overlay| overlay.is_empty()));
    assert_eq!(read_key(&cluster, b"k-rb").await?, None);
    Ok(())
  })
}

#[test]
fn cancel_during_stage_lock_wait_retries_and_rolls_back_cleanly() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let store = PendCommitStore::new(&cluster)?;
    let pend = Rc::clone(&store.pend_stage_lock);
    let entered = Rc::clone(&store.entered_stage_lock);
    let commit_cnt = Rc::clone(&store.commit_cnt);
    let mut txn = SqlTxn::begin(store, two_pc_serial_cfg()).await?;
    let start_ts = txn.start_ts();
    let _ = txn.get(b"pw-guard").await?;
    txn.put(b"pw-k", b"pw-v")?;
    txn.notify(b"pw-n".to_vec())?;

    pend.set(true);
    let outcome = hio::select(txn.commit(), wait_flag(entered)).await;
    assert!(matches!(outcome, Either::Right(())));

    assert!(txn.put(b"pw-late", b"x").is_err());
    assert!(txn.delete(b"pw-k").is_err());
    assert_eq!(txn.notice_li().len(), 1);

    pend.set(false);
    let committed = txn.commit().await?;
    assert!(committed.commit_ts > start_ts);
    assert_eq!(committed.notice_li.len(), 1);
    assert_eq!(commit_cnt.get(), 1);
    assert_eq!(read_key(&cluster, b"pw-k").await?, Some(b"pw-v".to_vec()));
    assert_eq!(cluster.store().active_lock_cnt(), 0);

    // Cancel during staging after read-set locks were written, then rollback.
    let store2 = PendCommitStore::new(&cluster)?;
    store2.lock_before_pend.set(true);
    let pend2 = Rc::clone(&store2.pend_stage_lock);
    let entered2 = Rc::clone(&store2.entered_stage_lock);
    let mut txn2 = SqlTxn::begin(store2, two_pc_serial_cfg()).await?;
    let _ = txn2.get(b"pw-rb-guard").await?;
    txn2.put(b"pw-rb", b"rb")?;
    txn2.notify(b"pw-rb-n".to_vec())?;
    pend2.set(true);
    let outcome2 = hio::select(txn2.commit(), wait_flag(entered2)).await;
    assert!(matches!(outcome2, Either::Right(())));
    assert_eq!(cluster.store().active_lock_cnt(), 1);

    txn2.rollback().await?;
    assert_eq!(cluster.store().active_lock_cnt(), 0);
    assert_eq!(txn2.state_tag(), TxnStateTag::Idle);
    assert!(txn2.notice_li().is_empty());
    assert_eq!(read_key(&cluster, b"pw-rb").await?, None);
    Ok(())
  })
}

#[test]
fn cancel_during_stage_lock_wait_resumes_ddl_post_commit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let store = PendCommitStore::new(&cluster)?;
    let pend = Rc::clone(&store.pend_stage_lock);
    let entered = Rc::clone(&store.entered_stage_lock);
    let mut txn = SqlTxn::begin(store, two_pc_serial_cfg()).await?;
    let start_ts = txn.start_ts();
    let _ = txn.get(b"pw-ddl-guard").await?;
    txn.put(b"pw-ddl", b"v")?;
    txn.notify(b"pw-ddl-n".to_vec())?;

    pend.set(true);
    let outcome = hio::select(
      txn.ddl_post_commit(TxnDdlPolicy::ImplicitCommitBeforeAfter),
      wait_flag(entered),
    )
    .await;
    assert!(matches!(outcome, Either::Right(())));

    pend.set(false);
    let committed = txn
      .ddl_post_commit(TxnDdlPolicy::ImplicitCommitBeforeAfter)
      .await?
      .ok_or("expected committed ddl outcome")?;
    assert!(committed.commit_ts > start_ts);
    assert_eq!(committed.notice_li.len(), 1);
    assert_eq!(read_key(&cluster, b"pw-ddl").await?, Some(b"v".to_vec()));
    Ok(())
  })
}

#[test]
fn cancel_after_commit_sent_marks_undetermined_and_forbids_retry() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let store = PendCommitStore::new(&cluster)?;
    let pend = Rc::clone(&store.pend_commit);
    let entered = Rc::clone(&store.entered_commit);
    let mut txn = SqlTxn::begin(store, two_pc_cfg()).await?;
    txn.put(b"uc-k", b"uc-v")?;
    txn.notify(b"uc-n".to_vec())?;

    pend.set(true);
    let outcome = hio::select(txn.commit(), wait_flag(entered)).await;
    assert!(matches!(outcome, Either::Right(())));

    assert_eq!(txn.state_tag(), TxnStateTag::Failed);
    assert!(txn.put(b"uc-k2", b"x").is_err());
    assert!(txn.delete(b"uc-k").is_err());
    assert_eq!(txn.notice_li().len(), 1);

    pend.set(false);
    // Retrying commit or ddl_post_commit must fail without finish_read_only.
    assert!(txn.commit().await.is_err());
    assert!(
      txn
        .ddl_post_commit(TxnDdlPolicy::ImplicitCommitBeforeAfter)
        .await
        .is_err()
    );
    assert_eq!(txn.notice_li().len(), 1);

    // Rollback rejects blind rollback after commit was sent, clears local state and stays silent.
    assert!(txn.rollback().await.is_err());
    assert_eq!(txn.state_tag(), TxnStateTag::Idle);
    assert!(txn.notice_li().is_empty());
    assert!(txn.overlay().is_none_or(|overlay| overlay.is_empty()));
    assert!(
      txn
        .ddl_post_commit(TxnDdlPolicy::ImplicitCommitBeforeAfter)
        .await?
        .is_none()
    );
    Ok(())
  })
}

#[test]
fn cancel_during_stage_lock_wait_preserves_delete_on_retry() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let seed_store = PendCommitStore::new(&cluster)?;
    let mut seed = SqlTxn::begin(seed_store, two_pc_cfg()).await?;
    seed.put(b"del-k", b"old")?;
    seed.commit().await?;

    let store = PendCommitStore::new(&cluster)?;
    let pend = Rc::clone(&store.pend_stage_lock);
    let entered = Rc::clone(&store.entered_stage_lock);
    let mut txn = SqlTxn::begin(store, two_pc_serial_cfg()).await?;
    let start_ts = txn.start_ts();
    let _ = txn.get(b"del-guard").await?;
    txn.delete(b"del-k")?;
    txn.notify(b"del-n".to_vec())?;

    pend.set(true);
    let outcome = hio::select(txn.commit(), wait_flag(entered)).await;
    assert!(matches!(outcome, Either::Right(())));
    assert!(txn.put(b"del-k", b"resurrect").is_err());

    pend.set(false);
    let committed = txn.commit().await?;
    assert!(committed.commit_ts > start_ts);
    assert_eq!(committed.notice_li.len(), 1);
    assert_eq!(read_key(&cluster, b"del-k").await?, None);
    Ok(())
  })
}

#[test]
fn cancel_during_stage_ssi_write_detects_concurrent_read_conflict() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let store = PendCommitStore::new(&cluster)?;
    let pend = Rc::clone(&store.pend_stage_lock);
    let entered = Rc::clone(&store.entered_stage_lock);
    let mut txn = SqlTxn::begin(store, two_pc_serial_cfg()).await?;
    let _ = txn.get(b"rk").await?;
    txn.put(b"wk", b"wv")?;
    txn.note_table_write(4096, b"wk");
    txn.notify(b"n-conflict".to_vec())?;

    pend.set(true);
    let outcome = hio::select(txn.commit(), wait_flag(entered)).await;
    assert!(matches!(outcome, Either::Right(())));

    // Another transaction commits the read key before retry.
    let mut writer = SqlTxn::begin(PendCommitStore::new(&cluster)?, two_pc_cfg()).await?;
    writer.put(b"rk", b"changed")?;
    writer.commit().await?;

    pend.set(false);
    let err = txn
      .commit()
      .await
      .err()
      .ok_or("expected serializable read-set conflict")?;
    assert!(matches!(err, Error::Serialization(_)));
    assert_eq!(err.sqlstate(), "40001");
    assert_eq!(txn.state_tag(), TxnStateTag::Failed);
    assert!(matches!(
      txn.commit().await,
      Err(Error::InFailedTransaction)
    ));
    assert!(matches!(
      txn
        .ddl_post_commit(TxnDdlPolicy::ImplicitCommitBeforeAfter)
        .await,
      Err(Error::InFailedTransaction)
    ));
    assert_eq!(read_key(&cluster, b"wk").await?, None);

    txn.rollback().await?;
    assert_eq!(cluster.store().active_lock_cnt(), 0);
    assert_eq!(txn.state_tag(), TxnStateTag::Idle);
    assert!(txn.notice_li().is_empty());
    Ok(())
  })
}

#[test]
fn cancel_during_flushed_staging_retries_and_rolls_back() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let store = PendCommitStore::new(&cluster)?;
    let pend = Rc::clone(&store.pend_stage_lock);
    let entered = Rc::clone(&store.entered_stage_lock);
    let mut txn = SqlTxn::begin(store, two_pc_serial_cfg()).await?;
    let start_ts = txn.start_ts();
    let _ = txn.get(b"fl-guard").await?;
    txn.put(b"fl-k", b"fl-v")?;
    assert_eq!(txn.flush_chunk().await?, 1);
    txn.put(b"fl-buf", b"buf-v")?;
    txn.notify(b"fl-n".to_vec())?;

    pend.set(true);
    let outcome = hio::select(txn.commit(), wait_flag(entered)).await;
    assert!(matches!(outcome, Either::Right(())));
    assert!(txn.put(b"fl-late", b"x").is_err());

    pend.set(false);
    let committed = txn.commit().await?;
    assert!(committed.commit_ts > start_ts);
    assert_eq!(committed.notice_li.len(), 1);
    assert_eq!(read_key(&cluster, b"fl-k").await?, Some(b"fl-v".to_vec()));
    assert_eq!(
      read_key(&cluster, b"fl-buf").await?,
      Some(b"buf-v".to_vec())
    );

    // Flushed-only serializable transaction cancelled during `stage_ssi_write`
    // must still commit its flushed chunk instead of falling back to read-only.
    let store_ssi = PendCommitStore::new(&cluster)?;
    let pend_ssi = Rc::clone(&store_ssi.pend_stage_lock);
    let entered_ssi = Rc::clone(&store_ssi.entered_stage_lock);
    let mut txn_ssi = SqlTxn::begin(store_ssi, two_pc_serial_cfg()).await?;
    let ssi_start_ts = txn_ssi.start_ts();
    let _ = txn_ssi.get(b"fl-ssi-guard").await?;
    txn_ssi.put(b"fl-ssi", b"ssi-v")?;
    txn_ssi.note_table_write(4096, b"fl-ssi");
    assert_eq!(txn_ssi.flush_chunk().await?, 1);
    pend_ssi.set(true);
    let outcome_ssi = hio::select(txn_ssi.commit(), wait_flag(entered_ssi)).await;
    assert!(matches!(outcome_ssi, Either::Right(())));
    assert!(txn_ssi.put(b"fl-ssi-late", b"x").is_err());
    pend_ssi.set(false);
    let committed_ssi = txn_ssi.commit().await?;
    assert!(committed_ssi.commit_ts > ssi_start_ts);
    assert_eq!(
      read_key(&cluster, b"fl-ssi").await?,
      Some(b"ssi-v".to_vec())
    );

    let store2 = PendCommitStore::new(&cluster)?;
    let pend2 = Rc::clone(&store2.pend_stage_lock);
    let entered2 = Rc::clone(&store2.entered_stage_lock);
    let mut txn2 = SqlTxn::begin(store2, two_pc_serial_cfg()).await?;
    let _ = txn2.get(b"fl-rb-guard").await?;
    txn2.put(b"fl-rb", b"rb")?;
    assert_eq!(txn2.flush_chunk().await?, 1);
    txn2.put(b"fl-rb-buf", b"rb2")?;
    txn2.notify(b"fl-rb-n".to_vec())?;

    pend2.set(true);
    let outcome2 = hio::select(txn2.commit(), wait_flag(entered2)).await;
    assert!(matches!(outcome2, Either::Right(())));

    txn2.rollback().await?;
    assert_eq!(cluster.store().active_lock_cnt(), 0);
    assert_eq!(txn2.state_tag(), TxnStateTag::Idle);
    assert!(txn2.notice_li().is_empty());
    assert_eq!(read_key(&cluster, b"fl-rb").await?, None);
    assert_eq!(read_key(&cluster, b"fl-rb-buf").await?, None);
    Ok(())
  })
}

#[test]
fn read_only_txn_still_uses_read_only_finish_path() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let store = PendCommitStore::new(&cluster)?;
    let commit_cnt = Rc::clone(&store.commit_cnt);
    let lock_call_cnt = Rc::clone(&store.lock_call_cnt);
    let mut txn = SqlTxn::begin(store.clone(), two_pc_cfg()).await?;
    let start_ts = txn.start_ts();
    let _ = txn.get(b"missing").await?;
    txn.notify(b"ro-n".to_vec())?;
    let outcome = txn.commit().await?;
    assert_eq!(outcome.commit_ts, start_ts);
    assert_eq!(outcome.notice_li.len(), 1);
    assert_eq!(lock_call_cnt.get(), 0);
    assert_eq!(commit_cnt.get(), 0);
    assert_eq!(txn.state_tag(), TxnStateTag::Idle);

    // Poll once to verify a read-only DDL post-commit finishes without locking or committing.
    let mut ssi_ro = SqlTxn::begin(store, two_pc_serial_cfg()).await?;
    let ssi_start_ts = ssi_ro.start_ts();
    let _ = ssi_ro.get(b"missing").await?;
    let mut fut = Box::pin(ssi_ro.ddl_post_commit(TxnDdlPolicy::ImplicitCommitBeforeAfter));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(matches!(
      fut.as_mut().poll(&mut cx),
      Poll::Ready(Ok(Some(_)))
    ));
    drop(fut);
    assert_eq!(ssi_ro.state_tag(), TxnStateTag::Idle);
    assert_eq!(ssi_start_ts, ssi_ro.start_ts());
    assert_eq!(lock_call_cnt.get(), 0);
    assert_eq!(commit_cnt.get(), 0);
    Ok(())
  })
}
