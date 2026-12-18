//! Commit-staging cancellation and lifecycle invariants across 2PC boundaries.

use core::{
  cell::Cell,
  future::pending,
  task::{Context, Poll, Waker},
};
use std::{error, rc::Rc, time::Instant};

use anydb_base::{AdaptiveWindow, LockStrength, LockWait, TimeoutBudget};
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvIdentity, KvResult, ReadMode,
  Route, ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_store::{Error, IsolationLevel, SqlTxn, SqlTxnCfg, TxnDdlPolicy, TxnStateTag};
use hio::{Either, MockRuntime};

type TestResult = Result<(), Box<dyn error::Error>>;
type ValueLi = Vec<Option<Vec<u8>>>;
type PairLi = Vec<(Vec<u8>, Vec<u8>)>;

/// Mock client that parks specific read, prewrite or commit RPCs on demand.
#[derive(Clone)]
struct PendCommitClient {
  inner: MockTiKvClient,
  pend_check_ts: Rc<Cell<bool>>,
  entered_check_ts: Rc<Cell<bool>>,
  pend_leader_get: Rc<Cell<bool>>,
  entered_leader_get: Rc<Cell<bool>>,
  pend_prewrite: Rc<Cell<bool>>,
  entered_prewrite: Rc<Cell<bool>>,
  prewrite_before_pend: Rc<Cell<bool>>,
  pend_commit: Rc<Cell<bool>>,
  entered_commit: Rc<Cell<bool>>,
}

impl PendCommitClient {
  fn new(cluster: &MockCluster) -> Result<Self, Box<dyn error::Error>> {
    let codec = cluster.codec("anydb")?;
    Ok(Self {
      inner: MockTiKvClient::new(cluster.clone(), codec),
      pend_check_ts: Rc::new(Cell::new(false)),
      entered_check_ts: Rc::new(Cell::new(false)),
      pend_leader_get: Rc::new(Cell::new(false)),
      entered_leader_get: Rc::new(Cell::new(false)),
      pend_prewrite: Rc::new(Cell::new(false)),
      entered_prewrite: Rc::new(Cell::new(false)),
      prewrite_before_pend: Rc::new(Cell::new(false)),
      pend_commit: Rc::new(Cell::new(false)),
      entered_commit: Rc::new(Cell::new(false)),
    })
  }
}

impl KvIdentity for PendCommitClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for PendCommitClient {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    if self.pend_prewrite.get() {
      if self.prewrite_before_pend.get() {
        let _ = self.inner.prewrite(req).await?;
      }
      self.entered_prewrite.set(true);
      pending::<()>().await;
      unreachable!()
    }
    self.inner.prewrite(req).await
  }

  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
    if self.pend_commit.get() {
      self.entered_commit.set(true);
      pending::<()>().await;
    }
    self.inner.commit(req).await
  }

  async fn rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.inner.rollback(req).await
  }

  async fn pessimistic_lock(&self, req: PessimisticReq) -> KvResult<PessimisticResp> {
    self.inner.pessimistic_lock(req).await
  }

  async fn pessimistic_rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.inner.pessimistic_rollback(req).await
  }

  async fn check_secondary_lock(&self, req: CheckSecondaryReq) -> KvResult<CheckSecondaryResp> {
    self.inner.check_secondary_lock(req).await
  }

  async fn check_txn_status(&self, req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
    self.inner.check_txn_status(req).await
  }

  async fn resolve_lock(&self, req: ResolveLockReq) -> KvResult<()> {
    self.inner.resolve_lock(req).await
  }

  async fn heartbeat(&self, req: HeartbeatReq) -> KvResult<u64> {
    self.inner.heartbeat(req).await
  }

  async fn flush(&self, req: FlushReq) -> KvResult<()> {
    self.inner.flush(req).await
  }

  async fn buffer_get(&self, req: BufferGetReq) -> KvResult<ValueLi> {
    self.inner.buffer_get(req).await
  }
}

impl KvClient for PendCommitClient {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<ValueLi> {
    if req.mode == ReadMode::RcCheckTs && self.pend_check_ts.get() {
      self.entered_check_ts.set(true);
      pending::<()>().await;
    }
    if req.mode == ReadMode::Leader && self.pend_leader_get.get() {
      self.entered_leader_get.set(true);
      pending::<()>().await;
    }
    self.inner.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<PairLi> {
    self.inner.scan(req).await
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<PairLi> {
    self.inner.scan_reverse(req).await
  }

  async fn get_store_safe_ts(
    &self,
    store_id: u64,
    start: &[u8],
    end: &[u8],
    budget: TimeoutBudget,
    now: Instant,
  ) -> KvResult<u64> {
    self
      .inner
      .get_store_safe_ts(store_id, start, end, budget, now)
      .await
  }

  async fn coprocessor(&self, req: CoprReq) -> KvResult<CoprBatch> {
    self.inner.coprocessor(req).await
  }

  async fn destroy_range(&self, req: DestroyReq) -> KvResult<()> {
    self.inner.destroy_range(req).await
  }

  fn route(&self, start: &[u8], end: &[u8]) -> Vec<Route> {
    self.inner.route(start, end)
  }

  fn window(&self, store_id: u64) -> Rc<AdaptiveWindow> {
    self.inner.window(store_id)
  }

  fn route_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_prefix(start, end, max_region)
  }

  fn route_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_suffix(lower, upper, max_region)
  }

  async fn warm_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> KvResult<()> {
    self.inner.warm_prefix(start, end, max_region).await
  }

  async fn warm_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> KvResult<()> {
    self.inner.warm_suffix(lower, upper, max_region).await
  }

  fn region_cnt(&self, key_li: &[&[u8]]) -> Option<usize> {
    self.inner.region_cnt(key_li)
  }

  async fn warm_region_cnt(&self, key_li: &[&[u8]]) -> KvResult<usize> {
    self.inner.warm_region_cnt(key_li).await
  }
}

fn two_pc_cfg() -> SqlTxnCfg {
  let mut cfg = SqlTxnCfg::new();
  cfg.kv.forbid_one_pc = true;
  cfg.kv.forbid_async_commit = true;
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
  cluster: &MockCluster,
  key: &[u8],
) -> Result<Option<Vec<u8>>, Box<dyn error::Error>> {
  let codec = cluster.codec("anydb")?;
  let mut reader = SqlTxn::begin(MockTiKvClient::new(cluster.clone(), codec), two_pc_cfg()).await?;
  let val = reader.get(key).await?;
  reader.rollback().await?;
  Ok(val)
}

#[test]
fn cancel_before_stage_overlay_keeps_writable_active_state() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let client = PendCommitClient::new(&cluster)?;
    let pend = Rc::clone(&client.pend_check_ts);
    let entered = Rc::clone(&client.entered_check_ts);
    let mut txn = SqlTxn::begin(client, two_pc_serial_cfg()).await?;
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
    let cluster = MockCluster::new();
    let client = PendCommitClient::new(&cluster)?;
    let pend = Rc::clone(&client.pend_leader_get);
    let entered = Rc::clone(&client.entered_leader_get);
    let mut txn = SqlTxn::begin(client, two_pc_serial_cfg()).await?;
    let start_ts = txn.start_ts();
    txn.put(b"k-ssi", b"v-ssi")?;
    txn.note_table_write(1024, None, b"k-ssi");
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
    assert_eq!(cluster.commit_call_cnt(), 1);
    assert_eq!(committed.notice_li.len(), 1);
    assert_eq!(txn.state_tag(), TxnStateTag::Idle);
    assert!(txn.notice_li().is_empty());
    assert_eq!(read_key(&cluster, b"k-ssi").await?, Some(b"v-ssi".to_vec()));
    assert_eq!(read_key(&cluster, b"k-late").await?, None);
    assert_eq!(cluster.lock_cnt(), 0);
    Ok(())
  })
}

#[test]
fn cancel_during_stage_ssi_write_resumes_ddl_post_commit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let client = PendCommitClient::new(&cluster)?;
    let pend = Rc::clone(&client.pend_leader_get);
    let entered = Rc::clone(&client.entered_leader_get);
    let mut txn = SqlTxn::begin(client, two_pc_serial_cfg()).await?;
    let start_ts = txn.start_ts();
    txn.put(b"ddl-k", b"ddl-v")?;
    txn.note_table_write(1024, None, b"ddl-k");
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
    assert_eq!(cluster.commit_call_cnt(), 1);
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
    let cluster = MockCluster::new();
    let client = PendCommitClient::new(&cluster)?;
    let pend = Rc::clone(&client.pend_leader_get);
    let entered = Rc::clone(&client.entered_leader_get);
    let cfg = two_pc_serial_cfg().pessimistic();
    let mut txn = SqlTxn::begin(client, cfg).await?;
    txn
      .lock_key_li(&[b"lock-k".to_vec()], LockStrength::Update, LockWait::Block)
      .await?;
    assert_eq!(cluster.lock_cnt(), 1);
    txn.put(b"k-rb", b"v-rb")?;
    txn.note_table_write(1024, None, b"k-rb");
    txn.notify(b"n-rb".to_vec())?;

    pend.set(true);
    let outcome = hio::select(txn.commit(), wait_flag(entered)).await;
    assert!(matches!(outcome, Either::Right(())));

    txn.rollback().await?;
    assert_eq!(cluster.lock_cnt(), 0);
    assert_eq!(txn.state_tag(), TxnStateTag::Idle);
    assert!(txn.notice_li().is_empty());
    assert!(txn.overlay().is_none_or(|overlay| overlay.is_empty()));
    assert_eq!(read_key(&cluster, b"k-rb").await?, None);
    Ok(())
  })
}

#[test]
fn cancel_during_prewrite_wait_retries_and_rolls_back_cleanly() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let client = PendCommitClient::new(&cluster)?;
    let pend = Rc::clone(&client.pend_prewrite);
    let entered = Rc::clone(&client.entered_prewrite);
    let mut txn = SqlTxn::begin(client, two_pc_cfg()).await?;
    let start_ts = txn.start_ts();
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
    assert_eq!(cluster.commit_call_cnt(), 1);
    assert_eq!(read_key(&cluster, b"pw-k").await?, Some(b"pw-v".to_vec()));
    assert_eq!(cluster.lock_cnt(), 0);

    // Cancel during prewrite after locks were written, then rollback.
    let client2 = PendCommitClient::new(&cluster)?;
    client2.prewrite_before_pend.set(true);
    let pend2 = Rc::clone(&client2.pend_prewrite);
    let entered2 = Rc::clone(&client2.entered_prewrite);
    let mut txn2 = SqlTxn::begin(client2, two_pc_cfg()).await?;
    txn2.put(b"pw-rb", b"rb")?;
    txn2.notify(b"pw-rb-n".to_vec())?;
    pend2.set(true);
    let outcome2 = hio::select(txn2.commit(), wait_flag(entered2)).await;
    assert!(matches!(outcome2, Either::Right(())));
    assert_eq!(cluster.lock_cnt(), 1);

    txn2.rollback().await?;
    assert_eq!(cluster.lock_cnt(), 0);
    assert_eq!(txn2.state_tag(), TxnStateTag::Idle);
    assert!(txn2.notice_li().is_empty());
    assert_eq!(read_key(&cluster, b"pw-rb").await?, None);
    Ok(())
  })
}

#[test]
fn cancel_during_prewrite_wait_resumes_ddl_post_commit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let client = PendCommitClient::new(&cluster)?;
    let pend = Rc::clone(&client.pend_prewrite);
    let entered = Rc::clone(&client.entered_prewrite);
    let mut txn = SqlTxn::begin(client, two_pc_cfg()).await?;
    let start_ts = txn.start_ts();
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
    let cluster = MockCluster::new();
    let client = PendCommitClient::new(&cluster)?;
    let pend = Rc::clone(&client.pend_commit);
    let entered = Rc::clone(&client.entered_commit);
    let mut txn = SqlTxn::begin(client, two_pc_cfg()).await?;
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
fn cancel_during_prewrite_wait_preserves_delete_on_retry() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let seed_client = PendCommitClient::new(&cluster)?;
    let mut seed = SqlTxn::begin(seed_client, two_pc_cfg()).await?;
    seed.put(b"del-k", b"old")?;
    seed.commit().await?;

    let client = PendCommitClient::new(&cluster)?;
    let pend = Rc::clone(&client.pend_prewrite);
    let entered = Rc::clone(&client.entered_prewrite);
    let mut txn = SqlTxn::begin(client, two_pc_cfg()).await?;
    let start_ts = txn.start_ts();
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
    let cluster = MockCluster::new();
    let client = PendCommitClient::new(&cluster)?;
    let pend = Rc::clone(&client.pend_leader_get);
    let entered = Rc::clone(&client.entered_leader_get);
    let mut txn = SqlTxn::begin(client, two_pc_serial_cfg()).await?;
    let _ = txn.get(b"rk").await?;
    txn.put(b"wk", b"wv")?;
    txn.note_table_write(1024, None, b"wk");
    txn.notify(b"n-conflict".to_vec())?;

    pend.set(true);
    let outcome = hio::select(txn.commit(), wait_flag(entered)).await;
    assert!(matches!(outcome, Either::Right(())));

    // Another transaction commits the read key before retry.
    let mut writer = SqlTxn::begin(PendCommitClient::new(&cluster)?, two_pc_cfg()).await?;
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
    assert_eq!(cluster.lock_cnt(), 0);
    assert_eq!(txn.state_tag(), TxnStateTag::Idle);
    assert!(txn.notice_li().is_empty());
    Ok(())
  })
}

#[test]
fn cancel_during_flushed_prewrite_retries_and_rolls_back() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let client = PendCommitClient::new(&cluster)?;
    let pend = Rc::clone(&client.pend_prewrite);
    let entered = Rc::clone(&client.entered_prewrite);
    let mut txn = SqlTxn::begin(client, two_pc_cfg()).await?;
    let start_ts = txn.start_ts();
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
    let client_ssi = PendCommitClient::new(&cluster)?;
    let pend_ssi = Rc::clone(&client_ssi.pend_leader_get);
    let entered_ssi = Rc::clone(&client_ssi.entered_leader_get);
    let mut txn_ssi = SqlTxn::begin(client_ssi, two_pc_serial_cfg()).await?;
    let ssi_start_ts = txn_ssi.start_ts();
    txn_ssi.put(b"fl-ssi", b"ssi-v")?;
    txn_ssi.note_table_write(1024, None, b"fl-ssi");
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

    let client2 = PendCommitClient::new(&cluster)?;
    let pend2 = Rc::clone(&client2.pend_prewrite);
    let entered2 = Rc::clone(&client2.entered_prewrite);
    let mut txn2 = SqlTxn::begin(client2, two_pc_cfg()).await?;
    txn2.put(b"fl-rb", b"rb")?;
    assert_eq!(txn2.flush_chunk().await?, 1);
    txn2.put(b"fl-rb-buf", b"rb2")?;
    txn2.notify(b"fl-rb-n".to_vec())?;

    pend2.set(true);
    let outcome2 = hio::select(txn2.commit(), wait_flag(entered2)).await;
    assert!(matches!(outcome2, Either::Right(())));

    txn2.rollback().await?;
    assert_eq!(cluster.lock_cnt(), 0);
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
    let cluster = MockCluster::new();
    let client = PendCommitClient::new(&cluster)?;
    let mut txn = SqlTxn::begin(client.clone(), two_pc_cfg()).await?;
    let start_ts = txn.start_ts();
    let _ = txn.get(b"missing").await?;
    txn.notify(b"ro-n".to_vec())?;
    let outcome = txn.commit().await?;
    assert_eq!(outcome.commit_ts, start_ts);
    assert_eq!(outcome.notice_li.len(), 1);
    assert_eq!(cluster.prewrite_call_cnt(), 0);
    assert_eq!(cluster.commit_call_cnt(), 0);
    assert_eq!(txn.state_tag(), TxnStateTag::Idle);

    // Poll once to verify a read-only DDL post-commit finishes without prewrite.
    let mut ssi_ro = SqlTxn::begin(client, two_pc_serial_cfg()).await?;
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
    assert_eq!(cluster.prewrite_call_cnt(), 0);
    assert_eq!(cluster.commit_call_cnt(), 0);
    Ok(())
  })
}
