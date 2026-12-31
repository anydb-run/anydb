use core::cell::Cell;
use std::rc::Rc;

use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_rel::RelErr;
use anydb_spi_tenant::{ConnLeaseReq, TenantErr, TenantPlaneSpi, sys_table_id};
use anydb_spi_type::{DeadlineMs, EngineId, EngineMask, Epoch, PrincipalId, TenantId};
use anydb_tenant::{Error, TenantPlane};
use hio_sync::AbortSource;
use hlc_clock::HlcTs;

use super::common::{block_on, key_table};

#[derive(Clone)]
struct TransientCfg {
  remaining_err: Rc<Cell<usize>>,
  err_kind: Rc<Cell<u8>>,
  observed_tenant_reads: Rc<Cell<usize>>,
}

impl TransientCfg {
  fn new() -> Self {
    Self {
      remaining_err: Rc::new(Cell::new(0)),
      err_kind: Rc::new(Cell::new(0)),
      observed_tenant_reads: Rc::new(Cell::new(0)),
    }
  }

  fn next_err(&self) -> Option<KvErr> {
    let rem = self.remaining_err.get();
    if rem == 0 {
      return None;
    }
    self.remaining_err.set(rem - 1);
    let err = match (self.err_kind.get(), rem) {
      (0, 2) => KvErr::LockTimeout,
      (0, _) => KvErr::KeyLocked,
      (1, _) => KvErr::LockTimeout,
      (3, _) => KvErr::Undetermined,
      _ => KvErr::KeyLocked,
    };
    Some(err)
  }
}

struct TransientTxn {
  inner: <MemKvStore as KvStore>::Txn,
  cfg: TransientCfg,
}

impl KvTxn for TransientTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  fn set_txn_source(&mut self, source: u64) {
    self.inner.set_txn_source(source);
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    if key_table(key) == Some(sys_table_id::TENANT.get()) {
      self
        .cfg
        .observed_tenant_reads
        .set(self.cfg.observed_tenant_reads.get() + 1);
      if let Some(err) = self.cfg.next_err() {
        return Err(err);
      }
    }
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
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

#[derive(Clone)]
struct TransientKvStore {
  inner: MemKvStore,
  cfg: TransientCfg,
}

impl KvStore for TransientKvStore {
  type Txn = TransientTxn;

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
    if key_table(key) == Some(sys_table_id::TENANT.get()) {
      self
        .cfg
        .observed_tenant_reads
        .set(self.cfg.observed_tenant_reads.get() + 1);
      if let Some(err) = self.cfg.next_err() {
        return Err(err);
      }
    }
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

  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(fence_li, item_li, deadline).await
  }

  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .inner
      .delete_range(fence_li, start, end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    Ok(TransientTxn {
      inner: self.inner.begin(deadline).await?,
      cfg: self.cfg.clone(),
    })
  }
}

#[test]
fn from_error_for_tenant_err_preserves_semantics() {
  assert_eq!(TenantErr::from(Error::Conflict), TenantErr::Conflict);
  assert_eq!(
    TenantErr::from(Error::Kv(KvErr::AlreadyExists)),
    TenantErr::Conflict
  );

  assert_eq!(
    TenantErr::from(Error::Kv(KvErr::LockTimeout)),
    TenantErr::Timeout
  );
  assert_eq!(
    TenantErr::from(Error::Kv(KvErr::Undetermined)),
    TenantErr::Undetermined
  );
  assert_eq!(
    TenantErr::from(Error::Kv(KvErr::KeyNotFound)),
    TenantErr::NotFound
  );

  for transient in [
    Error::Kv(KvErr::KeyLocked),
    Error::Kv(KvErr::Conflict),
    Error::Kv(KvErr::VersionMismatch),
    Error::Rel(RelErr::SchemaFence(Box::from("stale version"))),
    Error::Rel(RelErr::Serialization(Box::from("shard fence unavailable"))),
  ] {
    let mapped = TenantErr::from(transient);
    assert!(
      matches!(mapped, TenantErr::Unavailable(_)),
      "expected Unavailable, got {mapped:?}"
    );
    assert_ne!(mapped, TenantErr::Conflict);
  }
}

#[test]
fn acquire_conn_lease_with_req_retries_transient_kv_errors_and_never_reports_conflict() {
  block_on(Box::pin(async {
    let raw_kv = MemKvStore::new();
    let cfg = TransientCfg::new();
    let store = TransientKvStore {
      inner: raw_kv,
      cfg: cfg.clone(),
    };
    let plane = TenantPlane::new(store).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");

    let req = ConnLeaseReq {
      engine_id: EngineId::PG,
      tenant_id: TenantId::ROOT,
      principal_id: PrincipalId::new(1).expect("principal"),
    };
    let abort = AbortSource::new();

    // Two transient failures (LockTimeout then KeyLocked) recover on the 3rd attempt.
    cfg.observed_tenant_reads.set(0);
    cfg.err_kind.set(0);
    cfg.remaining_err.set(2);
    let lease = plane
      .acquire_conn_lease_with_req(req, None, &abort.token(), || true)
      .await
      .expect("lease should succeed after transient failover retries");
    assert_eq!(lease.tenant_id(), TenantId::ROOT);
    assert_eq!(cfg.observed_tenant_reads.get(), 3);

    // Exhausting retries on LockTimeout maps to Timeout, never Conflict.
    cfg.err_kind.set(1);
    cfg.remaining_err.set(10);
    let timeout_err = plane
      .acquire_conn_lease_with_req(req, None, &abort.token(), || true)
      .await
      .expect_err("persistent lock timeout must fail");
    assert_eq!(timeout_err, TenantErr::Timeout);
    assert_ne!(timeout_err, TenantErr::Conflict);

    // Exhausting retries on KeyLocked maps to Unavailable, never Conflict.
    cfg.err_kind.set(2);
    cfg.remaining_err.set(10);
    let locked_err = plane
      .acquire_conn_lease_with_req(req, None, &abort.token(), || true)
      .await
      .expect_err("persistent key lock must fail");
    assert!(
      matches!(locked_err, TenantErr::Unavailable(_)),
      "expected Unavailable, got {locked_err:?}"
    );
    assert_ne!(locked_err, TenantErr::Conflict);
  }));
}

#[test]
fn undetermined_kv_error_passes_through_the_tenant_plane() {
  block_on(Box::pin(async {
    let raw_kv = MemKvStore::new();
    let cfg = TransientCfg::new();
    let store = TransientKvStore {
      inner: raw_kv,
      cfg: cfg.clone(),
    };
    let plane = TenantPlane::new(store).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");

    cfg.err_kind.set(3);
    cfg.remaining_err.set(1);
    let err = TenantPlaneSpi::load_tenant(&plane, TenantId::ROOT)
      .await
      .expect_err("an undetermined tenant read must fail");
    assert_eq!(err, TenantErr::Undetermined);
  }));
}
