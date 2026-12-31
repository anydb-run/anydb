//! U05: five-level recursive tenant gate propagation with one committed KV row.

use core::{
  cell::Cell,
  future::Future,
  hint::spin_loop,
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::rc::Rc;

use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::{
  CdcCursor, CdcSource, CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockMode,
  LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_tenant::{
  AuthSession, CapMask, EngineAuthSpi, EngineLoginReq, TenantErr, TriggerCtx, sys_table_id,
};
use anydb_spi_type::{DeadlineMs, EngineId, EngineMask, Epoch, PrincipalId, TenantId};
use anydb_tenant::TenantPlane;
use hio_sync::AbortSource;
use hlc_clock::HlcTs;

fn block_on<F: Future>(mut fut: Pin<Box<F>>) -> F::Output {
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    spin_loop();
  }
}

struct CountingTxn {
  inner: <MemKvStore as KvStore>::Txn,
  staged_puts: u64,
  staged_deletes: u64,
  put_cnt: Rc<Cell<u64>>,
  delete_cnt: Rc<Cell<u64>>,
}

impl KvTxn for CountingTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  fn set_txn_source(&mut self, source: u64) {
    self.inner.set_txn_source(source);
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
    self.staged_puts = self.staged_puts.saturating_add(1);
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.staged_puts = self.staged_puts.saturating_add(1);
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.staged_deletes = self.staged_deletes.saturating_add(1);
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.staged_deletes = self.staged_deletes.saturating_add(1);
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
    let result = self.inner.commit(fence_li, deadline).await?;
    self
      .put_cnt
      .set(self.put_cnt.get().saturating_add(self.staged_puts));
    self
      .delete_cnt
      .set(self.delete_cnt.get().saturating_add(self.staged_deletes));
    Ok(result)
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

#[derive(Clone)]
struct CountingKvStore {
  inner: MemKvStore,
  put_cnt: Rc<Cell<u64>>,
  delete_cnt: Rc<Cell<u64>>,
}

impl CountingKvStore {
  fn new(inner: MemKvStore) -> Self {
    Self {
      inner,
      put_cnt: Rc::new(Cell::new(0)),
      delete_cnt: Rc::new(Cell::new(0)),
    }
  }

  fn reset(&self) {
    self.put_cnt.set(0);
    self.delete_cnt.set(0);
  }

  fn put_cnt(&self) -> u64 {
    self.put_cnt.get()
  }

  fn delete_cnt(&self) -> u64 {
    self.delete_cnt.get()
  }
}

impl KvStore for CountingKvStore {
  type Txn = CountingTxn;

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
    Ok(CountingTxn {
      inner: self.inner.begin(deadline).await?,
      staged_puts: 0,
      staged_deletes: 0,
      put_cnt: Rc::clone(&self.put_cnt),
      delete_cnt: Rc::clone(&self.delete_cnt),
    })
  }
}

fn system_session(tenant_id: TenantId) -> AuthSession {
  AuthSession {
    tenant_id,
    principal_id: PrincipalId::new(1).expect("non-zero principal"),
    engine_id: EngineId::SYS,
    cap_mask: CapMask::ALL,
    trigger_ctx: TriggerCtx::new(0),
    is_system: true,
  }
}

async fn resolve_login(
  plane: &TenantPlane<CountingKvStore>,
  tenant_hint: &str,
) -> Result<(), TenantErr> {
  plane.confirm_cdc_sync();
  let abort = AbortSource::new();
  let req = EngineLoginReq {
    engine_id: EngineId::PG,
    principal_name: "u",
    database_name: "",
    tenant_hint: Some(tenant_hint),
    sni_host: None,
    is_tls: false,
    default_tenant: None,
  };
  plane
    .resolve_auth(&req, None, &abort.token())
    .await
    .map(|_lookup| ())
}

#[test]
fn u05_five_level_gate_needs_one_committed_row_and_blocks_subtree() {
  block_on(Box::pin(async {
    let raw = MemKvStore::new();
    let store = CountingKvStore::new(raw.clone());
    let plane = TenantPlane::new(store.clone()).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");

    let mut level_li = Vec::new();
    let mut parent = TenantId::ROOT;
    for depth in 1..=5u32 {
      let meta = plane
        .create_tenant(
          TenantId::ROOT,
          parent,
          &format!("l{depth}"),
          Some(&format!("l{depth}")),
        )
        .await
        .expect("level tenant");
      let id = TenantId::new(meta.tenant_id).expect("level id");
      level_li.push(id);
      parent = id;
    }
    let sib1_meta = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "sib1", Some("sib1"))
      .await
      .expect("sib1");
    let sib1 = TenantId::new(sib1_meta.tenant_id).expect("sib1 id");
    let sib2_meta = plane
      .create_tenant(TenantId::ROOT, sib1, "sib2", Some("sib2"))
      .await
      .expect("sib2");
    let sib2 = TenantId::new(sib2_meta.tenant_id).expect("sib2 id");
    let l1 = level_li[0];

    let mut target_li: Vec<(TenantId, String)> = level_li
      .iter()
      .enumerate()
      .map(|(idx, tid)| (*tid, format!("l{}", idx + 1)))
      .collect();
    target_li.push((sib1, String::from("sib1")));
    target_li.push((sib2, String::from("sib2")));
    for &(tid, _) in &target_li {
      plane
        .create_principal(&system_session(tid), "u", CapMask::ALL)
        .await
        .expect("principal");
    }

    for (tid, hint) in &target_li {
      assert_eq!(
        resolve_login(&plane, hint).await,
        Ok(()),
        "login must succeed for {hint} before the parent quota gate trips"
      );
      assert!(!plane.cached_gate(*tid).quota_exceeded);
    }

    let before_cursor = raw
      .poll_cdc(CdcCursor::ZERO, 1_000_000, None)
      .await
      .expect("drain cdc")
      .next_cursor;
    store.reset();
    plane
      .mutate_tenant(TenantId::ROOT, l1, |meta| meta.quota_exceeded = true)
      .await
      .expect("trip quota on l1");
    assert_eq!(
      store.put_cnt(),
      1,
      "quota propagation must commit exactly the L1 tenant row"
    );
    assert_eq!(
      store.delete_cnt(),
      0,
      "quota propagation must not delete rows"
    );

    let delta = raw
      .poll_cdc(before_cursor, 100, None)
      .await
      .expect("cdc delta");
    assert_eq!(
      delta.event_li.len(),
      1,
      "CDC sync must observe exactly one committed row event"
    );
    let event_key = &delta.event_li[0].key;
    let row_tenant = u64::from_be_bytes(
      event_key
        .get(2..10)
        .expect("tenant id slice")
        .try_into()
        .expect("tenant id bytes"),
    );
    let row_table = u64::from_be_bytes(
      event_key
        .get(10..18)
        .expect("table id slice")
        .try_into()
        .expect("table id bytes"),
    );
    assert_eq!(row_tenant, l1.get());
    assert_eq!(row_table, sys_table_id::TENANT.get());

    let level_cnt = level_li.len();
    for (tid, hint) in target_li.iter().take(level_cnt) {
      assert_eq!(
        resolve_login(&plane, hint).await,
        Err(TenantErr::GateBlocked),
        "level {hint} must fail closed behind the tripped ancestor"
      );
      assert!(plane.cached_gate(*tid).quota_exceeded);
    }
    for (tid, hint) in target_li.iter().skip(level_cnt) {
      assert_eq!(
        resolve_login(&plane, hint).await,
        Ok(()),
        "sibling {hint} must stay allowed"
      );
      assert!(!plane.cached_gate(*tid).quota_exceeded);
    }

    store.reset();
    plane
      .mutate_tenant(TenantId::ROOT, l1, |meta| meta.quota_exceeded = false)
      .await
      .expect("clear quota on l1");
    assert_eq!(
      store.put_cnt(),
      1,
      "clearing must also be a single row write"
    );
    assert_eq!(store.delete_cnt(), 0);
    for (tid, hint) in &target_li {
      assert_eq!(
        resolve_login(&plane, hint).await,
        Ok(()),
        "login must recover for {hint}"
      );
      assert!(!plane.cached_gate(*tid).quota_exceeded);
    }
  }));
}
