//! Shared test harness, hookable KV store, and interleaved futures for IF regression tests.

use core::{
  cell::{Cell, RefCell},
  future::{Future, pending, poll_fn},
  hint::spin_loop,
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
};
use std::{collections::BTreeMap, rc::Rc};

use anydb_mock_kv::MemKvStore;
use anydb_rel_sys::{OutboxEntry, OutboxEnvelope};
use anydb_spi_kv::{
  CdcCursor, CdcPage, CdcSource, CommitRes, KeyRange, KvErr, KvPair, KvResult, KvStore, KvTxn,
  LockMode, LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_proto::{EventTxnSink, ProtoResult};
use anydb_spi_rel::{RelRow, RowKeyAad, SpiRowCodec};
use anydb_spi_tenant::{
  AuthSession, CapMask, CredentialMode, CredentialPayload, EngineAdapterSpi, EngineEnd, EngineHub,
  EngineLink, ProvisionReq, ProvisionRes, RetireReq, TenantErr, TenantResult, TriggerCtx,
  sys_table_id,
};
use anydb_spi_type::{DeadlineMs, EngineId, Epoch, KeyspaceId, PrincipalId, RowScratch, TenantId};
use anydb_tenant::{EngineAuthLookup, PrincipalRecord, TenantMeta};
use hlc_clock::HlcTs;

pub fn block_on<F: Future>(mut fut: Pin<Box<F>>) -> F::Output {
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    spin_loop();
  }
}

/// Polls two futures in alternating steps inside a single-threaded task.
pub async fn join2<A, B, F1, F2>(f1: F1, f2: F2) -> (A, B)
where
  F1: Future<Output = A>,
  F2: Future<Output = B>,
{
  let mut f1 = pin!(f1);
  let mut f2 = pin!(f2);
  let mut r1: Option<A> = None;
  let mut r2: Option<B> = None;
  poll_fn(|cx| {
    if r1.is_none()
      && let Poll::Ready(v) = f1.as_mut().poll(cx)
    {
      r1 = Some(v);
    }
    if r2.is_none()
      && let Poll::Ready(v) = f2.as_mut().poll(cx)
    {
      r2 = Some(v);
    }
    if r1.is_some() && r2.is_some() {
      Poll::Ready((r1.take().expect("f1 ready"), r2.take().expect("f2 ready")))
    } else {
      Poll::Pending
    }
  })
  .await
}

pub fn session(tenant_id: TenantId, principal_id: u64, engine_id: EngineId) -> AuthSession {
  AuthSession {
    tenant_id,
    principal_id: PrincipalId::new(principal_id).expect("principal"),
    engine_id,
    cap_mask: CapMask::ALL,
    trigger_ctx: TriggerCtx::new(0),
    is_system: false,
  }
}

pub fn auth_lookup(
  tenant_id: TenantId,
  principal_id: u64,
  engine_id: EngineId,
) -> EngineAuthLookup {
  let tenant = TenantMeta {
    tenant_id: tenant_id.get(),
    ..TenantMeta::default()
  };
  let gate = tenant.gate();
  EngineAuthLookup {
    engine_id,
    tenant,
    gate,
    principal: PrincipalRecord {
      principal_id,
      tenant_id: tenant_id.get(),
      enabled: true,
      ..PrincipalRecord::default()
    },
    pg: None,
    cred_li: Vec::new(),
    database_name: Box::from(""),
  }
}

pub fn key_table(key: &[u8]) -> Option<u64> {
  if key.len() < 18 || key[0] != b's' || key[1] != 8 {
    return None;
  }
  let bytes: [u8; 8] = key.get(10..18)?.try_into().ok()?;
  Some(u64::from_be_bytes(bytes))
}

fn note_table(key: &[u8]) -> Option<u64> {
  if key.first() == Some(&b't') {
    let bytes: [u8; 8] = key.get(1..9)?.try_into().ok()?;
    return Some(u64::from_be_bytes(bytes));
  }
  key_table(key)
}

pub fn decode_rel_row<R: RelRow>(kv_key: &[u8], raw: &[u8]) -> Option<R> {
  let mut scratch = RowScratch::new();
  let aad = RowKeyAad::new(KeyspaceId::default(), kv_key);
  let decoded = SpiRowCodec
    .decode_row_with_aad(&[], raw, &[], &mut scratch, aad)
    .ok()?;
  R::decode(&decoded).ok()
}

pub type PutPair = (Vec<u8>, Vec<u8>);

#[derive(Default)]
pub struct TestSink {
  pub puts: Vec<PutPair>,
}

impl EventTxnSink for TestSink {
  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> ProtoResult<()> {
    self.puts.push((key, val));
    Ok(())
  }
}

pub fn outbox_envelopes(sink: &TestSink) -> Vec<(OutboxEntry, OutboxEnvelope)> {
  sink
    .puts
    .iter()
    .filter_map(|(key, val)| {
      if key.len() != 35 || key[0] != b's' || key[1] != 8 || key[18] != b'r' {
        return None;
      }
      if key_table(key) != Some(sys_table_id::OUTBOX.get()) {
        return None;
      }
      let entry: OutboxEntry = decode_rel_row(key, val)?;
      let env = entry.decode_envelope().ok()?;
      Some((entry, env))
    })
    .collect()
}

#[derive(Default)]
pub struct HookState {
  pub child_scan_cnt: Cell<usize>,
  pub resource_scan_cnt: Cell<usize>,
  pub resource_rows_scanned: Cell<usize>,
  pub retire_task_scan_rows: Cell<usize>,
  pub max_retire_task_scan_rows: Cell<usize>,
  pub max_resource_scan_limit: Cell<usize>,
  pub max_scan_limit: Cell<usize>,
  pub max_resource_scan_rows: Cell<usize>,
  pub global_name_get_cnt: Cell<usize>,
  pub max_rule_scan_limit: Cell<usize>,
  pub rule_scan_calls: Cell<usize>,
  pub rule_scan_rows: Cell<usize>,
  pub fail_rule_scan_on_call: Cell<usize>,
  pub suspend_rule_scan_on_call: Cell<usize>,
  pub tenant_get_calls: Cell<usize>,
  pub fail_tenant_get_on_call: Cell<usize>,
  pub suspend_tenant_get_on_call: Cell<usize>,
  pub fail_commit_cnt: Cell<usize>,
  /// A definite backend failure before commit, distinct from a lost acknowledgement.
  pub fail_commit_once_on_table: Cell<Option<u64>>,
  /// Number of commits touching a table that must return `KvErr::Conflict` before succeeding.
  pub conflict_commit_remaining_on_table: Cell<Option<(u64, usize)>>,
  pub drop_ack_after_commit_on_table: Cell<Option<u64>>,
  pub fail_delete_range_once: Cell<bool>,
  pub yield_before_commit_table: Cell<Option<u64>>,
  pub pause_before_commit: Cell<bool>,
  pub commit_paused: Cell<bool>,
  pub suspend_publish_commit: Cell<bool>,
  pub suspend_after_resource_scan: Cell<bool>,
}

impl HookState {
  pub fn reset_counters(&self) {
    self.child_scan_cnt.set(0);
    self.resource_scan_cnt.set(0);
    self.resource_rows_scanned.set(0);
    self.retire_task_scan_rows.set(0);
    self.max_retire_task_scan_rows.set(0);
    self.max_resource_scan_limit.set(0);
    self.max_scan_limit.set(0);
    self.max_resource_scan_rows.set(0);
    self.global_name_get_cnt.set(0);
    self.max_rule_scan_limit.set(0);
    self.rule_scan_calls.set(0);
    self.rule_scan_rows.set(0);
    self.tenant_get_calls.set(0);
  }
}

#[derive(Clone)]
pub struct HookKvStore {
  pub inner: MemKvStore,
  pub state: Rc<HookState>,
}

impl HookKvStore {
  pub fn new() -> Self {
    Self {
      inner: MemKvStore::new(),
      state: Rc::new(HookState::default()),
    }
  }
}

pub struct HookKvTxn {
  inner: <MemKvStore as KvStore>::Txn,
  state: Rc<HookState>,
  touched_tables: Vec<u64>,
  resource_scanned: Cell<bool>,
}

impl HookKvTxn {
  fn note_key(&mut self, key: &[u8]) {
    if let Some(tid) = note_table(key)
      && !self.touched_tables.contains(&tid)
    {
      self.touched_tables.push(tid);
    }
  }
}

impl KvTxn for HookKvTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }
  fn set_txn_source(&mut self, source: u64) {
    self.inner.set_txn_source(source);
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    if key_table(key) == Some(sys_table_id::GLOBAL_NAME.get()) {
      self
        .state
        .global_name_get_cnt
        .set(self.state.global_name_get_cnt.get() + 1);
    } else if key_table(key) == Some(sys_table_id::TENANT.get()) {
      let next_call = self.state.tenant_get_calls.get() + 1;
      self.state.tenant_get_calls.set(next_call);
      if self.state.fail_tenant_get_on_call.get() == next_call {
        return Err(KvErr::Unavailable(Box::from("injected tenant get failure")));
      }
      if self.state.suspend_tenant_get_on_call.get() == next_call {
        let state = Rc::clone(&self.state);
        poll_fn(move |_| {
          if state.suspend_tenant_get_on_call.get() == next_call {
            Poll::Pending
          } else {
            Poll::Ready(())
          }
        })
        .await;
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
    if range.limit > self.state.max_scan_limit.get() {
      self.state.max_scan_limit.set(range.limit);
    }
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut anydb_spi_kv::KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    if range.limit > self.state.max_scan_limit.get() {
      self.state.max_scan_limit.set(range.limit);
    }
    let tid = key_table(&range.start);
    if tid == Some(sys_table_id::TENANT_CHILD.get()) {
      self
        .state
        .child_scan_cnt
        .set(self.state.child_scan_cnt.get() + 1);
    } else if tid == Some(sys_table_id::RESOURCE.get()) {
      self.resource_scanned.set(true);
      self
        .state
        .resource_scan_cnt
        .set(self.state.resource_scan_cnt.get() + 1);
      if range.limit > self.state.max_resource_scan_limit.get() {
        self.state.max_resource_scan_limit.set(range.limit);
      }
    } else if tid == Some(sys_table_id::TRIGGER_RULE.get()) {
      let prev_max = self.state.max_rule_scan_limit.get();
      if range.limit > prev_max {
        self.state.max_rule_scan_limit.set(range.limit);
      }
      let next_call = self.state.rule_scan_calls.get() + 1;
      self.state.rule_scan_calls.set(next_call);
      if self.state.fail_rule_scan_on_call.get() == next_call {
        return Err(KvErr::Unavailable(Box::from("injected rule scan failure")));
      }
      if self.state.suspend_rule_scan_on_call.get() == next_call {
        let state = Rc::clone(&self.state);
        poll_fn(move |_| {
          if state.suspend_rule_scan_on_call.get() == next_call {
            Poll::Pending
          } else {
            Poll::Ready(())
          }
        })
        .await;
      }
    }
    let status = self.inner.scan_into(range, out, deadline).await?;
    if tid == Some(sys_table_id::RESOURCE.get()) {
      self
        .state
        .resource_rows_scanned
        .set(self.state.resource_rows_scanned.get() + out.len());
      if out.len() > self.state.max_resource_scan_rows.get() {
        self.state.max_resource_scan_rows.set(out.len());
      }
    } else if tid == Some(sys_table_id::TRIGGER_RULE.get()) {
      self
        .state
        .rule_scan_rows
        .set(self.state.rule_scan_rows.get() + out.len());
    } else if tid == Some(sys_table_id::TENANT_RETIRE_TASK.get()) {
      self
        .state
        .retire_task_scan_rows
        .set(self.state.retire_task_scan_rows.get() + out.len());
      if out.len() > self.state.max_retire_task_scan_rows.get() {
        self.state.max_retire_task_scan_rows.set(out.len());
      }
    }
    Ok(status)
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.note_key(&key);
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.note_key(&key);
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.note_key(&key);
    self.inner.delete(key)
  }
  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.note_key(&key);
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
    if let Some(target_tid) = self.state.yield_before_commit_table.get()
      && self.touched_tables.contains(&target_tid)
    {
      let mut yielded = false;
      poll_fn(|_| {
        if !yielded {
          yielded = true;
          Poll::Pending
        } else {
          Poll::Ready(())
        }
      })
      .await;
    }
    if self.state.pause_before_commit.get()
      && self
        .touched_tables
        .contains(&sys_table_id::CREDENTIAL.get())
    {
      self.state.commit_paused.set(true);
      pending::<()>().await;
    }
    if self.state.suspend_publish_commit.get()
      && self
        .touched_tables
        .contains(&sys_table_id::GLOBAL_ROUTE.get())
    {
      let state = Rc::clone(&self.state);
      poll_fn(move |_| {
        if state.suspend_publish_commit.get() {
          Poll::Pending
        } else {
          Poll::Ready(())
        }
      })
      .await;
    }
    if let Some(tid) = self.state.drop_ack_after_commit_on_table.get()
      && self.touched_tables.contains(&tid)
    {
      self.state.drop_ack_after_commit_on_table.set(None);
      self.inner.commit(fence_li, deadline).await?;
      return Err(KvErr::Unavailable(Box::from("injected lost commit ack")));
    }
    if let Some(tid) = self.state.fail_commit_once_on_table.get()
      && self.touched_tables.contains(&tid)
    {
      self.state.fail_commit_once_on_table.set(None);
      return Err(KvErr::Internal(Box::from("injected table commit failure")));
    }
    if let Some((tid, remaining)) = self.state.conflict_commit_remaining_on_table.get()
      && self.touched_tables.contains(&tid)
    {
      self
        .state
        .conflict_commit_remaining_on_table
        .set((remaining > 1).then_some((tid, remaining - 1)));
      return Err(KvErr::Conflict);
    }
    let fail_cnt = self.state.fail_commit_cnt.get();
    if fail_cnt > 0 {
      self.state.fail_commit_cnt.set(fail_cnt - 1);
      return Err(KvErr::Internal(Box::from("injected commit failure")));
    }
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    let resource_scanned = self.resource_scanned.get();
    let state = Rc::clone(&self.state);
    self.inner.rollback().await?;
    if resource_scanned && state.suspend_after_resource_scan.get() {
      poll_fn(move |_| {
        if state.suspend_after_resource_scan.get() {
          Poll::Pending
        } else {
          Poll::Ready(())
        }
      })
      .await;
    }
    Ok(())
  }
}

impl KvStore for HookKvStore {
  type Txn = HookKvTxn;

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
    if key_table(key) == Some(sys_table_id::GLOBAL_NAME.get()) {
      self
        .state
        .global_name_get_cnt
        .set(self.state.global_name_get_cnt.get() + 1);
    } else if key_table(key) == Some(sys_table_id::TENANT.get()) {
      let next_call = self.state.tenant_get_calls.get() + 1;
      self.state.tenant_get_calls.set(next_call);
      if self.state.fail_tenant_get_on_call.get() == next_call {
        return Err(KvErr::Unavailable(Box::from("injected tenant get failure")));
      }
      if self.state.suspend_tenant_get_on_call.get() == next_call {
        let state = Rc::clone(&self.state);
        poll_fn(move |_| {
          if state.suspend_tenant_get_on_call.get() == next_call {
            Poll::Pending
          } else {
            Poll::Ready(())
          }
        })
        .await;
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
    if range.limit > self.state.max_scan_limit.get() {
      self.state.max_scan_limit.set(range.limit);
    }
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut anydb_spi_kv::KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    if range.limit > self.state.max_scan_limit.get() {
      self.state.max_scan_limit.set(range.limit);
    }
    let tid = key_table(&range.start);
    if tid == Some(sys_table_id::TENANT_CHILD.get()) {
      self
        .state
        .child_scan_cnt
        .set(self.state.child_scan_cnt.get() + 1);
    } else if tid == Some(sys_table_id::RESOURCE.get()) {
      self
        .state
        .resource_scan_cnt
        .set(self.state.resource_scan_cnt.get() + 1);
      if range.limit > self.state.max_resource_scan_limit.get() {
        self.state.max_resource_scan_limit.set(range.limit);
      }
    } else if tid == Some(sys_table_id::TRIGGER_RULE.get()) {
      let prev_max = self.state.max_rule_scan_limit.get();
      if range.limit > prev_max {
        self.state.max_rule_scan_limit.set(range.limit);
      }
      let next_call = self.state.rule_scan_calls.get() + 1;
      self.state.rule_scan_calls.set(next_call);
      if self.state.fail_rule_scan_on_call.get() == next_call {
        return Err(KvErr::Unavailable(Box::from("injected rule scan failure")));
      }
      if self.state.suspend_rule_scan_on_call.get() == next_call {
        let state = Rc::clone(&self.state);
        poll_fn(move |_| {
          if state.suspend_rule_scan_on_call.get() == next_call {
            Poll::Pending
          } else {
            Poll::Ready(())
          }
        })
        .await;
      }
    }
    let status = self.inner.scan_into(range, read_ts, out, deadline).await?;
    if tid == Some(sys_table_id::RESOURCE.get()) {
      self
        .state
        .resource_rows_scanned
        .set(self.state.resource_rows_scanned.get() + out.len());
      if out.len() > self.state.max_resource_scan_rows.get() {
        self.state.max_resource_scan_rows.set(out.len());
      }
    } else if tid == Some(sys_table_id::TRIGGER_RULE.get()) {
      self
        .state
        .rule_scan_rows
        .set(self.state.rule_scan_rows.get() + out.len());
    }
    Ok(status)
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
    if self.state.fail_delete_range_once.replace(false) {
      return Err(KvErr::Internal(Box::from("injected delete_range failure")));
    }
    self
      .inner
      .delete_range(fence_li, start, end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    Ok(HookKvTxn {
      inner: self.inner.begin(deadline).await?,
      state: Rc::clone(&self.state),
      touched_tables: Vec::new(),
      resource_scanned: Cell::new(false),
    })
  }
}

impl CdcSource for HookKvStore {
  async fn poll_cdc(
    &self,
    cursor: CdcCursor,
    limit: usize,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    self.inner.poll_cdc(cursor, limit, deadline).await
  }
}

#[derive(Default)]
struct EngineState {
  resources: BTreeMap<(TenantId, anydb_spi_type::ResourceId), u64>,
  provision_calls: usize,
  retire_calls: usize,
  fail_retire_cnt: usize,
  suspend_next_provision: bool,
  provision_suspended: bool,
}

#[derive(Clone, Default)]
pub struct HookEngineAdapter {
  state: Rc<RefCell<EngineState>>,
}

impl HookEngineAdapter {
  pub fn provision_calls(&self) -> usize {
    self.state.borrow().provision_calls
  }

  pub fn retire_calls(&self) -> usize {
    self.state.borrow().retire_calls
  }

  pub fn resource_cnt(&self) -> usize {
    self.state.borrow().resources.len()
  }

  pub fn set_suspend_next_provision(&self, val: bool) {
    self.state.borrow_mut().suspend_next_provision = val;
    self.state.borrow_mut().provision_suspended = false;
  }
  pub fn is_provision_suspended(&self) -> bool {
    self.state.borrow().provision_suspended
  }

  pub fn resume_provision(&self) {
    self.state.borrow_mut().provision_suspended = false;
  }

  pub fn fail_next_retire(&self, count: usize) {
    self.state.borrow_mut().fail_retire_cnt = count;
  }
}

impl EngineAdapterSpi for HookEngineAdapter {
  const ENGINE_ID: EngineId = EngineId::S3;
  const ENGINE_NAME: &'static str = "hook_s3";

  fn credential_mode() -> CredentialMode {
    CredentialMode::Optional
  }

  fn validate_resource_name(name: &str) -> TenantResult<()> {
    if name.is_empty() || name.len() > 64 {
      return Err(TenantErr::InvalidResourceName(name.into()));
    }
    Ok(())
  }

  fn parse_config(bytes: &[u8]) -> TenantResult<Vec<u8>> {
    Ok(bytes.to_vec())
  }

  fn encode_credential(kind: u8, bytes: &[u8]) -> TenantResult<CredentialPayload> {
    if bytes.is_empty() {
      return Err(TenantErr::InvalidCredential);
    }
    let mut encoded = b"HASH:".to_vec();
    encoded.extend_from_slice(bytes);
    Ok(CredentialPayload::new(kind, encoded))
  }

  async fn provision(&self, req: &ProvisionReq<'_>) -> TenantResult<ProvisionRes> {
    let should_suspend = {
      let mut st = self.state.borrow_mut();
      st.provision_calls += 1;
      if st.suspend_next_provision {
        st.suspend_next_provision = false;
        st.provision_suspended = true;
        true
      } else {
        false
      }
    };
    if should_suspend {
      let state_ref = Rc::clone(&self.state);
      poll_fn(move |_| {
        if state_ref.borrow().provision_suspended {
          Poll::Pending
        } else {
          Poll::Ready(())
        }
      })
      .await;
    }
    let mut st = self.state.borrow_mut();
    st.resources
      .insert((req.tenant_id, req.resource_id), req.incarnation);
    Ok(ProvisionRes {
      resource_id: req.resource_id,
      incarnation: req.incarnation,
    })
  }
  async fn retire(&self, req: &RetireReq) -> TenantResult<()> {
    let mut st = self.state.borrow_mut();
    st.retire_calls += 1;
    if st.fail_retire_cnt > 0 {
      st.fail_retire_cnt -= 1;
      return Err(TenantErr::Backend("injected retire failure".into()));
    }
    let key = (req.tenant_id, req.resource_id);
    let Some(&existing) = st.resources.get(&key) else {
      return Err(TenantErr::NotFound);
    };
    if existing != req.incarnation && !req.force {
      return Err(TenantErr::Conflict);
    }
    st.resources.remove(&key);
    Ok(())
  }
}

pub fn hook_hub(adapter: HookEngineAdapter) -> EngineHub<EngineLink<HookEngineAdapter, EngineEnd>> {
  EngineHub::new(adapter)
}
