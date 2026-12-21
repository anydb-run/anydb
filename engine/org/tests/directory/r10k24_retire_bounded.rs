//! Bounded database-retirement directory cleanup.

use core::cell::{Cell, RefCell};
use std::{error, rc::Rc, time::Instant};

use anydb_base::{
  AdaptiveWindow, AuthCredential, DatabaseId, EngineKind, OrgId, PrefixRange, TimeoutBudget, UserId,
};
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvError, KvIdentity, KvResult,
  MutOp, Route, ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_org::{
  DbCleanupBatch, DbEngine, DbInstall, DbRequest, DbRetirePhase, DbRetireSpi, DbRetireTarget,
  DbRetireTask, EnabledEngineSet, InstallFuture, Result as OrgResult, SYS_ORG, TiKvOrgStore,
  db_retire_key, grant_db_prefix, grant_key, grant_rev_key, grant_rev_org_prefix,
  register_db_retire_handler, unregister_db_retire_hook,
};
use anydb_tuple::ID_LEN;
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

const BATCH_ROWS: usize = 64;
const BOUNDED_MUTATIONS: usize = BATCH_ROWS * 2 + 2;
const GRANT_CNT: u64 = 150;
const TICKET_CNT: u64 = 150;

#[derive(Default)]
struct FaultState {
  max_mutation: Cell<usize>,
  fail_resource_delete: Cell<bool>,
  resource_key: RefCell<Vec<u8>>,
  ticket_prefix: RefCell<Vec<u8>>,
  ticket_scan_ts_li: RefCell<Vec<u64>>,
}

#[derive(Clone)]
struct FaultClient {
  inner: MockTiKvClient,
  state: Rc<FaultState>,
}

impl FaultClient {
  fn new(cluster: MockCluster, codec: KeyspaceCodec, state: Rc<FaultState>) -> Self {
    Self {
      inner: MockTiKvClient::new(cluster, codec),
      state,
    }
  }
}

impl KvIdentity for FaultClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvClient for FaultClient {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    if req
      .begin
      .starts_with(self.state.ticket_prefix.borrow().as_slice())
    {
      self.state.ticket_scan_ts_li.borrow_mut().push(req.ts);
    }
    self.inner.scan(req).await
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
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

  async fn warm_prefix(
    &self,
    start: &[u8],
    end: &[u8],
    max_region: usize,
    budget: TimeoutBudget,
  ) -> KvResult<()> {
    self.inner.warm_prefix(start, end, max_region, budget).await
  }

  async fn warm_suffix(
    &self,
    lower: &[u8],
    upper: &[u8],
    max_region: usize,
    budget: TimeoutBudget,
  ) -> KvResult<()> {
    self
      .inner
      .warm_suffix(lower, upper, max_region, budget)
      .await
  }

  fn region_cnt(&self, key_li: &[&[u8]]) -> Option<usize> {
    self.inner.region_cnt(key_li)
  }

  async fn warm_region_cnt(&self, key_li: &[&[u8]]) -> KvResult<usize> {
    self.inner.warm_region_cnt(key_li).await
  }
}

impl KvTxnRpc for FaultClient {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    let len = req.mutation_li.len();
    if len > self.state.max_mutation.get() {
      self.state.max_mutation.set(len);
    }
    if self.state.fail_resource_delete.get() {
      let resource_key = self.state.resource_key.borrow();
      let deletes_resource = req
        .mutation_li
        .iter()
        .any(|entry| entry.op == MutOp::Delete && entry.key == *resource_key);
      if deletes_resource {
        self.state.fail_resource_delete.set(false);
        return Err(KvError::DataNotReady);
      }
    }
    self.inner.prewrite(req).await
  }

  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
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

  async fn buffer_get(&self, req: BufferGetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.buffer_get(req).await
  }
}

struct Engine;

impl DbEngine for Engine {
  fn kind(&self) -> EngineKind {
    EngineKind::Pg
  }

  fn keyspace_id(&self) -> u32 {
    3
  }

  fn credential(&self, raw: &[u8]) -> OrgResult<AuthCredential> {
    Ok(AuthCredential::ScramSha256(raw.to_vec()))
  }

  fn install<'a>(&'a self, _job: &'a DbInstall, _budget: TimeoutBudget) -> InstallFuture<'a> {
    Box::pin(async { Ok(()) })
  }
}

struct RetireHandler;

impl DbRetireSpi for RetireHandler {
  type Error = String;

  async fn prepare_db_retire(
    &self,
    _target: DbRetireTarget,
    _budget: TimeoutBudget,
  ) -> Result<(), Self::Error> {
    Ok(())
  }

  async fn cleanup_db_batch(
    &self,
    _target: DbRetireTarget,
    _cursor: &[u8],
    _budget: TimeoutBudget,
  ) -> Result<DbCleanupBatch, Self::Error> {
    Ok(DbCleanupBatch {
      cursor: Vec::new(),
      done: true,
    })
  }
}

struct RetireGuard;

impl Drop for RetireGuard {
  fn drop(&mut self) {
    unregister_db_retire_hook(EngineKind::Pg);
  }
}

fn raw_put(cluster: &MockCluster, codec: &KeyspaceCodec, key: &[u8], value: Vec<u8>) {
  let physical = codec.pack_key(key);
  let start_ts = cluster.tso_one();
  let commit_ts = cluster.tso_one();
  cluster.commit_write(vec![(physical, Some(value))], start_ts, commit_ts, 0);
}

fn count_prefix(cluster: &MockCluster, codec: &KeyspaceCodec, prefix: &[u8]) -> usize {
  let logical_end = PrefixRange::new(prefix)
    .end()
    .map(<[u8]>::to_vec)
    .unwrap_or_default();
  let begin = codec.pack_key(prefix);
  let end = if logical_end.is_empty() {
    codec.end_key().to_vec()
  } else {
    codec.pack_key(&logical_end)
  };
  let ts = cluster.tso_one();
  cluster.scan_range(&begin, &end, ts, u32::MAX).len()
}

fn db_request_org_prefix(org: OrgId) -> Vec<u8> {
  let mut out = anydb_catalog::table_prefix_with(SYS_ORG, 1 + ID_LEN);
  out.push(b'q');
  out.extend_from_slice(&org.get().to_be_bytes());
  out
}

fn db_request_key(org: OrgId, source: u64, namespace: u64, ticket: u64) -> Vec<u8> {
  let mut out = anydb_catalog::table_prefix_with(SYS_ORG, 1 + ID_LEN * 4);
  out.push(b'q');
  out.extend_from_slice(&org.get().to_be_bytes());
  out.extend_from_slice(&source.to_be_bytes());
  out.extend_from_slice(&namespace.to_be_bytes());
  out.extend_from_slice(&ticket.to_be_bytes());
  out
}

async fn bind_only_pg(
  store: &TiKvOrgStore<FaultClient>,
  source: u64,
  binding: u64,
  budget: TimeoutBudget,
) -> Result<OrgId, Box<dyn error::Error>> {
  let org = store.ensure_bound_org(source, binding, budget).await?;
  let mut meta = store.get_org(org, budget).await?.expect("bound org");
  meta.enabled_engine_set = EnabledEngineSet::NONE;
  meta.enabled_engine_set.insert(EngineKind::Pg);
  store.upsert_org(&meta, budget).await?;
  Ok(org)
}

#[test]
fn r10k24_retire_batches_grants_and_tickets_before_resource_delete() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let state = Rc::new(FaultState::default());
    let store = TiKvOrgStore::new(FaultClient::new(
      cluster.clone(),
      codec.clone(),
      Rc::clone(&state),
    ));
    let budget = TimeoutBudget::empty();
    let org = bind_only_pg(&store, 2, 42, budget).await?;
    let engine = Engine;
    let req = DbRequest {
      source: 2,
      binding: 42,
      namespace: 0,
      ticket: 1,
    };
    let receipt = store
      .create_db(req, &engine, "shop", b"fixture", budget)
      .await?;
    let db_id = receipt.resource.db_id;
    let generation = receipt.resource.reservation.token;
    let resource_key = anydb_org::db_resource_key(org, db_id);
    *state.resource_key.borrow_mut() = resource_key.clone();
    *state.ticket_prefix.borrow_mut() = db_request_org_prefix(org);

    for idx in 0..GRANT_CNT {
      let user_id = UserId::new(2000 + idx);
      raw_put(
        &cluster,
        &codec,
        &grant_key(org, db_id, user_id),
        Vec::new(),
      );
      raw_put(
        &cluster,
        &codec,
        &grant_rev_key(org, user_id, db_id),
        Vec::new(),
      );
    }
    for idx in 0..TICKET_CNT {
      raw_put(
        &cluster,
        &codec,
        &db_request_key(org, 2, 0, 1000 + idx),
        vec![0],
      );
    }
    register_db_retire_handler(EngineKind::Pg, Rc::new(RetireHandler));
    let _guard = RetireGuard;
    state.max_mutation.set(0);
    state.ticket_scan_ts_li.borrow_mut().clear();
    state.fail_resource_delete.set(true);

    assert!(store.delete_db(org, db_id, generation, budget).await.is_err());
    assert!(
      store.get_db_resource(org, db_id, budget).await?.is_some(),
      "resource row must remain until the final directory transaction"
    );
    assert_eq!(
      count_prefix(&cluster, &codec, &grant_db_prefix(org, db_id)),
      0,
      "forward grants must already be removed in bounded batches"
    );
    assert_eq!(
      count_prefix(&cluster, &codec, &grant_rev_org_prefix(org)),
      0,
      "reverse grants must already be removed in bounded batches"
    );
    let ticket_scan_ts_li = state.ticket_scan_ts_li.borrow().clone();
    assert!(
      ticket_scan_ts_li.is_empty(),
      "retirement must locate the ticket via the install handoff in O(1), not scan tickets: {ticket_scan_ts_li:?}"
    );
    let task = store
      .get_db_retire_task(org, EngineKind::Pg, db_id, generation, budget)
      .await?
      .expect("task remains durable after final commit failure");
    assert_eq!(task.phase, DbRetirePhase::Directory);

    assert_eq!(store.resume_db_retire(budget).await?, 1);
    assert!(
      store
        .get_db_resource(org, db_id, budget)
        .await?
        .is_none()
    );
    assert!(
      store
        .pending_db_retire_li(budget)
        .await?
        .is_empty()
    );
    let retired_req_key = codec.pack_key(&db_request_key(org, 2, 0, 1));
    let retired_req_val = cluster.get_value(&retired_req_key, cluster.tso_one());
    assert_eq!(
      retired_req_val.as_deref(),
      Some(&[0][..]),
      "retired ticket must be tombstoned"
    );
    assert_eq!(
      count_prefix(&cluster, &codec, &db_request_org_prefix(org)),
      (TICKET_CNT + 1) as usize,
      "historical tombstones and the retired ticket tombstone remain"
    );
    assert!(
      state.max_mutation.get() <= BOUNDED_MUTATIONS,
      "one retirement transaction exceeded the bounded mutation cap: {} > {BOUNDED_MUTATIONS}",
      state.max_mutation.get()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn billing_resource_page_never_scans_historical_ticket_tombstones() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let state = Rc::new(FaultState::default());
    let store = TiKvOrgStore::new(FaultClient::new(
      cluster.clone(),
      codec.clone(),
      Rc::clone(&state),
    ));
    let budget = TimeoutBudget::empty();
    let org = bind_only_pg(&store, 2, 42, budget).await?;
    let engine = Engine;
    for ticket in 1..=3_u64 {
      let req = DbRequest {
        source: 2,
        binding: 42,
        namespace: 0,
        ticket,
      };
      store
        .create_db(req, &engine, &format!("db_{ticket}"), b"fixture", budget)
        .await?;
    }
    *state.ticket_prefix.borrow_mut() = db_request_org_prefix(org);
    for idx in 0..500_u64 {
      raw_put(
        &cluster,
        &codec,
        &db_request_key(org, 2, 0, 10_000 + idx),
        vec![0],
      );
    }
    state.ticket_scan_ts_li.borrow_mut().clear();
    let scan_before = cluster.scan_call_cnt();
    let page = store.list_billing_resource_li(None, 2, budget).await?;
    assert_eq!(page.entry_li.len(), 2);
    assert!(page.next_after.is_some());
    assert!(
      state.ticket_scan_ts_li.borrow().is_empty(),
      "billing resource listing must never scan db_request ticket tombstones"
    );
    assert_eq!(
      cluster.scan_call_cnt() - scan_before,
      1,
      "billing resource page must perform only the bounded directory scan"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r10k24_orphan_retire_task_delete_error_is_propagated() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let client = MockTiKvClient::new(cluster.clone(), cluster.codec("anydb")?);
    let store = TiKvOrgStore::new(client);
    let budget = TimeoutBudget::empty();
    let org = OrgId::new(77);
    let db_id = DatabaseId::new(9);
    let generation = 11;
    let codec = cluster.codec("anydb")?;
    let task = DbRetireTask {
      org_id: org,
      engine: EngineKind::Pg,
      db_id,
      generation,
      phase: DbRetirePhase::Directory,
      cursor: Vec::new(),
    };
    raw_put(
      &cluster,
      &codec,
      &db_retire_key(org, EngineKind::Pg, db_id, generation),
      task.encode()?,
    );
    cluster.inject_prewrite_error(KvError::DataNotReady);
    assert!(
      store.resume_db_retire(budget).await.is_err(),
      "orphan task delete failure must not be swallowed"
    );
    assert!(
      store
        .get_db_retire_task(org, EngineKind::Pg, db_id, generation, budget)
        .await?
        .is_some(),
      "failed orphan task deletion must keep the task for retry"
    );
    assert_eq!(store.resume_db_retire(budget).await?, 1);
    assert!(
      store
        .get_db_retire_task(org, EngineKind::Pg, db_id, generation, budget)
        .await?
        .is_none()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
