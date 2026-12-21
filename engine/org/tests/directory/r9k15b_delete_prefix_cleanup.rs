//! Bounded, resumable org-directory prefix cleanup.

use core::cell::Cell;
use std::{error, rc::Rc, time::Instant};

use anydb_base::{
  AdaptiveWindow, DatabaseId, EngineKind, OrgId, PrefixRange, RoleId, TimeoutBudget, UserId,
};
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvError, KvIdentity, KvResult,
  Route, ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_org::{
  DbResource, EnabledEngineSet, EngineAllocation, OrgDestroyPhase, OrgDestroySpi, OrgMeta,
  TiKvOrgStore, acl_key, acl_prefix, db_resource_key, db_resource_prefix, engine_alloc_prefix,
  org_destroy_all_prefix, org_role_key, org_role_name_key, org_role_prefix,
  register_org_destroy_handler, unregister_org_destroy_hook, user_key, user_name_key,
  user_name_org_prefix, user_org_prefix,
};
use hio::MockRuntime;
use hipstr::LocalHipStr;

type TestResult = Result<(), Box<dyn error::Error>>;

const BATCH_ROWS: usize = 64;
const BOUNDED_MUTATIONS: usize = BATCH_ROWS * 2 + 2;

#[derive(Default)]
struct FaultState {
  prewrite_cnt: Cell<u64>,
  max_mutation: Cell<usize>,
  fail_at: Cell<Option<u64>>,
}

impl FaultState {
  fn reset_stats(&self) {
    self.prewrite_cnt.set(0);
    self.max_mutation.set(0);
    self.fail_at.set(None);
  }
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
    let cnt = self.state.prewrite_cnt.get().saturating_add(1);
    self.state.prewrite_cnt.set(cnt);
    let len = req.mutation_li.len();
    if len > self.state.max_mutation.get() {
      self.state.max_mutation.set(len);
    }
    if self.state.fail_at.get() == Some(cnt) {
      self.state.fail_at.set(None);
      return Err(KvError::DataNotReady);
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

struct NoopDestroy;

impl OrgDestroySpi for NoopDestroy {
  type Error = String;

  async fn prepare_org_destroy(
    &self,
    _org_id: OrgId,
    _budget: TimeoutBudget,
  ) -> Result<u64, String> {
    Ok(11)
  }

  async fn finish_org_destroy(
    &self,
    _org_id: OrgId,
    _reclaim_token: u64,
    _budget: TimeoutBudget,
  ) -> Result<(), String> {
    Ok(())
  }
}

struct DestroyGuard;

impl Drop for DestroyGuard {
  fn drop(&mut self) {
    unregister_org_destroy_hook(EngineKind::Valkey);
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

fn assert_no_residue(cluster: &MockCluster, codec: &KeyspaceCodec, org: OrgId) {
  for prefix in [
    org_role_prefix(org),
    acl_prefix(org),
    user_org_prefix(org),
    user_name_org_prefix(org),
    db_resource_prefix(org),
    engine_alloc_prefix(org),
    org_destroy_all_prefix(),
  ] {
    assert_eq!(
      count_prefix(cluster, codec, &prefix),
      0,
      "prefix {:?} still has residual keys",
      prefix
    );
  }
}

async fn seed_org(store: &TiKvOrgStore<FaultClient>, org: OrgId, name: &str) -> TestResult {
  let meta = OrgMeta {
    org_id: org,
    name: LocalHipStr::from(name),
    enabled_engine_set: EnabledEngineSet::ALL,
    ..OrgMeta::default()
  };
  store.ensure_org(&meta, TimeoutBudget::empty()).await?;
  store
    .ensure_allocation(
      &EngineAllocation::new(org, EngineKind::Valkey, 3, 0),
      TimeoutBudget::empty(),
    )
    .await?;
  Ok(())
}

fn seed_small_rows(
  cluster: &MockCluster,
  codec: &KeyspaceCodec,
  org: OrgId,
) -> Result<(), Box<dyn error::Error>> {
  let role_id = RoleId::new(4001);
  raw_put(
    cluster,
    codec,
    &org_role_key(org, EngineKind::Valkey, role_id),
    b"role".to_vec(),
  );
  raw_put(
    cluster,
    codec,
    &org_role_name_key(org, EngineKind::Valkey, "small-role"),
    role_id.get().to_be_bytes().to_vec(),
  );
  raw_put(
    cluster,
    codec,
    &acl_key(org, EngineKind::Valkey, role_id, "small-acl"),
    b"acl".to_vec(),
  );
  let user_id = UserId::new(5001);
  raw_put(cluster, codec, &user_key(org, user_id), b"user".to_vec());
  raw_put(
    cluster,
    codec,
    &user_name_key(org, "small-user"),
    user_id.get().to_be_bytes().to_vec(),
  );
  let db_id = DatabaseId::new(6001);
  let resource = DbResource {
    org_id: org,
    db_id,
    namespace: 0,
    engine: EngineKind::Valkey,
    name: LocalHipStr::from("small-db"),
    generation: 1,
    retired_at: None,
  };
  raw_put(
    cluster,
    codec,
    &db_resource_key(org, db_id),
    resource.encode()?,
  );
  Ok(())
}

fn seed_large_rows(
  cluster: &MockCluster,
  codec: &KeyspaceCodec,
  org: OrgId,
) -> Result<(), Box<dyn error::Error>> {
  for idx in 0..140_u64 {
    let role_id = RoleId::new(1000 + idx);
    raw_put(
      cluster,
      codec,
      &org_role_key(org, EngineKind::Valkey, role_id),
      b"role".to_vec(),
    );
    raw_put(
      cluster,
      codec,
      &org_role_name_key(org, EngineKind::Valkey, &format!("role-{idx}")),
      role_id.get().to_be_bytes().to_vec(),
    );
    raw_put(
      cluster,
      codec,
      &acl_key(
        org,
        EngineKind::Valkey,
        role_id,
        &format!("acl-pattern-{idx}"),
      ),
      b"acl".to_vec(),
    );
  }
  for idx in 0..140_u64 {
    let user_id = UserId::new(2000 + idx);
    raw_put(cluster, codec, &user_key(org, user_id), b"user".to_vec());
    if idx < 70 {
      raw_put(
        cluster,
        codec,
        &user_name_key(org, &format!("user-{idx}")),
        user_id.get().to_be_bytes().to_vec(),
      );
    }
  }
  for idx in 0..140_u64 {
    let db_id = DatabaseId::new(3000 + idx);
    let resource = DbResource {
      org_id: org,
      db_id,
      namespace: 0,
      engine: EngineKind::Valkey,
      name: LocalHipStr::from(format!("db-{idx}")),
      generation: idx + 1,
      retired_at: None,
    };
    raw_put(
      cluster,
      codec,
      &db_resource_key(org, db_id),
      resource.encode()?,
    );
  }
  Ok(())
}

#[test]
fn r9k15b_large_delete_uses_bounded_batches_and_leaves_no_residue() -> TestResult {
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
    let org = OrgId::new(101);
    seed_org(&store, org, "large-org").await?;
    seed_large_rows(&cluster, &codec, org)?;
    register_org_destroy_handler(EngineKind::Valkey, Rc::new(NoopDestroy));
    let _guard = DestroyGuard;
    state.prewrite_cnt.set(0);
    state.max_mutation.set(0);

    store.delete_org(org, budget).await?;
    let tx_cnt = state.prewrite_cnt.get();
    assert!(
      tx_cnt > 4,
      "large org deletion must span multiple transactions, got {tx_cnt}"
    );
    assert!(
      state.max_mutation.get() <= BOUNDED_MUTATIONS,
      "one transaction exceeded the bounded mutation cap: {} > {BOUNDED_MUTATIONS}",
      state.max_mutation.get()
    );
    assert_no_residue(&cluster, &codec, org);
    assert!(store.get_org(org, budget).await?.is_none());
    assert!(store.pending_destroy_li(budget).await?.is_empty());
    assert_eq!(store.resume_org_destroy(budget).await?, 0);
    store.delete_org(org, budget).await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r9k15b_crash_mid_batches_resumes_from_progress() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let state = Rc::new(FaultState::default());
    let client = FaultClient::new(cluster.clone(), codec.clone(), Rc::clone(&state));
    let store = TiKvOrgStore::new(client);
    let budget = TimeoutBudget::empty();
    let org = OrgId::new(102);
    seed_org(&store, org, "crash-org").await?;
    seed_large_rows(&cluster, &codec, org)?;
    register_org_destroy_handler(EngineKind::Valkey, Rc::new(NoopDestroy));
    let _guard = DestroyGuard;
    store.begin_org_destroy(org, budget).await?;
    let role_before = count_prefix(&cluster, &codec, &org_role_prefix(org));
    assert!(role_before > BATCH_ROWS);

    state
      .fail_at
      .set(Some(state.prewrite_cnt.get().saturating_add(2)));
    assert!(store.delete_org(org, budget).await.is_err());
    let task = store
      .get_org_destroy_task(org, budget)
      .await?
      .expect("intent task stays durable during cleanup");
    assert_eq!(task.phase, OrgDestroyPhase::Intent);
    let frozen = store.get_org(org, budget).await?.expect("org stays frozen");
    assert!(frozen.suspended);
    assert_eq!(store.pending_destroy_li(budget).await?.len(), 1);
    let role_after = count_prefix(&cluster, &codec, &org_role_prefix(org));
    assert!(
      role_after > 0 && role_after < role_before,
      "partial cleanup must commit one batch before crashing: {role_after}/{role_before}"
    );
    assert_eq!(
      count_prefix(&cluster, &codec, &org_destroy_all_prefix()),
      2,
      "task row and progress row must both be durable"
    );

    // Simulate a restart with a fresh store handle over the same cluster.
    let reopened = TiKvOrgStore::new(FaultClient::new(
      cluster.clone(),
      codec.clone(),
      Rc::clone(&state),
    ));
    assert_eq!(reopened.resume_org_destroy(budget).await?, 1);
    assert!(reopened.get_org(org, budget).await?.is_none());
    assert!(reopened.pending_destroy_li(budget).await?.is_empty());
    assert_no_residue(&cluster, &codec, org);
    assert_eq!(reopened.resume_org_destroy(budget).await?, 0);
    reopened.delete_org(org, budget).await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r9k15b_small_org_finishes_in_few_rounds() -> TestResult {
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
    let org = OrgId::new(103);
    seed_org(&store, org, "small-org").await?;
    seed_small_rows(&cluster, &codec, org)?;
    register_org_destroy_handler(EngineKind::Valkey, Rc::new(NoopDestroy));
    let _guard = DestroyGuard;
    state.reset_stats();

    store.delete_org(org, budget).await?;
    let tx_cnt = state.prewrite_cnt.get();
    assert!(
      tx_cnt <= 8,
      "small org deletion must finish in a few transactions, got {tx_cnt}"
    );
    assert!(state.max_mutation.get() <= 8);
    assert_no_residue(&cluster, &codec, org);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
