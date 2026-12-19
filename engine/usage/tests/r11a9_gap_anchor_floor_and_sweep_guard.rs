//! r11a9: gap anchors, storage gap hour floors and sweep-time gap checks.

#[path = "support/clock_client.rs"]
mod clock_client;

use core::cell::Cell;
use std::{rc::Rc, time::Instant};

use anydb_base::{
  AdaptiveWindow, DatabaseId, EngineKind, OrgId, RoleId, TimeoutBudget, UsageSlice, UserId,
};
use anydb_catalog::commit_mutation_li_at;
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvIdentity, KvResult, Route,
  ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::MockCluster;
use anydb_tuple::{KeyBuf, PREFIX_LEN, push_record_prefix};
use anydb_usage::{
  Error, FlushToken, GapEvidence, GapRecovery, HOUR_MS, OperatorId, Progress, Result,
  SYS_USAGE_STORAGE_GAP, SYS_USAGE_STORAGE_HOURLY, StorageBatch, StorageGapKind, StorageObject,
  StorageTransition, TiKvUsageStore, UsageKey, UsageOwner, UsageRow, UsageStore, UsageTarget,
  channel_pair, encode_value, engine_hourly_key, table_range,
};
use clock_client::{ClockClient, clock_hour};
use hio::MockRuntime;
use hio_sync::{AbortSource, AbortToken};

const NODE: u64 = 1;
const GIB: u64 = 1_000_000_000;

fn client(cluster: &MockCluster, name: &str) -> ClockClient {
  if cluster.codec(name).is_err() {
    cluster.add_keyspace(name);
  }
  let codec = cluster.codec(name).expect("keyspace codec");
  ClockClient::new(cluster.clone(), codec)
}

fn budget_and_abort() -> (TimeoutBudget, AbortToken) {
  (TimeoutBudget::empty(), AbortSource::new().token())
}

fn owner() -> UsageOwner {
  UsageOwner {
    org_id: OrgId::new(5),
    engine: EngineKind::Pg,
    db_id: DatabaseId::new(6),
    user_id: Some(UserId::new(1)),
  }
}

fn engine_row(db: u64, hour: u64, cpu_us: u64) -> UsageRow {
  let key = UsageKey::new(
    EngineKind::Pg,
    NODE,
    OrgId::new(5),
    DatabaseId::new(db),
    RoleId::new(7),
  );
  let mut slice = UsageSlice::new(
    EngineKind::Pg,
    NODE,
    OrgId::new(5),
    DatabaseId::new(db),
    RoleId::new(7),
  );
  slice.sql_cpu_us = cpu_us;
  slice.window_start_ms = hour.saturating_mul(HOUR_MS);
  UsageRow {
    target: UsageTarget::Engine(EngineKind::Pg),
    key: engine_hourly_key(&key, hour),
    value: KeyBuf::from_vec(encode_value(&slice).expect("encoded value")),
  }
}

fn ledger_key(table: i64, owner: UsageOwner, hour: u64) -> KeyBuf {
  let mut key = KeyBuf::with_capacity(PREFIX_LEN + 4 * 8 + 1);
  push_record_prefix(&mut key, table);
  key.extend_from_slice(&owner.org_id.get().to_be_bytes());
  key.push(owner.engine as u8);
  key.extend_from_slice(&owner.db_id.get().to_be_bytes());
  key.extend_from_slice(&owner.user_id.map_or(0, UserId::get).to_be_bytes());
  key.extend_from_slice(&hour.to_be_bytes());
  key
}

fn gap_row(owner: UsageOwner, hour: u64) -> UsageRow {
  UsageRow {
    target: UsageTarget::Engine(owner.engine),
    key: ledger_key(SYS_USAGE_STORAGE_GAP, owner, hour),
    value: KeyBuf::from_slice(&[1]),
  }
}

fn engine_owner() -> UsageOwner {
  UsageOwner {
    org_id: OrgId::new(5),
    engine: EngineKind::Pg,
    db_id: DatabaseId::new(6),
    user_id: None,
  }
}

#[test]
fn gap_without_interrupted_batch_requires_matching_anchor() -> Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let cluster = MockCluster::new();
    let store = TiKvUsageStore::new(client(&cluster, "anydb_sys"))
      .with_engine(EngineKind::Pg, client(&cluster, "anydb_pg"));
    let (budget, abort) = budget_and_abort();
    clock_hour(5);
    let _writer = store
      .register_writer(EngineKind::Pg, NODE, budget, &abort)
      .await?;
    let old_epoch = store
      .source_progress(EngineKind::Pg, budget, &abort)
      .await?
      .into_iter()
      .find(|source| source.node_id == NODE)
      .expect("source")
      .boot_epoch;
    clock_hour(6);
    let _takeover = store
      .register_writer(EngineKind::Pg, NODE, budget, &abort)
      .await?;
    let source_li = store
      .source_progress(EngineKind::Pg, budget, &abort)
      .await?;
    let source = source_li
      .iter()
      .find(|source| source.node_id == NODE)
      .expect("source");
    assert_eq!(source.progress, Progress::Gap(5));
    assert_eq!(source.interrupted, None);

    let evidence = |boot_epoch: u64, seq: u64| GapRecovery {
      operator: OperatorId::new(77).expect("operator"),
      evidence: GapEvidence {
        engine: EngineKind::Pg,
        node_id: NODE,
        boot_epoch,
        seq,
        end_hour: 6,
        row_li: vec![engine_row(1, 5, 10)],
      },
    };
    // A wrong boot epoch or sequence no longer matches the persisted anchor.
    assert!(matches!(
      store
        .recover_gap(&evidence(old_epoch + 1, 1), budget, &abort)
        .await,
      Err(Error::InvalidUsage)
    ));
    assert!(matches!(
      store
        .recover_gap(&evidence(old_epoch, 2), budget, &abort)
        .await,
      Err(Error::InvalidUsage)
    ));
    let report = store
      .recover_gap(&evidence(old_epoch, 1), budget, &abort)
      .await?;
    assert_eq!(report.after, Progress::Closed(6));
    Ok(())
  })
}

#[test]
fn storage_gap_rows_reject_hours_below_sealed_and_progress_floor() -> Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let mut batch = StorageBatch::default();
    batch.advance(6 * HOUR_MS)?;
    assert!(matches!(
      batch.record_gap(owner(), 5, StorageGapKind::Rejected),
      Err(Error::InvalidUsage)
    ));
    batch.record_gap(owner(), 6, StorageGapKind::Rejected)?;

    let cluster = MockCluster::new();
    let store = TiKvUsageStore::new(client(&cluster, "anydb_sys"))
      .with_engine(EngineKind::Pg, client(&cluster, "anydb_pg"));
    let (budget, abort) = budget_and_abort();
    clock_hour(9);
    let _writer = store
      .register_writer(EngineKind::Pg, NODE, budget, &abort)
      .await?;
    let source = store
      .source_progress(EngineKind::Pg, budget, &abort)
      .await?
      .into_iter()
      .find(|source| source.node_id == NODE)
      .expect("source");
    let token = FlushToken {
      node_id: NODE,
      boot_epoch: source.boot_epoch,
      seq: 1,
    };
    assert!(matches!(
      store
        .merge_target(
          UsageTarget::Engine(EngineKind::Pg),
          token,
          &[gap_row(engine_owner(), 1)],
          budget,
          &abort,
        )
        .await,
      Err(Error::InvalidUsage)
    ));
    Ok(())
  })
}

#[derive(Clone)]
struct GapInjectClient {
  inner: ClockClient,
  inject: ClockClient,
  armed: Rc<Cell<bool>>,
  gap_key: Vec<u8>,
}

impl GapInjectClient {
  async fn inject_gap(&self) {
    let budget = TimeoutBudget::empty();
    let ts = self.inject.tso().await.expect("inject tso");
    let mutation = vec![anydb_kv::MutationEntry::put(self.gap_key.as_slice(), &[1])];
    commit_mutation_li_at(
      &self.inject,
      ts,
      mutation,
      self.gap_key.as_slice(),
      budget,
      "r11a9_gap_inject",
    )
    .await
    .expect("inject gap row");
  }
}

impl KvIdentity for GapInjectClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for GapInjectClient {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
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

impl KvClient for GapInjectClient {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    let mut gap_prefix = Vec::new();
    push_record_prefix(&mut gap_prefix, SYS_USAGE_STORAGE_GAP);
    let trigger = req.begin.starts_with(&gap_prefix) && self.armed.replace(false);
    let out = self.inner.scan(req).await?;
    if trigger {
      self.inject_gap().await;
    }
    Ok(out)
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

  fn route_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_prefix(start, end, max_region)
  }

  fn route_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_suffix(lower, upper, max_region)
  }

  fn window(&self, store_id: u64) -> Rc<AdaptiveWindow> {
    self.inner.window(store_id)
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

#[test]
fn sweep_rechecks_gap_rows_before_deleting_ledger() -> Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let cluster = MockCluster::new();
    let sys = client(&cluster, "anydb_sys");
    let pg = client(&cluster, "anydb_pg");
    let inject = client(&cluster, "anydb_pg");
    let gap_key = gap_row(owner(), 1).key.to_vec();
    let armed = Rc::new(Cell::new(false));
    let hooked = GapInjectClient {
      inner: pg,
      inject: inject.clone(),
      armed: Rc::clone(&armed),
      gap_key: gap_key.clone(),
    };
    let hooked_sys = GapInjectClient {
      inner: sys,
      inject,
      armed: Rc::clone(&armed),
      gap_key,
    };
    let store = TiKvUsageStore::new(hooked_sys).with_engine(EngineKind::Pg, hooked.clone());
    let (budget, abort) = budget_and_abort();
    clock_hour(3);
    let (_tx, rx) = channel_pair(8);
    let mut collector = rx.into_metered(
      store
        .register_writer(EngineKind::Pg, NODE, budget, &abort)
        .await?,
    );
    collector.storage.record(StorageTransition {
      at_ms: 3 * HOUR_MS,
      before: None,
      after: Some(StorageObject {
        owner: owner(),
        byte: GIB,
      }),
    })?;
    clock_hour(9);
    collector
      .flush_metered(&store, budget, &abort, |_| {})
      .await?;
    assert_eq!(
      store
        .scan_range(
          UsageTarget::Engine(EngineKind::Pg),
          &table_range(SYS_USAGE_STORAGE_HOURLY),
          budget,
          &abort,
        )
        .await?
        .len(),
      1
    );

    // A gap written after the checkpoint gap scan but before deletion must
    // still block both the ledger and the gap row from being removed.
    armed.set(true);
    store
      .sweep_expired([UsageTarget::Engine(EngineKind::Pg)], 0, 4, budget, &abort)
      .await?;
    assert!(!armed.get());
    assert_eq!(
      store
        .scan_range(
          UsageTarget::Engine(EngineKind::Pg),
          &table_range(SYS_USAGE_STORAGE_HOURLY),
          budget,
          &abort,
        )
        .await?
        .len(),
      1
    );
    let gap_li = store
      .scan_range(
        UsageTarget::Engine(EngineKind::Pg),
        &table_range(SYS_USAGE_STORAGE_GAP),
        budget,
        &abort,
      )
      .await?;
    assert_eq!(gap_li.len(), 1);
    assert_eq!(
      ledger_key(SYS_USAGE_STORAGE_GAP, owner(), 1).as_slice(),
      gap_li[0].key.as_slice()
    );
    Ok(())
  })
}
