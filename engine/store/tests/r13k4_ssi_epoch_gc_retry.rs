//! SSI epoch batch deletion retries with fresh transaction identities (`0_base_r13k4`).

use std::{
  cell::{Cell, RefCell},
  collections::{BTreeMap, BTreeSet},
  error,
  rc::Rc,
  time::Instant,
};

use anydb_base::{AdaptiveWindow, ColId, OwnedDatum, TimeoutBudget};
use anydb_catalog::commit_mutation_li_at;
use anydb_index::Handle;
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvError, KvIdentity, KvResult,
  MutationEntry, ReadMode, Route, ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_store::{IsolationLevel, SqlTxn, SqlTxnCfg, TableStore, ssi_write_key};
use hio::MockRuntime;

mod support;

use support::{TestResult, begin, gc_ssi_epoch_all, table_meta};

const PHYS_TABLE: i64 = 1024;

fn row(id: i64, name: &str) -> Vec<(ColId, OwnedDatum)> {
  vec![
    (ColId::new(1), OwnedDatum::Int8(id)),
    (ColId::new(2), OwnedDatum::Text(name.into())),
  ]
}

fn serializable_cfg() -> SqlTxnCfg {
  SqlTxnCfg::new()
    .optimistic()
    .with_isolation(IsolationLevel::Serializable)
}

#[derive(Debug, Clone)]
struct PrewriteLog {
  start_ts: u64,
  primary: Vec<u8>,
  mutation_cnt: usize,
}

type RollbackKeys = BTreeMap<u64, BTreeSet<Vec<u8>>>;

#[derive(Default)]
struct InjectState {
  prewrite_log: RefCell<Vec<PrewriteLog>>,
  rolled_back: RefCell<RollbackKeys>,
  partial_conflict: Cell<bool>,
  concurrent_target: RefCell<Option<Vec<u8>>>,
  concurrent_value: RefCell<Vec<u8>>,
  commit_reply_loss: Cell<bool>,
  check_status_cnt: Cell<usize>,
}

#[derive(Clone)]
struct InjectClient {
  inner: MockTiKvClient,
  state: Rc<InjectState>,
}

impl InjectClient {
  fn new(cluster: &MockCluster) -> Result<Self, Box<dyn error::Error>> {
    let codec = cluster.codec("anydb")?;
    Ok(Self {
      inner: MockTiKvClient::new(cluster.clone(), codec),
      state: Rc::new(InjectState::default()),
    })
  }
}

impl KvIdentity for InjectClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for InjectClient {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    self.state.prewrite_log.borrow_mut().push(PrewriteLog {
      start_ts: req.start_ts,
      primary: req.primary.clone(),
      mutation_cnt: req.mutation_li.len(),
    });
    if let Some(rolled_back) = self.state.rolled_back.borrow().get(&req.start_ts)
      && req
        .mutation_li
        .iter()
        .any(|entry| rolled_back.contains(&entry.key))
    {
      // A rollback tombstone left by the same transaction turns the retry into
      // a permanent conflict, matching TiKV's own-rollback check.
      return Err(KvError::Conflict);
    }
    if self.state.partial_conflict.replace(false) {
      let split = (req.mutation_li.len() / 2).max(1);
      let partial_li = req.mutation_li[..split].to_vec();
      let partial_keys: Vec<Vec<u8>> = partial_li.iter().map(|entry| entry.key.clone()).collect();
      let partial_req = PrewriteReq {
        mutation_li: Rc::new(partial_li),
        primary: req.primary.clone(),
        secondary_li: Vec::new(),
        start_ts: req.start_ts,
        lock_ttl: req.lock_ttl,
        txn_size: req.txn_size,
        min_commit_ts: req.min_commit_ts,
        try_one_pc: false,
        use_async_commit: false,
        max_commit_ts: req.max_commit_ts,
        for_update_ts: req.for_update_ts,
        txn_source: req.txn_source,
        budget: req.budget,
        now: req.now,
        request_source: req.request_source.clone(),
      };
      // One region prewrites successfully before another region reports a
      // conflict, then the client rolls the partial locks back.
      let _ = self.inner.prewrite(partial_req).await?;
      let _ = self
        .inner
        .rollback(RollbackReq {
          key_li: partial_keys,
          start_ts: req.start_ts,
          for_update_ts: req.for_update_ts,
          budget: TimeoutBudget::empty(),
          now: Instant::now(),
        })
        .await;
      {
        let mut rolled_back = self.state.rolled_back.borrow_mut();
        let keys = rolled_back.entry(req.start_ts).or_default();
        for entry in req.mutation_li.iter() {
          keys.insert(entry.key.clone());
        }
      }
      let target = self.state.concurrent_target.borrow_mut().take();
      if let Some(target) = target {
        let value = self.state.concurrent_value.borrow().clone();
        let ts = self.inner.tso().await?;
        commit_mutation_li_at(
          &self.inner,
          ts,
          vec![MutationEntry::put(&target, &value)],
          &target,
          TimeoutBudget::empty(),
          "test_concurrent_epoch",
        )
        .await?;
      }
      return Err(KvError::Conflict);
    }
    self.inner.prewrite(req).await
  }

  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
    if self.state.commit_reply_loss.replace(false) {
      let _ = self.inner.commit(req).await?;
      return Err(KvError::RegionError("commit reply lost"));
    }
    self.inner.commit(req).await
  }

  async fn rollback(&self, req: RollbackReq) -> KvResult<()> {
    {
      let mut rolled_back = self.state.rolled_back.borrow_mut();
      let keys = rolled_back.entry(req.start_ts).or_default();
      for key in &req.key_li {
        keys.insert(key.clone());
      }
    }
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
    self
      .state
      .check_status_cnt
      .set(self.state.check_status_cnt.get() + 1);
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

impl KvClient for InjectClient {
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
    self.inner.warm_suffix(lower, upper, max_region, budget).await
  }

  fn region_cnt(&self, key_li: &[&[u8]]) -> Option<usize> {
    self.inner.region_cnt(key_li)
  }

  async fn warm_region_cnt(&self, key_li: &[&[u8]]) -> KvResult<usize> {
    self.inner.warm_region_cnt(key_li).await
  }
}

async fn raw_get(
  client: &MockTiKvClient,
  key: &[u8],
) -> Result<Option<Vec<u8>>, Box<dyn error::Error>> {
  let ts = client.tso().await?;
  let value_li = client
    .get(GetReq {
      key_li: vec![key.to_vec()],
      ts,
      mode: ReadMode::Leader,
      budget: TimeoutBudget::empty(),
      now: Instant::now(),
      request_source: None,
    })
    .await?;
  Ok(value_li.into_iter().next().flatten())
}

#[test]
fn conflicting_batch_retry_uses_fresh_txn_and_preserves_concurrent_update() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let client = MockTiKvClient::new(cluster.clone(), codec);
    let store = TableStore::new(table_meta(None), ColId::new(1))?;
    let cfg = serializable_cfg();

    let mut setup = begin(&cluster, cfg).await?;
    for id in 1..=4 {
      store.insert(&mut setup, &Handle::Int(id), &row(id, "v"))?;
    }
    setup.commit().await?;

    let key_li: Vec<Vec<u8>> = (1..=4)
      .map(|id| ssi_write_key(PHYS_TABLE, None, &store.row_key(&Handle::Int(id))))
      .collect();
    let safe_ts = cluster.tso_one();
    let concurrent_value = 42_u64.to_be_bytes().to_vec();

    let inject = InjectClient::new(&cluster)?;
    let state = Rc::clone(&inject.state);
    state.partial_conflict.set(true);
    *state.concurrent_target.borrow_mut() = Some(key_li[1].clone());
    *state.concurrent_value.borrow_mut() = concurrent_value.clone();

    let gc = SqlTxn::begin(inject, SqlTxnCfg::new()).await?;
    assert_eq!(
      gc_ssi_epoch_all(&gc, PHYS_TABLE, None, Some(safe_ts)).await?,
      3
    );

    {
      let log = state.prewrite_log.borrow();
      assert_eq!(
        log.len(),
        2,
        "one injected conflict plus one full-batch retry, no per-key commits"
      );
      assert_ne!(
        log[0].start_ts, log[1].start_ts,
        "retry must use a fresh identity"
      );
      assert_eq!(log[0].mutation_cnt, 4);
      assert_eq!(log[1].mutation_cnt, 3);
      assert_eq!(log[0].primary, key_li[0]);
      assert_eq!(log[1].primary, key_li[0]);
    }

    assert!(raw_get(&client, &key_li[0]).await?.is_none());
    assert_eq!(
      raw_get(&client, &key_li[1]).await?,
      Some(concurrent_value),
      "concurrent update must survive the retried batch"
    );
    assert!(raw_get(&client, &key_li[2]).await?.is_none());
    assert!(raw_get(&client, &key_li[3]).await?.is_none());
    Ok(())
  })
}

#[test]
fn conflict_free_batch_deletes_in_one_commit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let client = MockTiKvClient::new(cluster.clone(), codec);
    let store = TableStore::new(table_meta(None), ColId::new(1))?;
    let cfg = serializable_cfg();

    let mut setup = begin(&cluster, cfg).await?;
    for id in 1..=5 {
      store.insert(&mut setup, &Handle::Int(id), &row(id, "v"))?;
    }
    setup.commit().await?;
    let key_li: Vec<Vec<u8>> = (1..=5)
      .map(|id| ssi_write_key(PHYS_TABLE, None, &store.row_key(&Handle::Int(id))))
      .collect();
    let safe_ts = cluster.tso_one();

    let inject = InjectClient::new(&cluster)?;
    let state = Rc::clone(&inject.state);
    let gc = SqlTxn::begin(inject, SqlTxnCfg::new()).await?;
    let prewrites_before = cluster.prewrite_call_cnt();
    assert_eq!(
      gc_ssi_epoch_all(&gc, PHYS_TABLE, None, Some(safe_ts)).await?,
      5
    );
    assert_eq!(cluster.prewrite_call_cnt(), prewrites_before + 1);
    {
      let log = state.prewrite_log.borrow();
      assert_eq!(log.len(), 1);
      assert_eq!(log[0].mutation_cnt, 5);
    }
    for key in &key_li {
      assert!(raw_get(&client, key).await?.is_none());
    }
    Ok(())
  })
}

#[test]
fn commit_reply_loss_verifies_decision_and_later_page_clears_rest() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let client = MockTiKvClient::new(cluster.clone(), codec.clone());
    let store = TableStore::new(table_meta(None), ColId::new(1))?;
    let cfg = serializable_cfg();

    let total = 260_i64;
    for batch in 0..2 {
      let mut setup = begin(&cluster, cfg.clone()).await?;
      for offset in 1..=130 {
        let id = batch * 130 + offset;
        store.insert(&mut setup, &Handle::Int(id), &row(id, "v"))?;
      }
      setup.commit().await?;
    }
    let key_li: Vec<Vec<u8>> = (1..=total)
      .map(|id| ssi_write_key(PHYS_TABLE, None, &store.row_key(&Handle::Int(id))))
      .collect();
    // Split inside the first page so its 256-key batch needs classic 2PC.
    assert!(
      cluster
        .split_region(&codec.pack_key(&key_li[129]))
        .is_some()
    );
    let safe_ts = cluster.tso_one();

    let inject = InjectClient::new(&cluster)?;
    let state = Rc::clone(&inject.state);
    state.commit_reply_loss.set(true);
    let gc = SqlTxn::begin(inject, SqlTxnCfg::new()).await?;

    let (first_deleted, next) = gc
      .gc_ssi_epoch_page(PHYS_TABLE, None, Some(safe_ts), &[])
      .await?;
    assert_eq!(first_deleted, 256);
    assert!(next.is_some());
    assert_eq!(cluster.commit_call_cnt(), 1, "first page must use 2PC");
    assert!(
      state.check_status_cnt.get() >= 1,
      "lost commit reply must verify the primary decision before returning"
    );
    assert!(raw_get(&client, &key_li[0]).await?.is_none());
    assert!(
      raw_get(&client, &key_li[(total - 1) as usize]).await?.is_some(),
      "remaining keys wait for the next GC cycle"
    );

    let cursor = next.unwrap_or_default();
    let (second_deleted, next) = gc
      .gc_ssi_epoch_page(PHYS_TABLE, None, Some(safe_ts), &cursor)
      .await?;
    assert_eq!(second_deleted, (total - 256) as usize);
    assert!(next.is_none());
    assert_eq!(cluster.commit_call_cnt(), 1, "only the split page needs 2PC");
    for key in &key_li {
      assert!(raw_get(&client, key).await?.is_none());
    }
    Ok(())
  })
}
