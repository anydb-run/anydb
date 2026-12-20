//! Coprocessor DAG sharing: one encode per query, one handle per region.

use std::{cell::RefCell, error, rc::Rc, time::Instant};

use anydb_base::{AdaptiveWindow, KeyspaceId, TimeoutBudget, WindowCfg};
use anydb_kv::{
  CoprBatch, CoprClient, CoprOpt, CoprReq, CoprRun, DagPlan, DestroyReq, GetReq, KeyspaceCodec,
  KvClient, KvError, KvIdentity, KvResult, REQ_TYPE_DAG, ReadMode, Route, ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use hio::MockRuntime;
use prost::Message;

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;
type DagLog = Rc<RefCell<Vec<Rc<[u8]>>>>;

/// Backend that records the shared DAG handle of every coprocessor request.
#[derive(Clone)]
struct ShareBackend {
  keyspace: KeyspaceCodec,
  window: Rc<AdaptiveWindow>,
  route_li: Vec<Route>,
  seen: DagLog,
}

impl ShareBackend {
  fn new(keyspace: KeyspaceCodec, route_li: Vec<Route>, seen: DagLog) -> Self {
    Self {
      keyspace,
      window: Rc::new(AdaptiveWindow::new(WindowCfg::default())),
      route_li,
      seen,
    }
  }
}

fn unused<T>() -> KvResult<T> {
  Err(KvError::Coprocessor("unused backend entry"))
}

impl KvIdentity for ShareBackend {
  fn keyspace(&self) -> &KeyspaceCodec {
    &self.keyspace
  }

  fn cluster_id(&self) -> u64 {
    1
  }
}

impl KvTxnRpc for ShareBackend {
  async fn prewrite(&self, _req: PrewriteReq) -> KvResult<PrewriteResp> {
    unused()
  }

  async fn commit(&self, _req: CommitReq) -> KvResult<CommitResp> {
    unused()
  }

  async fn rollback(&self, _req: RollbackReq) -> KvResult<()> {
    unused()
  }

  async fn pessimistic_lock(&self, _req: PessimisticReq) -> KvResult<PessimisticResp> {
    unused()
  }

  async fn pessimistic_rollback(&self, _req: RollbackReq) -> KvResult<()> {
    unused()
  }

  async fn check_secondary_lock(&self, _req: CheckSecondaryReq) -> KvResult<CheckSecondaryResp> {
    unused()
  }

  async fn check_txn_status(&self, _req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
    unused()
  }

  async fn resolve_lock(&self, _req: ResolveLockReq) -> KvResult<()> {
    unused()
  }

  async fn heartbeat(&self, _req: HeartbeatReq) -> KvResult<u64> {
    unused()
  }

  async fn flush(&self, _req: FlushReq) -> KvResult<()> {
    unused()
  }

  async fn buffer_get(&self, _req: BufferGetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    unused()
  }
}

impl KvClient for ShareBackend {
  async fn tso(&self) -> KvResult<u64> {
    unused()
  }

  async fn get(&self, _req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    unused()
  }

  async fn scan(&self, _req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    unused()
  }

  async fn scan_reverse(&self, _req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    unused()
  }

  async fn get_store_safe_ts(
    &self,
    _store_id: u64,
    _start: &[u8],
    _end: &[u8],
    _budget: TimeoutBudget,
    _now: Instant,
  ) -> KvResult<u64> {
    unused()
  }

  async fn coprocessor(&self, req: CoprReq) -> KvResult<CoprBatch> {
    self.seen.borrow_mut().push(Rc::clone(&req.dag_data));
    Ok(CoprBatch::default())
  }

  async fn destroy_range(&self, _req: DestroyReq) -> KvResult<()> {
    unused()
  }

  fn route(&self, _start: &[u8], _end: &[u8]) -> Vec<Route> {
    self.route_li.clone()
  }

  fn window(&self, _store_id: u64) -> Rc<AdaptiveWindow> {
    Rc::clone(&self.window)
  }

  fn route_prefix(&self, start: &[u8], _end: &[u8], _max_region: usize) -> Vec<Route> {
    self
      .route_li
      .iter()
      .filter(|route| route.end.as_slice() > start)
      .cloned()
      .collect()
  }

  fn route_suffix(&self, lower: &[u8], upper: &[u8], _max_region: usize) -> Vec<Route> {
    self.route(lower, upper)
  }

  async fn warm_prefix(
    &self,
    _start: &[u8],
    _end: &[u8],
    _max_region: usize,
    __budget: TimeoutBudget,
  ) -> KvResult<()> {
    unused()
  }

  async fn warm_suffix(
    &self,
    _lower: &[u8],
    _upper: &[u8],
    _max_region: usize,
    __budget: TimeoutBudget,
  ) -> KvResult<()> {
    unused()
  }

  fn region_cnt(&self, _key_li: &[&[u8]]) -> Option<usize> {
    None
  }

  async fn warm_region_cnt(&self, _key_li: &[&[u8]]) -> KvResult<usize> {
    unused()
  }
}

/// Splits a physical range into `region_cnt` contiguous routes on distinct stores.
fn split_route_li(keyspace: &KeyspaceCodec, region_cnt: u8) -> Vec<Route> {
  let range = keyspace.pack_range(b"k000", b"k999");
  let boundary = |step: u8| {
    let mut key = range.start.clone();
    key.push(step);
    key
  };
  let mut route_li = Vec::with_capacity(region_cnt as usize);
  let mut start = range.start.clone();
  for step in 1..region_cnt {
    let end = boundary(step);
    route_li.push(Route {
      start,
      end: end.clone(),
      region_id: u64::from(step),
      store_id: u64::from(step),
    });
    start = end;
  }
  route_li.push(Route {
    start,
    end: range.end,
    region_id: u64::from(region_cnt),
    store_id: u64::from(region_cnt),
  });
  route_li
}

fn run<'a>(plan: &'a DagPlan) -> CoprRun<'a> {
  CoprRun {
    plan,
    begin: b"k000",
    end: b"k999",
    start_ts: 1,
    opt: CoprOpt {
      is_cache_enabled: true,
      cache_if_match_version: 0,
      paging_size: 0,
      paging_byte_limit: CoprOpt::DEFAULT_PAGING_BYTE_LIMIT,
      read_mode: ReadMode::Leader,
      busy_threshold_ms: 0,
      not_fill_cache: false,
      request_source: "dag_share_test",
      req_type: REQ_TYPE_DAG,
      prefetch_region_cnt: CoprOpt::DEFAULT_PREFETCH_REGION_CNT,
      prefetch_buffer_byte: CoprOpt::DEFAULT_PREFETCH_BUFFER_BYTE,
    },
    out_field_li: Vec::new(),
    budget: TimeoutBudget::empty(),
    now: Instant::now(),
  }
}

#[test]
fn one_query_encodes_once_and_shares_the_dag_across_regions() -> TestResult {
  let keyspace = KeyspaceCodec::new(KeyspaceId::new(1)?, "pg");
  let seen = Rc::new(RefCell::new(Vec::new()));
  let backend = ShareBackend::new(
    keyspace.clone(),
    split_route_li(&keyspace, 3),
    Rc::clone(&seen),
  );
  let client = CoprClient::new(backend);
  let plan = DagPlan::table_scan(1024, Vec::new());
  let expected = plan.to_dag_request().encode_to_vec();
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    for _ in 0..2 {
      let mut stream = client.open_stream(run(&plan));
      while stream
        .next_page(TimeoutBudget::empty(), Instant::now())
        .await?
        .is_some()
      {}
    }
    Ok::<_, KvError>(())
  })?;
  let seen = seen.borrow();
  assert_eq!(seen.len(), 6);
  // Every region of one query carries the same allocation, so the plan was
  // encoded once for the whole dispatch rather than per request.
  for dag in &seen[..3] {
    assert!(Rc::ptr_eq(dag, &seen[0]));
    assert_eq!(dag.as_ref(), expected.as_slice());
  }
  assert_eq!(Rc::strong_count(&seen[0]), 3);
  // A second query re-encodes once; it must not reuse the previous buffer.
  for dag in &seen[3..] {
    assert!(Rc::ptr_eq(dag, &seen[3]));
  }
  assert!(!Rc::ptr_eq(&seen[0], &seen[3]));
  Ok(())
}
