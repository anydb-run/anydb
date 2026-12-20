//! Shared synthetic backend and page helpers for prefetch stream tests.

use std::{
  cell::{Cell, RefCell},
  error,
  future::Future,
  pin::Pin,
  rc::Rc,
  time::Instant,
};

use anydb_base::{AdaptiveWindow, KeyspaceId, TimeoutBudget, WindowCfg};
use anydb_kv::{
  CoprBatch, CoprOpt, CoprReq, CoprRun, CoprValue, DagPlan, DestroyReq, GetReq, KeyspaceCodec,
  KvClient, KvError, KvIdentity, KvResult, Route, ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_proto::coprocessor;
use hio::yield_now;

pub(crate) type CoprFut = Pin<Box<dyn Future<Output = KvResult<CoprBatch>> + 'static>>;
pub(crate) type CoprHandler = Rc<dyn Fn(CoprReq) -> CoprFut>;

pub(crate) const TABLE_ID: i64 = 4096;
pub(crate) type TestRow = (Vec<u8>, i64);
pub(crate) type TestRowLi = Vec<TestRow>;

/// One dispatched coprocessor call recorded by the test backend.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CallLog {
  pub(crate) region_id: u64,
  pub(crate) start: Vec<u8>,
  pub(crate) end: Vec<u8>,
  pub(crate) desc: bool,
  pub(crate) paging_size: u64,
}

/// Shared execution counters of the synthetic backend.
#[derive(Default)]
pub(crate) struct Stats {
  pub(crate) active: Cell<usize>,
  pub(crate) peak_active: Cell<usize>,
  pub(crate) started: Cell<usize>,
  pub(crate) call_li: RefCell<Vec<CallLog>>,
}

/// Increments active concurrency for one backend request until it finishes
/// or its future is dropped by task cancellation.
pub(crate) struct ActiveGuard {
  pub(crate) stats: Rc<Stats>,
}

impl ActiveGuard {
  pub(crate) fn enter(stats: Rc<Stats>, req: &CoprReq) -> Self {
    let active = stats.active.get().saturating_add(1);
    stats.active.set(active);
    if active > stats.peak_active.get() {
      stats.peak_active.set(active);
    }
    stats.started.set(stats.started.get().saturating_add(1));
    let task = req.task_li.first();
    stats.call_li.borrow_mut().push(CallLog {
      region_id: task.map_or(0, |task| task.region_id),
      start: task.map_or_else(Vec::new, |task| task.range.start.clone()),
      end: task.map_or_else(Vec::new, |task| task.range.end.clone()),
      desc: req.desc,
      paging_size: req.paging_size,
    });
    Self { stats }
  }
}

impl Drop for ActiveGuard {
  fn drop(&mut self) {
    self
      .stats
      .active
      .set(self.stats.active.get().saturating_sub(1));
  }
}

/// Synthetic KV backend with programmable per-request handlers.
#[derive(Clone)]
pub(crate) struct TestBackend {
  pub(crate) keyspace: KeyspaceCodec,
  pub(crate) window: Rc<AdaptiveWindow>,
  pub(crate) route_li: Rc<RefCell<Vec<Route>>>,
  pub(crate) handler: CoprHandler,
}

impl TestBackend {
  pub(crate) fn new(keyspace: KeyspaceCodec, route_li: Vec<Route>, handler: CoprHandler) -> Self {
    Self {
      keyspace,
      window: Rc::new(AdaptiveWindow::new(WindowCfg::default())),
      route_li: Rc::new(RefCell::new(route_li)),
      handler,
    }
  }
}

fn unused<T>() -> KvResult<T> {
  Err(KvError::Coprocessor("unused backend entry"))
}

impl KvIdentity for TestBackend {
  fn keyspace(&self) -> &KeyspaceCodec {
    &self.keyspace
  }

  fn cluster_id(&self) -> u64 {
    1
  }
}

impl KvTxnRpc for TestBackend {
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

impl KvClient for TestBackend {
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
    let fut = (self.handler)(req);
    fut.await
  }

  async fn destroy_range(&self, _req: DestroyReq) -> KvResult<()> {
    unused()
  }

  fn route(&self, start: &[u8], end: &[u8]) -> Vec<Route> {
    self
      .route_li
      .borrow()
      .iter()
      .filter(|route| {
        route.start.as_slice() < end && (route.end.is_empty() || route.end.as_slice() > start)
      })
      .cloned()
      .collect()
  }

  fn window(&self, _store_id: u64) -> Rc<AdaptiveWindow> {
    Rc::clone(&self.window)
  }

  fn route_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> Vec<Route> {
    let mut out = Vec::new();
    for route in self.route_li.borrow().iter() {
      if !route.end.is_empty() && route.end.as_slice() <= start {
        continue;
      }
      if route.start.as_slice() >= end {
        break;
      }
      let mut clipped = route.clone();
      if clipped.start.as_slice() < start {
        clipped.start = start.to_vec();
      }
      if clipped.end.as_slice() > end {
        clipped.end = end.to_vec();
      }
      if clipped.start.as_slice() < clipped.end.as_slice() {
        out.push(clipped);
      }
      if out.len() >= max_region {
        break;
      }
    }
    out
  }

  fn route_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> Vec<Route> {
    let mut out = Vec::new();
    for route in self.route_li.borrow().iter().rev() {
      if route.start.as_slice() >= upper {
        continue;
      }
      if !route.end.is_empty() && route.end.as_slice() <= lower {
        break;
      }
      let mut clipped = route.clone();
      if clipped.end.as_slice() > upper {
        clipped.end = upper.to_vec();
      }
      if clipped.start.as_slice() < lower {
        clipped.start = lower.to_vec();
      }
      if clipped.start.as_slice() < clipped.end.as_slice() {
        out.push(clipped);
      }
      if out.len() >= max_region {
        break;
      }
    }
    out
  }

  async fn warm_prefix(
    &self,
    _start: &[u8],
    _end: &[u8],
    _max_region: usize,
    __budget: TimeoutBudget,
  ) -> KvResult<()> {
    Ok(())
  }

  async fn warm_suffix(
    &self,
    _lower: &[u8],
    _upper: &[u8],
    _max_region: usize,
    __budget: TimeoutBudget,
  ) -> KvResult<()> {
    Ok(())
  }

  fn region_cnt(&self, _key_li: &[&[u8]]) -> Option<usize> {
    Some(self.route_li.borrow().len())
  }

  async fn warm_region_cnt(&self, _key_li: &[&[u8]]) -> KvResult<usize> {
    Ok(self.route_li.borrow().len())
  }
}

/// Test fixture: sorted rows and contiguous physical regions.
pub(crate) struct Fixture {
  pub(crate) codec: KeyspaceCodec,
  pub(crate) row_li: TestRowLi,
  pub(crate) route_li: Vec<Route>,
}

pub(crate) fn build_fixture(
  region_cnt: usize,
  row_per_region: usize,
) -> Result<Fixture, Box<dyn error::Error>> {
  let codec = KeyspaceCodec::new(KeyspaceId::new(11)?, "anydb_pg");
  let full = codec.pack_range(b"", b"");
  let total = region_cnt.saturating_mul(row_per_region);
  let row_li: TestRowLi = (0..total)
    .map(|index| {
      (
        format!("k{index:04}").into_bytes(),
        i64::try_from(index).unwrap_or(i64::MAX),
      )
    })
    .collect();
  let mut route_li = Vec::with_capacity(region_cnt);
  for region_idx in 0..region_cnt {
    let start = if region_idx == 0 {
      full.start.clone()
    } else {
      codec.pack_key(&row_li[region_idx * row_per_region].0)
    };
    let end = if region_idx + 1 == region_cnt {
      full.end.clone()
    } else {
      codec.pack_key(&row_li[(region_idx + 1) * row_per_region].0)
    };
    route_li.push(Route {
      start,
      end,
      region_id: u64::try_from(region_idx + 1).unwrap_or(1),
      store_id: 1,
    });
  }
  Ok(Fixture {
    codec,
    row_li,
    route_li,
  })
}

/// Reads one page from the fixture's rows for `req`.
pub(crate) fn page_of(
  row_li: &[TestRow],
  codec: &KeyspaceCodec,
  req: &CoprReq,
) -> KvResult<CoprBatch> {
  let Some(task) = req.task_li.first() else {
    return Ok(CoprBatch::with_col_cnt(1));
  };
  let mut selected: Vec<&(Vec<u8>, i64)> = row_li
    .iter()
    .filter(|(handle, _)| {
      let physical = codec.pack_key(handle);
      physical.as_slice() >= task.range.start.as_slice()
        && (task.range.end.is_empty() || physical.as_slice() < task.range.end.as_slice())
    })
    .collect();
  if req.desc {
    selected.reverse();
  }
  let keep = usize::try_from(req.paging_size).unwrap_or(usize::MAX);
  let truncate = req.paging_size > 0 && selected.len() > keep;
  let next_range = if truncate {
    if req.desc {
      let last = selected.get(keep.saturating_sub(1)).map(|row| &row.0);
      last.map(|last| coprocessor::KeyRange {
        start: codec.pack_key(last),
        end: task.range.end.clone(),
      })
    } else {
      selected.get(keep).map(|row| coprocessor::KeyRange {
        start: task.range.start.clone(),
        end: codec.pack_key(&row.0),
      })
    }
  } else {
    None
  };
  if truncate {
    selected.truncate(keep);
  }
  let mut batch = CoprBatch::with_col_cnt(1);
  batch.region_cnt = req.task_li.len();
  batch.paging_size = req.paging_size;
  batch.next_range = next_range;
  for (handle, value) in selected {
    batch.push_row_owned(handle.clone(), vec![CoprValue::Int(*value)])?;
  }
  Ok(batch)
}

/// Builds a handler with fixed per-request yield latency.
pub(crate) fn latency_handler(
  stats: Rc<Stats>,
  row_li: Rc<TestRowLi>,
  codec: KeyspaceCodec,
  delay_of: Rc<dyn Fn(u64) -> usize>,
) -> CoprHandler {
  Rc::new(move |req| {
    let stats = Rc::clone(&stats);
    let row_li = Rc::clone(&row_li);
    let codec = codec.clone();
    let region_id = req.task_li.first().map_or(0, |task| task.region_id);
    let delay = delay_of(region_id);
    Box::pin(async move {
      let _guard = ActiveGuard::enter(stats, &req);
      for _ in 0..delay {
        yield_now().await;
      }
      page_of(&row_li, &codec, &req)
    })
  })
}

/// Shared wave barrier proving which regions were dispatched concurrently.
#[derive(Default)]
pub(crate) struct WaveState {
  pub(crate) entered_li: RefCell<Vec<usize>>,
}

pub(crate) fn wave_handler(
  stats: Rc<Stats>,
  row_li: Rc<TestRowLi>,
  codec: KeyspaceCodec,
  region_cnt: usize,
  wave_size: usize,
) -> (CoprHandler, Rc<WaveState>) {
  let wave = Rc::new(WaveState::default());
  let wave_cell = Rc::clone(&wave);
  let handler: CoprHandler = Rc::new(move |req| {
    let stats = Rc::clone(&stats);
    let row_li = Rc::clone(&row_li);
    let codec = codec.clone();
    let wave = Rc::clone(&wave_cell);
    let region_id =
      usize::try_from(req.task_li.first().map_or(0, |task| task.region_id)).unwrap_or(1);
    let pos = if req.desc {
      region_cnt.saturating_sub(region_id)
    } else {
      region_id.saturating_sub(1)
    };
    let wave_idx = pos / wave_size;
    let expected = (region_cnt.saturating_sub(wave_idx.saturating_mul(wave_size))).min(wave_size);
    Box::pin(async move {
      let _guard = ActiveGuard::enter(stats, &req);
      {
        let mut entered = wave.entered_li.borrow_mut();
        if entered.len() <= wave_idx {
          entered.resize(wave_idx + 1, 0);
        }
        if let Some(slot) = entered.get_mut(wave_idx) {
          *slot = slot.saturating_add(1);
        }
      }
      let mut spin_cnt = 0_usize;
      loop {
        let entered = wave.entered_li.borrow().get(wave_idx).copied().unwrap_or(0);
        if entered >= expected {
          break;
        }
        spin_cnt = spin_cnt.saturating_add(1);
        if spin_cnt > 10_000 {
          return Err(KvError::Coprocessor("wave barrier timed out"));
        }
        yield_now().await;
      }
      page_of(&row_li, &codec, &req)
    })
  });
  (handler, wave)
}

pub(crate) fn run<'a>(plan: &'a DagPlan, opt: CoprOpt) -> CoprRun<'a> {
  CoprRun {
    plan,
    begin: b"",
    end: b"",
    start_ts: 1,
    opt,
    out_field_li: Vec::new(),
    budget: TimeoutBudget::empty(),
    now: Instant::now(),
  }
}

pub(crate) async fn collect_value_li<B: KvClient + 'static>(
  stream: &mut anydb_kv::CoprStream<B>,
) -> KvResult<Vec<i64>> {
  let mut value_li = Vec::new();
  while let Some(page) = stream
    .next_page(TimeoutBudget::empty(), Instant::now())
    .await?
  {
    value_li.extend(
      page
        .row_li_iter()
        .filter_map(|row| row.col_li.first().and_then(CoprValue::as_i64)),
    );
  }
  Ok(value_li)
}
