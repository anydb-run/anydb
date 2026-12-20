//! Deterministic TSO micro-batcher tests.

pub mod support;

use std::{
  cell::{Cell, RefCell},
  rc::Rc,
  time::Duration,
};

use anydb_base::TimeoutKind;
use anydb_grpc::GrpcError;
use anydb_kv::{KvError, KvResult, TsoAlloc, TsoBatcher, TsoCfg, TsoSource};
use hio::{
  MockRuntime, spawn_local,
  sync::{Notify, mpsc},
  time::sleep,
  yield_now,
};
use support::{
  TestResult,
  tso::{join_err, now_ns},
};

/// Source whose first batch stays in flight until the test releases it.
#[derive(Default)]
struct GateSource {
  active: Cell<u32>,
  peak: Cell<u32>,
  call_cnt: Cell<u32>,
  second_done: Cell<bool>,
  release_first: Cell<bool>,
  seen_count: RefCell<Vec<u32>>,
}

impl TsoSource for GateSource {
  async fn tso_batch(&self, count: u32) -> KvResult<TsoAlloc> {
    let idx = self.call_cnt.get();
    self.call_cnt.set(idx.saturating_add(1));
    self.seen_count.borrow_mut().push(count);
    let active = self.active.get().saturating_add(1);
    self.active.set(active);
    self.peak.set(self.peak.get().max(active));
    if idx == 0 {
      while !self.release_first.get() {
        yield_now().await;
      }
    } else {
      self.second_done.set(true);
    }
    let logical_end = u64::from(idx.saturating_add(1)) * u64::from(count);
    self.active.set(self.active.get().saturating_sub(1));
    Ok(TsoAlloc {
      physical: 10,
      logical_end,
      suffix_bit: 0,
    })
  }
}

/// Source that sleeps for an injectable RTT and reports when each call starts.
struct DelaySource {
  delay: Duration,
  call_cnt: Cell<u32>,
  next_logical: Cell<u64>,
  start_li: RefCell<Vec<u64>>,
  started: Rc<Notify>,
}

impl DelaySource {
  fn new(delay: Duration) -> Self {
    Self {
      delay,
      call_cnt: Cell::new(0),
      next_logical: Cell::new(0),
      start_li: RefCell::new(Vec::new()),
      started: Rc::new(Notify::new()),
    }
  }
}

impl TsoSource for DelaySource {
  async fn tso_batch(&self, count: u32) -> KvResult<TsoAlloc> {
    let idx = self.call_cnt.get();
    self.call_cnt.set(idx.saturating_add(1));
    let logical_end = self.next_logical.get().saturating_add(u64::from(count));
    self.next_logical.set(logical_end);
    if let Some(now) = now_ns() {
      self.start_li.borrow_mut().push(now);
    }
    self.started.notify_one();
    sleep(self.delay).await;
    Ok(TsoAlloc {
      physical: 1,
      logical_end,
      suffix_bit: 0,
    })
  }

  fn try_enqueue_tso_batch(
    &self,
    count: u32,
  ) -> Option<KvResult<mpsc::Receiver<KvResult<TsoAlloc>>>> {
    // Allocate logical timestamps synchronously in dispatch order, mirroring
    // `TsoPipe::enqueue`, so executor polling order cannot swap two batches.
    let idx = self.call_cnt.get();
    self.call_cnt.set(idx.saturating_add(1));
    let logical_end = self.next_logical.get().saturating_add(u64::from(count));
    self.next_logical.set(logical_end);
    if let Some(now) = now_ns() {
      self.start_li.borrow_mut().push(now);
    }
    self.started.notify_one();
    let (tx, rx) = mpsc::channel(1);
    let delay = self.delay;
    let Ok(handle) = hio::try_spawn_local(async move {
      sleep(delay).await;
      let _ = tx.try_send(Ok(TsoAlloc {
        physical: 1,
        logical_end,
        suffix_bit: 0,
      }));
    }) else {
      return None;
    };
    handle.detach();
    Some(Ok(rx))
  }
}

#[test]
fn tso_batcher_pipelines_inflight_batches_and_preserves_order() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| KvError::RegionError("runtime"))?;
  rt.block_on(async {
    let source = Rc::new(GateSource::default());
    let batcher = TsoBatcher::new(Rc::clone(&source));
    let first_batcher = batcher.clone();
    let first = hio::spawn_local(async move { first_batcher.tso().await });
    for _ in 0..4096 {
      if source.active.get() > 0 {
        break;
      }
      yield_now().await;
    }
    assert_eq!(source.active.get(), 1, "first batch never started");
    let second_batcher = batcher.clone();
    let second = hio::spawn_local(async move { second_batcher.tso().await });
    for _ in 0..4096 {
      if source.second_done.get() {
        break;
      }
      yield_now().await;
    }
    assert!(
      source.second_done.get(),
      "the second batch must complete while the first is still in flight"
    );
    assert_eq!(source.peak.get(), 2, "both batches must overlap in flight");
    // Release the older batch after the newer one already finished; delivery
    // must still happen in dispatch order to keep timestamps monotonic.
    source.release_first.set(true);
    let first_ts = first.await.map_err(|_| join_err())??;
    let second_ts = second.await.map_err(|_| join_err())??;
    assert!(first_ts < second_ts, "timestamps must stay ordered");
    assert_eq!(source.call_cnt.get(), 2);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn tso_batcher_depth_one_runs_stop_and_wait() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| KvError::RegionError("runtime"))?;
  rt.block_on(async {
    let source = Rc::new(GateSource::default());
    let cfg = TsoCfg::default()
      .with_inflight_depth(1)
      .with_max_batch_wait(Duration::ZERO);
    let batcher = TsoBatcher::with_cfg(Rc::clone(&source), cfg);
    let first_batcher = batcher.clone();
    let first = hio::spawn_local(async move { first_batcher.tso().await });
    for _ in 0..4096 {
      if source.active.get() > 0 {
        break;
      }
      yield_now().await;
    }
    assert_eq!(source.active.get(), 1);
    let second_batcher = batcher.clone();
    let second = hio::spawn_local(async move { second_batcher.tso().await });
    for _ in 0..64 {
      yield_now().await;
    }
    assert_eq!(
      source.call_cnt.get(),
      1,
      "depth one must not start a second batch while the first is active"
    );
    assert_eq!(source.peak.get(), 1);
    source.release_first.set(true);
    let first_ts = first.await.map_err(|_| join_err())??;
    let second_ts = second.await.map_err(|_| join_err())??;
    assert!(first_ts < second_ts);
    assert_eq!(source.call_cnt.get(), 2);
    assert_eq!(source.peak.get(), 1);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn tso_batcher_idle_single_waiter_dispatches_without_rtt_wait() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| KvError::RegionError("runtime"))?;
  rt.block_on(async {
    let source = Rc::new(DelaySource::new(Duration::from_millis(8)));
    let cfg = TsoCfg::default().with_max_batch_wait(Duration::from_millis(100));
    let batcher = TsoBatcher::with_cfg(Rc::clone(&source), cfg);
    let first = batcher.tso().await?;
    assert!(first > 0);
    let estimated = batcher.estimated_rtt_ns();
    assert!(
      estimated >= 8_000_000,
      "measured RTT should cover the injected delay, got {estimated}"
    );
    let before = now_ns().ok_or(KvError::RegionError("missing mock clock"))?;
    let second = batcher.tso().await?;
    assert!(second > first);
    let start_li = source.start_li.borrow();
    assert_eq!(start_li.len(), 2);
    let waited = start_li[1].saturating_sub(before);
    let old_window = estimated / 2;
    assert!(
      waited < old_window / 4,
      "idle single waiter waited {waited}ns instead of dispatching immediately (old RTT/depth {old_window}ns)"
    );
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn tso_batcher_adaptive_window_engages_when_inflight_and_queued() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| KvError::RegionError("runtime"))?;
  rt.block_on(async {
    let source = Rc::new(DelaySource::new(Duration::from_millis(8)));
    let cfg = TsoCfg::default()
      .with_inflight_depth(2)
      .with_max_batch_wait(Duration::from_millis(100));
    let batcher = TsoBatcher::with_cfg(Rc::clone(&source), cfg);
    // Warm up RTT estimate with an idle request.
    let _ = batcher.tso().await?;
    let estimated = batcher.estimated_rtt_ns();
    assert!(estimated >= 8_000_000);

    // Hold batch #1 and #2 in flight, then queue multiple waiters behind them.
    let mut handle_li = Vec::new();
    for _ in 0..2 {
      let b = batcher.clone();
      handle_li.push(spawn_local(async move { b.tso().await }));
    }
    while source.call_cnt.get() < 3 {
      source.started.notified().await;
    }
    let before_queue = now_ns().ok_or(KvError::RegionError("missing mock clock"))?;
    for _ in 0..3 {
      let b = batcher.clone();
      handle_li.push(spawn_local(async move { b.tso().await }));
    }
    let mut ts_li = Vec::new();
    for handle in handle_li {
      ts_li.push(handle.await.map_err(|_| join_err())??);
    }
    ts_li.sort_unstable();
    ts_li.dedup();
    assert_eq!(ts_li.len(), 5, "all timestamps must be unique");
    // Total calls: 1 warmup + 2 in-flight + 1 coalesced batch for the 3 queued waiters.
    assert!(
      source.call_cnt.get() <= 4,
      "queued waiters while inflight should coalesce, got {} calls",
      source.call_cnt.get()
    );
    let start_li = source.start_li.borrow();
    if let Some(&last_start) = start_li.last() {
      let elapsed = last_start.saturating_sub(before_queue);
      assert!(
        elapsed <= estimated.saturating_add(15_000_000),
        "coalesced batch should stay bounded by RTT/window, elapsed={elapsed}ns"
      );
    }
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

/// Runs four single-caller batches staggered after each source call started.
async fn run_staggered_workload(cfg: TsoCfg, delay: Duration) -> KvResult<u64> {
  let source = Rc::new(DelaySource::new(delay));
  let batcher = TsoBatcher::with_cfg(Rc::clone(&source), cfg);
  let start = now_ns().ok_or(KvError::RegionError("missing mock clock"))?;
  let mut handle_li = Vec::new();
  for idx in 0..4_u32 {
    let task_batcher = batcher.clone();
    let handle = hio::spawn_local(async move { task_batcher.tso().await });
    handle_li.push(handle);
    while source.call_cnt.get() <= idx {
      source.started.notified().await;
    }
  }
  for handle in handle_li {
    handle.await.map_err(|_| join_err())??;
  }
  let end = now_ns().ok_or(KvError::RegionError("missing mock clock"))?;
  Ok(end.saturating_sub(start))
}

#[test]
fn tso_batcher_pipeline_improves_throughput_at_high_rtt() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| KvError::RegionError("runtime"))?;
  rt.block_on(async {
    let rtt = Duration::from_millis(8);
    let pipelined_cfg = TsoCfg::default().with_max_batch_wait(Duration::from_millis(100));
    let stop_wait_cfg = TsoCfg::default()
      .with_inflight_depth(1)
      .with_max_batch_wait(Duration::ZERO);
    let pipelined = run_staggered_workload(pipelined_cfg, rtt).await?;
    let stop_wait = run_staggered_workload(stop_wait_cfg, rtt).await?;
    assert!(
      pipelined < stop_wait,
      "pipelined {pipelined}ns must finish before stop-and-wait {stop_wait}ns"
    );
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn tso_batcher_rejects_non_monotonic_allocation() -> TestResult {
  struct NonMonotonicSource {
    call_cnt: Cell<u32>,
  }
  impl TsoSource for NonMonotonicSource {
    async fn tso_batch(&self, _count: u32) -> KvResult<TsoAlloc> {
      let idx = self.call_cnt.get();
      self.call_cnt.set(idx.saturating_add(1));
      Ok(TsoAlloc {
        physical: 10,
        logical_end: if idx == 0 { 10 } else { 5 },
        suffix_bit: 0,
      })
    }
  }
  let rt = MockRuntime::new().map_err(|_| KvError::RegionError("runtime"))?;
  rt.block_on(async {
    let batcher = TsoBatcher::new(NonMonotonicSource {
      call_cnt: Cell::new(0),
    });
    let first = batcher.tso().await?;
    assert!(first > 0);
    let error = batcher.tso().await.expect_err("fallback must be rejected");
    assert!(
      matches!(
        error,
        KvError::RegionError("pd tso non-monotonic timestamp")
      ),
      "got {error}"
    );
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

/// Source returning one fixed error category per call.
struct FailSource {
  kind: FailKind,
}

enum FailKind {
  Timeout,
  Unavailable,
  PdError,
}

impl TsoSource for FailSource {
  async fn tso_batch(&self, _count: u32) -> KvResult<TsoAlloc> {
    match self.kind {
      FailKind::Timeout => Err(KvError::Timeout(TimeoutKind::Transaction)),
      FailKind::Unavailable => Err(KvError::Grpc(GrpcError::Unavailable)),
      FailKind::PdError => Err(KvError::PdError {
        error_type: 3,
        message: Box::from("leader changed"),
      }),
    }
  }
}

#[test]
fn tso_batcher_preserves_error_categories() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| KvError::RegionError("runtime"))?;
  rt.block_on(async {
    let timeout_batcher = TsoBatcher::new(FailSource {
      kind: FailKind::Timeout,
    });
    assert!(matches!(
      timeout_batcher.tso().await,
      Err(KvError::Timeout(TimeoutKind::Transaction))
    ));
    let grpc_batcher = TsoBatcher::new(FailSource {
      kind: FailKind::Unavailable,
    });
    assert!(matches!(
      grpc_batcher.tso().await,
      Err(KvError::Grpc(GrpcError::Unavailable))
    ));
    let pd_batcher = TsoBatcher::new(FailSource {
      kind: FailKind::PdError,
    });
    assert!(matches!(
      pd_batcher.tso().await,
      Err(KvError::PdError { error_type: 3, ref message })
        if message.as_ref() == "leader changed"
    ));
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn tso_batcher_drops_cancelled_waiters_before_dispatch() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| KvError::RegionError("runtime"))?;
  rt.block_on(async {
    let source = Rc::new(GateSource::default());
    let cfg = TsoCfg::default()
      .with_inflight_depth(1)
      .with_max_batch_wait(Duration::ZERO);
    let batcher = TsoBatcher::with_cfg(Rc::clone(&source), cfg);
    let first_batcher = batcher.clone();
    let first = hio::spawn_local(async move { first_batcher.tso().await });
    for _ in 0..4096 {
      if source.active.get() > 0 {
        break;
      }
      yield_now().await;
    }
    assert_eq!(source.active.get(), 1);
    let cancelled_batcher = batcher.clone();
    let cancelled = hio::spawn_local(async move { cancelled_batcher.tso().await });
    for _ in 0..8 {
      yield_now().await;
    }
    cancelled.cancel();
    let _ = cancelled.await;
    source.release_first.set(true);
    let first_ts = first.await.map_err(|_| join_err())??;
    let third = batcher.tso().await?;
    assert!(third > first_ts);
    let seen = source.seen_count.borrow();
    assert_eq!(
      seen.as_slice(),
      [1, 1],
      "the cancelled pending waiter must not inflate the later batch"
    );
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn tso_cfg_defaults_to_pipelining() {
  let cfg = TsoCfg::default();
  assert!(cfg.inflight_depth >= 2);
  assert!(cfg.max_batch_wait > Duration::ZERO);
  assert!(cfg.rpc_timeout >= Duration::from_secs(1));
  assert_eq!(TsoCfg::default().with_inflight_depth(0).inflight_depth, 1);
}

/// Source counting calls and allocating consecutive logical timestamps.
struct CountingSource {
  call_cnt: Cell<u32>,
  next_logical: Cell<u64>,
}

impl TsoSource for CountingSource {
  async fn tso_batch(&self, count: u32) -> KvResult<TsoAlloc> {
    self.call_cnt.set(self.call_cnt.get().saturating_add(1));
    let logical_end = self.next_logical.get().saturating_add(u64::from(count));
    self.next_logical.set(logical_end);
    Ok(TsoAlloc {
      physical: 5,
      logical_end,
      suffix_bit: 0,
    })
  }
}

#[test]
fn tso_batcher_coalesces_single_core_callers_monotonically() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| KvError::RegionError("runtime"))?;
  rt.block_on(async {
    let source = Rc::new(GateSource::default());
    let batcher = TsoBatcher::with_cfg(
      Rc::clone(&source),
      TsoCfg::default().with_max_batch_wait(Duration::ZERO),
    );
    let mut handle_li = Vec::new();
    for _ in 0..32 {
      let task_batcher = batcher.clone();
      handle_li.push(hio::spawn_local(async move { task_batcher.tso().await }));
    }
    // Wait until the pipeline is full (2 in flight), then release batch 0 so
    // all remaining queued waiters coalesce into one batch.
    for _ in 0..4096 {
      if source.call_cnt.get() >= 2 {
        break;
      }
      yield_now().await;
    }
    source.release_first.set(true);
    let mut ts_li = Vec::new();
    for handle in handle_li {
      ts_li.push(handle.await.map_err(|_| join_err())??);
    }
    assert!(
      source.call_cnt.get() <= 4,
      "concurrent callers must coalesce into a few batches, got {}",
      source.call_cnt.get()
    );
    ts_li.sort_unstable();
    ts_li.dedup();
    assert_eq!(ts_li.len(), 32);
    for pair in ts_li.windows(2) {
      assert!(pair[0] < pair[1], "timestamps must be strictly increasing");
    }
    assert_eq!(batcher.last_ts(), ts_li[31]);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn tso_batcher_idle_first_call_has_no_unconditional_yield() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| KvError::RegionError("runtime"))?;
  rt.block_on(async {
    let source = Rc::new(CountingSource {
      call_cnt: Cell::new(0),
      next_logical: Cell::new(0),
    });
    let batcher = TsoBatcher::new(Rc::clone(&source));
    // A single idle caller on an instant source completes with zero extra
    // yield stalls and dispatches immediately.
    let ts1 = batcher.tso().await?;
    let ts2 = batcher.tso().await?;
    assert!(ts2 > ts1);
    assert_eq!(source.call_cnt.get(), 2);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn tso_batcher_fifo_enqueue_preserves_order_with_pipelining() -> TestResult {
  use std::collections::VecDeque;

  type FifoEntry = (mpsc::Sender<KvResult<TsoAlloc>>, u32);

  struct FifoQueueSource {
    next_logical: Cell<u64>,
    queue: RefCell<VecDeque<FifoEntry>>,
  }

  impl FifoQueueSource {
    fn drain_fifo(&self) {
      while let Some((tx, count)) = self.queue.borrow_mut().pop_front() {
        let logical_end = self.next_logical.get().saturating_add(u64::from(count));
        self.next_logical.set(logical_end);
        let _ = tx.try_send(Ok(TsoAlloc {
          physical: 9,
          logical_end,
          suffix_bit: 0,
        }));
      }
    }
  }

  impl TsoSource for FifoQueueSource {
    async fn tso_batch(&self, _count: u32) -> KvResult<TsoAlloc> {
      Err(KvError::RegionError("async path must not run for FIFO source"))
    }

    fn try_enqueue_tso_batch(
      &self,
      count: u32,
    ) -> Option<KvResult<mpsc::Receiver<KvResult<TsoAlloc>>>> {
      let (tx, rx) = mpsc::channel(1);
      self.queue.borrow_mut().push_back((tx, count));
      Some(Ok(rx))
    }
  }

  let rt = MockRuntime::new().map_err(|_| KvError::RegionError("runtime"))?;
  rt.block_on(async {
    let source = Rc::new(FifoQueueSource {
      next_logical: Cell::new(0),
      queue: RefCell::new(VecDeque::new()),
    });
    let batcher = TsoBatcher::with_cfg(
      Rc::clone(&source),
      TsoCfg::new()
        .with_inflight_depth(4)
        .with_max_batch_wait(Duration::ZERO),
    );
    let mut handle_li = Vec::new();
    for _ in 0..8 {
      let b = batcher.clone();
      handle_li.push(spawn_local(async move { b.tso().await }));
      yield_now().await;
      yield_now().await;
    }
    // Drain all pipelined FIFO allocations in submission order across waves.
    let mut prev = 0_u64;
    for handle in handle_li {
      while !source.queue.borrow().is_empty() {
        source.drain_fifo();
        yield_now().await;
        yield_now().await;
      }
      source.drain_fifo();
      let ts = handle.await.map_err(|_| join_err())??;
      assert!(ts > prev, "timestamps must be strictly monotonic: {prev} -> {ts}");
      prev = ts;
    }
    assert_eq!(batcher.last_ts(), prev);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}
