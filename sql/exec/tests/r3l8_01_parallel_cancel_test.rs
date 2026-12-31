//! R3L8_01: parallel cancel wakeups, non-blocking worker dispatch, and bounded cancel retries.

use core::{cell::Cell, time::Duration};
use std::{
  env, error, fs,
  path::PathBuf,
  process,
  rc::Rc,
  time::{Instant, SystemTime, UNIX_EPOCH},
};

use anydb_base::{OwnedDatum, TimeoutBudget};
use anydb_exec::{
  AggSpec, AggregateExec, ChunkRowsExec, DataRow, Error, ExecContext, HashJoinExec, JoinKind,
  PhysExec, RowChunkSource, ScalarExpr, ScanExec, ValuesExec, datum_text,
  parallel::{PARALLEL_QUEUE_CAP, ParallelEndpoint, spawn_worker},
};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_plan::AggFunc;
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use hio::{MockRuntime, Runtime, spawn_local, time::timeout, yield_now};
use hio_sync::{AbortSource, Notify};

type TestResult = Result<(), Box<dyn error::Error>>;
type TestCtx = ExecContext<PgDialect, NoSysView, ScopedMemKvStore>;

struct TempDir(PathBuf);

impl TempDir {
  fn new(tag: &str) -> Result<Self, Box<dyn error::Error>> {
    let nanos = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map(|d| d.as_nanos())
      .unwrap_or_default();
    let path = env::temp_dir().join(format!("anydb-r3l8-01-{tag}-{}-{nanos}", process::id()));
    fs::create_dir_all(&path)?;
    Ok(Self(path))
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn value_exec(ty: Vec<SqlType>, row_li: Vec<DataRow>) -> Box<PhysExec<ScopedMemKvStore>> {
  Box::new(PhysExec::Values(ValuesExec::new(ty, row_li)))
}

fn sort_rows(out: &mut [DataRow]) {
  out.sort_by_key(|row| row.iter().map(datum_text).collect::<Vec<_>>());
}

fn build_join_exec(build: &[(i64, i64)], probe: &[(i64, i64)]) -> PhysExec<ScopedMemKvStore> {
  let build_rows: Vec<DataRow> = build
    .iter()
    .map(|&(id, val)| vec![OwnedDatum::Int8(id), OwnedDatum::Int8(val)])
    .collect();
  let probe_rows: Vec<DataRow> = probe
    .iter()
    .map(|&(id, val)| vec![OwnedDatum::Int8(id), OwnedDatum::Int8(val)])
    .collect();
  let join = HashJoinExec::new(
    value_exec(vec![SqlType::Int8, SqlType::Int8], build_rows),
    value_exec(vec![SqlType::Int8, SqlType::Int8], probe_rows),
    vec![ScalarExpr::Col(0)],
    vec![ScalarExpr::Col(0)],
    JoinKind::Inner,
    vec![SqlType::Int8; 4],
  );
  PhysExec::HashJoin(Box::new(join))
}

fn build_agg_exec(row_cnt: i64, group_mod: i64) -> PhysExec<ScopedMemKvStore> {
  let rows: Vec<DataRow> = (0..row_cnt)
    .map(|i| vec![OwnedDatum::Int8(i % group_mod), OwnedDatum::Int8(i % 13)])
    .collect();
  PhysExec::Aggregate(Box::new(AggregateExec::new(
    value_exec(vec![SqlType::Int8, SqlType::Int8], rows),
    vec![0],
    Vec::new(),
    vec![
      AggSpec::count_star(),
      AggSpec::new(AggFunc::Sum, Some(ScalarExpr::Col(1))),
    ],
    vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
  )))
}

struct SingleChunkSource {
  row_li: Vec<DataRow>,
  sent: bool,
  started_cnt: Rc<Cell<usize>>,
}

impl RowChunkSource for SingleChunkSource {
  fn next_chunk(&mut self) -> Result<Option<Vec<DataRow>>, Error> {
    if self.sent {
      self.started_cnt.set(self.started_cnt.get() + 1);
      return Ok(None);
    }
    self.sent = true;
    Ok(Some(self.row_li.clone()))
  }

  fn reset(&mut self) {
    self.sent = false;
  }
}

fn build_agg_exec_chunked(started_cnt: Rc<Cell<usize>>) -> PhysExec<ScopedMemKvStore> {
  let rows: Vec<DataRow> = (0..512)
    .map(|i| vec![OwnedDatum::Int8(i % 16), OwnedDatum::Int8(i % 13)])
    .collect();
  let source = SingleChunkSource {
    row_li: rows,
    sent: false,
    started_cnt,
  };
  let input = Box::new(PhysExec::Scan(Box::new(ScanExec::Chunk(
    ChunkRowsExec::new(vec![SqlType::Int8, SqlType::Int8], Box::new(source)),
  ))));
  PhysExec::Aggregate(Box::new(AggregateExec::new(
    input,
    vec![0],
    Vec::new(),
    vec![
      AggSpec::count_star(),
      AggSpec::new(AggFunc::Sum, Some(ScalarExpr::Col(1))),
    ],
    vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
  )))
}

async fn collect_rows(
  exec: &mut PhysExec<ScopedMemKvStore>,
  ctx: &mut TestCtx,
) -> Result<Vec<DataRow>, Box<dyn error::Error>> {
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(ctx).await? {
    out.extend(chunk.row_iter());
  }
  sort_rows(&mut out);
  Ok(out)
}

#[test]
fn r3l8_01_slow_stalled_job_does_not_head_of_line_block_sibling_job() -> TestResult {
  let rt = Runtime::new()?;
  let temp = TempDir::new("no-hol")?;
  rt.block_on(Box::pin(async {
    // Three-core mesh so coordinator 0 and coordinator 2 both share worker 1.
    let mut endpoints = ParallelEndpoint::build(3, PARALLEL_QUEUE_CAP);
    let e2 = endpoints.pop().ok_or("missing endpoint 2")?;
    let e1 = endpoints.pop().ok_or("missing endpoint 1")?;
    let e0 = endpoints.pop().ok_or("missing endpoint 0")?;
    let (client0, worker0) = e0.split();
    let (client1, worker1) = e1.split();
    let (client2, worker2) = e2.split();
    let route_cnt1 = worker1.route_cnt_handle();
    spawn_worker(worker0);
    spawn_worker(worker1);
    spawn_worker(worker2);
    let client0 = Rc::new(client0);
    let client2 = Rc::new(client2);

    // Job J_a produces > PARALLEL_REPLY_CAP fan-out batches on every worker and stalls holding
    // reply_rx un-polled after pulling its first output chunk.
    let build_ja: Vec<(i64, i64)> = (0..8_000).map(|i| (i % 4, i)).collect();
    let probe_ja: Vec<(i64, i64)> = (0..256).map(|i| (i % 4, i)).collect();
    let mut exec_a = build_join_exec(&build_ja, &probe_ja);
    let mut ctx_a = TestCtx::new_in(TimeoutBudget::empty())
      .with_parallel(Rc::clone(&client0))
      .with_work_mem(4096)
      .with_spill_dir(temp.0.clone());
    let first_a = exec_a
      .next_chunk(&mut ctx_a)
      .await?
      .ok_or("expected first J_a chunk")?;
    assert!(first_a.row_len() > 0);
    assert!(route_cnt1.get() >= 1);

    // Ground truth for sibling job J_b.
    let mut local_b = build_agg_exec(2_048, 128);
    let mut local_ctx = TestCtx::new_in(TimeoutBudget::empty());
    let expected_b = collect_rows(&mut local_b, &mut local_ctx).await?;

    // Sibling J_b from coordinator 2 shares worker 1 while J_a is held stalled.
    let mut exec_b = build_agg_exec(2_048, 128);
    let mut ctx_b = TestCtx::new_in(TimeoutBudget::empty()).with_parallel(Rc::clone(&client2));
    let actual_b = timeout(
      Duration::from_secs(2),
      collect_rows(&mut exec_b, &mut ctx_b),
    )
    .await
    .map_err(|_| "sibling J_b timed out behind stalled J_a")??;
    assert_eq!(actual_b.len(), 128);
    assert_eq!(actual_b, expected_b);

    // Sibling J_c on the same coordinator 0 as J_a must also complete promptly.
    let mut exec_c = build_agg_exec(2_048, 128);
    let mut ctx_c = TestCtx::new_in(TimeoutBudget::empty()).with_parallel(Rc::clone(&client0));
    let actual_c = timeout(
      Duration::from_secs(2),
      collect_rows(&mut exec_c, &mut ctx_c),
    )
    .await
    .map_err(|_| "same-coordinator sibling J_c timed out behind stalled J_a")??;
    assert_eq!(actual_c, expected_b);

    drop((exec_a, ctx_a));
    timeout(Duration::from_millis(500), async {
      while route_cnt1.get() > 0 {
        yield_now().await;
      }
    })
    .await
    .map_err(|_| "worker routes did not drain after dropping stalled J_a")?;
    assert_eq!(route_cnt1.get(), 0);
    drop(client1);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn r3l8_01_cancel_wakes_while_holding_reply_rx_and_cleans_routes_and_spill() -> TestResult {
  let rt = Runtime::new()?;
  let temp = TempDir::new("cancel-wake")?;
  rt.block_on(Box::pin(async {
    let mut endpoints = ParallelEndpoint::build(2, PARALLEL_QUEUE_CAP);
    let e1 = endpoints.pop().ok_or("missing endpoint 1")?;
    let e0 = endpoints.pop().ok_or("missing endpoint 0")?;
    let (client0, worker0) = e0.split();
    let (client1, worker1) = e1.split();
    let route_cnt1 = worker1.route_cnt_handle();
    spawn_worker(worker0);
    spawn_worker(worker1);
    let client0 = Rc::new(client0);

    let abort_a = AbortSource::new();
    let token_a = abort_a.token();
    let abort_b = AbortSource::new();
    let token_b = abort_b.token();
    let hold_a = Rc::new(Notify::new());
    let hold_b = Rc::new(Notify::new());
    let held_cnt = Rc::new(Cell::new(0_usize));

    let build: Vec<(i64, i64)> = (0..6_000).map(|i| (1, i)).collect();
    let probe: Vec<(i64, i64)> = (0..256).map(|i| (1, i)).collect();

    let c_a = Rc::clone(&client0);
    let d_a = temp.0.clone();
    let h_a = Rc::clone(&hold_a);
    let held_a = Rc::clone(&held_cnt);
    let j_a = spawn_local(async move {
      let mut exec = build_join_exec(&build, &probe);
      let mut ctx = TestCtx::new_in(TimeoutBudget::empty())
        .with_parallel(c_a)
        .with_work_mem(2048)
        .with_spill_dir(d_a)
        .with_abort(token_a);
      let first = exec.next_chunk(&mut ctx).await?;
      assert!(
        first.is_some(),
        "expected first J_a chunk before holding reply_rx"
      );
      held_a.set(held_a.get().saturating_add(1));
      h_a.notified().await;
      exec.next_chunk(&mut ctx).await
    });

    let c_b = Rc::clone(&client0);
    let d_b = temp.0.clone();
    let h_b = Rc::clone(&hold_b);
    let held_b = Rc::clone(&held_cnt);
    let build_b: Vec<(i64, i64)> = (0..5_500).map(|i| (1, i)).collect();
    let probe_b: Vec<(i64, i64)> = (0..128).map(|i| (1, i)).collect();
    let j_b = spawn_local(async move {
      let mut exec = build_join_exec(&build_b, &probe_b);
      let mut ctx = TestCtx::new_in(TimeoutBudget::empty())
        .with_parallel(c_b)
        .with_work_mem(2048)
        .with_spill_dir(d_b)
        .with_abort(token_b);
      let first = exec.next_chunk(&mut ctx).await?;
      assert!(
        first.is_some(),
        "expected first J_b chunk before holding reply_rx"
      );
      held_b.set(held_b.get().saturating_add(1));
      h_b.notified().await;
      exec.next_chunk(&mut ctx).await
    });

    timeout(Duration::from_millis(500), async {
      while route_cnt1.get() < 2 || held_cnt.get() < 2 {
        yield_now().await;
      }
    })
    .await
    .map_err(|_| "parallel join tasks did not reach held reply_rx barrier")?;
    assert_eq!(route_cnt1.get(), 2);

    // Abort and drop both held parallel jobs simultaneously and confirm millisecond teardown.
    let cancel_start = Instant::now();
    abort_a.abort();
    abort_b.abort();
    hold_a.notify_one();
    hold_b.notify_one();
    let res_a = timeout(Duration::from_millis(500), j_a)
      .await
      .map_err(|_| "J_a cancel join timed out")??;
    let res_b = timeout(Duration::from_millis(500), j_b)
      .await
      .map_err(|_| "J_b cancel join timed out")??;
    assert!(matches!(res_a, Err(Error::Canceled)), "{res_a:?}");
    assert!(matches!(res_b, Err(Error::Canceled)), "{res_b:?}");

    timeout(Duration::from_millis(500), async {
      while route_cnt1.get() > 0 {
        yield_now().await;
      }
    })
    .await
    .map_err(|_| "worker routes did not drain after cancel")?;
    assert!(
      cancel_start.elapsed() < Duration::from_millis(500),
      "cancellation took {:?}, expected millisecond wakeup",
      cancel_start.elapsed()
    );

    // Spill directory must not retain orphaned run files once cancelled routes drop.
    let leaked_files = fs::read_dir(&temp.0)?.count();
    assert_eq!(leaked_files, 0, "leaked spill files after cancel");
    assert_eq!(client0.cancel_drop_cnt(), 0);

    // Worker pool remains healthy after concurrent cancellation.
    let mut local_agg = build_agg_exec(1_024, 64);
    let mut local_ctx = TestCtx::new_in(TimeoutBudget::empty());
    let expected = collect_rows(&mut local_agg, &mut local_ctx).await?;
    let mut par_agg = build_agg_exec(1_024, 64);
    let mut par_ctx = TestCtx::new_in(TimeoutBudget::empty()).with_parallel(Rc::clone(&client0));
    let actual = collect_rows(&mut par_agg, &mut par_ctx).await?;
    assert_eq!(actual, expected);

    drop(client1);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn r3l8_01_cancel_bounded_pending_queue_and_async_drop_accounting() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    // Part A: when guard.send(id).await fails after peer shutdown, `1 + pending.len()` drops must
    // be recorded into cancel_drop_cnt without silent undercounting.
    let mut endpoints = ParallelEndpoint::build(2, 512);
    let e1 = endpoints.pop().ok_or("missing endpoint 1")?;
    let e0 = endpoints.pop().ok_or("missing endpoint 0")?;
    let (client0, worker0) = e0.split();
    let (client1, worker1) = e1.split();
    spawn_worker(worker0);
    let client0 = Rc::new(client0);

    let started = Rc::new(Cell::new(0_usize));
    let mut handles = Vec::with_capacity(100);
    for _ in 0..100 {
      let c = Rc::clone(&client0);
      let started = Rc::clone(&started);
      handles.push(spawn_local(async move {
        let mut exec = build_agg_exec_chunked(started);
        let mut ctx = TestCtx::new_in(TimeoutBudget::empty()).with_parallel(c);
        let _ = exec.next_chunk(&mut ctx).await;
      }));
    }
    for _ in 0..4096 {
      if started.get() == 100 {
        break;
      }
      yield_now().await;
    }
    assert_eq!(started.get(), 100);
    yield_now().await;

    // Cancel all 100 tasks while `worker1` is kept unspawned so 64 fill `cancel_rx` and 36 spill
    // into `peer.pending`, stalling the async retry task inside `guard.send(id).await`.
    for h in &handles {
      h.cancel();
    }
    for h in handles {
      let _ = h.await;
    }
    for _ in 0..4 {
      yield_now().await;
    }
    assert!(client0.cancel_overflow_cnt() >= 36);
    assert_eq!(client0.cancel_drop_cnt(), 0);

    drop(worker1);
    for _ in 0..128 {
      if client0.cancel_drop_cnt() == 36 {
        break;
      }
      yield_now().await;
    }
    assert_eq!(
      client0.cancel_drop_cnt(),
      36,
      "async drain failure must record failed item plus all cleared pending retries"
    );
    drop(client1);

    // Part B: excessive cancel overflow (> PARALLEL_CANCEL_CAP + pending cap) must be shed
    // immediately rather than growing `peer.pending` unboundedly.
    let mut endpoints_cap = ParallelEndpoint::build(2, 2048);
    let ec1 = endpoints_cap.pop().ok_or("missing endpoint_cap 1")?;
    let ec0 = endpoints_cap.pop().ok_or("missing endpoint_cap 0")?;
    let (client_cap, worker_cap0) = ec0.split();
    let (client_cap1, worker_cap1) = ec1.split();
    spawn_worker(worker_cap0);
    let client_cap = Rc::new(client_cap);

    let started_cap = Rc::new(Cell::new(0_usize));
    let mut flood_handles = Vec::with_capacity(400);
    for _ in 0..400 {
      let c = Rc::clone(&client_cap);
      let started = Rc::clone(&started_cap);
      flood_handles.push(spawn_local(async move {
        let mut exec = build_agg_exec_chunked(started);
        let mut ctx = TestCtx::new_in(TimeoutBudget::empty()).with_parallel(c);
        let _ = exec.next_chunk(&mut ctx).await;
      }));
    }
    for _ in 0..8192 {
      if started_cap.get() == 400 {
        break;
      }
      yield_now().await;
    }
    assert_eq!(started_cap.get(), 400);
    yield_now().await;
    for h in &flood_handles {
      h.cancel();
    }
    for h in flood_handles {
      let _ = h.await;
    }
    for _ in 0..4 {
      yield_now().await;
    }
    assert!(
      client_cap.cancel_drop_cnt() > 0,
      "bounded pending cancel queue must shed excess retries instead of growing without bound"
    );

    drop(worker_cap1);
    for _ in 0..128 {
      if client_cap.cancel_drop_cnt() == 400 - 64 {
        break;
      }
      yield_now().await;
    }
    assert_eq!(client_cap.cancel_drop_cnt(), 400 - 64);
    drop(client_cap1);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn r3l8_01_overflow_burst_above_double_queue_cap_wakes_and_completes() -> TestResult {
  let rt = Runtime::new()?;
  let temp = TempDir::new("overflow-burst")?;
  rt.block_on(Box::pin(async {
    // Exercise more than `2 * PARALLEL_QUEUE_CAP` streamed build chunks before probe/finish so
    // `wait_overflow_slot` + `ensure_forwarder` respawn path is covered end-to-end.
    let mut endpoints = ParallelEndpoint::build(2, PARALLEL_QUEUE_CAP);
    let e1 = endpoints.pop().ok_or("missing endpoint 1")?;
    let e0 = endpoints.pop().ok_or("missing endpoint 0")?;
    let (client0, worker0) = e0.split();
    let (client1, worker1) = e1.split();
    let route_cnt1 = worker1.route_cnt_handle();
    spawn_worker(worker0);
    spawn_worker(worker1);
    let client0 = Rc::new(client0);

    let build: Vec<(i64, i64)> = (0..2_400).map(|i| (i % 32, i)).collect();
    let probe: Vec<(i64, i64)> = (0..256).map(|i| (i % 32, i * 2)).collect();

    let mut local_join = build_join_exec(&build, &probe);
    let mut local_ctx = TestCtx::new_in(TimeoutBudget::empty());
    let expected = collect_rows(&mut local_join, &mut local_ctx).await?;

    let mut par_join = build_join_exec(&build, &probe);
    let mut par_ctx = TestCtx::new_in(TimeoutBudget::empty())
      .with_parallel(Rc::clone(&client0))
      .with_work_mem(64 * 1024)
      .with_spill_dir(temp.0.clone());
    let actual = timeout(
      Duration::from_secs(3),
      collect_rows(&mut par_join, &mut par_ctx),
    )
    .await
    .map_err(|_| "overflow burst parallel join timed out")??;
    assert_eq!(actual, expected);

    timeout(Duration::from_millis(500), async {
      while route_cnt1.get() > 0 {
        yield_now().await;
      }
    })
    .await
    .map_err(|_| "worker routes did not drain after overflow burst")?;
    assert_eq!(route_cnt1.get(), 0);
    drop(client1);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
