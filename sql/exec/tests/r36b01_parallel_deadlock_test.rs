//! r36b01: nested parallel dispatch, bounded replies and spill backpressure.

use std::{
  cell::RefCell,
  env, error, fs,
  path::PathBuf,
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_base::{OwnedDatum, TimeoutBudget};
use anydb_exec::{
  AggSpec, AggregateExec, DataRow, Error, ExecContext, HashJoinExec, JoinKind, PhysExec,
  ScalarExpr, ValuesExec, datum_text,
  parallel::{PARALLEL_QUEUE_CAP, ParallelClient, ParallelEndpoint, spawn_worker},
};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_plan::AggFunc;
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use hio::{MockRuntime, Runtime};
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
    let path = env::temp_dir().join(format!("anydb-r36b01-{tag}-{}-{nanos}", process::id()));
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

async fn run_parallel(
  exec: &mut PhysExec<ScopedMemKvStore>,
  worker_cnt: usize,
  spill_dir: Option<PathBuf>,
) -> Result<Vec<DataRow>, Box<dyn error::Error>> {
  let mut endpoint_li = ParallelEndpoint::build(worker_cnt, PARALLEL_QUEUE_CAP);
  let first = endpoint_li.pop().ok_or("missing first endpoint")?;
  let (client0, worker0) = first.split();
  spawn_worker(worker0);
  let mut _clients = Vec::new();
  for endpoint in endpoint_li {
    let (client, worker) = endpoint.split();
    spawn_worker(worker);
    _clients.push(client);
  }
  let mut ctx = TestCtx::new_in(TimeoutBudget::empty()).with_parallel(Rc::new(client0));
  if let Some(dir) = spill_dir {
    ctx = ctx.with_spill_dir(dir);
  }
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
    out.extend(chunk.row_iter());
  }
  sort_rows(&mut out);
  Ok(out)
}

fn sort_rows(out: &mut [DataRow]) {
  out.sort_by_key(|row| row.iter().map(datum_text).collect::<Vec<_>>());
}

fn build_join_child(build: &[(i64, i64)], probe: &[(i64, i64)]) -> PhysExec<ScopedMemKvStore> {
  let build_row_li: Vec<DataRow> = build
    .iter()
    .map(|&(id, k)| vec![OwnedDatum::Int8(id), OwnedDatum::Int8(k)])
    .collect();
  let probe_row_li: Vec<DataRow> = probe
    .iter()
    .map(|&(id, v)| vec![OwnedDatum::Int8(id), OwnedDatum::Int8(v)])
    .collect();
  let join = HashJoinExec::new(
    value_exec(vec![SqlType::Int8, SqlType::Int8], build_row_li),
    value_exec(vec![SqlType::Int8, SqlType::Int8], probe_row_li),
    vec![ScalarExpr::Col(0)],
    vec![ScalarExpr::Col(0)],
    JoinKind::Inner,
    vec![SqlType::Int8; 4],
  );
  PhysExec::HashJoin(Box::new(join))
}

fn build_agg_over_join(build: &[(i64, i64)], probe: &[(i64, i64)]) -> PhysExec<ScopedMemKvStore> {
  let join = build_join_child(build, probe);
  let agg = AggregateExec::new(
    Box::new(join),
    vec![3],
    Vec::new(),
    vec![
      AggSpec::count_star(),
      AggSpec::new(AggFunc::Sum, Some(ScalarExpr::Col(1))),
    ],
    vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
  );
  PhysExec::Aggregate(Box::new(agg))
}

#[test]
fn two_core_nested_agg_over_join_does_not_deadlock() -> TestResult {
  // One probe row fans out to 5_500 build rows: the join worker sends six
  // JoinOut batches plus one end marker, exceeding PARALLEL_REPLY_CAP = 4.
  // The coordinator forwards the first batch to AggregateExec which starts a
  // second job on the same peer; that must not deadlock the worker.
  let build: Vec<(i64, i64)> = (0..5_500).map(|idx| (1, idx % 50)).collect();
  let probe = vec![(1, 7)];
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut local = build_agg_over_join(&build, &probe);
    let mut local_ctx = TestCtx::new_in(TimeoutBudget::empty());
    let mut expected = Vec::new();
    while let Some(chunk) = local.next_chunk(&mut local_ctx).await? {
      expected.extend(chunk.row_iter());
    }
    sort_rows(&mut expected);

    let mut parallel = build_agg_over_join(&build, &probe);
    let actual = run_parallel(&mut parallel, 2, None).await?;
    assert_eq!(actual.len(), 50);
    assert_eq!(actual, expected);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn nested_hash_join_matches_local_on_two_cores() -> TestResult {
  // Inner join fans out > 5 output batches; outer join nests over it.
  let make_nested = || {
    let inner_build: Vec<DataRow> = (0..5_300)
      .map(|idx| vec![OwnedDatum::Int8(1), OwnedDatum::Int8(idx % 7)])
      .collect();
    let inner_probe = vec![vec![OwnedDatum::Int8(1), OwnedDatum::Int8(11)]];
    let inner = HashJoinExec::new(
      value_exec(vec![SqlType::Int8, SqlType::Int8], inner_build),
      value_exec(vec![SqlType::Int8, SqlType::Int8], inner_probe),
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Inner,
      vec![SqlType::Int8; 4],
    );
    let outer_build = vec![vec![OwnedDatum::Int8(1), OwnedDatum::Int8(9)]];
    HashJoinExec::new(
      value_exec(vec![SqlType::Int8, SqlType::Int8], outer_build),
      Box::new(PhysExec::HashJoin(Box::new(inner))),
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Inner,
      vec![SqlType::Int8; 6],
    )
  };
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut local = PhysExec::HashJoin(Box::new(make_nested()));
    let mut local_ctx = TestCtx::new_in(TimeoutBudget::empty());
    let mut expected = Vec::new();
    while let Some(chunk) = local.next_chunk(&mut local_ctx).await? {
      expected.extend(chunk.row_iter());
    }
    sort_rows(&mut expected);

    let mut parallel = PhysExec::HashJoin(Box::new(make_nested()));
    let actual = run_parallel(&mut parallel, 2, None).await?;
    assert_eq!(actual.len(), 5_300);
    assert_eq!(actual, expected);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn small_work_mem_parallel_agg_reply_stays_bounded() -> TestResult {
  let spill = TempDir::new("spill")?;
  let build: Vec<(i64, i64)> = (0..2_000).map(|idx| (1, idx % 1_000)).collect();
  let probe = vec![(1, 5)];
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let mut local = build_agg_over_join(&build, &probe);
    let mut local_ctx = TestCtx::new_in(TimeoutBudget::empty());
    let mut expected = Vec::new();
    while let Some(chunk) = local.next_chunk(&mut local_ctx).await? {
      expected.extend(chunk.row_iter());
    }
    sort_rows(&mut expected);

    let join = build_join_child(&build, &probe);
    let agg = AggregateExec::new(
      Box::new(join),
      vec![3],
      Vec::new(),
      vec![
        AggSpec::count_star(),
        AggSpec::new(AggFunc::Sum, Some(ScalarExpr::Col(1))),
      ],
      vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
    )
    .with_work_mem(8 * 1024);
    let mut exec = PhysExec::Aggregate(Box::new(agg));
    let actual = run_parallel(&mut exec, 3, Some(spill.0.clone())).await?;
    assert_eq!(actual.len(), 1_000);
    assert_eq!(actual, expected);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn parallel_agg_full_channel_early_drop_and_concurrent_abort_do_not_deadlock() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    // Small queue_cap = 4 forces full-channel backpressure across 4_096 rows / 1_500 groups.
    let mut endpoint_li = ParallelEndpoint::build(2, 4);
    let first = endpoint_li.pop().ok_or("missing first endpoint")?;
    let second = endpoint_li.pop().ok_or("missing second endpoint")?;
    let (client0, worker0) = first.split();
    let (client1, worker1) = second.split();
    spawn_worker(worker0);
    spawn_worker(worker1);
    let client0 = Rc::new(client0);

    let make_agg = || {
      let rows: Vec<DataRow> = (0..4_096_i64)
        .map(|i| vec![OwnedDatum::Int8(i % 1_500), OwnedDatum::Int8(i % 17)])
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
    };

    // 1. Downstream early close: pull first output batch and drop immediately.
    {
      let mut early_ctx =
        TestCtx::new_in(TimeoutBudget::empty()).with_parallel(Rc::clone(&client0));
      let mut early_exec = make_agg();
      let first_chunk = early_exec
        .next_chunk(&mut early_ctx)
        .await?
        .ok_or("expected first early agg chunk")?;
      assert!(first_chunk.row_len() > 0);
    }

    // 2. Concurrent abort triggered on a separate local task while full channel runs.
    {
      let source = AbortSource::new();
      let token = source.token();
      hio::spawn_local(async move {
        source.abort();
      });
      let mut abort_ctx = TestCtx::new_in(TimeoutBudget::empty())
        .with_parallel(Rc::clone(&client0))
        .with_abort(token);
      let mut abort_exec = make_agg();
      while let Some(_chunk) = match abort_exec.next_chunk(&mut abort_ctx).await {
        Ok(chunk) => chunk,
        Err(Error::Canceled) => None,
        Err(err) => return Err(err.into()),
      } {}
    }

    // 3. Shared worker pool remains healthy and produces exact ground-truth output.
    let mut local_exec = make_agg();
    let mut local_ctx = TestCtx::new_in(TimeoutBudget::empty());
    let mut expected = Vec::new();
    while let Some(chunk) = local_exec.next_chunk(&mut local_ctx).await? {
      expected.extend(chunk.row_iter());
    }
    sort_rows(&mut expected);

    let mut par_exec = make_agg();
    let mut par_ctx = TestCtx::new_in(TimeoutBudget::empty()).with_parallel(Rc::clone(&client0));
    let mut actual = Vec::new();
    while let Some(chunk) = par_exec.next_chunk(&mut par_ctx).await? {
      actual.extend(chunk.row_iter());
    }
    sort_rows(&mut actual);
    assert_eq!(actual.len(), 1_500);
    assert_eq!(actual, expected);
    drop(client1);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn parallel_hash_join_full_channel_early_drop_and_concurrent_abort_do_not_deadlock() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    // Small queue_cap = 4 + 5_500-row fan-out exceeds PARALLEL_REPLY_CAP and saturates channels.
    let mut endpoint_li = ParallelEndpoint::build(2, 4);
    let first = endpoint_li.pop().ok_or("missing first endpoint")?;
    let second = endpoint_li.pop().ok_or("missing second endpoint")?;
    let (client0, worker0) = first.split();
    let (client1, worker1) = second.split();
    spawn_worker(worker0);
    spawn_worker(worker1);
    let client0 = Rc::new(client0);

    let build: Vec<(i64, i64)> = (0..5_500).map(|idx| (idx % 5, idx)).collect();
    let probe: Vec<(i64, i64)> = (0..64).map(|idx| (idx % 5, idx)).collect();

    // 1. Downstream early close after reading only the first joined chunk.
    {
      let mut early_ctx =
        TestCtx::new_in(TimeoutBudget::empty()).with_parallel(Rc::clone(&client0));
      let mut early_exec = build_join_child(&build, &probe);
      let first_chunk = early_exec
        .next_chunk(&mut early_ctx)
        .await?
        .ok_or("expected first early join chunk")?;
      assert!(first_chunk.row_len() > 0);
    }

    // 2. Concurrent abort while workers fan out full reply batches.
    {
      let source = AbortSource::new();
      let token = source.token();
      hio::spawn_local(async move {
        source.abort();
      });
      let mut abort_ctx = TestCtx::new_in(TimeoutBudget::empty())
        .with_parallel(Rc::clone(&client0))
        .with_abort(token);
      let mut abort_exec = build_join_child(&build, &probe);
      let err = loop {
        match abort_exec.next_chunk(&mut abort_ctx).await {
          Ok(Some(_)) => continue,
          Ok(None) => return Err("expected hash join cancellation".into()),
          Err(err) => break err,
        }
      };
      assert!(matches!(err, Error::Canceled), "{err:?}");
    }

    // 3. Shared worker pool recovers cleanly and matches sequential baseline.
    let mut local_exec = build_join_child(&build, &probe);
    let mut local_ctx = TestCtx::new_in(TimeoutBudget::empty());
    let mut expected = Vec::new();
    while let Some(chunk) = local_exec.next_chunk(&mut local_ctx).await? {
      expected.extend(chunk.row_iter());
    }
    sort_rows(&mut expected);

    let mut par_exec = build_join_child(&build, &probe);
    let mut par_ctx = TestCtx::new_in(TimeoutBudget::empty()).with_parallel(Rc::clone(&client0));
    let mut actual = Vec::new();
    while let Some(chunk) = par_exec.next_chunk(&mut par_ctx).await? {
      actual.extend(chunk.row_iter());
    }
    sort_rows(&mut actual);
    assert_eq!(actual, expected);
    drop(client1);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn r2l8_02_job_id_masks_low32_and_slot_cap_guards_topology() -> TestResult {
  assert_eq!(ParallelClient::next_worker_job_id(0, u32::MAX), (1, 1));
  assert_eq!(
    ParallelClient::next_worker_job_id(3, u32::MAX),
    (1, (3_u64 << 32) | 1)
  );
  assert_eq!(
    ParallelClient::next_worker_job_id(3, 1),
    (2, (3_u64 << 32) | 2)
  );
  assert!(ParallelEndpoint::build(1, PARALLEL_QUEUE_CAP).is_empty());
  assert!(ParallelEndpoint::build(129, PARALLEL_QUEUE_CAP).is_empty());
  Ok(())
}

#[test]
fn r2l8_02_over_cancel_cap_concurrent_cancels_converge_to_empty_routes() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut endpoint_li = ParallelEndpoint::build(2, PARALLEL_QUEUE_CAP);
    let first = endpoint_li.pop().ok_or("missing first endpoint")?;
    let second = endpoint_li.pop().ok_or("missing second endpoint")?;
    let (client0, worker0) = first.split();
    let (client1, worker1) = second.split();
    let route_cnt1 = worker1.route_cnt_handle();
    spawn_worker(worker0);
    spawn_worker(worker1);
    let client0 = Rc::new(client0);

    // Build > 64 concurrent parallel hash-join queries, drop all at once so cancel ring overflows
    // past PARALLEL_CANCEL_CAP (64) and must drain via async retry without leaking worker routes.
    let build: Vec<(i64, i64)> = (0..512).map(|idx| (idx % 2, idx)).collect();
    let probe: Vec<(i64, i64)> = (0..512).map(|idx| (idx % 2, idx)).collect();
    let hold = Rc::new(Notify::new());
    let active_exec_li: Rc<RefCell<Vec<PhysExec<ScopedMemKvStore>>>> =
      Rc::new(RefCell::new(Vec::with_capacity(80)));
    let mut handle_li = Vec::with_capacity(80);
    for _ in 0..80 {
      let c = Rc::clone(&client0);
      let g = Rc::clone(&hold);
      let active = Rc::clone(&active_exec_li);
      let mut exec = build_join_child(&build, &probe);
      handle_li.push(hio::spawn_local(async move {
        let mut ctx = TestCtx::new_in(TimeoutBudget::empty()).with_parallel(c);
        let _ = exec.next_chunk(&mut ctx).await;
        active.borrow_mut().push(exec);
        g.notified().await;
      }));
    }
    for _ in 0..1000 {
      hio::yield_now().await;
      if active_exec_li.borrow().len() == 80 && route_cnt1.get() > 64 {
        break;
      }
    }
    assert_eq!(
      active_exec_li.borrow().len(),
      80,
      "expected all 80 parallel queries to reach active state"
    );
    assert!(
      route_cnt1.get() > 64,
      "expected > 64 active worker routes before concurrent cancel"
    );

    // Drop every active query synchronously in one wave so the bounded cancel
    // ring overflows past PARALLEL_CANCEL_CAP (64) without mid-wave executor
    // preemption letting worker1 drain it early.
    active_exec_li.borrow_mut().clear();
    for handle in handle_li {
      handle.cancel();
    }
    for _ in 0..1000 {
      hio::yield_now().await;
      if route_cnt1.get() == 0 {
        break;
      }
    }
    assert_eq!(
      route_cnt1.get(),
      0,
      "every cancelled worker job must exit and clear routes"
    );
    assert!(
      client0.cancel_overflow_cnt() > 0,
      "80 concurrent cancels must exercise bounded cancel ring overflow recovery"
    );
    assert_eq!(client0.cancel_drop_cnt(), 0);
    drop(client1);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn r2l8_02_partition_spill_backpressure_completes_within_bounded_mailboxes() -> TestResult {
  let rt = Runtime::new()?;
  let temp = TempDir::new("bounded-mailbox")?;
  rt.block_on(Box::pin(async {
    let mut endpoint_li = ParallelEndpoint::build(2, 2);
    let first = endpoint_li.pop().ok_or("missing first endpoint")?;
    let second = endpoint_li.pop().ok_or("missing second endpoint")?;
    let (client0, worker0) = first.split();
    let (client1, worker1) = second.split();
    let route_cnt1 = worker1.route_cnt_handle();
    spawn_worker(worker0);
    spawn_worker(worker1);
    let client0 = Rc::new(client0);

    // Flood partitioned build chunks > PARALLEL_QUEUE_CAP with spill active so bounded per-job
    // mailboxes backpressure the coordinator instead of dropping or buffering unbounded chunks.
    let batch_li: Vec<(i64, i64)> = (0..10_240_i64).map(|idx| (idx % 103, idx)).collect();
    let probe_rows: Vec<(i64, i64)> = (0..64_i64).map(|idx| (idx % 103, idx)).collect();

    let mut local_exec = build_join_child(&batch_li, &probe_rows);
    let mut local_ctx = TestCtx::new_in(TimeoutBudget::empty());
    let mut expected = Vec::new();
    while let Some(chunk) = local_exec.next_chunk(&mut local_ctx).await? {
      expected.extend(chunk.row_iter());
    }
    sort_rows(&mut expected);

    let mut par_exec = build_join_child(&batch_li, &probe_rows);
    let mut par_ctx = TestCtx::new_in(TimeoutBudget::empty())
      .with_parallel(Rc::clone(&client0))
      .with_work_mem(4096)
      .with_spill_dir(temp.0.clone());
    let mut actual = Vec::new();
    while let Some(chunk) = par_exec.next_chunk(&mut par_ctx).await? {
      actual.extend(chunk.row_iter());
    }
    sort_rows(&mut actual);
    assert_eq!(actual, expected);

    for _ in 0..20 {
      hio::yield_now().await;
      if route_cnt1.get() == 0 {
        break;
      }
    }
    assert_eq!(route_cnt1.get(), 0);
    drop(client1);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
