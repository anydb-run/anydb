//! r30p1: cross-core hash aggregate scheduling parity.

use std::{error, rc::Rc};

use anydb_base::{OwnedDatum, TimeoutBudget};
use anydb_exec::{
  AggSpec, AggregateExec, DataRow, Error, ExecContext, PhysExec, ValuesExec, datum_text,
  parallel::{PARALLEL_QUEUE_CAP, ParallelEndpoint, spawn_worker},
};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_plan::AggFunc;
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;
type TestCtx = ExecContext<PgDialect, NoSysView, ScopedMemKvStore>;

fn value_exec(ty: Vec<SqlType>, row_li: Vec<DataRow>) -> Box<PhysExec<ScopedMemKvStore>> {
  Box::new(PhysExec::Values(ValuesExec::new(ty, row_li)))
}

fn test_rows(group_cnt: i64, row_cnt: usize) -> Vec<DataRow> {
  (0..row_cnt)
    .map(|index| {
      let group = (index as i64) % group_cnt;
      vec![
        OwnedDatum::Int8(group),
        OwnedDatum::Text(format!("g{group}").into()),
        OwnedDatum::Int8((index as i64) % 101),
      ]
    })
    .collect()
}

fn build_agg(
  group_cnt: i64,
  row_cnt: usize,
  work_mem: Option<usize>,
) -> PhysExec<ScopedMemKvStore> {
  let row_li = test_rows(group_cnt, row_cnt);
  let mut agg = AggregateExec::new(
    value_exec(vec![SqlType::Int8, SqlType::Text, SqlType::Int8], row_li),
    vec![0, 1],
    Vec::new(),
    vec![
      AggSpec::count_star(),
      AggSpec::new(AggFunc::Sum, Some(anydb_exec::ScalarExpr::Col(2))),
      AggSpec::new(AggFunc::Avg, Some(anydb_exec::ScalarExpr::Col(2))),
      AggSpec::new(AggFunc::Min, Some(anydb_exec::ScalarExpr::Col(2))),
      AggSpec::new(AggFunc::Max, Some(anydb_exec::ScalarExpr::Col(2))),
    ],
    vec![
      SqlType::Int8,
      SqlType::Text,
      SqlType::Int8,
      SqlType::Int8,
      SqlType::Numeric,
      SqlType::Int8,
      SqlType::Int8,
    ],
  );
  if let Some(work_mem) = work_mem {
    agg = agg.with_work_mem(work_mem);
  }
  PhysExec::Aggregate(Box::new(agg))
}

async fn run_agg(
  parallel: bool,
  worker_cnt: usize,
  group_cnt: i64,
  row_cnt: usize,
  work_mem: Option<usize>,
) -> Result<Vec<DataRow>, Box<dyn error::Error>> {
  let mut exec = build_agg(group_cnt, row_cnt, work_mem);
  let mut ctx = TestCtx::new_in(TimeoutBudget::empty());
  let mut _clients = Vec::new();
  if parallel {
    let mut endpoint_li = ParallelEndpoint::build(worker_cnt, PARALLEL_QUEUE_CAP);
    let first = endpoint_li.pop().ok_or("missing first endpoint")?;
    let (client0, worker0) = first.split();
    spawn_worker(worker0);
    for endpoint in endpoint_li {
      let (client, worker) = endpoint.split();
      spawn_worker(worker);
      _clients.push(client);
    }
    ctx = ctx.with_parallel(Rc::new(client0));
  }
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
    out.extend(chunk.row_iter());
  }
  out.sort_by(|left, right| {
    (datum_text(&left[0]), datum_text(&left[1]))
      .cmp(&(datum_text(&right[0]), datum_text(&right[1])))
  });
  Ok(out)
}

#[test]
fn parallel_hash_agg_matches_local() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let local = run_agg(false, 2, 20, 3_000, None).await?;
    let parallel = run_agg(true, 2, 20, 3_000, None).await?;
    assert_eq!(parallel.len(), 20);
    assert_eq!(parallel, local);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn parallel_hash_agg_merges_multiple_peers() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let local = run_agg(false, 3, 40, 2_000, None).await?;
    let parallel = run_agg(true, 3, 40, 2_000, None).await?;
    assert_eq!(parallel.len(), 40);
    assert_eq!(parallel, local);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn small_batch_stays_local() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let local = run_agg(false, 2, 5, 64, None).await?;
    let parallel = run_agg(true, 2, 5, 64, None).await?;
    assert_eq!(parallel, local);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn overflow_fallback_matches_local() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut high = 1 << 16;
    while run_agg(false, 2, 200, 1_200, Some(high)).await.is_err() {
      high = high.saturating_mul(2);
    }
    let mut low = 1;
    while low < high {
      let mid = low + (high - low) / 2;
      if run_agg(false, 2, 200, 1_200, Some(mid)).await.is_ok() {
        high = mid;
      } else {
        low = mid + 1;
      }
    }
    // A worker core only receives half the budget, so it always overflows.
    let local = run_agg(false, 2, 200, 1_200, Some(low)).await?;
    let parallel = run_agg(true, 2, 200, 1_200, Some(low)).await?;
    assert_eq!(parallel.len(), 200);
    assert_eq!(parallel, local);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn abort_cancels_parallel_agg() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let source = AbortSource::new();
    let token = source.token();
    hio::spawn_local(async move {
      source.abort();
    });
    let mut endpoint_li = ParallelEndpoint::build(2, PARALLEL_QUEUE_CAP);
    let first = endpoint_li.pop().ok_or("missing first endpoint")?;
    let second = endpoint_li.pop().ok_or("missing second endpoint")?;
    let (client0, worker0) = first.split();
    let (client1, worker1) = second.split();
    spawn_worker(worker0);
    spawn_worker(worker1);
    let client0 = Rc::new(client0);
    let mut ctx = TestCtx::new_in(TimeoutBudget::empty())
      .with_parallel(Rc::clone(&client0))
      .with_abort(token);
    let mut exec = build_agg(20, 3_000, None);
    let err = match exec.next_chunk(&mut ctx).await {
      Ok(_) => return Err("expected cancellation".into()),
      Err(err) => err,
    };
    assert!(matches!(err, Error::Canceled), "{err:?}");
    let mut retry_ctx = TestCtx::new_in(TimeoutBudget::empty()).with_parallel(client0);
    let mut retry = build_agg(20, 3_000, None);
    let mut rows = Vec::new();
    while let Some(chunk) = retry.next_chunk(&mut retry_ctx).await? {
      rows.extend(chunk.row_iter());
    }
    assert_eq!(rows.len(), 20);
    drop(client1);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
