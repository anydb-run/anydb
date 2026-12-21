//! r30p2: two-stage cross-core hash aggregate shuffle, spill, and sharding.

use std::{
  env, error, fs,
  path::PathBuf,
  process, rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_base::{OwnedDatum, SqlType, TimeoutBudget};
use anydb_exec::{
  AggSpec, AggregateExec, DataRow, Error, ExecContext, PhysExec, TiKvDagExec, ValuesExec,
  datum_text,
  parallel::{PARALLEL_QUEUE_CAP, ParallelEndpoint, ScanRange, spawn_worker},
};
use anydb_kv_mock::MockTiKvClient;
use anydb_plan::AggFunc;
use anydb_sql_dialect::{NoSysView, PgDialect};
use hio::{MockRuntime, Runtime, sync::AbortSource};

type TestResult = Result<(), Box<dyn error::Error>>;
type TestCtx = ExecContext<PgDialect, NoSysView, MockTiKvClient>;

struct TempDir(PathBuf);

impl TempDir {
  fn new(tag: &str) -> Result<Self, Box<dyn error::Error>> {
    let nanos = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map(|d| d.as_nanos())
      .unwrap_or_default();
    let path = env::temp_dir().join(format!("anydb-r30p2-{tag}-{}-{nanos}", process::id()));
    fs::create_dir_all(&path)?;
    Ok(Self(path))
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn value_exec(ty: Vec<SqlType>, row_li: Vec<DataRow>) -> Box<PhysExec<MockTiKvClient>> {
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

fn build_agg(group_cnt: i64, row_cnt: usize, work_mem: Option<usize>) -> PhysExec<MockTiKvClient> {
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

struct RunCfg {
  parallel: bool,
  worker_cnt: usize,
  queue_cap: usize,
  group_cnt: i64,
  row_cnt: usize,
  work_mem: Option<usize>,
  spill_dir: Option<PathBuf>,
}

async fn run_agg(cfg: RunCfg) -> Result<Vec<DataRow>, Box<dyn error::Error>> {
  let mut exec = build_agg(cfg.group_cnt, cfg.row_cnt, cfg.work_mem);
  let mut ctx = TestCtx::new_in(TimeoutBudget::empty());
  if let Some(dir) = cfg.spill_dir {
    ctx = ctx.with_spill_dir(dir);
  }
  let mut _clients = Vec::new();
  if cfg.parallel {
    let mut endpoint_li = ParallelEndpoint::build(cfg.worker_cnt, cfg.queue_cap);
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

fn cfg(parallel: bool, worker_cnt: usize, group_cnt: i64, row_cnt: usize) -> RunCfg {
  RunCfg {
    parallel,
    worker_cnt,
    queue_cap: PARALLEL_QUEUE_CAP,
    group_cnt,
    row_cnt,
    work_mem: None,
    spill_dir: None,
  }
}

#[test]
fn two_stage_parallel_hash_agg_matches_local_across_cores() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let local = run_agg(cfg(false, 1, 300, 12_000)).await?;
    for worker_cnt in [2, 3, 4] {
      let parallel = run_agg(cfg(true, worker_cnt, 300, 12_000)).await?;
      assert_eq!(parallel.len(), 300);
      assert_eq!(parallel, local, "worker_cnt={worker_cnt}");
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn parallel_hash_agg_spills_shuffled_batches_and_matches_local() -> TestResult {
  let spill = TempDir::new("spill")?;
  let rt = Runtime::new()?;
  rt.block_on(async {
    let local = run_agg(RunCfg {
      parallel: false,
      worker_cnt: 1,
      queue_cap: PARALLEL_QUEUE_CAP,
      group_cnt: 500,
      row_cnt: 10_000,
      work_mem: None,
      spill_dir: None,
    })
    .await?;
    let parallel = run_agg(RunCfg {
      parallel: true,
      worker_cnt: 3,
      queue_cap: PARALLEL_QUEUE_CAP,
      group_cnt: 500,
      row_cnt: 10_000,
      work_mem: Some(8 * 1024),
      spill_dir: Some(spill.0.clone()),
    })
    .await?;
    assert_eq!(parallel.len(), 500);
    assert_eq!(parallel, local);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn small_queue_backpressure_preserves_result() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let local = run_agg(cfg(false, 1, 120, 8_000)).await?;
    let parallel = run_agg(RunCfg {
      parallel: true,
      worker_cnt: 4,
      queue_cap: 1,
      group_cnt: 120,
      row_cnt: 8_000,
      work_mem: None,
      spill_dir: None,
    })
    .await?;
    assert_eq!(parallel.len(), 120);
    assert_eq!(parallel, local);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn abort_during_shuffle_cancels_and_retry_matches() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let source = AbortSource::new();
    let token = source.token();
    hio::spawn_local(async move {
      source.abort();
    });
    let mut endpoint_li = ParallelEndpoint::build(4, PARALLEL_QUEUE_CAP);
    let first = endpoint_li.pop().ok_or("missing first endpoint")?;
    let second = endpoint_li.pop().ok_or("missing second endpoint")?;
    let third = endpoint_li.pop().ok_or("missing third endpoint")?;
    let fourth = endpoint_li.pop().ok_or("missing fourth endpoint")?;
    let (client0, worker0) = first.split();
    let (client1, worker1) = second.split();
    let (client2, worker2) = third.split();
    let (client3, worker3) = fourth.split();
    spawn_worker(worker0);
    spawn_worker(worker1);
    spawn_worker(worker2);
    spawn_worker(worker3);
    let client0 = Rc::new(client0);
    let mut ctx = TestCtx::new_in(TimeoutBudget::empty())
      .with_parallel(Rc::clone(&client0))
      .with_abort(token);
    let mut exec = build_agg(300, 12_000, None);
    let err = match exec.next_chunk(&mut ctx).await {
      Ok(_) => return Err("expected cancellation".into()),
      Err(err) => err,
    };
    assert!(matches!(err, Error::Canceled), "{err:?}");
    let mut retry_ctx = TestCtx::new_in(TimeoutBudget::empty()).with_parallel(client0);
    let mut retry = build_agg(300, 12_000, None);
    let mut rows = Vec::new();
    while let Some(chunk) = retry.next_chunk(&mut retry_ctx).await? {
      rows.extend(chunk.row_iter());
    }
    assert_eq!(rows.len(), 300);
    drop((client1, client2, client3));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn range_shards_cover_disjoint_balanced_ranges() -> TestResult {
  let range_li: Vec<ScanRange> = (0..8_u8)
    .map(|index| (vec![index * 2], vec![index * 2 + 2]))
    .collect();
  let shard_li = TiKvDagExec::<MockTiKvClient>::shard_range_li(&range_li, 4);
  assert_eq!(shard_li.len(), 4);
  assert!(shard_li.iter().all(|shard| shard.len() == 2));
  let mut flat = Vec::new();
  for shard in &shard_li {
    for range in shard {
      flat.push(range.clone());
    }
  }
  assert_eq!(flat, range_li);
  assert!(TiKvDagExec::<MockTiKvClient>::shard_range_li(&range_li, 0).len() == 1);
  Ok(())
}

#[test]
fn coordinator_merge_spills_partial_groups_and_matches_local() -> TestResult {
  let spill = TempDir::new("merge-spill")?;
  let rt = Runtime::new()?;
  rt.block_on(async {
    let local = run_agg(RunCfg {
      parallel: false,
      worker_cnt: 1,
      queue_cap: PARALLEL_QUEUE_CAP,
      group_cnt: 700,
      row_cnt: 12_000,
      work_mem: None,
      spill_dir: None,
    })
    .await?;
    let parallel = run_agg(RunCfg {
      parallel: true,
      worker_cnt: 3,
      queue_cap: PARALLEL_QUEUE_CAP,
      group_cnt: 700,
      row_cnt: 12_000,
      work_mem: Some(4096),
      spill_dir: Some(spill.0.clone()),
    })
    .await?;
    assert_eq!(parallel.len(), 700);
    assert_eq!(parallel, local);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn coordinator_merge_enforces_work_mem_without_spill_dir() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let result = run_agg(RunCfg {
      parallel: true,
      worker_cnt: 2,
      queue_cap: PARALLEL_QUEUE_CAP,
      group_cnt: 80,
      row_cnt: 1_000,
      work_mem: Some(1),
      spill_dir: None,
    })
    .await;
    let err = result.err().ok_or("expected work_mem error")?;
    assert!(
      err.downcast_ref::<Error>().is_some_and(|err| matches!(err, Error::WorkMemExceeded)),
      "{err}"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
