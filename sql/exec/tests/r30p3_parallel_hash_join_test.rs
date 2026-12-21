//! r30p3: cross-core parallel hash join broadcast, partition, spill and cancel.

use std::{
  env, error, fs, iter,
  path::PathBuf,
  process, rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_base::{OwnedDatum, SqlType, TimeoutBudget};
use anydb_exec::{
  DataRow, Error, ExecContext, HashJoinExec, JoinKind, PhysExec, Predicate, ScalarExpr, ValuesExec,
  datum_text,
  parallel::{PARALLEL_QUEUE_CAP, ParallelEndpoint, spawn_worker},
};
use anydb_kv_mock::MockTiKvClient;
use anydb_sql_dialect::{NoSysView, PgDialect};
use hio::{MockRuntime, Runtime, sync::AbortSource};

type TestResult = Result<(), Box<dyn error::Error>>;
type TestCtx = ExecContext<PgDialect, NoSysView, MockTiKvClient>;
type Rows = Vec<(Option<i64>, i64)>;

struct TempDir(PathBuf);

impl TempDir {
  fn new(tag: &str) -> Result<Self, Box<dyn error::Error>> {
    let nanos = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map(|d| d.as_nanos())
      .unwrap_or_default();
    let path = env::temp_dir().join(format!("anydb-r30p3-{tag}-{}-{nanos}", process::id()));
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

fn rows(ty: Vec<SqlType>, row_li: &[(Option<i64>, i64)]) -> Box<PhysExec<MockTiKvClient>> {
  let row_li = row_li
    .iter()
    .map(|(key, value)| {
      vec![
        key.map_or(OwnedDatum::Null, OwnedDatum::Int8),
        OwnedDatum::Int8(*value),
      ]
    })
    .collect();
  value_exec(ty, row_li)
}

fn join_width(kind: JoinKind) -> usize {
  match kind {
    JoinKind::Semi
    | JoinKind::Anti
    | JoinKind::AntiNullAware
    | JoinKind::RightSemi
    | JoinKind::RightAnti => 2,
    _ => 4,
  }
}

struct JoinCfg {
  kind: JoinKind,
  parallel: bool,
  worker_cnt: usize,
  queue_cap: usize,
  work_mem: Option<usize>,
  spill_dir: Option<PathBuf>,
  residual: Option<Predicate>,
  build: Vec<(Option<i64>, i64)>,
  probe: Vec<(Option<i64>, i64)>,
}

fn build_exec(cfg: &JoinCfg) -> PhysExec<MockTiKvClient> {
  let mut join = HashJoinExec::new(
    rows(vec![SqlType::Int8, SqlType::Int8], &cfg.build),
    rows(vec![SqlType::Int8, SqlType::Int8], &cfg.probe),
    vec![ScalarExpr::Col(0)],
    vec![ScalarExpr::Col(0)],
    cfg.kind,
    vec![SqlType::Int8; join_width(cfg.kind)],
  );
  if let Some(work_mem) = cfg.work_mem {
    join = join.with_work_mem(work_mem);
  }
  if let Some(residual) = cfg.residual.clone() {
    join = join.with_residual(residual);
  }
  PhysExec::HashJoin(Box::new(join))
}

async fn run_join(cfg: JoinCfg) -> Result<Vec<DataRow>, Box<dyn error::Error>> {
  let mut exec = build_exec(&cfg);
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
  out.sort_by_key(|row| row.iter().map(datum_text).collect::<Vec<_>>());
  Ok(out)
}

fn all_kinds() -> [JoinKind; 9] {
  [
    JoinKind::Inner,
    JoinKind::Left,
    JoinKind::Right,
    JoinKind::Full,
    JoinKind::Semi,
    JoinKind::Anti,
    JoinKind::AntiNullAware,
    JoinKind::RightSemi,
    JoinKind::RightAnti,
  ]
}

fn small_build_probe() -> (Rows, Rows) {
  let build = vec![
    (Some(1), 10),
    (Some(1), 11),
    (Some(2), 20),
    (None, 99),
    (Some(4), 40),
  ];
  // Keep the probe above PARALLEL_MIN_ROWS so short-query passthrough does
  // not hide the cross-core broadcast path.
  let mut probe = vec![
    (Some(1), 100),
    (Some(2), 200),
    (Some(3), 300),
    (None, 400),
    (Some(4), 500),
    (Some(4), 501),
  ];
  probe.extend(
    (0..260).map(|idx| (Some(10_000 + idx), 1_000 + idx)),
  );
  (build, probe)
}

#[test]
fn parallel_broadcast_hash_join_matches_local_all_kinds() -> TestResult {
  let (build, probe) = small_build_probe();
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    for kind in all_kinds() {
      let local = run_join(JoinCfg {
        kind,
        parallel: false,
        worker_cnt: 1,
        queue_cap: PARALLEL_QUEUE_CAP,
        work_mem: None,
        spill_dir: None,
        residual: None,
        build: build.clone(),
        probe: probe.clone(),
      })
      .await?;
      let parallel = run_join(JoinCfg {
        kind,
        parallel: true,
        worker_cnt: 3,
        queue_cap: PARALLEL_QUEUE_CAP,
        work_mem: None,
        spill_dir: None,
        residual: None,
        build: build.clone(),
        probe: probe.clone(),
      })
      .await?;
      assert_eq!(parallel, local, "join kind {kind:?}");
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn parallel_partition_hash_join_spills_and_matches_local_all_kinds() -> TestResult {
  let spill = TempDir::new("spill-all")?;
  let build: Vec<(Option<i64>, i64)> = (0..240)
    .map(|idx| (Some(idx % 60), idx))
    .chain(iter::once((None, 777)))
    .collect();
  let probe: Vec<(Option<i64>, i64)> = (0..300)
    .map(|idx| (Some(idx % 70), idx))
    .chain(iter::once((None, 888)))
    .collect();
  let rt = Runtime::new()?;
  rt.block_on(async {
    for kind in all_kinds() {
      let local = run_join(JoinCfg {
        kind,
        parallel: false,
        worker_cnt: 1,
        queue_cap: PARALLEL_QUEUE_CAP,
        work_mem: None,
        spill_dir: None,
        residual: None,
        build: build.clone(),
        probe: probe.clone(),
      })
      .await?;
      let parallel = run_join(JoinCfg {
        kind,
        parallel: true,
        worker_cnt: 3,
        queue_cap: PARALLEL_QUEUE_CAP,
        work_mem: Some(2048),
        spill_dir: Some(spill.0.clone()),
        residual: None,
        build: build.clone(),
        probe: probe.clone(),
      })
      .await?;
      assert_eq!(parallel, local, "join kind {kind:?}");
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn parallel_hash_join_residual_matches_local() -> TestResult {
  let spill = TempDir::new("residual")?;
  let (build, probe) = small_build_probe();
  let residual = Predicate::Gt(ScalarExpr::Col(1), ScalarExpr::Col(3));
  let rt = Runtime::new()?;
  rt.block_on(async {
    for (kind, work_mem, parallel) in [
      (JoinKind::Inner, None, true),
      (JoinKind::Left, None, true),
      (JoinKind::Inner, Some(2048), true),
      (JoinKind::Left, Some(2048), true),
      (JoinKind::RightSemi, None, true),
      (JoinKind::RightAnti, None, true),
      (JoinKind::RightSemi, Some(2048), true),
      (JoinKind::RightAnti, Some(2048), true),
    ] {
      let local = run_join(JoinCfg {
        kind,
        parallel: false,
        worker_cnt: 1,
        queue_cap: PARALLEL_QUEUE_CAP,
        work_mem: None,
        spill_dir: None,
        residual: Some(residual.clone()),
        build: build.clone(),
        probe: probe.clone(),
      })
      .await?;
      let run = run_join(JoinCfg {
        kind,
        parallel,
        worker_cnt: 3,
        queue_cap: PARALLEL_QUEUE_CAP,
        work_mem,
        spill_dir: work_mem.map(|_| spill.0.clone()),
        residual: Some(residual.clone()),
        build: build.clone(),
        probe: probe.clone(),
      })
      .await?;
      assert_eq!(run, local, "kind {kind:?} work_mem {work_mem:?}");
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn parallel_hash_join_small_queue_backpressure_preserves_result() -> TestResult {
  let build: Vec<(Option<i64>, i64)> = (0..120).map(|idx| (Some(idx), idx)).collect();
  let probe: Vec<(Option<i64>, i64)> = (0..1200)
    .map(|idx| (Some(idx % 150), idx))
    .collect();
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let local = run_join(JoinCfg {
      kind: JoinKind::Inner,
      parallel: false,
      worker_cnt: 1,
      queue_cap: PARALLEL_QUEUE_CAP,
      work_mem: None,
      spill_dir: None,
      residual: None,
      build: build.clone(),
      probe: probe.clone(),
    })
    .await?;
    let parallel = run_join(JoinCfg {
      kind: JoinKind::Inner,
      parallel: true,
      worker_cnt: 4,
      queue_cap: 1,
      work_mem: None,
      spill_dir: None,
      residual: None,
      build: build.clone(),
      probe: probe.clone(),
    })
    .await?;
    assert_eq!(parallel, local);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn abort_cancels_parallel_hash_join_and_retry_matches() -> TestResult {
  let (build, probe) = small_build_probe();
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
    let cfg = JoinCfg {
      kind: JoinKind::Inner,
      parallel: true,
      worker_cnt: 4,
      queue_cap: PARALLEL_QUEUE_CAP,
      work_mem: None,
      spill_dir: None,
      residual: None,
      build: build.clone(),
      probe: probe.clone(),
    };
    let mut ctx = TestCtx::new_in(TimeoutBudget::empty())
      .with_parallel(Rc::clone(&client0))
      .with_abort(token);
    let mut exec = build_exec(&cfg);
    let err = match exec.next_chunk(&mut ctx).await {
      Ok(_) => return Err("expected cancellation".into()),
      Err(err) => err,
    };
    assert!(matches!(err, Error::Canceled), "{err:?}");
    let local = run_join(JoinCfg {
      kind: JoinKind::Inner,
      parallel: false,
      worker_cnt: 1,
      queue_cap: PARALLEL_QUEUE_CAP,
      work_mem: None,
      spill_dir: None,
      residual: None,
      build: build.clone(),
      probe: probe.clone(),
    })
    .await?;
    let mut retry_ctx = TestCtx::new_in(TimeoutBudget::empty()).with_parallel(client0);
    let mut retry = build_exec(&cfg);
    let mut rows = Vec::new();
    while let Some(chunk) = retry.next_chunk(&mut retry_ctx).await? {
      rows.extend(chunk.row_iter());
    }
    rows.sort_by_key(|row| row.iter().map(datum_text).collect::<Vec<_>>());
    assert_eq!(rows, local);
    drop(client1);
    drop(client2);
    drop(client3);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn parallel_join_limit_drop_releases_workers_for_next_job() -> TestResult {
  let build: Vec<(Option<i64>, i64)> = (0..80).map(|idx| (Some(1), idx)).collect();
  let mut probe: Vec<(Option<i64>, i64)> =
    (0..80).map(|idx| (Some(1), idx + 1_000)).collect();
  // Extra unmatched probe rows keep the join above the short-query gate.
  probe.extend((0..200).map(|idx| (Some(2), idx + 2_000)));
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let local = run_join(JoinCfg {
      kind: JoinKind::Inner,
      parallel: false,
      worker_cnt: 1,
      queue_cap: PARALLEL_QUEUE_CAP,
      work_mem: None,
      spill_dir: None,
      residual: None,
      build: build.clone(),
      probe: probe.clone(),
    })
    .await?;
    let mut endpoint_li = ParallelEndpoint::build(3, PARALLEL_QUEUE_CAP);
    let first = endpoint_li.pop().ok_or("missing first endpoint")?;
    let (client0, worker0) = first.split();
    let mut _clients = Vec::new();
    spawn_worker(worker0);
    for endpoint in endpoint_li {
      let (client, worker) = endpoint.split();
      spawn_worker(worker);
      _clients.push(client);
    }
    let client0 = Rc::new(client0);
    let cfg = JoinCfg {
      kind: JoinKind::Inner,
      parallel: true,
      worker_cnt: 3,
      queue_cap: PARALLEL_QUEUE_CAP,
      work_mem: None,
      spill_dir: None,
      residual: None,
      build: build.clone(),
      probe: probe.clone(),
    };
    {
      let mut ctx =
        TestCtx::new_in(TimeoutBudget::empty()).with_parallel(Rc::clone(&client0));
      let mut limited = build_exec(&cfg);
      let first_chunk = limited.next_chunk(&mut ctx).await?;
      assert!(first_chunk.is_some());
    }
    let mut ctx = TestCtx::new_in(TimeoutBudget::empty()).with_parallel(client0);
    let mut retry = build_exec(&cfg);
    let mut rows = Vec::new();
    while let Some(chunk) = retry.next_chunk(&mut ctx).await? {
      rows.extend(chunk.row_iter());
    }
    rows.sort_by_key(|row| row.iter().map(datum_text).collect::<Vec<_>>());
    assert_eq!(rows, local);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
