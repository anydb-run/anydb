//! r36b02: broadcast RIGHT/FULL joins must send matched bits after Grace probe finish.

use std::{
  env, error, fs,
  path::PathBuf,
  process, rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_base::{OwnedDatum, SqlType, TimeoutBudget};
use anydb_exec::{
  DataRow, ExecContext, HashJoinExec, JoinKind, PhysExec, ScalarExpr, ValuesExec, datum_text,
  parallel::{PARALLEL_QUEUE_CAP, ParallelEndpoint, spawn_worker},
};
use anydb_kv_mock::spi::ScopedMemKvStore;
use anydb_sql_dialect::{NoSysView, PgDialect};
use hio::Runtime;

type TestResult = Result<(), Box<dyn error::Error>>;
type TestCtx = ExecContext<PgDialect, NoSysView, ScopedMemKvStore>;

struct TempDir(PathBuf);

impl TempDir {
  fn new(tag: &str) -> Result<Self, Box<dyn error::Error>> {
    let nanos = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map(|d| d.as_nanos())
      .unwrap_or_default();
    let path = env::temp_dir().join(format!("anydb-r36b02-{tag}-{}-{nanos}", process::id()));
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

fn rows(pairs: &[(i64, i64)]) -> Box<PhysExec<ScopedMemKvStore>> {
  let row_li: Vec<DataRow> = pairs
    .iter()
    .map(|&(k, v)| vec![OwnedDatum::Int8(k), OwnedDatum::Int8(v)])
    .collect();
  value_exec(vec![SqlType::Int8, SqlType::Int8], row_li)
}

fn build_join(
  kind: JoinKind,
  build: &[(i64, i64)],
  probe: &[(i64, i64)],
  work_mem: usize,
) -> PhysExec<ScopedMemKvStore> {
  let join = HashJoinExec::new(
    rows(build),
    rows(probe),
    vec![ScalarExpr::Col(0)],
    vec![ScalarExpr::Col(0)],
    kind,
    vec![SqlType::Int8; 4],
  )
  .with_work_mem(work_mem);
  PhysExec::HashJoin(Box::new(join))
}

async fn run_local(
  kind: JoinKind,
  build: &[(i64, i64)],
  probe: &[(i64, i64)],
  work_mem: usize,
  spill_dir: Option<PathBuf>,
) -> Result<Vec<DataRow>, Box<dyn error::Error>> {
  let mut exec = build_join(kind, build, probe, work_mem);
  let mut ctx = TestCtx::new_in(TimeoutBudget::empty());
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

async fn run_parallel(
  kind: JoinKind,
  build: &[(i64, i64)],
  probe: &[(i64, i64)],
  work_mem: usize,
  spill_dir: PathBuf,
) -> Result<Vec<DataRow>, Box<dyn error::Error>> {
  let mut endpoint_li = ParallelEndpoint::build(2, PARALLEL_QUEUE_CAP);
  let first = endpoint_li.pop().ok_or("missing first endpoint")?;
  let (client0, worker0) = first.split();
  spawn_worker(worker0);
  let mut clients = Vec::new();
  for endpoint in endpoint_li {
    let (client, worker) = endpoint.split();
    spawn_worker(worker);
    clients.push(client);
  }
  let mut ctx = TestCtx::new_in(TimeoutBudget::empty())
    .with_parallel(Rc::new(client0))
    .with_spill_dir(spill_dir);
  let mut exec = build_join(kind, build, probe, work_mem);
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
    out.extend(chunk.row_iter());
  }
  sort_rows(&mut out);
  drop(clients);
  Ok(out)
}

fn sort_rows(out: &mut [DataRow]) {
  out.sort_by_key(|row| row.iter().map(datum_text).collect::<Vec<_>>());
}

#[test]
fn broadcast_right_and_full_grace_spill_matches_local() -> TestResult {
  let spill = TempDir::new("grace")?;
  type Case = (&'static str, Vec<(i64, i64)>, Vec<(i64, i64)>);
  let cases: Vec<Case> = vec![
    ("empty", vec![(1, 10)], vec![(2, 200), (3, 300)]),
    ("partial", vec![(1, 10)], vec![(1, 100), (2, 200)]),
    ("full", vec![(1, 10)], vec![(1, 100), (1, 101)]),
  ];
  let rt = Runtime::new()?;
  rt.block_on(async {
    for kind in [JoinKind::Right, JoinKind::Full] {
      for (name, build, probe) in &cases {
        // Extra unmatched probe rows keep the join above PARALLEL_MIN_ROWS
        // while local and cross-core runs consume the same input.
        let mut probe = probe.clone();
        probe.extend((0..254).map(|idx| (10_000 + idx, idx)));
        for work_mem in [1_024, 1_280, 1_344, 1_408, 1_536, 2_048, 4_096] {
          let expected = run_local(
            kind,
            build,
            &probe,
            work_mem,
            Some(spill.0.clone()),
          )
          .await?;
          let actual = run_parallel(kind, build, &probe, work_mem, spill.0.clone()).await?;
          assert_eq!(
            actual, expected,
            "kind={kind:?} case={name} work_mem={work_mem}"
          );
        }
      }
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
