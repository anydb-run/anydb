//! Parallel hash join Grace state regression migrated from inline module.

use std::{
  cell::Cell,
  env,
  error::Error as StdError,
  fs, process,
  rc::Rc,
  result::Result as StdResult,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_base::{OwnedDatum, TimeoutBudget};
use anydb_exec::{
  ChunkRowsExec, DataRow, Error, ExecContext, HashJoinExec, JoinKind, PhysExec, RowChunkSource,
  ScalarExpr, ScanExec, ValuesExec,
  parallel::{PARALLEL_QUEUE_CAP, ParallelClient, ParallelEndpoint, spawn_worker},
};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use hio::Runtime;

type TestCtx = ExecContext<PgDialect, NoSysView, ScopedMemKvStore>;

fn test_row(key: i64, value: i64) -> Vec<OwnedDatum> {
  vec![OwnedDatum::Int8(key), OwnedDatum::Int8(value)]
}

fn sort_rows(row_li: &mut [DataRow]) {
  row_li.sort_by_key(|row| format!("{row:?}"));
}

async fn collect_rows(
  exec: &mut PhysExec<ScopedMemKvStore>,
  ctx: &mut TestCtx,
) -> StdResult<Vec<DataRow>, Box<dyn StdError>> {
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(ctx).await? {
    out.extend(chunk.row_iter());
  }
  Ok(out)
}

fn three_core_clients()
-> StdResult<(Rc<ParallelClient>, ParallelClient, ParallelClient), Box<dyn StdError>> {
  let mut endpoints = ParallelEndpoint::build(3, PARALLEL_QUEUE_CAP);
  let e2 = endpoints.pop().ok_or("missing endpoint 2")?;
  let e1 = endpoints.pop().ok_or("missing endpoint 1")?;
  let e0 = endpoints.pop().ok_or("missing endpoint 0")?;
  let (client0, worker0) = e0.split();
  let (client1, worker1) = e1.split();
  let (client2, worker2) = e2.split();
  spawn_worker(worker0);
  spawn_worker(worker1);
  spawn_worker(worker2);
  Ok((Rc::new(client0), client1, client2))
}

#[test]
fn parallel_broadcast_full_join_tracks_matched_build_rows() -> StdResult<(), Box<dyn StdError>> {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let schema = vec![SqlType::Int8, SqlType::Int8];
    let build_rows = vec![
      test_row(1, 10),
      test_row(2, 20),
      test_row(3, 30),
      test_row(9, 90),
    ];
    let probe_rows: Vec<DataRow> = (0..300_i64).map(|i| test_row(i % 5, i)).collect();
    let make_join = || -> PhysExec<ScopedMemKvStore> {
      PhysExec::HashJoin(Box::new(HashJoinExec::new(
        Box::new(PhysExec::Values(ValuesExec::new(
          schema.clone(),
          build_rows.clone(),
        ))),
        Box::new(PhysExec::Values(ValuesExec::new(
          schema.clone(),
          probe_rows.clone(),
        ))),
        vec![ScalarExpr::Col(0)],
        vec![ScalarExpr::Col(0)],
        JoinKind::Full,
        vec![SqlType::Int8; 4],
      )))
    };
    let mut local_join = make_join();
    let mut local_ctx = TestCtx::new_in(TimeoutBudget::empty());
    let mut expected = collect_rows(&mut local_join, &mut local_ctx).await?;
    sort_rows(&mut expected);

    let (client0, client1, client2) = three_core_clients()?;
    let mut par_join = make_join();
    let mut par_ctx = TestCtx::new_in(TimeoutBudget::empty()).with_parallel(Rc::clone(&client0));
    let mut actual = collect_rows(&mut par_join, &mut par_ctx).await?;
    sort_rows(&mut actual);
    assert_eq!(actual, expected);
    drop((client1, client2));
    Ok(())
  }))
}

#[test]
fn parallel_partition_full_grace_spill_completes_cleanly() -> StdResult<(), Box<dyn StdError>> {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let nanos = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map(|d| d.as_nanos())
      .unwrap_or_default();
    let dir = env::temp_dir().join(format!(
      "anydb-parallel-grace-part-{}-{nanos}",
      process::id()
    ));
    fs::create_dir_all(&dir)?;
    let schema = vec![SqlType::Int8, SqlType::Int8];
    let build_rows: Vec<DataRow> = (0..800_i64).map(|i| test_row(i % 80, i)).collect();
    let probe_rows: Vec<DataRow> = (0..320_i64).map(|i| test_row(i % 70, 1000 + i)).collect();
    let make_join = || -> PhysExec<ScopedMemKvStore> {
      PhysExec::HashJoin(Box::new(HashJoinExec::new(
        Box::new(PhysExec::Values(ValuesExec::new(
          schema.clone(),
          build_rows.clone(),
        ))),
        Box::new(PhysExec::Values(ValuesExec::new(
          schema.clone(),
          probe_rows.clone(),
        ))),
        vec![ScalarExpr::Col(0)],
        vec![ScalarExpr::Col(0)],
        JoinKind::Full,
        vec![SqlType::Int8; 4],
      )))
    };
    let mut local_join = make_join();
    let mut local_ctx = TestCtx::new_in(TimeoutBudget::empty());
    let mut expected = collect_rows(&mut local_join, &mut local_ctx).await?;
    sort_rows(&mut expected);

    let (client0, client1, client2) = three_core_clients()?;
    let mut par_join = make_join();
    let mut par_ctx = TestCtx::new_in(TimeoutBudget::empty())
      .with_work_mem(2048)
      .with_spill_dir(dir.clone())
      .with_parallel(Rc::clone(&client0));
    let mut actual = collect_rows(&mut par_join, &mut par_ctx).await?;
    sort_rows(&mut actual);
    assert_eq!(actual, expected);
    for _ in 0..64 {
      if fs::read_dir(&dir)?.next().is_none() {
        break;
      }
      hio::yield_now().await;
    }
    assert_eq!(
      fs::read_dir(&dir)?.count(),
      0,
      "spill directory must be clean after completion"
    );
    let _ = fs::remove_dir_all(dir);
    drop((client1, client2));
    Ok(())
  }))
}

struct CountingChunkSource {
  row_li: Vec<DataRow>,
  sent: bool,
  next_cnt: Rc<Cell<usize>>,
  reset_cnt: Rc<Cell<usize>>,
}

impl RowChunkSource for CountingChunkSource {
  fn next_chunk(&mut self) -> Result<Option<Vec<DataRow>>, Error> {
    self.next_cnt.set(self.next_cnt.get() + 1);
    if self.sent {
      return Ok(None);
    }
    self.sent = true;
    Ok(Some(self.row_li.clone()))
  }

  fn reset(&mut self) {
    self.reset_cnt.set(self.reset_cnt.get() + 1);
    self.sent = false;
  }
}

#[test]
fn parallel_fallback_preserves_single_scan_without_reset_and_tracks_bitmap_tails()
-> StdResult<(), Box<dyn StdError>> {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let mut endpoints = ParallelEndpoint::build(2, PARALLEL_QUEUE_CAP);
    let (client0, _worker0) = endpoints.remove(0).split();
    let mut ctx = TestCtx::new_in(TimeoutBudget::empty()).with_parallel(Rc::new(client0));
    let build_next = Rc::new(Cell::new(0));
    let build_reset = Rc::new(Cell::new(0));
    let probe_next = Rc::new(Cell::new(0));
    let probe_reset = Rc::new(Cell::new(0));
    let schema = vec![SqlType::Int8, SqlType::Int8];
    let build_src = CountingChunkSource {
      row_li: vec![test_row(1, 10), test_row(2, 20), test_row(3, 30)],
      sent: false,
      next_cnt: Rc::clone(&build_next),
      reset_cnt: Rc::clone(&build_reset),
    };
    let probe_src = CountingChunkSource {
      row_li: vec![test_row(2, 200), test_row(4, 400)],
      sent: false,
      next_cnt: Rc::clone(&probe_next),
      reset_cnt: Rc::clone(&probe_reset),
    };
    let build = Box::new(PhysExec::Scan(Box::new(ScanExec::Chunk(
      ChunkRowsExec::new(schema.clone(), Box::new(build_src)),
    ))));
    let probe = Box::new(PhysExec::Scan(Box::new(ScanExec::Chunk(
      ChunkRowsExec::new(schema, Box::new(probe_src)),
    ))));
    let mut join = PhysExec::HashJoin(Box::new(HashJoinExec::new(
      build,
      probe,
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Full,
      vec![SqlType::Int8; 4],
    )));
    let mut rows = Vec::new();
    while let Some(chunk) = join.next_chunk(&mut ctx).await? {
      for r in 0..chunk.row_len() {
        rows.push(chunk.row(r).ok_or("missing row")?);
      }
    }
    rows.sort_by_key(|row| format!("{row:?}"));
    let mut expected = vec![
      vec![
        OwnedDatum::Int8(2),
        OwnedDatum::Int8(200),
        OwnedDatum::Int8(2),
        OwnedDatum::Int8(20),
      ],
      vec![
        OwnedDatum::Int8(4),
        OwnedDatum::Int8(400),
        OwnedDatum::Null,
        OwnedDatum::Null,
      ],
      vec![
        OwnedDatum::Null,
        OwnedDatum::Null,
        OwnedDatum::Int8(1),
        OwnedDatum::Int8(10),
      ],
      vec![
        OwnedDatum::Null,
        OwnedDatum::Null,
        OwnedDatum::Int8(3),
        OwnedDatum::Int8(30),
      ],
    ];
    expected.sort_by_key(|row| format!("{row:?}"));
    assert_eq!(rows, expected);
    assert_eq!(build_reset.get(), 0);
    assert_eq!(probe_reset.get(), 0);
    assert_eq!(build_next.get(), 2);
    assert_eq!(probe_next.get(), 2);
    Ok(())
  }))
}
