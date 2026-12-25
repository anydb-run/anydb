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

use anydb_base::{OwnedDatum, SqlType, TimeoutBudget};
use anydb_exec::{
  ChunkRowsExec, DataChunk, DataRow, Error, ExecContext, HashJoinExec, JoinKind, PhysExec,
  RemoteJoinConfig, RowChunkSource, ScalarExpr, ScanExec,
  parallel::{PARALLEL_QUEUE_CAP, ParallelEndpoint},
};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_sql_dialect::{NoSysView, PgDialect};

type TestCtx = ExecContext<PgDialect, NoSysView, ScopedMemKvStore>;

fn test_row(key: i64, value: i64) -> Vec<OwnedDatum> {
  vec![OwnedDatum::Int8(key), OwnedDatum::Int8(value)]
}

#[test]
fn broadcast_full_grace_marks_global_matched_bits() -> StdResult<(), Box<dyn StdError>> {
  let rt = hio::Runtime::new()?;
  rt.block_on(async {
    let nanos = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map(|d| d.as_nanos())
      .unwrap_or_default();
    let dir = env::temp_dir().join(format!("anydb-parallel-grace-{}-{nanos}", process::id()));
    fs::create_dir_all(&dir)?;
    let mut ctx = TestCtx::new_in(TimeoutBudget::empty()).with_spill_dir(dir.clone());
    let config = RemoteJoinConfig {
      build_ty: vec![SqlType::Int8, SqlType::Int8],
      probe_ty: vec![SqlType::Int8, SqlType::Int8],
      build_key_li: vec![ScalarExpr::Col(0)],
      probe_key_li: vec![ScalarExpr::Col(0)],
      kind: JoinKind::Full,
      out_ty: vec![SqlType::Int8; 4],
      residual: None,
      collation_is_binary: true,
      budget: 1,
      build_out_col_li: None,
      suppress_unmatched_build: true,
    };
    let mut join = HashJoinExec::<ScopedMemKvStore>::remote_new(config);
    join.remote_begin()?;
    let build = DataChunk::from_owned_row_li(
      vec![SqlType::Int8, SqlType::Int8],
      vec![test_row(1, 10), test_row(2, 20)],
    )?;
    join.remote_build_chunk(build, &mut ctx).await?;
    join.remote_build_finish(&mut ctx).await?;
    let probe =
      DataChunk::from_owned_row_li(vec![SqlType::Int8, SqlType::Int8], vec![test_row(1, 100)])?;
    join.remote_probe_begin(probe, &mut ctx).await?;
    assert!(fs::read_dir(&dir)?.next().is_some());
    let mut out_rows = Vec::new();
    while let Some(chunk) = join.remote_probe_next(&mut ctx).await? {
      for r in 0..chunk.row_len() {
        out_rows.push(chunk.row(r).ok_or("missing row")?);
      }
    }
    join.remote_probe_finish_start(&mut ctx).await?;
    while let Some(chunk) = join.remote_probe_finish_next(&mut ctx).await? {
      for r in 0..chunk.row_len() {
        out_rows.push(chunk.row(r).ok_or("missing row")?);
      }
    }
    assert_eq!(
      out_rows,
      vec![vec![
        OwnedDatum::Int8(1),
        OwnedDatum::Int8(100),
        OwnedDatum::Int8(1),
        OwnedDatum::Int8(10),
      ]]
    );
    let bits = join.remote_matched_bits();
    assert_eq!(bits.first().copied().unwrap_or(0) & 0b11, 0b01);
    let _ = fs::remove_dir_all(dir);
    Ok(())
  })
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
  let rt = hio::Runtime::new()?;
  rt.block_on(async {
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
  })
}
