#![recursion_limit = "256"]

use std::{
  env, error, fs,
  iter::once,
  path::PathBuf,
  process,
  time::{Duration, SystemTime, UNIX_EPOCH},
};

use anydb_base::{
  MemLevel, MemTracker, OwnedDatum, SQLSTATE_OUT_OF_MEMORY, SqlType, TimeoutBudget,
};
use anydb_exec::{
  AggSpec, AggregateExec, ChunkRowsExec, DataChunk, DataRow, DistinctExec, Error, ExecContext,
  HashJoinExec, HioSpillDevice, JoinKind, MAX_MERGE_FANIN, PhysExec, Predicate, RowChunkSource,
  RunFilterKind, ScalarExpr, ScanExec, SetOpExec, SortKeySpec, SortedExec, SpillBackend,
  SpillManager, SpillRunReader, ValuesExec, WindowExec, WindowFuncSpec, WindowSpec,
};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_plan::AggFunc;
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_sql_ir::{NullOrder, SetOpKind, SortDir};
use hio::Runtime;

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

struct TempDir(PathBuf);

impl TempDir {
  fn new(tag: &str) -> TestResult<Self> {
    let nanos = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map(|d| d.as_nanos())
      .unwrap_or_default();
    let path = env::temp_dir().join(format!("anydb-r18m3-{tag}-{}-{nanos}", process::id()));
    fs::create_dir_all(&path)?;
    Ok(Self(path))
  }

  fn spill(&self, work_mem: usize) -> SpillManager<SpillBackend> {
    SpillManager::new(SpillBackend::Hio(HioSpillDevice::new(&self.0)), work_mem)
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn value_exec(schema: Vec<SqlType>, row_li: Vec<DataRow>) -> Box<PhysExec<ScopedMemKvStore>> {
  Box::new(PhysExec::Values(ValuesExec::new(schema, row_li)))
}

struct OneRowChunkSource {
  row_li: Vec<DataRow>,
  idx: usize,
}

impl RowChunkSource for OneRowChunkSource {
  fn next_chunk(&mut self) -> Result<Option<Vec<DataRow>>, Error> {
    let Some(row) = self.row_li.get(self.idx).cloned() else {
      return Ok(None);
    };
    self.idx = self.idx.saturating_add(1);
    Ok(Some(vec![row]))
  }

  fn reset(&mut self) {
    self.idx = 0;
  }
}

async fn collect(
  exec: &mut PhysExec<ScopedMemKvStore>,
  ctx: &mut ExecContext<PgDialect, NoSysView, ScopedMemKvStore>,
) -> Result<Vec<DataRow>, Error> {
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(ctx).await? {
    for row in 0..chunk.row_len() {
      if let Some(data) = chunk.row(row) {
        out.push(data);
      }
    }
  }
  Ok(out)
}

#[test]
fn work_mem_exceeded_maps_to_sqlstate_53200() {
  assert_eq!(Error::WorkMemExceeded.sqlstate(), SQLSTATE_OUT_OF_MEMORY);
}

#[test]
fn spill_run_reader_decodes_columnar_chunks_across_blocks() -> TestResult {
  let dir = TempDir::new("reader")?;
  let rt = Runtime::new()?;
  rt.block_on(async {
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
    let mut manager = dir.spill(1024);
    let schema = vec![SqlType::Int8, SqlType::Text];
    let row_cnt = 2_300usize;
    let row_li: Vec<DataRow> = (0..row_cnt)
      .map(|i| {
        vec![
          OwnedDatum::Int8(i as i64),
          OwnedDatum::Text(format!("row-{i}").into()),
        ]
      })
      .collect();
    let chunk = DataChunk::from_row_iter(schema.clone(), row_li)?;
    let id = manager
      .write_run(0, &chunk, RunFilterKind::None, &mut ctx)
      .await?;
    let mut reader = SpillRunReader::open(&manager, id, &schema, None, &mut ctx)
      .await?
      .ok_or("missing reader")?;
    let mut got = 0usize;
    while let Some(batch) = reader.next_chunk(&mut ctx).await? {
      for r in 0..batch.row_len() {
        assert_eq!(batch.owned(r, 0), Some(OwnedDatum::Int8((got + r) as i64)));
        assert_eq!(
          batch.owned(r, 1),
          Some(OwnedDatum::Text(format!("row-{}", got + r).into()))
        );
      }
      got += batch.row_len();
    }
    assert_eq!(got, row_cnt);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn grace_spill_keeps_all_previously_resident_chunks() -> TestResult {
  let dir = TempDir::new("hj-transition")?;
  Runtime::new()?.block_on(async {
    const BUDGET: usize = 32 * 1024;
    for spill in [false, true] {
      let mut ctx = ExecContext::new(TimeoutBudget::empty()).with_work_mem(BUDGET);
      // The first two chunks fit together. Only the third forces a Grace transition.
      let mut row_li = vec![
        vec![OwnedDatum::Int8(1), OwnedDatum::Text("a".into())],
        vec![OwnedDatum::Int8(2), OwnedDatum::Text("b".into())],
      ];
      if spill {
        row_li.push(vec![
          OwnedDatum::Int8(3),
          OwnedDatum::Text("x".repeat(BUDGET + 1).into()),
        ]);
      }
      let source = OneRowChunkSource { row_li, idx: 0 };
      let build = Box::new(PhysExec::Scan(Box::new(ScanExec::Chunk(
        ChunkRowsExec::new(vec![SqlType::Int8, SqlType::Text], Box::new(source)),
      ))));
      let probe = (1..=3).map(|key| vec![OwnedDatum::Int8(key)]).collect();
      let join = HashJoinExec::new(
        build,
        value_exec(vec![SqlType::Int8], probe),
        vec![ScalarExpr::Col(0)],
        vec![ScalarExpr::Col(0)],
        JoinKind::Inner,
        vec![SqlType::Int8, SqlType::Int8, SqlType::Text],
      )
      .with_work_mem(BUDGET)
      .with_spill(dir.spill(BUDGET))
      .with_probe_spill(dir.spill(BUDGET));
      let mut exec = PhysExec::HashJoin(Box::new(join));
      let out = collect(&mut exec, &mut ctx).await?;
      let mut key_li = Vec::new();
      for row in out {
        let [OwnedDatum::Int8(probe), OwnedDatum::Int8(build), _] = row.as_slice() else {
          return Err("unexpected join output".into());
        };
        assert_eq!(probe, build);
        key_li.push(*build);
      }
      key_li.sort_unstable();
      let expected: &[i64] = if spill { &[1, 2, 3] } else { &[1, 2] };
      assert_eq!(key_li, expected);
    }
    Ok::<(), Box<dyn error::Error>>(())
  })
}

#[test]
fn hash_join_high_compression_partition_falls_back_cleanly() -> TestResult {
  let dir = TempDir::new("hj-compress")?;
  let rt = Runtime::new()?;
  rt.block_on(async {
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty())
        .with_work_mem(4 * 1024);
    let payload = "A".repeat(256);
    let build_row_li: Vec<DataRow> = (0..120)
      .map(|i| {
        vec![
          OwnedDatum::Int8(i % 4),
          OwnedDatum::Text(payload.clone().into()),
        ]
      })
      .collect();
    let probe_row_li: Vec<DataRow> = (0..4).map(|i| vec![OwnedDatum::Int8(i)]).collect();
    let mut exec = PhysExec::HashJoin(Box::new(
      HashJoinExec::new(
        value_exec(vec![SqlType::Int8, SqlType::Text], build_row_li),
        value_exec(vec![SqlType::Int8], probe_row_li),
        vec![ScalarExpr::Col(0)],
        vec![ScalarExpr::Col(0)],
        JoinKind::Inner,
        vec![SqlType::Int8, SqlType::Int8, SqlType::Text],
      )
      .with_work_mem(4 * 1024)
      .with_spill(dir.spill(4 * 1024))
      .with_probe_spill(dir.spill(4 * 1024)),
    ));
    let out = collect(&mut exec, &mut ctx).await?;
    assert_eq!(out.len(), 120);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn sort_multi_level_merge_exceeding_max_fanin() -> TestResult {
  let dir = TempDir::new("sort-fanin")?;
  let rt = Runtime::new()?;
  rt.block_on(async {
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty())
        .with_work_mem(1)
        .with_spill_dir(dir.0.clone());
    // Emit `MAX_MERGE_FANIN + 36` single-row chunks with `work_mem = 1` so every
    // batch spills as its own run, forcing multi-level merge passes.
    let run_cnt = MAX_MERGE_FANIN + 36;
    let row_li: Vec<DataRow> = (0..run_cnt)
      .rev()
      .map(|i| vec![OwnedDatum::Int8(i as i64)])
      .collect();
    let source = OneRowChunkSource { row_li, idx: 0 };
    let input = Box::new(PhysExec::Scan(Box::new(ScanExec::Chunk(
      ChunkRowsExec::new(vec![SqlType::Int8], Box::new(source)),
    ))));
    let mut sort_exec = PhysExec::Sort(Box::new(
      SortedExec::new(
        input,
        vec![SqlType::Int8],
        vec![SortKeySpec {
          col: 0,
          dir: SortDir::Asc,
          null_order: NullOrder::First,
        }],
      )
      .with_work_mem(1)
      .with_spill(dir.spill(1)),
    ));
    let sorted = collect(&mut sort_exec, &mut ctx).await?;
    assert_eq!(sorted.len(), run_cnt);
    for (idx, row) in sorted.iter().enumerate() {
      assert_eq!(row[0], OwnedDatum::Int8(idx as i64));
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn sort_equal_keys_keep_run_order_across_passes() -> TestResult {
  let dir = TempDir::new("sort-stable")?;
  let rt = Runtime::new()?;
  rt.block_on(async {
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty())
        .with_work_mem(1)
        .with_spill_dir(dir.0.clone());
    let mut row_li: Vec<DataRow> = (0..(2 * MAX_MERGE_FANIN + 5) as i64)
      .map(|i| vec![OwnedDatum::Int8(i % 3), OwnedDatum::Int8(i)])
      .collect();
    let schema = vec![SqlType::Int8, SqlType::Int8];
    let source = OneRowChunkSource {
      row_li: row_li.clone(),
      idx: 0,
    };
    let input = Box::new(PhysExec::Scan(Box::new(ScanExec::Chunk(
      ChunkRowsExec::new(schema.clone(), Box::new(source)),
    ))));
    let mut exec = PhysExec::Sort(Box::new(
      SortedExec::new(input, schema, vec![SortKeySpec::desc(0)])
        .with_work_mem(1)
        .with_spill(dir.spill(1)),
    ));
    row_li.sort_by_key(|row| match row[0] {
      OwnedDatum::Int8(key) => -key,
      _ => unreachable!(),
    });
    assert_eq!(collect(&mut exec, &mut ctx).await?, row_li);
    exec.reset()?;
    assert_eq!(collect(&mut exec, &mut ctx).await?, row_li);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn distinct_corrected_accounting_spills_under_tight_budget() -> TestResult {
  let dir = TempDir::new("distinct-spill")?;
  let rt = Runtime::new()?;
  rt.block_on(async {
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty())
        .with_work_mem(4_096);
    let mut row_li = Vec::new();
    for i in 0..200 {
      row_li.push(vec![OwnedDatum::Int8(i)]);
      row_li.push(vec![OwnedDatum::Int8(i)]);
    }
    let mut exec = PhysExec::Distinct(Box::new(
      DistinctExec::new(
        value_exec(vec![SqlType::Int8], row_li),
        vec![SqlType::Int8],
        vec![0],
      )
      .with_work_mem(2_048)
      .with_spill(dir.spill(2_048)),
    ));
    let out = collect(&mut exec, &mut ctx).await?;
    assert_eq!(out.len(), 200);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn window_and_setop_reject_with_53200_and_release_query_tracker() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let tracker = ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::fresh_query_tracker(256);
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty())
        .with_work_mem(1_024)
        .with_query_tracker(tracker.clone());
    let rows: Vec<DataRow> = (0..100)
      .map(|i| {
        vec![
          OwnedDatum::Int8(i),
          OwnedDatum::Text("payload".repeat(4).into()),
        ]
      })
      .collect();
    let spec = WindowSpec {
      partition_col_li: Vec::new(),
      order_key_li: vec![SortKeySpec {
        col: 0,
        dir: SortDir::Asc,
        null_order: NullOrder::First,
      }],
      func: WindowFuncSpec::RowNumber,
      frame: None,
      filter: None,
    };
    let mut win_exec = PhysExec::Window(Box::new(WindowExec::new(
      value_exec(vec![SqlType::Int8, SqlType::Text], rows.clone()),
      vec![spec],
      2,
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
    )));
    let err = collect(&mut win_exec, &mut ctx).await.unwrap_err();
    assert_eq!(err.sqlstate(), SQLSTATE_OUT_OF_MEMORY);
    assert_eq!(tracker.used(), 0);

    let mut set_exec = PhysExec::SetOp(Box::new(SetOpExec::new(
      value_exec(vec![SqlType::Int8, SqlType::Text], rows.clone()),
      value_exec(vec![SqlType::Int8, SqlType::Text], rows),
      SetOpKind::Union,
      false,
      vec![SqlType::Int8, SqlType::Text],
    )));
    let err = collect(&mut set_exec, &mut ctx).await.unwrap_err();
    assert_eq!(err.sqlstate(), SQLSTATE_OUT_OF_MEMORY);
    assert_eq!(tracker.used(), 0);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn aggregate_rejects_oversized_single_group_at_max_depth() -> TestResult {
  let dir = TempDir::new("agg-oom")?;
  let rt = Runtime::new()?;
  rt.block_on(async {
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty())
        .with_work_mem(512);
    let rows: Vec<DataRow> = (0..100)
      .map(|i| {
        vec![
          OwnedDatum::Int8(1),
          OwnedDatum::Text(format!("val-{i}-{}", "x".repeat(32)).into()),
        ]
      })
      .collect();
    let mut agg_spec = AggSpec::new(AggFunc::StringAgg, Some(ScalarExpr::Col(1)));
    agg_spec.delim = Some(ScalarExpr::Const(OwnedDatum::Text(",".into())));
    let mut exec = PhysExec::Aggregate(Box::new(
      AggregateExec::new(
        value_exec(vec![SqlType::Int8, SqlType::Text], rows),
        vec![0],
        Vec::new(),
        vec![agg_spec],
        vec![SqlType::Int8, SqlType::Text],
      )
      .with_work_mem(512)
      .with_spill(dir.spill(512)),
    ));
    let err = collect(&mut exec, &mut ctx).await.unwrap_err();
    assert_eq!(err.sqlstate(), SQLSTATE_OUT_OF_MEMORY);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn aggregate_spill_repartitions_oversized_multigroup_seed() -> TestResult {
  let dir = TempDir::new("agg-seed")?;
  let rt = Runtime::new()?;
  rt.block_on(async {
    let row_li: Vec<DataRow> = (0..64_i64)
      .flat_map(|group| {
        (0..12_i64).map(move |row| {
          vec![
            OwnedDatum::Int8(group),
            OwnedDatum::Text(format!("g{group}-r{row}-{}", "x".repeat(30)).into()),
          ]
        })
      })
      .collect();
    let mut agg_spec = AggSpec::new(AggFunc::StringAgg, Some(ScalarExpr::Col(1)));
    agg_spec.delim = Some(ScalarExpr::Const(OwnedDatum::Text(",".into())));
    let schema = vec![SqlType::Int8, SqlType::Text];
    let out_ty = vec![SqlType::Int8, SqlType::Text];

    let mut mem_ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty())
        .with_work_mem(16 * 1024 * 1024);
    let mut mem_exec = PhysExec::Aggregate(Box::new(AggregateExec::new(
      value_exec(schema.clone(), row_li.clone()),
      vec![0],
      Vec::new(),
      vec![agg_spec.clone()],
      out_ty.clone(),
    )));
    let mut expected = collect(&mut mem_exec, &mut mem_ctx).await?;

    let mut spill_ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty())
        .with_work_mem(4_096)
        .with_spill_dir(dir.0.clone());
    let mut spill_exec = PhysExec::Aggregate(Box::new(
      AggregateExec::new(
        value_exec(schema, row_li),
        vec![0],
        Vec::new(),
        vec![agg_spec],
        out_ty,
      )
      .with_work_mem(4_096)
      .with_spill(dir.spill(4_096)),
    ));
    let mut got = collect(&mut spill_exec, &mut spill_ctx).await?;
    expected.sort_by_key(|row| format!("{:?}", row[0]));
    got.sort_by_key(|row| format!("{:?}", row[0]));
    assert_eq!(got, expected);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn hash_join_grace_recursive_salted_split_and_skew_fallback_match_exact_results() -> TestResult {
  let dir = TempDir::new("hj-recursive")?;
  let rt = Runtime::new()?;
  rt.block_on(async {
    const BUDGET: usize = 2048;
    let payload = "p".repeat(120);
    let build_rows: Vec<DataRow> = (0..320_i64)
      .map(|k| {
        vec![
          OwnedDatum::Int8(k),
          OwnedDatum::Text(payload.clone().into()),
        ]
      })
      .collect();
    let probe_rows: Vec<DataRow> = (160..420_i64)
      .map(|k| {
        vec![
          OwnedDatum::Int8(k),
          OwnedDatum::Text(payload.clone().into()),
        ]
      })
      .collect();
    let schema = vec![SqlType::Int8, SqlType::Text];
    let out_ty = vec![SqlType::Int8, SqlType::Text, SqlType::Int8, SqlType::Text];

    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty())
        .with_work_mem(BUDGET)
        .with_spill_dir(dir.0.clone());
    let join = HashJoinExec::new(
      value_exec(schema.clone(), build_rows),
      value_exec(schema.clone(), probe_rows),
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Full,
      out_ty.clone(),
    )
    .with_work_mem(BUDGET)
    .with_spill(dir.spill(BUDGET))
    .with_probe_spill(dir.spill(BUDGET));
    let mut exec = PhysExec::HashJoin(Box::new(join));
    let out = collect(&mut exec, &mut ctx).await?;
    let matched_cnt = out
      .iter()
      .filter(|r| !r[0].is_null() && !r[2].is_null())
      .count();
    let left_only_cnt = out
      .iter()
      .filter(|r| !r[0].is_null() && r[2].is_null())
      .count();
    let right_only_cnt = out
      .iter()
      .filter(|r| r[0].is_null() && !r[2].is_null())
      .count();
    assert_eq!(matched_cnt, 160);
    assert_eq!(left_only_cnt, 100);
    assert_eq!(right_only_cnt, 160);

    // Extreme skew: >95% identical duplicate key hits the skew guard and still produces exact output.
    let mut skew_build = vec![
      vec![
        OwnedDatum::Int8(7),
        OwnedDatum::Text(payload.clone().into())
      ];
      100
    ];
    skew_build.push(vec![
      OwnedDatum::Int8(8),
      OwnedDatum::Text(payload.clone().into()),
    ]);
    let mut skew_probe = vec![
      vec![
        OwnedDatum::Int8(7),
        OwnedDatum::Text(payload.clone().into())
      ];
      10
    ];
    skew_probe.push(vec![OwnedDatum::Int8(8), OwnedDatum::Text(payload.into())]);
    let skew_join = HashJoinExec::new(
      value_exec(schema.clone(), skew_build),
      value_exec(schema, skew_probe),
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Inner,
      out_ty,
    )
    .with_work_mem(BUDGET)
    .with_spill(dir.spill(BUDGET))
    .with_probe_spill(dir.spill(BUDGET));
    let mut skew_exec = PhysExec::HashJoin(Box::new(skew_join));
    let skew_out = collect(&mut skew_exec, &mut ctx).await?;
    assert_eq!(skew_out.len(), 100 * 10 + 1);
    Ok::<(), Box<dyn error::Error>>(())
  })
}

#[test]
fn hash_join_grace_anti_null_aware_exact_with_and_without_build_nulls() -> TestResult {
  let dir = TempDir::new("hj-anti-null")?;
  let rt = Runtime::new()?;
  rt.block_on(async {
    const BUDGET: usize = 512;
    let schema1 = vec![SqlType::Int8, SqlType::Text];
    let pad = "n".repeat(96);

    // Build side has NULL -> every single-key NOT IN probe row is excluded (UNKNOWN/FALSE).
    let build_with_null: Vec<DataRow> = (0..30_i64)
      .map(|k| vec![OwnedDatum::Int8(k), OwnedDatum::Text(pad.clone().into())])
      .chain(once(vec![
        OwnedDatum::Null,
        OwnedDatum::Text(pad.clone().into()),
      ]))
      .collect();
    let probe1: Vec<DataRow> = (25..45_i64)
      .map(|k| vec![OwnedDatum::Int8(k), OwnedDatum::Text(pad.clone().into())])
      .chain(once(vec![
        OwnedDatum::Null,
        OwnedDatum::Text(pad.clone().into()),
      ]))
      .collect();
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty())
        .with_work_mem(BUDGET)
        .with_spill_dir(dir.0.clone());
    let join_with_null = HashJoinExec::new(
      value_exec(schema1.clone(), build_with_null),
      value_exec(schema1.clone(), probe1.clone()),
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::AntiNullAware,
      schema1.clone(),
    )
    .with_work_mem(BUDGET)
    .with_spill(dir.spill(BUDGET))
    .with_probe_spill(dir.spill(BUDGET));
    let mut exec_null = PhysExec::HashJoin(Box::new(join_with_null));
    let out_null = collect(&mut exec_null, &mut ctx).await?;
    assert!(out_null.is_empty());

    // Build side has NO NULL -> non-matching non-NULL probes pass, NULL probe still excluded.
    let build_no_null: Vec<DataRow> = (0..30_i64)
      .map(|k| vec![OwnedDatum::Int8(k), OwnedDatum::Text(pad.clone().into())])
      .collect();
    let join_no_null = HashJoinExec::new(
      value_exec(schema1.clone(), build_no_null),
      value_exec(schema1.clone(), probe1),
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::AntiNullAware,
      schema1,
    )
    .with_work_mem(BUDGET)
    .with_spill(dir.spill(BUDGET))
    .with_probe_spill(dir.spill(BUDGET));
    let mut exec_no_null = PhysExec::HashJoin(Box::new(join_no_null));
    let out_no_null = collect(&mut exec_no_null, &mut ctx).await?;
    let mut got_keys: Vec<i64> = out_no_null
      .iter()
      .map(|r| match r[0] {
        OwnedDatum::Int8(v) => v,
        _ => -1,
      })
      .collect();
    got_keys.sort_unstable();
    let expected: Vec<i64> = (30..45_i64).collect();
    assert_eq!(got_keys, expected);

    // Multi-column tuple NOT IN across spilled partitions:
    // `(1, NULL)` is excluded by `(1, 10)` on build, whereas `(2, NULL)` passes `(1, 10) & (99, NULL)?` wait:
    // build = {(1, 10), (3, NULL)} (+ padding rows) -> `(2, NULL)` compares false on col0 with BOTH `(1,10)` and `(3,NULL)`,
    // while `(1, NULL)` hits UNKNOWN with `(1, 10)` and `(4, 20)` fails on col0 with `(1, 10)` and on col0 with `(3, NULL)`.
    let schema2 = vec![SqlType::Int8, SqlType::Int8, SqlType::Text];
    let mut build2: Vec<DataRow> = (10..35_i64)
      .map(|k| {
        vec![
          OwnedDatum::Int8(k),
          OwnedDatum::Int8(k),
          OwnedDatum::Text(pad.clone().into()),
        ]
      })
      .collect();
    build2.push(vec![
      OwnedDatum::Int8(1),
      OwnedDatum::Int8(10),
      OwnedDatum::Text(pad.clone().into()),
    ]);
    build2.push(vec![
      OwnedDatum::Int8(3),
      OwnedDatum::Null,
      OwnedDatum::Text(pad.clone().into()),
    ]);
    let probe2 = vec![
      vec![
        OwnedDatum::Int8(1),
        OwnedDatum::Null,
        OwnedDatum::Text(pad.clone().into()),
      ],
      vec![
        OwnedDatum::Int8(2),
        OwnedDatum::Null,
        OwnedDatum::Text(pad.clone().into()),
      ],
      vec![
        OwnedDatum::Int8(3),
        OwnedDatum::Int8(99),
        OwnedDatum::Text(pad.clone().into()),
      ],
      vec![
        OwnedDatum::Int8(4),
        OwnedDatum::Int8(20),
        OwnedDatum::Text(pad.into()),
      ],
    ];
    let join2 = HashJoinExec::new(
      value_exec(schema2.clone(), build2),
      value_exec(schema2.clone(), probe2),
      vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
      vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
      JoinKind::AntiNullAware,
      schema2,
    )
    .with_work_mem(BUDGET)
    .with_spill(dir.spill(BUDGET))
    .with_probe_spill(dir.spill(BUDGET));
    let mut exec2 = PhysExec::HashJoin(Box::new(join2));
    let out2 = collect(&mut exec2, &mut ctx).await?;
    let mut got2: Vec<(i64, Option<i64>)> = out2
      .iter()
      .map(|r| {
        let a = match r[0] {
          OwnedDatum::Int8(v) => v,
          _ => -1,
        };
        let b = match r[1] {
          OwnedDatum::Int8(v) => Some(v),
          _ => None,
        };
        (a, b)
      })
      .collect();
    got2.sort_unstable();
    assert_eq!(got2, vec![(2, None), (4, Some(20))]);
    Ok::<(), Box<dyn error::Error>>(())
  })
}

#[test]
fn hash_join_grace_anti_null_aware_single_key_with_residual_respects_false_and_unknown()
-> TestResult {
  let dir = TempDir::new("hj-anti-residual")?;
  let rt = Runtime::new()?;
  rt.block_on(async {
    const BUDGET: usize = 512;
    let schema = vec![SqlType::Int8, SqlType::Int8, SqlType::Text];
    let out_ty = vec![SqlType::Int8, SqlType::Int8, SqlType::Text];
    let pad = "r".repeat(96);
    let residual = Predicate::Gt(ScalarExpr::Col(4), ScalarExpr::Const(OwnedDatum::Int8(100)));

    // Every build row has col1 <= 100 so `residual` is FALSE everywhere,
    // including the NULL-key build row; therefore even a NULL probe passes.
    let mut build_false: Vec<DataRow> = (10..40_i64)
      .map(|k| {
        vec![
          OwnedDatum::Int8(k),
          OwnedDatum::Int8(10),
          OwnedDatum::Text(pad.clone().into()),
        ]
      })
      .collect();
    build_false.push(vec![
      OwnedDatum::Null,
      OwnedDatum::Int8(5),
      OwnedDatum::Text(pad.clone().into()),
    ]);
    let probe = vec![
      vec![
        OwnedDatum::Null,
        OwnedDatum::Int8(1),
        OwnedDatum::Text(pad.clone().into()),
      ],
      vec![
        OwnedDatum::Int8(2),
        OwnedDatum::Int8(1),
        OwnedDatum::Text(pad.clone().into()),
      ],
    ];
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty())
        .with_work_mem(BUDGET)
        .with_spill_dir(dir.0.clone());
    let join_false = HashJoinExec::new(
      value_exec(schema.clone(), build_false.clone()),
      value_exec(schema.clone(), probe.clone()),
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::AntiNullAware,
      out_ty.clone(),
    )
    .with_residual(residual.clone())
    .with_work_mem(BUDGET)
    .with_spill(dir.spill(BUDGET))
    .with_probe_spill(dir.spill(BUDGET));
    let mut exec_false = PhysExec::HashJoin(Box::new(join_false));
    let out_false = collect(&mut exec_false, &mut ctx).await?;
    let mut got_false: Vec<Option<i64>> = out_false
      .iter()
      .map(|r| match r[0] {
        OwnedDatum::Int8(v) => Some(v),
        OwnedDatum::Null => None,
        _ => Some(-1),
      })
      .collect();
    got_false.sort();
    assert_eq!(got_false, vec![None, Some(2)]);

    // When one build row satisfies `residual` (`TRUE`), both probes become UNKNOWN
    // or excluded via key/residual and must be filtered out.
    let mut build_true = build_false.clone();
    build_true.push(vec![
      OwnedDatum::Null,
      OwnedDatum::Int8(200),
      OwnedDatum::Text(pad.clone().into()),
    ]);
    let join_true = HashJoinExec::new(
      value_exec(schema.clone(), build_true),
      value_exec(schema.clone(), probe.clone()),
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::AntiNullAware,
      out_ty.clone(),
    )
    .with_residual(residual.clone())
    .with_work_mem(BUDGET)
    .with_spill(dir.spill(BUDGET))
    .with_probe_spill(dir.spill(BUDGET));
    let mut exec_true = PhysExec::HashJoin(Box::new(join_true));
    assert!(collect(&mut exec_true, &mut ctx).await?.is_empty());

    // When `residual` evaluates to SQL `NULL` (UNKNOWN) on `(NULL, 1)` against
    // `(99, NULL)`, `NOT IN` treats `(NULL = 99) AND (NULL > 100)` as `UNKNOWN`
    // and excludes the NULL probe, while `(2, 1)` has `2 != 99` (`FALSE`) and
    // still passes.
    let mut build_unknown = build_false;
    build_unknown.push(vec![
      OwnedDatum::Int8(99),
      OwnedDatum::Null,
      OwnedDatum::Text(pad.into()),
    ]);
    let join_unknown = HashJoinExec::new(
      value_exec(schema.clone(), build_unknown),
      value_exec(schema, probe),
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::AntiNullAware,
      out_ty,
    )
    .with_residual(residual)
    .with_work_mem(BUDGET)
    .with_spill(dir.spill(BUDGET))
    .with_probe_spill(dir.spill(BUDGET));
    let mut exec_unknown = PhysExec::HashJoin(Box::new(join_unknown));
    let out_unknown = collect(&mut exec_unknown, &mut ctx).await?;
    let got_unknown: Vec<Option<i64>> = out_unknown
      .iter()
      .map(|r| match r[0] {
        OwnedDatum::Int8(v) => Some(v),
        OwnedDatum::Null => None,
        _ => Some(-1),
      })
      .collect();
    assert_eq!(got_unknown, vec![Some(2)]);
    Ok::<(), Box<dyn error::Error>>(())
  })
}

#[test]
fn hash_join_grace_anti_null_aware_single_key_drops_root_build_files_promptly() -> TestResult {
  let build_dir = TempDir::new("hj-anti-build-drop")?;
  let probe_dir = TempDir::new("hj-anti-probe-drop")?;
  let rt = Runtime::new()?;
  rt.block_on(async {
    const BUDGET: usize = 8_192;
    let schema = vec![SqlType::Int8, SqlType::Text];
    let pad = "d".repeat(200);
    let build_rows: Vec<DataRow> = (0..128_i64)
      .map(|k| vec![OwnedDatum::Int8(k), OwnedDatum::Text(pad.clone().into())])
      .collect();
    let probe_rows: Vec<DataRow> = (96..2_200_i64)
      .map(|k| vec![OwnedDatum::Int8(k), OwnedDatum::Text(pad.clone().into())])
      .collect();
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty())
        .with_work_mem(BUDGET);
    let join = HashJoinExec::new(
      value_exec(schema.clone(), build_rows),
      value_exec(schema.clone(), probe_rows),
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::AntiNullAware,
      schema,
    )
    .with_work_mem(BUDGET)
    .with_spill(build_dir.spill(BUDGET))
    .with_probe_spill(probe_dir.spill(BUDGET));
    let mut exec = PhysExec::HashJoin(Box::new(join));

    let mut out = Vec::new();
    let first = exec.next_chunk(&mut ctx).await?;
    assert!(first.is_some());
    if let Some(chunk) = first {
      for r in 0..chunk.row_len() {
        if let Some(row) = chunk.row(r) {
          out.push(row);
        }
      }
    }
    let initial_files = fs::read_dir(&build_dir.0)?.count();
    assert!(
      initial_files > 0,
      "expected spilled root build partition files"
    );
    let mut min_seen = initial_files;
    while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
      hio::yield_now().await;
      let cur = fs::read_dir(&build_dir.0)?.count();
      assert!(cur <= min_seen, "root build files grew: {cur} > {min_seen}");
      min_seen = min_seen.min(cur);
      for r in 0..chunk.row_len() {
        if let Some(row) = chunk.row(r) {
          out.push(row);
        }
      }
    }
    // Drain any local async unlink tasks spawned by `drop_part`, then assert all
    // root build partition files were dropped BEFORE dropping `exec`.
    for _ in 0..200 {
      if fs::read_dir(&build_dir.0)?.count() == 0 {
        break;
      }
      hio_exec::sleep(Duration::from_millis(1)).await;
      hio::yield_now().await;
    }
    assert_eq!(fs::read_dir(&build_dir.0)?.count(), 0);
    assert!(min_seen < initial_files);
    drop(exec);
    let mut got: Vec<i64> = out
      .iter()
      .map(|r| match r[0] {
        OwnedDatum::Int8(v) => v,
        _ => -1,
      })
      .collect();
    got.sort_unstable();
    assert_eq!(got, (128..2_200_i64).collect::<Vec<_>>());
    Ok::<(), Box<dyn error::Error>>(())
  })
}

#[test]
fn set_op_spill_mem_guard_persists_across_chunks_and_releases_on_finish() -> TestResult {
  let dir = TempDir::new("setop-guard")?;
  let rt = Runtime::new()?;
  rt.block_on(async {
    const BUDGET: usize = 4_096;
    let schema = vec![SqlType::Int8, SqlType::Text];
    let pad = "s".repeat(96);
    let left_rows: Vec<DataRow> = (0..120_i64)
      .flat_map(|k| {
        [
          vec![OwnedDatum::Int8(k), OwnedDatum::Text(pad.clone().into())],
          vec![OwnedDatum::Int8(k), OwnedDatum::Text(pad.clone().into())],
        ]
      })
      .collect();
    let right_rows: Vec<DataRow> = (40..160_i64)
      .map(|k| vec![OwnedDatum::Int8(k), OwnedDatum::Text(pad.clone().into())])
      .collect();

    // 1. `!all` (`INTERSECT`) streams deduplicated left rows via compact bitmap
    // while keeping its `MemReservation` live across chunk pulls until exhausted.
    let tracker = MemTracker::new(MemLevel::Query, 200_000);
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty())
        .with_work_mem(BUDGET)
        .with_spill_dir(dir.0.clone())
        .with_query_tracker(tracker.clone());
    let mut distinct_exec = PhysExec::SetOp(Box::new(
      SetOpExec::new(
        value_exec(schema.clone(), left_rows.clone()),
        value_exec(schema.clone(), right_rows.clone()),
        SetOpKind::Intersect,
        false,
        schema.clone(),
      )
      .with_work_mem(BUDGET)
      .with_spill(dir.spill(BUDGET)),
    ));
    let mut distinct_out = Vec::new();
    while let Some(chunk) = distinct_exec.next_chunk(&mut ctx).await? {
      assert!(
        tracker.used() > 0,
        "mem_guard must stay held across spilled next_chunk pulls"
      );
      for r in 0..chunk.row_len() {
        if let Some(row) = chunk.row(r) {
          distinct_out.push(row);
        }
      }
    }
    assert_eq!(tracker.used(), 0);
    let mut distinct_keys: Vec<i64> = distinct_out
      .iter()
      .map(|r| match r[0] {
        OwnedDatum::Int8(v) => v,
        _ => -1,
      })
      .collect();
    distinct_keys.sort_unstable();
    assert_eq!(distinct_keys, (40..120_i64).collect::<Vec<_>>());

    // 2. `all` (`INTERSECT ALL`) holds `part_table` reservation continuously
    // between `next_chunk` calls and frees it completely at end-of-stream.
    let tracker_all = MemTracker::new(MemLevel::Query, 200_000);
    let mut ctx_all =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty())
        .with_work_mem(BUDGET)
        .with_spill_dir(dir.0.clone())
        .with_query_tracker(tracker_all.clone());
    let mut all_exec = PhysExec::SetOp(Box::new(
      SetOpExec::new(
        value_exec(schema.clone(), left_rows),
        value_exec(schema.clone(), right_rows),
        SetOpKind::Intersect,
        true,
        schema,
      )
      .with_work_mem(BUDGET)
      .with_spill(dir.spill(BUDGET)),
    ));
    let mut all_out = Vec::new();
    while let Some(chunk) = all_exec.next_chunk(&mut ctx_all).await? {
      assert!(
        tracker_all.used() > 0,
        "mem_guard must remain live while streaming INTERSECT ALL partition"
      );
      for r in 0..chunk.row_len() {
        if let Some(row) = chunk.row(r) {
          all_out.push(row);
        }
      }
    }
    assert_eq!(tracker_all.used(), 0);
    assert_eq!(all_out.len(), 80);
    Ok::<(), Box<dyn error::Error>>(())
  })
}

#[test]
fn hash_join_grace_anti_null_aware_single_key_residual_drops_non_null_root_files() -> TestResult {
  let build_dir = TempDir::new("hj-anti-res-build")?;
  let probe_dir = TempDir::new("hj-anti-res-probe")?;
  let rt = Runtime::new()?;
  rt.block_on(async {
    const BUDGET: usize = 8_192;
    let schema = vec![SqlType::Int8, SqlType::Int8, SqlType::Text];
    let pad = "p".repeat(180);
    // Keys 0..60 satisfy `residual` (build col1 > 100), keys 60..120 fail it,
    // and one NULL-key build row fails `residual` (col1 = 50 <= 100).
    let mut build_rows: Vec<DataRow> = (0..120_i64)
      .map(|k| {
        vec![
          OwnedDatum::Int8(k),
          OwnedDatum::Int8(if k < 60 { 200 } else { 50 }),
          OwnedDatum::Text(pad.clone().into()),
        ]
      })
      .collect();
    build_rows.push(vec![
      OwnedDatum::Null,
      OwnedDatum::Int8(50),
      OwnedDatum::Text(pad.clone().into()),
    ]);
    // All probes are non-NULL: single-key AntiNullAware with residual only
    // ever needs `GRACE_NULL_PART` on rescan, so non-null root partitions drop early.
    let probe_rows: Vec<DataRow> = (0..1_200_i64)
      .map(|k| {
        vec![
          OwnedDatum::Int8(k),
          OwnedDatum::Int8(1),
          OwnedDatum::Text(pad.clone().into()),
        ]
      })
      .collect();
    let residual = Predicate::Gt(ScalarExpr::Col(4), ScalarExpr::Const(OwnedDatum::Int8(100)));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty())
        .with_work_mem(BUDGET);
    let join = HashJoinExec::new(
      value_exec(schema.clone(), build_rows),
      value_exec(schema.clone(), probe_rows),
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::AntiNullAware,
      schema,
    )
    .with_residual(residual)
    .with_work_mem(BUDGET)
    .with_spill(build_dir.spill(BUDGET))
    .with_probe_spill(probe_dir.spill(BUDGET));
    let mut exec = PhysExec::HashJoin(Box::new(join));

    let mut out = Vec::new();
    let first = exec.next_chunk(&mut ctx).await?;
    assert!(first.is_some());
    if let Some(chunk) = first {
      for r in 0..chunk.row_len() {
        if let Some(row) = chunk.row(r) {
          out.push(row);
        }
      }
    }
    let initial_files = fs::read_dir(&build_dir.0)?.count();
    assert!(initial_files > 1);
    let mut min_seen = initial_files;
    while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
      hio::yield_now().await;
      let cur = fs::read_dir(&build_dir.0)?.count();
      min_seen = min_seen.min(cur);
      for r in 0..chunk.row_len() {
        if let Some(row) = chunk.row(r) {
          out.push(row);
        }
      }
    }
    for _ in 0..200 {
      if fs::read_dir(&build_dir.0)?.count() == 0 {
        break;
      }
      hio_exec::sleep(Duration::from_millis(1)).await;
      hio::yield_now().await;
    }
    assert!(min_seen < initial_files);
    assert_eq!(fs::read_dir(&build_dir.0)?.count(), 0);
    drop(exec);
    let mut got: Vec<i64> = out
      .iter()
      .map(|r| match r[0] {
        OwnedDatum::Int8(v) => v,
        _ => -1,
      })
      .collect();
    got.sort_unstable();
    assert_eq!(got, (60..1_200_i64).collect::<Vec<_>>());
    Ok::<(), Box<dyn error::Error>>(())
  })
}

#[test]
fn set_op_spill_except_repartition_and_right_spill_exact() -> TestResult {
  let dir = TempDir::new("setop-except-repart")?;
  let rt = Runtime::new()?;
  rt.block_on(async {
    const BUDGET: usize = 1_024;
    let schema = vec![SqlType::Int8, SqlType::Text];
    let pad = "u".repeat(80);
    let left_rows: Vec<DataRow> = (0..900_i64)
      .map(|k| vec![OwnedDatum::Int8(k), OwnedDatum::Text(pad.clone().into())])
      .collect();
    let right_rows: Vec<DataRow> = (0..300_i64)
      .map(|k| vec![OwnedDatum::Int8(k), OwnedDatum::Text(pad.clone().into())])
      .collect();
    let tracker = MemTracker::new(MemLevel::Query, 200_000);
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty())
        .with_work_mem(BUDGET)
        .with_spill_dir(dir.0.clone())
        .with_query_tracker(tracker.clone());
    let mut exec = PhysExec::SetOp(Box::new(
      SetOpExec::new(
        value_exec(schema.clone(), left_rows),
        value_exec(schema.clone(), right_rows),
        SetOpKind::Except,
        false,
        schema,
      )
      .with_work_mem(BUDGET)
      .with_spill(dir.spill(BUDGET)),
    ));
    let out = collect(&mut exec, &mut ctx).await?;
    assert_eq!(tracker.used(), 0);
    let mut keys: Vec<i64> = out
      .iter()
      .map(|r| match r[0] {
        OwnedDatum::Int8(v) => v,
        _ => -1,
      })
      .collect();
    keys.sort_unstable();
    assert_eq!(keys, (300..900_i64).collect::<Vec<_>>());
    Ok::<(), Box<dyn error::Error>>(())
  })
}

#[test]
fn hash_join_grace_anti_null_aware_null_probe_block_single_scan_and_early_exit() -> TestResult {
  let dir = TempDir::new("hj-anti-null-block")?;
  let rt = Runtime::new()?;
  rt.block_on(async {
    const BUDGET: usize = 8_192;
    let schema = vec![SqlType::Int8, SqlType::Int8, SqlType::Text];
    let pad = "n".repeat(180);
    let residual = Predicate::Gt(ScalarExpr::Col(4), ScalarExpr::Const(OwnedDatum::Int8(100)));

    // 1. All 250 build rows fail `residual` (`col1 = 50 <= 100`), so none of the
    //    300 NULL-key probes or unmatched non-null probes are excluded.
    let mut build_false: Vec<DataRow> = (0..250_i64)
      .map(|k| {
        vec![
          OwnedDatum::Int8(k),
          OwnedDatum::Int8(50),
          OwnedDatum::Text(pad.clone().into()),
        ]
      })
      .collect();
    build_false.push(vec![
      OwnedDatum::Null,
      OwnedDatum::Int8(50),
      OwnedDatum::Text(pad.clone().into()),
    ]);
    let mut probe_rows: Vec<DataRow> = (0..300_i64)
      .map(|_| {
        vec![
          OwnedDatum::Null,
          OwnedDatum::Int8(1),
          OwnedDatum::Text(pad.clone().into()),
        ]
      })
      .collect();
    probe_rows.push(vec![
      OwnedDatum::Int8(9_999),
      OwnedDatum::Int8(1),
      OwnedDatum::Text(pad.clone().into()),
    ]);
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty())
        .with_work_mem(BUDGET)
        .with_spill_dir(dir.0.clone());
    let mut exec_keep = PhysExec::HashJoin(Box::new(
      HashJoinExec::new(
        value_exec(schema.clone(), build_false),
        value_exec(schema.clone(), probe_rows.clone()),
        vec![ScalarExpr::Col(0)],
        vec![ScalarExpr::Col(0)],
        JoinKind::AntiNullAware,
        schema.clone(),
      )
      .with_residual(residual.clone())
      .with_work_mem(BUDGET)
      .with_spill(dir.spill(BUDGET))
      .with_probe_spill(dir.spill(BUDGET)),
    ));
    let out_keep = collect(&mut exec_keep, &mut ctx).await?;
    assert_eq!(out_keep.len(), 301);

    // 2. When one build row satisfies `residual` (`col1 = 200 > 100`), all 300 NULL
    //    probe rows are excluded (early-stopping block scan), leaving only non-NULL `9_999`.
    let build_true: Vec<DataRow> = (0..250_i64)
      .map(|k| {
        vec![
          OwnedDatum::Int8(k),
          OwnedDatum::Int8(if k == 0 { 200 } else { 50 }),
          OwnedDatum::Text(pad.clone().into()),
        ]
      })
      .collect();
    let mut exec_drop = PhysExec::HashJoin(Box::new(
      HashJoinExec::new(
        value_exec(schema.clone(), build_true),
        value_exec(schema.clone(), probe_rows),
        vec![ScalarExpr::Col(0)],
        vec![ScalarExpr::Col(0)],
        JoinKind::AntiNullAware,
        schema,
      )
      .with_residual(residual)
      .with_work_mem(BUDGET)
      .with_spill(dir.spill(BUDGET))
      .with_probe_spill(dir.spill(BUDGET)),
    ));
    let out_drop = collect(&mut exec_drop, &mut ctx).await?;
    assert_eq!(out_drop.len(), 1);
    assert_eq!(out_drop[0][0], OwnedDatum::Int8(9_999));
    Ok::<(), Box<dyn error::Error>>(())
  })
}

#[test]
fn set_op_table_rehash_respects_mem_tracker_peak_cap_and_zero_out() -> TestResult {
  let dir = TempDir::new("setop-rehash-cap")?;
  let rt = Runtime::new()?;
  rt.block_on(async {
    // 1. Tight query MemTracker forces overflow BEFORE `slot_li` doubling allocates.
    const BUDGET: usize = 1_536;
    const CAP: usize = 16_000;
    let schema = vec![SqlType::Int8, SqlType::Text];
    let pad = "r".repeat(64);
    let left_rows: Vec<DataRow> = (0..400_i64)
      .map(|k| vec![OwnedDatum::Int8(k), OwnedDatum::Text(pad.clone().into())])
      .collect();
    let right_rows: Vec<DataRow> = (100..250_i64)
      .map(|k| vec![OwnedDatum::Int8(k), OwnedDatum::Text(pad.clone().into())])
      .collect();
    let tracker = MemTracker::new(MemLevel::Query, CAP);
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty())
        .with_work_mem(BUDGET)
        .with_spill_dir(dir.0.clone())
        .with_query_tracker(tracker.clone());
    let mut exec = PhysExec::SetOp(Box::new(
      SetOpExec::new(
        value_exec(schema.clone(), left_rows),
        value_exec(schema.clone(), right_rows),
        SetOpKind::Except,
        false,
        schema,
      )
      .with_work_mem(BUDGET)
      .with_spill(dir.spill(BUDGET)),
    ));
    let out = collect(&mut exec, &mut ctx).await?;
    assert!(
      tracker.peak() <= CAP,
      "peak {} exceeded {CAP}",
      tracker.peak()
    );
    assert_eq!(tracker.used(), 0);
    let mut keys: Vec<i64> = out
      .iter()
      .map(|r| match r[0] {
        OwnedDatum::Int8(v) => v,
        _ => -1,
      })
      .collect();
    keys.sort_unstable();
    let expected: Vec<i64> = (0..100_i64).chain(250..400_i64).collect();
    assert_eq!(keys, expected);

    // 2. Large in-memory `Except` producing 0 output completes with zero leaked reservation.
    let big_schema = vec![SqlType::Int8];
    let left_10k: Vec<DataRow> = (0..10_000_i64).map(|k| vec![OwnedDatum::Int8(k)]).collect();
    let right_10k = left_10k.clone();
    let tracker_zero = MemTracker::new(MemLevel::Query, 20_000_000);
    let mut ctx_zero =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty())
        .with_work_mem(20_000_000)
        .with_query_tracker(tracker_zero.clone());
    let mut exec_zero = PhysExec::SetOp(Box::new(SetOpExec::new(
      value_exec(big_schema.clone(), left_10k),
      value_exec(big_schema, right_10k),
      SetOpKind::Except,
      false,
      vec![SqlType::Int8],
    )));
    let out_zero = collect(&mut exec_zero, &mut ctx_zero).await?;
    assert!(out_zero.is_empty());
    assert_eq!(tracker_zero.used(), 0);
    Ok::<(), Box<dyn error::Error>>(())
  })
}
