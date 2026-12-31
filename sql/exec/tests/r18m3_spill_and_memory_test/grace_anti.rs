use std::{error, fs, iter::once, time::Duration};

use anydb_base::{OwnedDatum, TimeoutBudget};
use anydb_exec::{DataRow, ExecContext, HashJoinExec, JoinKind, PhysExec, Predicate, ScalarExpr};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use hio::Runtime;

use super::{TempDir, TestResult, collect, value_exec};

#[test]
fn hash_join_grace_anti_null_aware_exact_with_and_without_build_nulls() -> TestResult {
  let dir = TempDir::new("hj-anti-null")?;
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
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
  }))
}

#[test]
fn hash_join_grace_anti_null_aware_single_key_with_residual_respects_false_and_unknown()
-> TestResult {
  let dir = TempDir::new("hj-anti-residual")?;
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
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
  }))
}

#[test]
fn hash_join_grace_anti_null_aware_single_key_drops_root_build_files_promptly() -> TestResult {
  let build_dir = TempDir::new("hj-anti-build-drop")?;
  let probe_dir = TempDir::new("hj-anti-probe-drop")?;
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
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
    let first = exec
      .next_chunk(&mut ctx)
      .await?
      .ok_or("expected first anti join chunk before root build cleanup")?;
    assert!(first.row_len() > 0);
    {
      let chunk = first;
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
  }))
}
