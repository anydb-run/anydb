use std::{error, fs};

use anydb_base::{MemLevel, MemTracker, OwnedDatum, TimeoutBudget};
use anydb_exec::{
  DataRow, ExecContext, HashJoinExec, JoinKind, PhysExec, Predicate, ScalarExpr, SetOpExec,
};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_sql_ir::SetOpKind;
use hio::Runtime;

use super::{TempDir, TestResult, collect, value_exec};

#[test]
fn set_op_spill_mem_guard_persists_across_chunks_and_releases_on_finish() -> TestResult {
  let dir = TempDir::new("setop-guard")?;
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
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
  }))
}

#[test]
fn hash_join_grace_anti_null_aware_single_key_residual_drops_non_null_root_files() -> TestResult {
  let build_dir = TempDir::new("hj-anti-res-build")?;
  let probe_dir = TempDir::new("hj-anti-res-probe")?;
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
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
    let build_spill = build_dir.spill(BUDGET);
    let build_discards = build_spill
      .device()
      .ok_or("missing build spill device")?
      .discard_tracker()
      .clone();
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
    .with_spill(build_spill)
    .with_probe_spill(probe_dir.spill(BUDGET));
    let mut exec = PhysExec::HashJoin(Box::new(join));

    let mut out = Vec::new();
    let first = exec
      .next_chunk(&mut ctx)
      .await?
      .ok_or("expected first residual anti join chunk before root build cleanup")?;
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
    assert!(initial_files > 1);
    let mut min_seen = initial_files;
    while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
      if min_seen == initial_files && build_discards.pending_cnt() > 0 {
        build_discards.wait_empty().await;
      }
      let cur = fs::read_dir(&build_dir.0)?.count();
      min_seen = min_seen.min(cur);
      for r in 0..chunk.row_len() {
        if let Some(row) = chunk.row(r) {
          out.push(row);
        }
      }
    }
    build_discards.wait_empty().await;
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
  }))
}

#[test]
fn set_op_spill_except_repartition_and_right_spill_exact() -> TestResult {
  let dir = TempDir::new("setop-except-repart")?;
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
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
  }))
}

#[test]
fn hash_join_grace_anti_null_aware_null_probe_block_single_scan_and_early_exit() -> TestResult {
  let dir = TempDir::new("hj-anti-null-block")?;
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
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
  }))
}

#[test]
fn set_op_table_rehash_respects_mem_tracker_peak_cap_and_zero_out() -> TestResult {
  let dir = TempDir::new("setop-rehash-cap")?;
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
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
  }))
}
