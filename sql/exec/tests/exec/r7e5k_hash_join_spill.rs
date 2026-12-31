//! r7e5k: spilled hash-join regressions for duplicate keys, NULLs and residuals.

use std::{env, error, fs, process, rc::Rc};

use anydb_base::{OwnedDatum, TimeoutBudget};
use anydb_exec::{
  BoundScalar, DataRow, Error, ExecContext, HashJoinExec, HioSpillDevice, JoinKind, PhysExec,
  Predicate, ScalarExpr, SlotValue, SpillManager, ValuesExec,
};
use anydb_expr::ExprNode;
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_plan::{ExprTy, PlanIr};
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use hio::Runtime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn hio_spill(work_mem: usize) -> SpillManager<HioSpillDevice> {
  let root = env::temp_dir().join(format!("anydb-exec-r7e5k-spill-{}", process::id()));
  fs::create_dir_all(&root).ok();
  SpillManager::new(HioSpillDevice::new(root), work_mem)
}

fn int(value: i64) -> OwnedDatum {
  OwnedDatum::Int8(value)
}

fn text(value: &str) -> OwnedDatum {
  OwnedDatum::Text(value.into())
}

fn values(ty: Vec<SqlType>, row_li: Vec<DataRow>) -> Box<PhysExec<ScopedMemKvStore>> {
  Box::new(PhysExec::Values(ValuesExec::new(ty, row_li)))
}

async fn collect(exec: &mut PhysExec<ScopedMemKvStore>) -> Result<Vec<DataRow>, Error> {
  let mut ctx =
    ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
    out.extend(chunk.row_iter());
  }
  Ok(out)
}

#[test]
fn grace_spilled_hash_join_keeps_duplicates_nulls_and_residual() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let build_row_li = vec![
      vec![int(1), text("keep")],
      vec![int(1), text("skip")],
      vec![int(1), text("keep")],
      vec![int(2), text("keep")],
      vec![OwnedDatum::Null, text("keep")],
    ];
    let probe_row_li = vec![
      vec![int(1)],
      vec![int(1)],
      vec![int(2)],
      vec![int(3)],
      vec![OwnedDatum::Null],
    ];
    for (kind, expected_len) in [(JoinKind::Inner, 5), (JoinKind::Left, 7)] {
      let exec = HashJoinExec::new(
        values(vec![SqlType::Int8, SqlType::Text], build_row_li.clone()),
        values(vec![SqlType::Int8], probe_row_li.clone()),
        vec![ScalarExpr::Col(0)],
        vec![ScalarExpr::Col(0)],
        kind,
        vec![SqlType::Int8, SqlType::Int8, SqlType::Text],
      )
      .with_work_mem(1)
      .with_spill(hio_spill(1))
      .with_probe_spill(hio_spill(1))
      .with_residual(Predicate::Ne(
        ScalarExpr::Col(2),
        ScalarExpr::Const(text("skip")),
      ));
      let mut exec = PhysExec::HashJoin(Box::new(exec));
      let row_li = collect(&mut exec).await?;
      assert_eq!(row_li.len(), expected_len, "join kind {kind:?}");
      if kind == JoinKind::Inner {
        let key1 = row_li.iter().filter(|row| row[0] == int(1)).count();
        let key2 = row_li.iter().filter(|row| row[0] == int(2)).count();
        assert_eq!((key1, key2), (4, 1));
        assert!(row_li.iter().all(|row| row[2] != text("skip")));
      }
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn grace_spilled_hash_join_triggers_on_wide_build_side() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let payload = "p".repeat(64);
    let mut build_row_li = Vec::new();
    for value in 0..256i64 {
      build_row_li.push(vec![int(value % 8), text(&payload)]);
    }
    let probe_row_li: Vec<DataRow> = (0..16).map(|value| vec![int(value % 8)]).collect();
    let exec = HashJoinExec::new(
      values(vec![SqlType::Int8, SqlType::Text], build_row_li),
      values(vec![SqlType::Int8], probe_row_li),
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Inner,
      vec![SqlType::Int8, SqlType::Int8, SqlType::Text],
    )
    .with_work_mem(4_096)
    .with_spill(hio_spill(4_096))
    .with_probe_spill(hio_spill(4_096));
    let mut exec = PhysExec::HashJoin(Box::new(exec));
    // Each of the 8 keys has 32 build copies and 2 probe rows.
    assert_eq!(collect(&mut exec).await?.len(), 16 * 32);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn resident_hash_join_handles_a_heavily_duplicated_build_key() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let build_row_li: Vec<DataRow> = (0..2_000).map(|_| vec![int(7), int(1)]).collect();
    let probe_row_li: Vec<DataRow> = (0..5).map(|_| vec![int(7)]).collect();
    let exec = HashJoinExec::new(
      values(vec![SqlType::Int8, SqlType::Int8], build_row_li),
      values(vec![SqlType::Int8], probe_row_li),
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Inner,
      vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
    );
    let mut exec = PhysExec::HashJoin(Box::new(exec));
    assert_eq!(collect(&mut exec).await?.len(), 10_000);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn multi_key_spill_matches_only_complete_non_null_keys() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let build = values(
      vec![SqlType::Int8, SqlType::Int8, SqlType::Text],
      vec![
        vec![int(1), int(2), text("a")],
        vec![int(1), int(2), text("b")],
        vec![int(1), OwnedDatum::Null, text("c")],
        vec![OwnedDatum::Null, int(2), text("d")],
      ],
    );
    let probe = values(
      vec![SqlType::Int8, SqlType::Int8],
      vec![
        vec![int(1), int(2)],
        vec![int(1), int(3)],
        vec![int(1), OwnedDatum::Null],
        vec![OwnedDatum::Null, int(2)],
      ],
    );
    let exec = HashJoinExec::new(
      build,
      probe,
      vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
      vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
      JoinKind::Inner,
      vec![
        SqlType::Int8,
        SqlType::Int8,
        SqlType::Int8,
        SqlType::Int8,
        SqlType::Text,
      ],
    )
    .with_work_mem(1)
    .with_spill(hio_spill(1))
    .with_probe_spill(hio_spill(1));
    let mut exec = PhysExec::HashJoin(Box::new(exec));
    let row_li = collect(&mut exec).await?;
    assert_eq!(row_li.len(), 2);
    assert!(
      row_li
        .iter()
        .all(|row| row[0] == int(1) && row[1] == int(2))
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn hash_join_rejects_tight_work_mem_without_a_spill_device() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let build_row_li: Vec<DataRow> = (0..128).map(|value| vec![int(value)]).collect();
    let probe_row_li: Vec<DataRow> = vec![vec![int(1)]];
    let exec = HashJoinExec::new(
      values(vec![SqlType::Int8], build_row_li),
      values(vec![SqlType::Int8], probe_row_li),
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Inner,
      vec![SqlType::Int8, SqlType::Int8],
    )
    .with_work_mem(1);
    let mut exec = PhysExec::HashJoin(Box::new(exec));
    let err = collect(&mut exec)
      .await
      .expect_err("tight work_mem must spill");
    assert!(
      matches!(err, Error::WorkMemExceeded),
      "missing spill device reports the memory limit: {err:?}"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn build_projection_drops_unreferenced_wide_column_before_spill_decision() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let payload = "w".repeat(128);
    let build_row_li: Vec<DataRow> = (0..64)
      .map(|value| vec![int(value), text(&payload)])
      .collect();
    let probe_row_li: Vec<DataRow> = (0..64).map(|value| vec![int(value)]).collect();
    let exec = HashJoinExec::new(
      values(vec![SqlType::Int8, SqlType::Text], build_row_li),
      values(vec![SqlType::Int8], probe_row_li),
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Inner,
      vec![SqlType::Int8, SqlType::Int8, SqlType::Text],
    )
    .with_work_mem(4_096)
    .with_build_output_col_li(vec![0]);
    let mut exec = PhysExec::HashJoin(Box::new(exec));
    let row_li = collect(&mut exec).await?;
    assert_eq!(row_li.len(), 64);
    for row in &row_li {
      assert_eq!(row[0], row[1]);
      assert_eq!(row[2], OwnedDatum::Null);
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn build_projection_keeps_residual_columns_across_grace_spill() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let payload = "p".repeat(128);
    let build_row_li = vec![
      vec![int(1), text("keep"), text(&payload)],
      vec![int(1), text("skip"), text(&payload)],
      vec![int(2), text("keep"), text(&payload)],
      vec![OwnedDatum::Null, text("keep"), text(&payload)],
    ];
    let probe_row_li = vec![vec![int(1)], vec![int(2)], vec![int(3)]];
    let exec = HashJoinExec::new(
      values(
        vec![SqlType::Int8, SqlType::Text, SqlType::Text],
        build_row_li,
      ),
      values(vec![SqlType::Int8], probe_row_li),
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Inner,
      vec![SqlType::Int8, SqlType::Int8, SqlType::Text, SqlType::Text],
    )
    .with_work_mem(128)
    .with_spill(hio_spill(128))
    .with_probe_spill(hio_spill(128))
    .with_build_output_col_li(vec![0])
    .with_residual(Predicate::Ne(
      ScalarExpr::Col(2),
      ScalarExpr::Const(text("skip")),
    ));
    let mut exec = PhysExec::HashJoin(Box::new(exec));
    let row_li = collect(&mut exec).await?;
    assert_eq!(row_li.len(), 2);
    assert!(
      row_li
        .iter()
        .all(|row| row[2] == text("keep") && row[3] == OwnedDatum::Null)
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

fn column_bound_key() -> Result<ScalarExpr, Box<dyn error::Error>> {
  let mut plan = PlanIr::new();
  let expr = plan.push_expr(
    ExprNode::Column(0),
    ExprTy {
      sql_type: SqlType::Int8,
      nullable: true,
    },
  )?;
  Ok(ScalarExpr::Bound(Box::new(BoundScalar {
    plan: Rc::new(plan),
    expr,
    slot: Rc::new(SlotValue::default()),
  })))
}

#[test]
fn expression_join_keys_match_in_resident_and_grace_paths() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let build_row_li = vec![
      vec![int(1), text("a")],
      vec![int(1), text("b")],
      vec![int(2), text("c")],
      vec![OwnedDatum::Null, text("d")],
    ];
    let probe_row_li = vec![vec![int(1)], vec![int(2)], vec![int(3)]];
    for spill in [false, true] {
      let build_key = column_bound_key()?;
      let probe_key = column_bound_key()?;
      let mut exec = HashJoinExec::new(
        values(vec![SqlType::Int8, SqlType::Text], build_row_li.clone()),
        values(vec![SqlType::Int8], probe_row_li.clone()),
        vec![build_key],
        vec![probe_key],
        JoinKind::Inner,
        vec![SqlType::Int8, SqlType::Int8, SqlType::Text],
      );
      if spill {
        exec = exec
          .with_work_mem(1)
          .with_spill(hio_spill(1))
          .with_probe_spill(hio_spill(1));
      }
      let mut exec = PhysExec::HashJoin(Box::new(exec));
      let row_li = collect(&mut exec).await?;
      assert_eq!(row_li.len(), 3, "spill={spill}");
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
