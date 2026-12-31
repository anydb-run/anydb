//! Tests for r37b10 `RightSemi`/`RightAnti` build-only hash joins and
//! columnar residual filtering.

use std::{cell::RefCell, error, rc::Rc};

use anydb_base::{ColId, OwnedDatum, TableId, TierPolicy, TimeoutBudget};
use anydb_exec::{
  Compiler, DEFAULT_CHUNK_ROW_CNT, DataRow, Error, ExecContext, HashJoinExec, JoinKind, PhysExec,
  Predicate, ScalarExpr, ValuesExec, datum_text,
};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_plan::{
  PlanId, PlanIr, PlanNode, ScanNode,
  ir::{ExprTy, JoinNode, StmtKind},
  opt::{ReorderReport, join::JoinKindPlan},
};
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_sql_ir::JoinKind as PlanJoinKind;
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;
type MockLeafResult = Result<Option<Box<PhysExec<ScopedMemKvStore>>>, Error>;

fn ctx() -> ExecContext<PgDialect, NoSysView, ScopedMemKvStore> {
  ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty())
}

fn values(ty: Vec<SqlType>, row_li: Vec<DataRow>) -> Box<PhysExec<ScopedMemKvStore>> {
  Box::new(PhysExec::Values(ValuesExec::new(ty, row_li)))
}

async fn drain(exec: &mut PhysExec<ScopedMemKvStore>) -> Result<(Vec<DataRow>, Vec<usize>), Error> {
  let mut ctx = ctx();
  let mut row_li = Vec::new();
  let mut batch_len_li = Vec::new();
  while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
    batch_len_li.push(chunk.row_len());
    row_li.extend(chunk.row_iter());
  }
  Ok((row_li, batch_len_li))
}

fn sort_rows(row_li: &mut [DataRow]) {
  row_li.sort_by_key(|row| row.iter().map(datum_text).collect::<Vec<_>>());
}

fn assert_same_multiset(mut left: Vec<DataRow>, mut right: Vec<DataRow>, label: &str) {
  sort_rows(&mut left);
  sort_rows(&mut right);
  assert_eq!(left, right, "{label}");
}

fn build_join(
  kind: JoinKind,
  build_ty: Vec<SqlType>,
  build: Vec<DataRow>,
  probe_ty: Vec<SqlType>,
  probe: Vec<DataRow>,
  residual: Option<Predicate>,
) -> PhysExec<ScopedMemKvStore> {
  let out_ty = build_ty.clone();
  let mut join = HashJoinExec::new(
    values(build_ty, build),
    values(probe_ty, probe),
    vec![ScalarExpr::Col(0)],
    vec![ScalarExpr::Col(0)],
    kind,
    out_ty,
  );
  if let Some(residual) = residual {
    join = join.with_residual(residual);
  }
  PhysExec::HashJoin(Box::new(join))
}

#[test]
fn right_semi_and_anti_keep_build_semantics_and_nulls() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let build_ty = vec![SqlType::Int8, SqlType::Text];
    let probe_ty = vec![SqlType::Int8, SqlType::Int4];
    let build = vec![
      vec![OwnedDatum::Int8(1), OwnedDatum::Text("a".into())],
      vec![OwnedDatum::Int8(1), OwnedDatum::Text("b".into())],
      vec![OwnedDatum::Int8(2), OwnedDatum::Text("c".into())],
      vec![OwnedDatum::Null, OwnedDatum::Text("n".into())],
      vec![OwnedDatum::Int8(4), OwnedDatum::Text("d".into())],
    ];
    let probe = vec![
      vec![OwnedDatum::Int8(1), OwnedDatum::Int4(10)],
      vec![OwnedDatum::Int8(1), OwnedDatum::Int4(11)],
      vec![OwnedDatum::Int8(2), OwnedDatum::Int4(20)],
      vec![OwnedDatum::Null, OwnedDatum::Int4(30)],
      vec![OwnedDatum::Int8(4), OwnedDatum::Int4(40)],
      vec![OwnedDatum::Int8(3), OwnedDatum::Int4(50)],
    ];
    let semi = build_join(
      JoinKind::RightSemi,
      build_ty.clone(),
      build.clone(),
      probe_ty.clone(),
      probe.clone(),
      None,
    );
    let (semi_rows, _) = drain(&mut { semi }).await?;
    assert_same_multiset(
      semi_rows,
      build[..3]
        .iter()
        .cloned()
        .chain([build[4].clone()])
        .collect(),
      "right semi",
    );

    let anti = build_join(
      JoinKind::RightAnti,
      build_ty.clone(),
      build.clone(),
      probe_ty.clone(),
      probe.clone(),
      None,
    );
    let (anti_rows, _) = drain(&mut { anti }).await?;
    assert_same_multiset(anti_rows, vec![build[3].clone()], "right anti null build");

    for kind in [JoinKind::RightSemi, JoinKind::RightAnti] {
      let empty_build = build_join(
        kind,
        build_ty.clone(),
        Vec::new(),
        probe_ty.clone(),
        probe.clone(),
        None,
      );
      let (rows, _) = drain(&mut { empty_build }).await?;
      assert!(rows.is_empty(), "empty build {kind:?}");

      let empty_probe = build_join(
        kind,
        build_ty.clone(),
        build.clone(),
        probe_ty.clone(),
        Vec::new(),
        None,
      );
      let (rows, _) = drain(&mut { empty_probe }).await?;
      let expected = if kind == JoinKind::RightSemi {
        Vec::new()
      } else {
        build.clone()
      };
      assert_same_multiset(rows, expected, &format!("empty probe {kind:?}"));
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn right_semi_and_anti_filter_residual_over_probe_build_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let ty = vec![SqlType::Int8, SqlType::Int8];
    let build = vec![
      vec![OwnedDatum::Int8(1), OwnedDatum::Int8(10)],
      vec![OwnedDatum::Int8(1), OwnedDatum::Int8(20)],
      vec![OwnedDatum::Int8(2), OwnedDatum::Int8(30)],
      vec![OwnedDatum::Int8(3), OwnedDatum::Int8(40)],
      vec![OwnedDatum::Null, OwnedDatum::Int8(50)],
    ];
    let probe = vec![
      vec![OwnedDatum::Int8(1), OwnedDatum::Int8(10)],
      vec![OwnedDatum::Int8(1), OwnedDatum::Int8(20)],
      vec![OwnedDatum::Int8(2), OwnedDatum::Int8(99)],
      vec![OwnedDatum::Int8(3), OwnedDatum::Int8(40)],
      vec![OwnedDatum::Int8(4), OwnedDatum::Int8(10)],
    ];
    // Row layout for residuals is probe || build: probe value is col 1,
    // build value is col 3.
    let residual = Predicate::Ne(ScalarExpr::Col(1), ScalarExpr::Col(3));
    let expected_semi = vec![build[0].clone(), build[1].clone(), build[2].clone()];
    let expected_anti = vec![build[3].clone(), build[4].clone()];

    let mut residual_part_cnt = 0_usize;
    let mut always_part_cnt = 0_usize;
    let mut false_part_cnt = 0_usize;
    for (kind, expected) in [
      (JoinKind::RightSemi, expected_semi.clone()),
      (JoinKind::RightAnti, expected_anti.clone()),
    ] {
      let exec = build_join(
        kind,
        ty.clone(),
        build.clone(),
        ty.clone(),
        probe.clone(),
        Some(residual.clone()),
      );
      let (rows, _) = drain(&mut { exec }).await?;
      assert_eq!(rows.len(), expected.len());
      residual_part_cnt += rows.len();
      assert_same_multiset(rows, expected.clone(), &format!("residual {kind:?}"));

      let exec_always = build_join(
        kind,
        ty.clone(),
        build.clone(),
        ty.clone(),
        probe.clone(),
        Some(Predicate::always(true)),
      );
      let (rows, _) = drain(&mut { exec_always }).await?;
      let always_expected = if kind == JoinKind::RightSemi {
        build[..4].to_vec()
      } else {
        vec![build[4].clone()]
      };
      assert_eq!(rows.len(), always_expected.len());
      always_part_cnt += rows.len();
      assert_same_multiset(rows, always_expected, &format!("always true {kind:?}"));

      let exec_false = build_join(
        kind,
        ty.clone(),
        build.clone(),
        ty.clone(),
        probe.clone(),
        Some(Predicate::always(false)),
      );
      let (rows, _) = drain(&mut { exec_false }).await?;
      let false_expected = if kind == JoinKind::RightSemi {
        Vec::new()
      } else {
        build.clone()
      };
      assert_eq!(rows.len(), false_expected.len());
      false_part_cnt += rows.len();
      assert_same_multiset(rows, false_expected, &format!("always false {kind:?}"));
    }
    assert_eq!(residual_part_cnt, build.len());
    assert_eq!(always_part_cnt, build.len());
    assert_eq!(false_part_cnt, build.len());
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn right_semi_residual_duplicate_fanout_is_bounded() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let row_cnt = DEFAULT_CHUNK_ROW_CNT + 300;
    let ty = vec![SqlType::Int8];
    let build: Vec<DataRow> = (0..row_cnt)
      .map(|idx| vec![OwnedDatum::Int8(1 + (idx as i64 % 2))])
      .collect();
    let probe = vec![vec![OwnedDatum::Int8(1)]];
    let exec = build_join(
      JoinKind::RightSemi,
      ty.clone(),
      build.clone(),
      ty.clone(),
      probe.clone(),
      Some(Predicate::always(true)),
    );
    let (rows, batch_len_li) = drain(&mut { exec }).await?;
    assert!(
      batch_len_li.iter().all(|len| *len <= DEFAULT_CHUNK_ROW_CNT),
      "{batch_len_li:?}"
    );
    assert_eq!(rows.len(), row_cnt / 2);

    let anti = build_join(
      JoinKind::RightAnti,
      ty,
      build.clone(),
      vec![SqlType::Int8],
      probe,
      Some(Predicate::always(true)),
    );
    let (anti_rows, _) = drain(&mut { anti }).await?;
    assert_eq!(anti_rows.len(), row_cnt / 2);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn compiler_remaps_residual_for_left_build_right_semi_and_anti() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let i8_ty = ExprTy {
      sql_type: SqlType::Int8,
      nullable: true,
    };
    let bool_ty = ExprTy {
      sql_type: SqlType::Bool,
      nullable: true,
    };
    let mut plan = PlanIr::new();
    plan.stmt_kind = StmtKind::Select;
    let push_scan = |plan: &mut PlanIr, table_id: u64| -> Result<PlanId, Error> {
      let start = u32::try_from(plan.col_ref_li.len()).map_err(|_| Error::RowWidth)?;
      for idx in 1..=2 {
        plan.push_col_ref(ColId::new(idx)).map_err(Error::from)?;
      }
      let end = u32::try_from(plan.col_ref_li.len()).map_err(|_| Error::RowWidth)?;
      plan
        .push_node(PlanNode::Scan(Box::new(ScanNode {
          table_id: TableId::new(table_id),
          schema_sig: 1,
          col_li: start..end,
          key_slot: Some(0),
          sys_col_li: Vec::new(),
          filter: None,
          tier_policy: TierPolicy::HOT_ONLY,
          order_li: Vec::new(),
        })))
        .map_err(Error::from)
    };
    let left = push_scan(&mut plan, 1)?;
    let right = push_scan(&mut plan, 2)?;
    let l0 = plan
      .push_expr(ExprNode::Column(0), i8_ty)
      .map_err(Error::from)?;
    let r0 = plan
      .push_expr(ExprNode::Column(2), i8_ty)
      .map_err(Error::from)?;
    let eq = plan
      .push_expr(
        ExprNode::Binary {
          op: BinaryOp::Eq,
          left: l0,
          right: r0,
        },
        bool_ty,
      )
      .map_err(Error::from)?;
    let l1: ExprId = plan
      .push_expr(ExprNode::Column(1), i8_ty)
      .map_err(Error::from)?;
    let r1: ExprId = plan
      .push_expr(ExprNode::Column(3), i8_ty)
      .map_err(Error::from)?;
    let ne = plan
      .push_expr(
        ExprNode::Binary {
          op: BinaryOp::Ne,
          left: l1,
          right: r1,
        },
        bool_ty,
      )
      .map_err(Error::from)?;
    let on = plan
      .push_expr(ExprNode::And(eq, ne), bool_ty)
      .map_err(Error::from)?;
    let join_id = plan
      .push_node(PlanNode::Join(JoinNode {
        kind: PlanJoinKind::Semi,
        left,
        right,
        on: Some(on),
      }))
      .map_err(Error::from)?;
    plan.root = join_id;

    let build = vec![
      vec![OwnedDatum::Int8(1), OwnedDatum::Int8(10)],
      vec![OwnedDatum::Int8(1), OwnedDatum::Int8(20)],
      vec![OwnedDatum::Int8(2), OwnedDatum::Int8(30)],
      vec![OwnedDatum::Int8(3), OwnedDatum::Int8(40)],
    ];
    let probe = vec![
      vec![OwnedDatum::Int8(1), OwnedDatum::Int8(10)],
      vec![OwnedDatum::Int8(1), OwnedDatum::Int8(20)],
      vec![OwnedDatum::Int8(2), OwnedDatum::Int8(99)],
      vec![OwnedDatum::Int8(3), OwnedDatum::Int8(40)],
    ];
    for kind in [PlanJoinKind::Semi, PlanJoinKind::AntiSemi] {
      let mut test_plan = plan.clone();
      if let Some(PlanNode::Join(join)) = test_plan.node_mut(join_id) {
        join.kind = kind;
      }
      let build_rows = build.clone();
      let probe_rows = probe.clone();
      let leaf = Rc::new(RefCell::new(
        move |_plan: &anydb_plan::PlanRef<'_>, id: PlanId| -> MockLeafResult {
          let rows = if id == left {
            build_rows.clone()
          } else if id == right {
            probe_rows.clone()
          } else {
            return Ok(None);
          };
          Ok(Some(Box::new(PhysExec::Values(ValuesExec::new(
            vec![SqlType::Int8, SqlType::Int8],
            rows,
          )))))
        },
      ));
      let mut report = ReorderReport::default();
      report.join_kind_li.insert(join_id, JoinKindPlan::HashJoin);
      report.semi_build_left_li.insert(join_id);
      let mut exec = Compiler::<PgDialect, NoSysView, _, ScopedMemKvStore>::new(&test_plan, leaf)
        .with_reorder_report(Rc::new(report))
        .build_root()?;
      let rows = drain(&mut exec).await?.0;
      let expected = if kind == PlanJoinKind::Semi {
        vec![build[0].clone(), build[1].clone(), build[2].clone()]
      } else {
        vec![build[3].clone()]
      };
      assert_eq!(rows.len(), expected.len());
      assert_same_multiset(rows, expected, &format!("compiled right join {kind:?}"));
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
