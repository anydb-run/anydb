use std::{
  cell::{Cell, RefCell},
  rc::Rc,
};

use anydb_base::{OwnedDatum, SqlDecimal, TimeoutBudget};
use anydb_exec::{DataRow, Error as ExecError, ExecContext, compile_rc};
use anydb_expr::{BinaryOp, ExprNode};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_plan::{
  AggFunc, AggItem, AggregateNode, OuterRef, OutputCol, PlanIr, PlanNode, ProjectItem, Slot,
  SubqueryKind, SubqueryRef,
};
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use hio::MockRuntime;

use super::{
  INNER_TABLE_ID, OUTER_TABLE_ID, TableSpec, TestLeaf, TestResult, drain_exec, int, push_scan, ty,
};

#[test]
fn correlated_scalar_agg_enforces_work_mem_for_group_state() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let outer_rows = vec![vec![int(1), int(1)]];
    let inner_rows: Vec<DataRow> = (1..=80_i64).map(|key| vec![int(key), int(key)]).collect();
    let mut plan = PlanIr::default();
    let o_scan = push_scan(&mut plan, OUTER_TABLE_ID, 2)?;
    let i_scan = push_scan(&mut plan, INNER_TABLE_ID, 2)?;
    let ik = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
    let o_slot = plan.push_slot(Slot::OuterRef(OuterRef {
      depth: 1,
      col_slot: 1,
    }))?;
    let ok = plan.push_expr(ExprNode::Param(o_slot), ty(SqlType::Int8))?;
    let eq = plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Eq,
        left: ik,
        right: ok,
      },
      ty(SqlType::Bool),
    )?;
    let flt = plan.push_node(PlanNode::Filter {
      input: i_scan,
      pred: eq,
    })?;
    let agg_idx = plan.push_agg_item(AggItem {
      func: AggFunc::Count,
      arg: None,
      delim: None,
      order_li: 0..0,
      distinct: false,
      filter: None,
      within_group_dir: None,
    })?;
    let ref_start = u32::try_from(plan.agg_ref_li.len())?;
    plan.agg_ref_li.push(agg_idx);
    let ref_end = u32::try_from(plan.agg_ref_li.len())?;
    let agg_node = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
      input: flt,
      group_li: 0..0,
      agg_li: ref_start..ref_end,
      having: None,
      grouping_set_li: Vec::new(),
    })))?;
    let sub_slot = plan.push_slot(Slot::Subquery(SubqueryRef {
      plan: agg_node,
      kind: SubqueryKind::Scalar,
      left_li: 0..0,
      elem_ty: SqlType::Unknown,
    }))?;
    let s_sub = plan.push_expr(ExprNode::Param(sub_slot), ty(SqlType::Int8))?;
    let id_col = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
    let p_start = u32::try_from(plan.project_item_li.len())?;
    for expr in [id_col, s_sub] {
      plan.project_item_li.push(ProjectItem { expr, name_id: 0 });
    }
    let p_end = u32::try_from(plan.project_item_li.len())?;
    plan.root = plan.push_node(PlanNode::Project {
      input: o_scan,
      item_li: p_start..p_end,
    })?;
    plan.output_li = vec![
      OutputCol {
        name_id: 0,
        sql_type: SqlType::Int8,
        type_mod: -1,
        elem_type: None,
        enum_type_oid: None,
        nullable: true,
        hidden: false,
      };
      2
    ];
    let outer_cnt = Rc::new(Cell::new(0));
    let inner_cnt = Rc::new(Cell::new(0));
    let leaf = Rc::new(RefCell::new(TestLeaf {
      outer: TableSpec {
        schema: vec![SqlType::Int8, SqlType::Int8],
        rows: outer_rows,
        batch_size: 2,
        scan_cnt: outer_cnt,
      },
      inner: TableSpec {
        schema: vec![SqlType::Int8, SqlType::Int8],
        rows: inner_rows,
        batch_size: 4,
        scan_cnt: inner_cnt,
      },
    }));
    let mut exec = compile_rc::<PgDialect, NoSysView, ScopedMemKvStore, _>(Rc::new(plan), leaf)?;
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty())
        .with_work_mem(64);
    let err = loop {
      match exec.next_chunk(&mut ctx).await {
        Ok(Some(_)) => continue,
        Ok(None) => panic!("scalar aggregate state must honor work_mem"),
        Err(err) => break err,
      }
    };
    assert!(
      matches!(err, ExecError::WorkMemExceeded),
      "unexpected error: {err:?}"
    );
    Ok(())
  }))
}

#[test]
fn rl8_02_scalar_agg_unmatched_group_overflow_does_not_throw() -> TestResult {
  use anydb_expr::{EvalPolicy, UnaryOp};
  use anydb_plan::opt::OptimizerPipeline;

  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    // 1. `SELECT t.k, (SELECT SUM(s.a + s.b) FROM s WHERE s.k = t.k) FROM t`
    // 2. `SELECT t.k, (SELECT SUM(s.a) FROM s WHERE s.k = t.k AND (s.a + s.b) > 0) FROM t`
    // 3. `SELECT t.k, (SELECT SUM(-s.a) FROM s WHERE s.k = t.k) FROM t`
    for case in 0..3_u8 {
      let mut plan = PlanIr::default();
      let o_scan = push_scan(&mut plan, OUTER_TABLE_ID, 1)?;
      let i_scan = push_scan(&mut plan, INNER_TABLE_ID, 3)?;
      let ik = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
      let ia = plan.push_expr(ExprNode::Column(1), ty(SqlType::Int8))?;
      let ib = plan.push_expr(ExprNode::Column(2), ty(SqlType::Int8))?;
      let o_slot = plan.push_slot(Slot::OuterRef(OuterRef {
        depth: 1,
        col_slot: 0,
      }))?;
      let ok = plan.push_expr(ExprNode::Param(o_slot), ty(SqlType::Int8))?;
      let corr_eq = plan.push_expr(
        ExprNode::Binary {
          op: BinaryOp::Eq,
          left: ik,
          right: ok,
        },
        ty(SqlType::Bool),
      )?;
      let pred = if case == 1 {
        let sum_ab = plan.push_expr(
          ExprNode::Binary {
            op: BinaryOp::Add,
            left: ia,
            right: ib,
          },
          ty(SqlType::Int8),
        )?;
        let zero = plan.push_expr(ExprNode::Int8(0), ty(SqlType::Int8))?;
        let gt_zero = plan.push_expr(
          ExprNode::Binary {
            op: BinaryOp::Gt,
            left: sum_ab,
            right: zero,
          },
          ty(SqlType::Bool),
        )?;
        plan.push_expr(ExprNode::And(corr_eq, gt_zero), ty(SqlType::Bool))?
      } else {
        corr_eq
      };
      let flt = plan.push_node(PlanNode::Filter {
        input: i_scan,
        pred,
      })?;
      let agg_arg = match case {
        0 => plan.push_expr(
          ExprNode::Binary {
            op: BinaryOp::Add,
            left: ia,
            right: ib,
          },
          ty(SqlType::Int8),
        )?,
        1 => ia,
        _ => plan.push_expr(
          ExprNode::Unary {
            op: UnaryOp::Neg,
            arg: ia,
          },
          ty(SqlType::Int8),
        )?,
      };
      let agg_idx = plan.push_agg_item(AggItem {
        func: AggFunc::Sum,
        arg: Some(agg_arg),
        delim: None,
        order_li: 0..0,
        distinct: false,
        filter: None,
        within_group_dir: None,
      })?;
      let ref_start = u32::try_from(plan.agg_ref_li.len())?;
      plan.agg_ref_li.push(agg_idx);
      let ref_end = u32::try_from(plan.agg_ref_li.len())?;
      let agg_node = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
        input: flt,
        group_li: 0..0,
        agg_li: ref_start..ref_end,
        having: None,
        grouping_set_li: Vec::new(),
      })))?;
      let sub_slot = plan.push_slot(Slot::Subquery(SubqueryRef {
        plan: agg_node,
        kind: SubqueryKind::Scalar,
        left_li: 0..0,
        elem_ty: SqlType::Unknown,
      }))?;
      let s_sub = plan.push_expr(ExprNode::Param(sub_slot), ty(SqlType::Numeric))?;
      let t_k = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
      let p_start = u32::try_from(plan.project_item_li.len())?;
      for expr in [t_k, s_sub] {
        plan.project_item_li.push(ProjectItem { expr, name_id: 0 });
      }
      let p_end = u32::try_from(plan.project_item_li.len())?;
      plan.root = plan.push_node(PlanNode::Project {
        input: o_scan,
        item_li: p_start..p_end,
      })?;
      plan.output_li = vec![
        OutputCol {
          name_id: 0,
          sql_type: SqlType::Int8,
          type_mod: -1,
          elem_type: None,
          enum_type_oid: None,
          nullable: true,
          hidden: false,
        },
        OutputCol {
          name_id: 0,
          sql_type: SqlType::Numeric,
          type_mod: -1,
          elem_type: None,
          enum_type_oid: None,
          nullable: true,
          hidden: false,
        },
      ];

      let _ = OptimizerPipeline::optimize_logical(&mut plan, EvalPolicy::PG);
      assert!(
        plan
          .slot_li
          .iter()
          .any(|slot| matches!(slot, Slot::Subquery(_))),
        "case {case}: overflow-prone inner scalar agg must not eagerly decorrelate"
      );

      let inner_rows = if case == 2 {
        vec![
          vec![int(1), int(10), int(0)],
          vec![int(999), int(i64::MIN), int(0)],
        ]
      } else {
        vec![
          vec![int(1), int(10), int(20)],
          vec![int(999), int(i64::MAX), int(1)],
        ]
      };
      let leaf = Rc::new(RefCell::new(TestLeaf {
        outer: TableSpec {
          schema: vec![SqlType::Int8],
          rows: vec![vec![int(1)]],
          batch_size: 2,
          scan_cnt: Rc::new(Cell::new(0)),
        },
        inner: TableSpec {
          schema: vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
          rows: inner_rows,
          batch_size: 2,
          scan_cnt: Rc::new(Cell::new(0)),
        },
      }));
      let mut exec = compile_rc::<PgDialect, NoSysView, ScopedMemKvStore, _>(Rc::new(plan), leaf)?;
      let rows = drain_exec(&mut exec).await?;
      let expected_sum = match case {
        0 => 30_i64,
        1 => 10_i64,
        _ => -10_i64,
      };
      assert_eq!(
        rows,
        vec![vec![
          int(1),
          OwnedDatum::Numeric(SqlDecimal::from(expected_sum))
        ]],
        "case {case}: unmatched overflowing group must not trigger overflow"
      );
    }
    Ok(())
  }))
}
