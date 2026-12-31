//! r4d2a: mixed slot tables keep `Slot::Param` aligned on the vector paths.
//!
//! A plan slot id is not a parameter id: bound literals share the slot table
//! and `$2` may reach the slot table before `$1`. The vector kernel resolves
//! `ExprNode::Param(slot)` as a direct constant index, so the executor must
//! expand the slot table into a slot-aligned vector first. The offset filter
//! case pins the subtracting read direction against a borrowed lane view.

use core::cell::RefCell;
use std::{error::Error, rc::Rc};

use anydb_base::{Datum, OwnedDatum, TimeoutBudget};
use anydb_exec::{
  BoundScalar, EvalScratch, ExecContext, ExecutorMeta, FilterExec, PhysExec, Predicate,
  ProjectExec, ScalarExpr, SlotValue, ValuesExec,
};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_plan::{BoundValue, ExprTy, PlanIr, Slot};
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn Error>>;

fn ctx() -> ExecContext<PgDialect, NoSysView, ScopedMemKvStore> {
  ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty())
}

fn int_ty() -> ExprTy {
  ExprTy {
    sql_type: SqlType::Int8,
    nullable: true,
  }
}

fn int4_ty() -> ExprTy {
  ExprTy {
    sql_type: SqlType::Int4,
    nullable: true,
  }
}

fn bool_ty() -> ExprTy {
  ExprTy {
    sql_type: SqlType::Bool,
    nullable: true,
  }
}

fn param_slot(plan: &mut PlanIr, param_id: u32) -> ExprId {
  let slot = u32::try_from(plan.slot_li.len()).expect("slot count");
  plan.slot_li.push(Slot::Param(param_id));
  plan
    .push_expr(ExprNode::Param(slot), int_ty())
    .expect("param node")
}

fn literal_slot(plan: &mut PlanIr, text: &str) -> ExprId {
  let slot = u32::try_from(plan.slot_li.len()).expect("slot count");
  plan
    .slot_li
    .push(Slot::Literal(BoundValue::Text(text.to_owned())));
  plan
    .push_expr(ExprNode::Param(slot), int_ty())
    .expect("literal node")
}

fn bound_pred(plan: PlanIr, root: ExprId, param_li: Vec<OwnedDatum>) -> Predicate {
  Predicate::Bound(ScalarExpr::Bound(Box::new(BoundScalar {
    plan: Rc::new(plan),
    expr: root,
    slot: Rc::new(SlotValue {
      param_li,
      ..SlotValue::default()
    }),
  })))
}

fn int_exec(row_li: Vec<Vec<OwnedDatum>>) -> Box<PhysExec<ScopedMemKvStore>> {
  Box::new(PhysExec::Values(ValuesExec::new(
    vec![SqlType::Int8],
    row_li,
  )))
}

async fn collect_int_li(exec: &mut PhysExec<ScopedMemKvStore>) -> Result<Vec<i64>, Box<dyn Error>> {
  let mut ctx = ctx();
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
    for row in chunk.row_iter() {
      let value = match &row[0] {
        OwnedDatum::Int8(value) => *value,
        OwnedDatum::Int4(value) => i64::from(*value),
        other => return Err(format!("expected an int value, got {other:?}").into()),
      };
      out.push(value);
    }
  }
  Ok(out)
}

/// `$2` is bound before `$1` and an unreferenced literal occupies the last
/// slot, so bare parameter indexing reads both bounds swapped.
#[test]
fn filter_vector_mask_resolves_swapped_param_slots() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut plan = PlanIr::new();
    let column = plan.push_expr(ExprNode::Column(0), int_ty())?;
    let lower = param_slot(&mut plan, 1);
    let gt = plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Gt,
        left: column,
        right: lower,
      },
      bool_ty(),
    )?;
    let upper = param_slot(&mut plan, 0);
    let lt = plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Lt,
        left: column,
        right: upper,
      },
      bool_ty(),
    )?;
    let _unused = literal_slot(&mut plan, "unused");
    let root = plan.push_expr(ExprNode::And(gt, lt), bool_ty())?;
    let pred = bound_pred(plan, root, vec![OwnedDatum::Int8(10), OwnedDatum::Int8(3)]);
    let input = int_exec(vec![
      vec![OwnedDatum::Int8(1)],
      vec![OwnedDatum::Int8(5)],
      vec![OwnedDatum::Int8(12)],
    ]);
    let mut exec = PhysExec::Filter(FilterExec::new(input, pred, vec![SqlType::Int8]));
    assert_eq!(exec.name(), "Filter");
    let row_li = collect_int_li(&mut exec).await?;
    // Correct reading: `col > $2(3) AND col < $1(10)`. Swapped slot indices
    // would compare against `> 10 AND < 3` and emit nothing.
    assert_eq!(row_li, vec![5]);
    Ok::<(), Box<dyn Error>>(())
  }))?;
  Ok(())
}

/// One projected arithmetic item keeps its parameter lanes slot-aligned.
///
/// The vector project kernel runs on an `int4` lane, which is also the shape
/// where a bare parameter read silently subtracts the wrong parameter.
#[test]
fn project_vector_path_resolves_swapped_param_slots() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut plan = PlanIr::new();
    let column = plan.push_expr(ExprNode::Column(0), int4_ty())?;
    let step = param_slot(&mut plan, 1);
    let root = plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Sub,
        left: column,
        right: step,
      },
      int4_ty(),
    )?;
    let bound = ScalarExpr::Bound(Box::new(BoundScalar {
      plan: Rc::new(plan),
      expr: root,
      slot: Rc::new(SlotValue {
        param_li: vec![OwnedDatum::Int4(10), OwnedDatum::Int4(3)],
        ..SlotValue::default()
      }),
    }));
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int4],
      vec![vec![OwnedDatum::Int4(10)], vec![OwnedDatum::Int4(20)]],
    )));
    let mut exec = PhysExec::Project(ProjectExec::new(input, vec![bound], vec![SqlType::Int4]));
    assert_eq!(exec.name(), "Project");
    let row_li = collect_int_li(&mut exec).await?;
    // `col - $2(3)`; a bare parameter read would subtract `$1(10)`.
    assert_eq!(row_li, vec![7, 17]);
    Ok::<(), Box<dyn Error>>(())
  }))?;
  Ok(())
}

/// An offset filter reads the owning row through the subtracting path even
/// when a borrowed column view is present.
#[test]
fn offset_filter_reads_subtracting_row_under_lane_view() -> TestResult {
  let mut plan = PlanIr::new();
  let root = plan.push_expr(ExprNode::Column(1), int_ty())?;
  // The scratch-carrying slot is the production shape: it reads columns from
  // the borrowed lane view, which is exactly where a forward slice resolved
  // the wrong slots.
  let scratch = Rc::new(RefCell::new(EvalScratch::new(&PlanIr::as_ref(&plan))));
  let bound = ScalarExpr::Bound(Box::new(BoundScalar {
    plan: Rc::new(plan),
    expr: root,
    slot: Rc::new(SlotValue {
      scratch: Some(Rc::clone(&scratch)),
      ..SlotValue::default()
    }),
  }));
  let offset_expr = ScalarExpr::col_offset(bound, 1);
  let pred = Predicate::Ge(offset_expr, ScalarExpr::value(OwnedDatum::Int8(50)));
  // Joined schema: column 0 lives on the left, column 1 on the right. The
  // owning row holds the right-side row and the lane view holds both sides.
  let row = vec![OwnedDatum::Int8(99)];
  let col_li = vec![Datum::Int8(0), Datum::Int8(99)];
  assert!(pred.needs_row());
  assert!(pred.holds_with_col_li(&row, &col_li)?);
  let short = vec![OwnedDatum::Int8(7)];
  assert!(!pred.holds_with_col_li(&short, &col_li)?);
  Ok(())
}
