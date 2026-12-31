//! Deterministic constant folding and temporal predicate pushdown.

use core::str::FromStr;
use std::error::Error as StdError;

use anydb_base::{
  ColId, MICRO_PER_DAY, OwnedBit, OwnedDatum, OwnedTsQuery, OwnedTsVector, SqlDecimal,
};
use anydb_expr::{BinaryOp, ExprId, ExprNode, FuncId};
use anydb_plan::{
  BoundValue, Error as PlanError, ExprTy, OuterRef, ParamInfo, PlanId, PlanIr, Slot, SubqueryKind,
  SubqueryRef,
  opt::{OptimizerPipeline, fold::specialize_params, fold_constants},
};
use anydb_spi_type::SqlType;

use crate::support::{build_scan, expr};

const BOOL_TY: SqlType = SqlType::Bool;

fn slot_param(plan: &mut PlanIr, slot: u32, ty: SqlType) -> Result<ExprId, PlanError> {
  expr(plan, ExprNode::Param(slot), ty)
}

fn text_literal(plan: &mut PlanIr, text: &str, ty: SqlType) -> Result<ExprId, PlanError> {
  let slot = plan.push_slot(Slot::Literal(BoundValue::Text(text.to_owned())))?;
  slot_param(plan, slot, ty)
}

#[test]
fn date_interval_range_folds_and_pushes_to_scan() -> Result<(), Box<dyn StdError>> {
  let mut plan = PlanIr::new();
  let col_li = plan.push_expr(
    ExprNode::Column(0),
    ExprTy {
      sql_type: SqlType::Date,
      nullable: true,
    },
  )?;
  let lower_text = text_literal(&mut plan, "1995-09-01", SqlType::Unknown)?;
  let lower_date = expr(
    &mut plan,
    ExprNode::Cast {
      arg: lower_text,
      to: SqlType::Date,
      type_mod: -1,
    },
    SqlType::Date,
  )?;
  let lower = expr(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Ge,
      left: col_li,
      right: lower_date,
    },
    BOOL_TY,
  )?;

  let upper_col = plan.push_expr(
    ExprNode::Column(0),
    ExprTy {
      sql_type: SqlType::Date,
      nullable: true,
    },
  )?;
  let upper_base_text = text_literal(&mut plan, "1995-09-01", SqlType::Unknown)?;
  let upper_base = expr(
    &mut plan,
    ExprNode::Cast {
      arg: upper_base_text,
      to: SqlType::Date,
      type_mod: -1,
    },
    SqlType::Date,
  )?;
  let interval_text = text_literal(&mut plan, "13 months", SqlType::Unknown)?;
  let interval = expr(
    &mut plan,
    ExprNode::Cast {
      arg: interval_text,
      to: SqlType::Interval,
      type_mod: -1,
    },
    SqlType::Interval,
  )?;
  let add = expr(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Add,
      left: upper_base,
      right: interval,
    },
    SqlType::Timestamp,
  )?;
  let upper_cast = expr(
    &mut plan,
    ExprNode::Cast {
      arg: upper_col,
      to: SqlType::Timestamp,
      type_mod: -1,
    },
    SqlType::Timestamp,
  )?;
  let upper = expr(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Lt,
      left: upper_cast,
      right: add,
    },
    BOOL_TY,
  )?;
  let pred = expr(&mut plan, ExprNode::And(lower, upper), BOOL_TY)?;
  let scan = build_scan(&mut plan, 1, Some(pred))?;
  plan.root = scan;
  plan.col_ref_li.push(ColId::new(1));
  let slots_before = plan.slot_li.len();

  assert!(fold_constants(&mut plan));
  assert!(
    !fold_constants(&mut plan),
    "constant folding must be idempotent"
  );
  assert!(plan.slot_li.len() > slots_before);
  assert!(
    plan
      .slot_li
      .iter()
      .any(|slot| matches!(slot, Slot::Literal(BoundValue::Date(9770)))),
    "1996-10-01 must be folded to a date literal: {:?}",
    plan.slot_li
  );

  // The upper bound no longer wraps the date column in a time conversion.
  match plan.expr_node_li.get(upper.index()) {
    Some(ExprNode::Binary {
      op: BinaryOp::Lt,
      left,
      right,
    }) => {
      assert!(matches!(
        plan.expr_ir().node(*left),
        Some(ExprNode::Column(0))
      ));
      assert!(matches!(
        plan.expr_node_li.get(right.index()),
        Some(ExprNode::Param(_))
      ));
    }
    other => panic!("upper predicate stayed unfolded: {other:?}"),
  }
  Ok(())
}

#[test]
fn text_to_date_cast_folds_to_date_literal() -> Result<(), Box<dyn StdError>> {
  let mut plan = PlanIr::new();
  let text = text_literal(&mut plan, "1995-09-01", SqlType::Unknown)?;
  let cast = expr(
    &mut plan,
    ExprNode::Cast {
      arg: text,
      to: SqlType::Date,
      type_mod: -1,
    },
    SqlType::Date,
  )?;
  assert!(fold_constants(&mut plan));
  let slot = match plan.expr_ir().node(cast) {
    Some(ExprNode::Param(slot)) => *slot,
    other => panic!("date cast was not folded: {other:?}"),
  };
  assert_eq!(
    plan.slot_li.get(slot as usize),
    Some(&Slot::Literal(BoundValue::Date(9374)))
  );
  assert_eq!(plan.expr_ty(cast).sql_type, SqlType::Date);
  Ok(())
}

#[test]
fn integer_decimal_and_text_constants_fold() -> Result<(), Box<dyn StdError>> {
  let mut plan = PlanIr::new();
  let one = expr(&mut plan, ExprNode::Int4(1), SqlType::Int4)?;
  let two = expr(&mut plan, ExprNode::Int4(2), SqlType::Int4)?;
  let three = expr(&mut plan, ExprNode::Int4(3), SqlType::Int4)?;
  let mul = expr(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Mul,
      left: two,
      right: three,
    },
    SqlType::Int4,
  )?;
  let sum = expr(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Add,
      left: one,
      right: mul,
    },
    SqlType::Int4,
  )?;

  let ten = text_literal(&mut plan, "10.5", SqlType::Numeric)?;
  let half = text_literal(&mut plan, "0.5", SqlType::Numeric)?;
  let ten_num = expr(
    &mut plan,
    ExprNode::Cast {
      arg: ten,
      to: SqlType::Numeric,
      type_mod: -1,
    },
    SqlType::Numeric,
  )?;
  let half_num = expr(
    &mut plan,
    ExprNode::Cast {
      arg: half,
      to: SqlType::Numeric,
      type_mod: -1,
    },
    SqlType::Numeric,
  )?;
  let diff = expr(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Sub,
      left: ten_num,
      right: half_num,
    },
    SqlType::Numeric,
  )?;

  let hello = expr(&mut plan, ExprNode::Text("hel"), SqlType::Text)?;
  let lo = expr(&mut plan, ExprNode::Text("lo"), SqlType::Text)?;
  let concat = expr(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Concat,
      left: hello,
      right: lo,
    },
    SqlType::Text,
  )?;

  assert!(fold_constants(&mut plan));
  assert_eq!(plan.expr_node_li[mul.index()], ExprNode::Int4(6));
  assert_eq!(plan.expr_node_li[sum.index()], ExprNode::Int4(7));
  let numeric_slot = match plan.expr_node_li[diff.index()] {
    ExprNode::Param(slot) => slot,
    ref other => panic!("numeric expression was not folded: {other:?}"),
  };
  let Slot::Literal(BoundValue::Numeric(text)) = &plan.slot_li[numeric_slot as usize] else {
    panic!("numeric fold did not produce a numeric slot");
  };
  assert_eq!(SqlDecimal::from_str(text)?, SqlDecimal::from_str("10")?);
  let text_slot = match plan.expr_node_li[concat.index()] {
    ExprNode::Param(slot) => slot,
    ref other => panic!("text expression was not folded: {other:?}"),
  };
  assert_eq!(
    plan.slot_li.get(text_slot as usize),
    Some(&Slot::Literal(BoundValue::Text("hello".to_owned())))
  );
  Ok(())
}

#[test]
fn date_interval_arithmetic_folds_to_timestamp_literal() -> Result<(), Box<dyn StdError>> {
  let mut plan = PlanIr::new();
  let date_text = text_literal(&mut plan, "1995-09-01", SqlType::Unknown)?;
  let date = expr(
    &mut plan,
    ExprNode::Cast {
      arg: date_text,
      to: SqlType::Date,
      type_mod: -1,
    },
    SqlType::Date,
  )?;
  let interval_text = text_literal(&mut plan, "13 months", SqlType::Unknown)?;
  let interval = expr(
    &mut plan,
    ExprNode::Cast {
      arg: interval_text,
      to: SqlType::Interval,
      type_mod: -1,
    },
    SqlType::Interval,
  )?;
  let add = expr(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Add,
      left: date,
      right: interval,
    },
    SqlType::Timestamp,
  )?;
  assert!(fold_constants(&mut plan));
  let slot = match plan.expr_node_li[add.index()] {
    ExprNode::Param(slot) => slot,
    ref other => panic!("date + interval was not folded: {other:?}"),
  };
  let expected = i64::from(9770_i32) * MICRO_PER_DAY;
  assert_eq!(
    plan.slot_li.get(slot as usize),
    Some(&Slot::Literal(BoundValue::Timestamp(expected)))
  );
  Ok(())
}

#[test]
fn date_add_folds_to_timestamp_literal() -> Result<(), Box<dyn StdError>> {
  let mut plan = PlanIr::new();
  let base_text = text_literal(&mut plan, "1997-07-01", SqlType::Unknown)?;
  let base = expr(
    &mut plan,
    ExprNode::Cast {
      arg: base_text,
      to: SqlType::Timestamp,
      type_mod: -1,
    },
    SqlType::Timestamp,
  )?;
  let interval_text = text_literal(&mut plan, "3 months", SqlType::Unknown)?;
  let interval = expr(
    &mut plan,
    ExprNode::Cast {
      arg: interval_text,
      to: SqlType::Interval,
      type_mod: -1,
    },
    SqlType::Interval,
  )?;
  let arg_start = plan.mark_expr_arg();
  plan.push_expr_arg(base)?;
  plan.push_expr_arg(interval)?;
  let arg_li = plan.expr_arg_range_tail(arg_start)?;
  let call = expr(
    &mut plan,
    ExprNode::FuncCall {
      id: FuncId::DateAdd,
      arg_li,
    },
    SqlType::Timestamp,
  )?;
  assert!(fold_constants(&mut plan));
  let slot = match plan.expr_node_li[call.index()] {
    ExprNode::Param(slot) => slot,
    ref other => panic!("date_add was not folded: {other:?}"),
  };
  let expected = i64::from(10135_i32) * MICRO_PER_DAY;
  assert_eq!(
    plan.slot_li.get(slot as usize),
    Some(&Slot::Literal(BoundValue::Timestamp(expected)))
  );
  Ok(())
}

#[test]
fn case_coalesce_nullif_and_three_valued_logic_fold() -> Result<(), Box<dyn StdError>> {
  let mut plan = PlanIr::new();
  let null = expr(&mut plan, ExprNode::Null, SqlType::Unknown)?;
  let one = expr(&mut plan, ExprNode::Int4(1), SqlType::Int4)?;
  let two = expr(&mut plan, ExprNode::Int4(2), SqlType::Int4)?;

  let arg_start = plan.mark_expr_arg();
  plan.push_expr_arg(null)?;
  plan.push_expr_arg(one)?;
  let when_li = plan.expr_arg_range_tail(arg_start)?;
  let case = expr(
    &mut plan,
    ExprNode::Case {
      when_li,
      default: two,
    },
    SqlType::Int4,
  )?;

  let arg_start = plan.mark_expr_arg();
  plan.push_expr_arg(null)?;
  plan.push_expr_arg(two)?;
  let coalesce_range = plan.expr_arg_range_tail(arg_start)?;
  let coalesce = expr(&mut plan, ExprNode::Coalesce(coalesce_range), SqlType::Int4)?;

  let nullif = expr(&mut plan, ExprNode::NullIf(one, one), SqlType::Int4)?;
  let nullif_keep = expr(&mut plan, ExprNode::NullIf(one, two), SqlType::Int4)?;

  let false_li = expr(&mut plan, ExprNode::Bool(false), BOOL_TY)?;
  let true_li = expr(&mut plan, ExprNode::Bool(true), BOOL_TY)?;
  let null_and_false = expr(&mut plan, ExprNode::And(null, false_li), BOOL_TY)?;
  let null_and_true = expr(&mut plan, ExprNode::And(null, true_li), BOOL_TY)?;
  let null_or_true = expr(&mut plan, ExprNode::Or(null, true_li), BOOL_TY)?;
  let null_or_false = expr(&mut plan, ExprNode::Or(null, false_li), BOOL_TY)?;
  let null_cast = expr(
    &mut plan,
    ExprNode::Cast {
      arg: null,
      to: SqlType::Int4,
      type_mod: -1,
    },
    SqlType::Int4,
  )?;

  assert!(fold_constants(&mut plan));
  assert_eq!(plan.expr_node_li[case.index()], ExprNode::Int4(2));
  assert_eq!(plan.expr_node_li[coalesce.index()], ExprNode::Int4(2));
  assert_eq!(plan.expr_node_li[nullif.index()], ExprNode::Null);
  assert_eq!(plan.expr_node_li[nullif_keep.index()], ExprNode::Int4(1));
  assert_eq!(
    plan.expr_node_li[null_and_false.index()],
    ExprNode::Bool(false)
  );
  assert_eq!(plan.expr_node_li[null_and_true.index()], ExprNode::Null);
  assert_eq!(
    plan.expr_node_li[null_or_true.index()],
    ExprNode::Bool(true)
  );
  assert_eq!(plan.expr_node_li[null_or_false.index()], ExprNode::Null);
  assert_eq!(plan.expr_node_li[null_cast.index()], ExprNode::Null);
  Ok(())
}

#[test]
fn unsafe_or_non_constant_subtrees_stay_unfolded() -> Result<(), Box<dyn StdError>> {
  let mut plan = PlanIr::new();
  let col = expr(&mut plan, ExprNode::Column(0), SqlType::Int4)?;
  let one = expr(&mut plan, ExprNode::Int4(1), SqlType::Int4)?;
  let col_add = expr(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Add,
      left: col,
      right: one,
    },
    SqlType::Int4,
  )?;

  let random = expr(
    &mut plan,
    ExprNode::FuncCall {
      id: FuncId::Random,
      arg_li: 0..0,
    },
    SqlType::Float8,
  )?;

  let sub_slot = plan.push_slot(Slot::Subquery(SubqueryRef {
    plan: PlanId(0),
    kind: SubqueryKind::Scalar,
    left_li: 0..0,
    elem_ty: SqlType::Unknown,
  }))?;
  let sub_param = slot_param(&mut plan, sub_slot, SqlType::Int4)?;
  let sub_add = expr(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Add,
      left: sub_param,
      right: one,
    },
    SqlType::Int4,
  )?;

  let outer_slot = plan.push_slot(Slot::OuterRef(OuterRef {
    depth: 1,
    col_slot: 0,
  }))?;
  let outer_param = slot_param(&mut plan, outer_slot, SqlType::Int4)?;
  let outer_add = expr(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Add,
      left: outer_param,
      right: one,
    },
    SqlType::Int4,
  )?;

  let param_slot = plan.push_slot(Slot::Param(0))?;
  let runtime_param = slot_param(&mut plan, param_slot, SqlType::Int4)?;
  let param_add = expr(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Add,
      left: runtime_param,
      right: one,
    },
    SqlType::Int4,
  )?;

  let zero = expr(&mut plan, ExprNode::Int4(0), SqlType::Int4)?;
  let div_zero = expr(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Div,
      left: one,
      right: zero,
    },
    SqlType::Int4,
  )?;
  let max = expr(&mut plan, ExprNode::Int4(i32::MAX), SqlType::Int4)?;
  let overflow = expr(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Add,
      left: max,
      right: one,
    },
    SqlType::Int4,
  )?;

  let tz_text = text_literal(&mut plan, "2024-01-01 00:00:00+00", SqlType::Unknown)?;
  let tz_cast = expr(
    &mut plan,
    ExprNode::Cast {
      arg: tz_text,
      to: SqlType::TimestampTz,
      type_mod: -1,
    },
    SqlType::TimestampTz,
  )?;

  assert!(!fold_constants(&mut plan));
  for id in [
    col_add, sub_add, outer_add, param_add, overflow, tz_cast, random, div_zero,
  ] {
    assert!(
      matches!(
        plan.expr_node_li[id.index()],
        ExprNode::Binary { .. } | ExprNode::FuncCall { .. } | ExprNode::Cast { .. }
      ),
      "node {id:?} was unexpectedly folded: {:?}",
      plan.expr_node_li[id.index()]
    );
  }
  Ok(())
}

#[test]
fn fold_pipeline_entry_point_matches_free_function() -> Result<(), Box<dyn StdError>> {
  let mut plan = PlanIr::new();
  let a = expr(&mut plan, ExprNode::Int8(2), SqlType::Int8)?;
  let b = expr(&mut plan, ExprNode::Int8(5), SqlType::Int8)?;
  let mul = expr(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Mul,
      left: a,
      right: b,
    },
    SqlType::Int8,
  )?;
  assert!(OptimizerPipeline::fold_constants(&mut plan));
  assert_eq!(plan.expr_node_li[mul.index()], ExprNode::Int8(10));
  Ok(())
}

#[test]
fn specialize_only_matching_predicate_parameters() -> Result<(), Box<dyn StdError>> {
  let mut plan = PlanIr::new();
  for (id, ty) in [
    (0, SqlType::Text),
    (1, SqlType::TimestampTz),
    (2, SqlType::Text),
  ] {
    plan.param_li.push(ParamInfo {
      id,
      name_id: None,
      sql_type: ty,
      nullable: true,
    });
    let slot = plan.push_slot(Slot::Param(id))?;
    let right = slot_param(&mut plan, slot, ty)?;
    if id != 2 {
      let left = expr(&mut plan, ExprNode::Column(id), ty)?;
      expr(
        &mut plan,
        ExprNode::Binary {
          op: BinaryOp::Eq,
          left,
          right,
        },
        BOOL_TY,
      )?;
    }
  }
  for text in ["v04%", "v05%"] {
    let mut local = plan.clone();
    specialize_params(
      &mut local,
      &[
        OwnedDatum::Text(text.into()),
        OwnedDatum::timestamp_micros(0).unwrap(),
        OwnedDatum::Text("projection".into()),
      ],
    );
    assert_eq!(
      local.slot_li[0],
      Slot::Literal(BoundValue::Text(text.into()))
    );
    assert_eq!(local.slot_li[1..], plan.slot_li[1..]);
    assert_eq!(plan.slot_li[0], Slot::Param(0));
  }
  Ok(())
}

#[test]
fn numeric_literals_keep_special_values() {
  for text in ["NaN", "Infinity", "-Infinity", "123.450"] {
    let Some(OwnedDatum::Numeric(value)) = BoundValue::Numeric(text.into()).to_datum() else {
      panic!("lost numeric type for {text}");
    };
    assert_eq!(value, SqlDecimal::from_str(text).unwrap());
  }
  assert!(BoundValue::Numeric("x".into()).to_datum().is_none());
}

#[test]
fn specialize_params_keeps_df1_38_params_unfolded() -> Result<(), Box<dyn StdError>> {
  for (ty, datum) in [
    (
      SqlType::MacAddr,
      OwnedDatum::MacAddr([0x08, 0x00, 0x2b, 0x01, 0x02, 0x03]),
    ),
    (
      SqlType::MacAddr8,
      OwnedDatum::MacAddr8([0x08, 0x00, 0x2b, 0xff, 0xfe, 0x01, 0x02, 0x03]),
    ),
    (
      SqlType::Bit,
      OwnedDatum::Bit(OwnedBit::from_bits(3, &[0xa0]).expect("valid bit")),
    ),
    (
      SqlType::TsVector,
      OwnedDatum::TsVector(
        OwnedTsVector::from_wire(vec![1, 3, b'f', b'o', b'o', 0, b'A'].into_boxed_slice())
          .expect("valid tsvector"),
      ),
    ),
    (
      SqlType::TsQuery,
      OwnedDatum::TsQuery(
        OwnedTsQuery::from_wire(vec![0x01, 3, b'f', b'o', b'o'].into_boxed_slice())
          .expect("valid tsquery"),
      ),
    ),
  ] {
    let mut plan = PlanIr::new();
    plan.param_li.push(ParamInfo {
      id: 0,
      name_id: None,
      sql_type: ty,
      nullable: false,
    });
    let slot = plan.push_slot(Slot::Param(0))?;
    let lhs = slot_param(&mut plan, slot, ty)?;
    let rhs = expr(&mut plan, ExprNode::Column(0), ty)?;
    let _pred = expr(
      &mut plan,
      ExprNode::Binary {
        op: BinaryOp::Eq,
        left: lhs,
        right: rhs,
      },
      BOOL_TY,
    )?;
    let before = plan.slot_li[slot as usize].clone();
    specialize_params(&mut plan, &[datum]);
    assert_eq!(plan.slot_li[slot as usize], before);
  }
  Ok(())
}
