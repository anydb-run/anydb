//! Strong pushdown classes, first-class UDF identity and error slimming.

use core::mem::size_of;

use anydb_base::{Datum, SqlType, WireReader, WireWriter};
use anydb_expr::{
  CompareClass, Error, EvalCtx, ExprId, ExprIr, ExprNode, FuncId, Result, RoutineId,
  class_compatible, comparison_class, eval_row, scalar_supported,
};

fn eval<'a>(node_li: &'a [ExprNode], ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  eval_row(&ExprIr::from_node_li(node_li), ExprId(0), ctx)
}

fn udf_hook<'a>(id: RoutineId, arg_li: &[Datum<'a>]) -> Result<Datum<'a>> {
  let base = i32::try_from(id.get()).unwrap_or(i32::MAX);
  let extra = i32::try_from(arg_li.len()).unwrap_or(i32::MAX);
  Ok(Datum::Int4(base.saturating_add(extra)))
}

#[test]
fn compare_class_codes_are_frozen_and_type_mapped() {
  let all = [
    CompareClass::SignedInt,
    CompareClass::UnsignedInt,
    CompareClass::Decimal,
    CompareClass::Real,
    CompareClass::Text,
    CompareClass::Bool,
    CompareClass::Bytea,
    CompareClass::Uuid,
    CompareClass::Time,
    CompareClass::Date,
    CompareClass::Timestamp,
    CompareClass::TimestampTz,
  ];
  for (index, class) in all.iter().enumerate() {
    assert_eq!(class.code(), index as u8 + 1);
    assert_eq!(CompareClass::from_code(class.code()), Some(*class));
  }
  assert_eq!(CompareClass::from_code(0), None);
  assert_eq!(CompareClass::from_code(13), None);

  assert_eq!(
    comparison_class(Some(SqlType::Int8)),
    Some(CompareClass::SignedInt)
  );
  assert_eq!(
    comparison_class(Some(SqlType::Uint4)),
    Some(CompareClass::UnsignedInt)
  );
  assert_eq!(
    comparison_class(Some(SqlType::Numeric)),
    Some(CompareClass::Decimal)
  );
  assert_eq!(
    comparison_class(Some(SqlType::Text)),
    Some(CompareClass::Text)
  );
  assert_eq!(comparison_class(Some(SqlType::Vector)), None);
  assert!(class_compatible(
    Some(CompareClass::Decimal),
    Some(CompareClass::SignedInt)
  ));
  assert!(!class_compatible(
    Some(CompareClass::SignedInt),
    Some(CompareClass::UnsignedInt)
  ));
  assert!(scalar_supported(SqlType::TimestampTz));
  assert!(!scalar_supported(SqlType::Vector));
}

#[test]
fn routine_identity_rejects_zero() {
  assert_eq!(RoutineId::new(0), None);
  assert_eq!(RoutineId::new(7).map(RoutineId::get), Some(7));
}

#[test]
fn func_and_node_identity_round_trip() -> Result<()> {
  let id = RoutineId::new(42).expect("routine");
  for value in [FuncId::Lower, FuncId::SqlUdf(id)] {
    let mut wire = WireWriter::default();
    value.encode(&mut wire)?;
    let mut reader = WireReader::new(&wire.buf);
    assert_eq!(FuncId::decode(&mut reader)?, value);
    assert!(reader.is_empty());
  }

  let node = ExprNode::SqlUdf(id);
  let mut wire = WireWriter::default();
  node.encode_udf(&mut wire)?;
  let mut reader = WireReader::new(&wire.buf);
  assert_eq!(ExprNode::decode_udf(&mut reader)?, node);
  assert_eq!(node.as_sql_udf(), Some(id));
  assert_eq!(ExprNode::Int4(1).as_sql_udf(), None);
  Ok(())
}

#[test]
fn udf_hook_evaluates_leaf_and_call_nodes() -> Result<()> {
  let id = RoutineId::new(7).expect("routine");
  let ctx = EvalCtx::new(&[], &[]).with_udf(udf_hook);
  assert_eq!(eval(&[ExprNode::SqlUdf(id)], &ctx)?, Datum::Int4(7));

  let node_li = [
    ExprNode::FuncCall {
      id: FuncId::SqlUdf(id),
      arg_li: 0..1,
    },
    ExprNode::Int4(10),
  ];
  let ir = ExprIr::new(&node_li, &[ExprId(1)]);
  assert_eq!(eval_row(&ir, ExprId(0), &ctx)?, Datum::Int4(8));
  Ok(())
}

#[test]
fn missing_udf_hook_is_an_error() {
  let id = RoutineId::new(7).expect("routine");
  let ctx = EvalCtx::new(&[], &[]);
  assert!(matches!(
    eval(&[ExprNode::SqlUdf(id)], &ctx),
    Err(Error::InvalidArgument("no SQL UDF callback is installed"))
  ));
}

#[test]
fn error_value_stays_within_one_cache_line() {
  assert!(size_of::<anydb_expr::Error>() <= 32);
}
