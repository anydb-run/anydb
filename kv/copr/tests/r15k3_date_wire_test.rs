//! Date wire sentinel widening when compiling `ParamValue::Date` to TiPB.

use anydb_base::SqlType;
use anydb_copr::compile_expr_ir;
use anydb_expr::{ColumnHint, EvalPolicy, ExprId, ExprIr, ExprNode, ParamValue, SchemaHint};
use anydb_kv::{KvResult, storage_field_type};
use anydb_kv_proto::tipb::ExprType;
use anydb_tuple::encode_i64;

#[test]
fn date_param_widens_infinity_sentinels_to_i64_extremes() -> KvResult<()> {
  let node_li = [ExprNode::Param(0)];
  let ir = ExprIr::new(&node_li, &[]);
  let param_hint_li = [ColumnHint::new(SqlType::Date)];
  let case_li = [
    (i32::MIN, i64::MIN),
    (i32::MAX, i64::MAX),
    (0, 0),
    (-10, -10),
    (20_000, 20_000),
  ];
  for (day, expected) in case_li {
    let param_value_li = [Some(ParamValue::Date(day))];
    let hint = SchemaHint::with_param_value(&[], &param_hint_li, &param_value_li);
    let expr = compile_expr_ir(&ir, ExprId(0), &hint, EvalPolicy::PG)?;
    assert_eq!(expr.tp, ExprType::Int64 as i32);
    assert_eq!(expr.val, encode_i64(expected).to_vec());
    assert_eq!(
      expr.field_type.map(|ft| ft.tp),
      Some(storage_field_type(SqlType::Date).tp)
    );
  }
  Ok(())
}
