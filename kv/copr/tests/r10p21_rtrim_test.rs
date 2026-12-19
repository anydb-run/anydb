//! TiPB signature lowering for `rtrim`.

use anydb_base::SqlType;
use anydb_copr::compile_expr_ir;
use anydb_expr::{ColumnHint, EvalPolicy, ExprId, ExprIr, ExprNode, FuncId, SchemaHint};
use anydb_kv::KvResult;
use anydb_kv_proto::tipb::ScalarFuncSig;

#[test]
fn rtrim_lowers_to_the_tipb_rtrim_signature() -> KvResult<()> {
  let hint_li = [ColumnHint::new(SqlType::Text)];
  let node_li = [
    ExprNode::Column(0),
    ExprNode::FuncCall {
      id: FuncId::Rtrim,
      arg_li: 0..1,
    },
  ];
  let arg_li = [ExprId(0)];
  let ir = ExprIr::new(&node_li, &arg_li);
  let hint = SchemaHint::new(&hint_li, &[]);
  let expr = compile_expr_ir(&ir, ExprId(1), &hint, EvalPolicy::PG)?;
  assert_eq!(expr.sig, ScalarFuncSig::Rtrim as i32);
  assert_eq!(expr.child_li.len(), 1);
  Ok(())
}
