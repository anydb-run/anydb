//! PostgreSQL `json_strip_nulls` on the textual `json` type.

use anydb_base::Datum;
use anydb_expr::{EvalCtx, ExprId, ExprIr, ExprNode, FuncId, eval_row};

fn strip(input: &str) -> String {
  let node_li = [
    ExprNode::Column(0),
    ExprNode::FuncCall {
      id: FuncId::JsonStripNulls,
      arg_li: 0..1,
    },
  ];
  let arg_li = [ExprId(0)];
  let ir = ExprIr::new(&node_li, &arg_li);
  let col_li = [Datum::Text(input)];
  let ctx = EvalCtx::new(&col_li, &[]);
  let out = eval_row(&ir, ExprId(1), &ctx).expect("json_strip_nulls");
  out.as_text().expect("json text").to_owned()
}

#[test]
fn strip_nulls_removes_object_members_only() {
  let case_li = [
    (r#"{"a":1,"b":null}"#, r#"{"a":1}"#),
    (r#"{"a":{"b":null,"c":2},"d":null}"#, r#"{"a":{"c":2}}"#),
    (r#"{"a":[null,1]}"#, r#"{"a":[null,1]}"#),
    ("null", "null"),
    (r#"{"a":1}"#, r#"{"a":1}"#),
  ];
  for (input, expected) in case_li {
    assert_eq!(strip(input), expected, "{input}");
  }
}
