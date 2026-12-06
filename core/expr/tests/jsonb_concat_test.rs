//! PostgreSQL `jsonb || jsonb` array flattening.

use anydb_base::{Datum, JsonbDoc, OwnedDatum};
use anydb_expr::{EvalCtx, ExprId, ExprIr, ExprNode, FuncId, eval_row};

/// Concatenates two JSON texts and renders the JSONB result.
fn concat(left: &str, right: &str) -> String {
  let left_doc = JsonbDoc::from_json_str(left).expect("left document");
  let right_doc = JsonbDoc::from_json_str(right).expect("right document");
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::FuncCall {
      id: FuncId::JsonbConcat,
      arg_li: 0..2,
    },
  ];
  let col_li = [
    Datum::Jsonb(left_doc.as_bytes()),
    Datum::Jsonb(right_doc.as_bytes()),
  ];
  let arg_li = [ExprId(0), ExprId(1)];
  let ir = ExprIr::new(&node_li, &arg_li);
  let ctx = EvalCtx::new(&col_li, &[]);
  let OwnedDatum::Jsonb(raw) = eval_row(&ir, ExprId(2), &ctx)
    .expect("jsonb concat")
    .into_owned()
  else {
    panic!("expected jsonb");
  };
  JsonbDoc::from_raw_bytes(raw)
    .expect("result document")
    .to_json_string()
}

#[test]
fn concat_flattens_against_an_array_operand() {
  let case_li = [
    ("[1,2]", "3", "[1,2,3]"),
    ("3", "[1,2]", "[3,1,2]"),
    (r#"{"a":1}"#, "[1,2]", r#"[{"a":1},1,2]"#),
    ("[1,2]", r#"{"a":1}"#, r#"[1,2,{"a":1}]"#),
    ("[1,2]", "null", "[1,2,null]"),
    ("null", "[1,2]", "[null,1,2]"),
  ];
  for (left, right, want) in case_li {
    assert_eq!(concat(left, right), want, "{left} || {right}");
  }
}

/// Evaluates text JSON `left @> right` through `FuncId::JsonbContains`.
fn contains(left: &str, right: &str) -> bool {
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::FuncCall {
      id: FuncId::JsonbContains,
      arg_li: 0..2,
    },
  ];
  let col_li = [Datum::Text(left), Datum::Text(right)];
  let arg_li = [ExprId(0), ExprId(1)];
  let ir = ExprIr::new(&node_li, &arg_li);
  let ctx = EvalCtx::new(&col_li, &[]);
  matches!(
    eval_row(&ir, ExprId(2), &ctx)
      .expect("jsonb contains")
      .into_owned(),
    OwnedDatum::Bool(true)
  )
}

#[test]
fn containment_handles_scalar_numeric_and_large_array() {
  // An array contains a scalar operand, which the old value-tree walk missed.
  assert!(contains("[1,2]", "1"));
  // Numbers compare by value, so the integer and decimal spellings match.
  assert!(contains("[1]", "[1.0]"));
  // 20 x 20 candidates exceed the naive pairwise bound while staying tiny.
  let outer = format!(
    "[{}]",
    (0..20)
      .map(|value| value.to_string())
      .collect::<Vec<_>>()
      .join(",")
  );
  assert!(contains(&outer, &outer));
  assert!(!contains(&outer, "[20]"));
}

#[test]
fn concat_keeps_array_and_object_pair_rule() {
  assert_eq!(concat("[1,2]", "[3]"), "[1,2,3]");
  assert_eq!(concat(r#"{"a":1}"#, r#"{"b":2}"#), r#"{"a":1,"b":2}"#);
  assert_eq!(concat("1", "2"), "[1,2]");
}
