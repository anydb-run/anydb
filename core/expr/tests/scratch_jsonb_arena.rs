//! Scratch arena stability for JSONB results and row-to-row reset reuse.

use anydb_base::{BatchChunk, Datum, JsonbDoc, OwnedDatum, SqlType};
use anydb_expr::{
  EvalCtx, EvalPolicy, ExprId, ExprIr, ExprNode, FuncId, eval_batch_project, eval_row,
};

/// Keys whose values are small enough to exercise the SSO document path.
const KEY_LI: [&str; 32] = [
  "k00", "k01", "k02", "k03", "k04", "k05", "k06", "k07", "k08", "k09", "k10", "k11", "k12", "k13",
  "k14", "k15", "k16", "k17", "k18", "k19", "k20", "k21", "k22", "k23", "k24", "k25", "k26", "k27",
  "k28", "k29", "k30", "k31",
];

/// Builds an object whose values stay small enough to use SSO storage.
fn small_object() -> JsonbDoc {
  let mut text = String::from("{");
  for (index, key) in KEY_LI.iter().enumerate() {
    if index != 0 {
      text.push(',');
    }
    text.push('"');
    text.push_str(key);
    text.push_str("\":");
    text.push_str(&index.to_string());
  }
  text.push('}');
  JsonbDoc::from_json_str(&text).expect("small object")
}

#[test]
fn small_jsonb_view_survives_arena_growth() {
  let doc = small_object();
  let param_li = [Datum::Jsonb(doc.as_ref())];
  let ctx = EvalCtx::new(&[], &param_li);
  let mut view_li = Vec::with_capacity(KEY_LI.len());
  for key in KEY_LI {
    let node_li = [
      ExprNode::Param(0),
      ExprNode::Text(key),
      ExprNode::FuncCall {
        id: FuncId::JsonbGet,
        arg_li: 0..2,
      },
    ];
    let arg_li = [ExprId(0), ExprId(1)];
    let ir = ExprIr::new(&node_li, &arg_li);
    let Datum::Jsonb(view) = eval_row(&ir, ExprId(2), &ctx).expect("jsonb_get") else {
      panic!("jsonb_get must return jsonb");
    };
    view_li.push(view);
  }
  // Every historical view must still read its own document after the arena
  // grew dozens of times within this one scratch cycle.
  for (index, view) in view_li.iter().enumerate() {
    assert_eq!(
      view.as_value().as_i64(),
      Some(index as i64),
      "view {index} was invalidated by arena growth"
    );
  }
}

#[test]
fn scratch_reset_keeps_each_row_output() {
  let row_cnt = 128_i32;
  let mut batch = BatchChunk::new(&[SqlType::Int4]).expect("batch");
  for row in 0..row_cnt {
    batch
      .push_row(&[Datum::Int4(row)])
      .expect("row with distinct value");
  }
  let node_li = [
    ExprNode::Column(0),
    ExprNode::FuncCall {
      id: FuncId::JsonbBuildArray,
      arg_li: 0..1,
    },
  ];
  let arg_li = [ExprId(0)];
  let ir = ExprIr::new(&node_li, &arg_li);
  let out = eval_batch_project(&ir, ExprId(1), &batch, &[], EvalPolicy::PG).expect("project");
  assert_eq!(out.len(), row_cnt as usize);
  // Each row allocates a JSONB document and then rewinds the shared scratch
  // arena, so a missed owned-storage reset would corrupt a later row.
  for (row, item) in out.iter().enumerate() {
    let OwnedDatum::Jsonb(doc) = item else {
      panic!("row {row} did not produce jsonb");
    };
    assert_eq!(doc.to_json_string(), format!("[{row}]"));
  }
}
