//! Issue 07e: `array_to_json` and target-list `jsonb_array_elements`.

use anydb_base::{Datum, JsonbDoc, OwnedDatum, SqlArray, SqlType};
use anydb_expr::{Error, EvalCtx, ExprId, ExprIr, ExprNode, FuncId, eval_row};

fn call(id: FuncId, param_li: &[Datum<'_>]) -> Result<OwnedDatum, Error> {
  let mut node_li = Vec::with_capacity(param_li.len() + 1);
  let mut arg_li = Vec::with_capacity(param_li.len());
  for index in 0..param_li.len() {
    let slot = u32::try_from(index).expect("slot");
    node_li.push(ExprNode::Param(slot));
    arg_li.push(ExprId(slot));
  }
  let root = ExprId(u32::try_from(node_li.len()).expect("root"));
  let len = u32::try_from(arg_li.len()).expect("arg count");
  node_li.push(ExprNode::FuncCall { id, arg_li: 0..len });
  let ir = ExprIr::new(&node_li, &arg_li);
  let ctx = EvalCtx::new(&[], param_li);
  eval_row(&ir, root, &ctx).map(Datum::into_owned)
}

fn jsonb(value: &str) -> OwnedDatum {
  OwnedDatum::Jsonb(JsonbDoc::from_json_str(value).expect("json").into_bytes())
}

#[test]
fn array_to_json_renders_elements() {
  let item_li = [jsonb(r#"{"a":1}"#), jsonb(r#"{"b":2}"#)];
  let array = SqlArray::from_owned_slice(SqlType::Jsonb, &item_li).expect("array");
  let out = call(FuncId::ArrayToJson, &[Datum::Array(array.as_ref())]).expect("array_to_json");
  assert_eq!(
    out,
    OwnedDatum::Text(String::from(r#"[{"a":1},{"b":2}]"#).into())
  );
}

#[test]
fn jsonb_array_elements_expands_to_an_array() {
  let doc = jsonb(r#"[{"a":1}, 2, "x"]"#);
  let OwnedDatum::Jsonb(raw) = &doc else {
    unreachable!();
  };
  let out = call(FuncId::JsonbArrayElements, &[Datum::Jsonb(raw)]).expect("elements");
  let OwnedDatum::Array(array) = &out else {
    panic!("expected array, got {out:?}");
  };
  let view = array.as_ref();
  assert_eq!(view.len(), 3);
  let text_li: Vec<String> = (0..view.len())
    .map(|index| {
      let OwnedDatum::Jsonb(raw) = view.get_owned(index).expect("element") else {
        panic!("expected jsonb element");
      };
      JsonbDoc::from_raw_bytes(raw).expect("doc").to_json_string()
    })
    .collect();
  assert_eq!(text_li, vec![r#"{"a":1}"#, "2", r#""x""#]);

  let out = call(FuncId::JsonbArrayElementsText, &[Datum::Jsonb(raw)]).expect("elements text");
  let OwnedDatum::Array(array) = &out else {
    panic!("expected array, got {out:?}");
  };
  let view = array.as_ref();
  let text_li: Vec<String> = (0..view.len())
    .map(|index| match view.get_owned(index).expect("element") {
      OwnedDatum::Text(text) => text.to_string(),
      other => panic!("expected text element, got {other:?}"),
    })
    .collect();
  assert_eq!(text_li, vec![r#"{"a":1}"#, "2", "x"]);
}
