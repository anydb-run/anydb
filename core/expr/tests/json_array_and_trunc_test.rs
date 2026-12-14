//! JSON array element text/json split and exact numeric truncation.

use anydb_base::{Datum, JsonbDoc, OwnedDatum, SqlDecimal};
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

#[test]
fn json_array_elements_text_keeps_json_null_textual() {
  let doc = JsonbDoc::from_json_str(r#"[1,"x",null]"#).expect("array");
  let json =
    call(FuncId::JsonArrayElements, &[Datum::Jsonb(doc.as_ref())]).expect("json_array_elements");
  let OwnedDatum::Array(json_arr) = &json else {
    panic!("expected array");
  };
  assert_eq!(json_arr.as_ref().get_str(0), Some("1"));
  assert_eq!(json_arr.as_ref().get_str(1), Some("\"x\""));
  // `json_array_elements` renders JSON null as the text `null`.
  assert_eq!(json_arr.as_ref().get_str(2), Some("null"));

  let text = call(FuncId::JsonArrayElementsText, &[Datum::Jsonb(doc.as_ref())])
    .expect("json_array_elements_text");
  let OwnedDatum::Array(text_arr) = &text else {
    panic!("expected array");
  };
  assert_eq!(text_arr.as_ref().get_str(0), Some("1"));
  assert_eq!(text_arr.as_ref().get_str(1), Some("x"));
  // `->>` maps JSON null to SQL NULL.
  assert_eq!(text_arr.as_ref().get_str(2), None);
}

#[test]
fn trunc_keeps_arbitrary_precision_integer_digits() {
  let raw = "123456789012345678901234567890123456789.987";
  let value: SqlDecimal = raw.parse().expect("numeric");
  let out = call(FuncId::Trunc, &[Datum::Numeric(&value), Datum::Int4(1)]).expect("trunc");
  let OwnedDatum::Numeric(out) = out else {
    panic!("expected numeric");
  };
  assert_eq!(
    out,
    "123456789012345678901234567890123456789.9"
      .parse::<SqlDecimal>()
      .expect("expected")
  );
  let negative =
    call(FuncId::Trunc, &[Datum::Numeric(&value), Datum::Int4(-2)]).expect("trunc negative scale");
  let OwnedDatum::Numeric(negative) = negative else {
    panic!("expected numeric");
  };
  assert_eq!(
    negative,
    "123456789012345678901234567890123456700"
      .parse::<SqlDecimal>()
      .expect("expected")
  );
}
