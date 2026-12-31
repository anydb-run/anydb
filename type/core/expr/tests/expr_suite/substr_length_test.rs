//! Substring length validation shared by `substr` and `substring`.

use anydb_base::{Datum, OwnedDatum, SQLSTATE_SUBSTRING_ERROR};
use anydb_expr::{Error, ExprId, ExprNode, FuncId};

use crate::{
  shared::text_of,
  support::{call_params, eval},
};

const FUNC_LI: [FuncId; 2] = [FuncId::Substr, FuncId::Substring];

/// Evaluates one call built from literal nodes, bypassing the binder.
fn call_const(
  id: FuncId,
  text: &'static str,
  start: i64,
  len: Option<i64>,
) -> Result<OwnedDatum, Error> {
  let mut node_li = vec![ExprNode::Text(text), ExprNode::Int8(start)];
  if let Some(len) = len {
    node_li.push(ExprNode::Int8(len));
  }
  let arg_cnt = node_li.len();
  let arg_li: Vec<ExprId> = (0..arg_cnt)
    .map(|index| ExprId(u32::try_from(index).expect("expr id")))
    .collect();
  node_li.push(ExprNode::FuncCall {
    id,
    arg_li: 0..u32::try_from(arg_cnt).expect("arg count"),
  });
  eval(
    &node_li,
    &arg_li,
    ExprId(u32::try_from(arg_cnt).expect("root")),
  )
}

/// Evaluates one call whose arguments arrive as runtime slots, matching a
/// column or bind parameter.
fn call_column(id: FuncId, text: &str, start: i64, len: Option<i64>) -> Result<OwnedDatum, Error> {
  let mut param_li = vec![Datum::Text(text), Datum::Int8(start)];
  if let Some(len) = len {
    param_li.push(Datum::Int8(len));
  }
  call_params(id, &param_li)
}

#[test]
fn negative_length_reports_substring_error() {
  let cases = [
    (
      vec![Datum::Text("abcdef"), Datum::Int4(1), Datum::Int4(-1)],
      -1_i64,
    ),
    (
      vec![Datum::Text("abcdef"), Datum::Int4(1), Datum::Int4(i32::MIN)],
      i64::from(i32::MIN),
    ),
    (
      vec![Datum::Text("abcdef"), Datum::Int4(1), Datum::Int8(i64::MIN)],
      i64::MIN,
    ),
  ];
  for id in FUNC_LI {
    for (param_li, len) in &cases {
      let err = call_params(id, param_li).expect_err("negative length must fail");
      assert!(matches!(&err, Error::NegativeSubstringLen), "{id}: {err:?}");
      assert_eq!(err.sqlstate(), SQLSTATE_SUBSTRING_ERROR, "{id}");

      // The check runs before the start position adjusts the length budget.
      let const_err = call_const(id, "abcdef", -1, Some(*len)).expect_err("constant negative");
      assert_eq!(const_err.sqlstate(), SQLSTATE_SUBSTRING_ERROR, "{id}");
      let column_err = call_column(id, "abcdef", 1, Some(*len)).expect_err("column negative");
      assert_eq!(column_err.sqlstate(), SQLSTATE_SUBSTRING_ERROR, "{id}");
    }
  }
}

#[test]
fn zero_length_and_start_zero_stay_empty() {
  for id in FUNC_LI {
    assert_eq!(
      text_of(&call_const(id, "abcdef", 1, Some(0)).expect("len zero")),
      ""
    );
    assert_eq!(
      text_of(&call_const(id, "abcdef", 0, Some(1)).expect("start zero")),
      ""
    );
    assert_eq!(
      text_of(&call_const(id, "abcdef", 0, Some(3)).expect("start zero")),
      "ab"
    );
    assert_eq!(
      text_of(&call_const(id, "abcdef", -1, Some(5)).expect("negative start")),
      "abc"
    );
    assert_eq!(
      text_of(&call_const(id, "abcdef", i64::MIN, Some(3)).expect("min start")),
      ""
    );
    assert_eq!(
      text_of(&call_column(id, "abcdef", 1, Some(0)).expect("column zero")),
      ""
    );
    assert_eq!(
      text_of(&call_column(id, "abcdef", 0, Some(1)).expect("column start zero")),
      ""
    );
  }
}

#[test]
fn multibyte_null_and_two_argument_forms_match_postgresql() {
  for id in FUNC_LI {
    assert_eq!(
      text_of(&call_const(id, "中文国", 2, Some(1)).expect("multibyte")),
      "文"
    );
    assert_eq!(
      text_of(&call_const(id, "中文国", 2, Some(2)).expect("multibyte")),
      "文国"
    );
    assert_eq!(
      text_of(&call_const(id, "abcdef", 2, None).expect("two args")),
      "bcdef"
    );
    assert_eq!(
      text_of(&call_const(id, "abcdef", 0, None).expect("two args")),
      "abcdef"
    );
    assert_eq!(
      text_of(&call_const(id, "abcdef", i64::MIN, None).expect("two args")),
      "abcdef"
    );
    assert_eq!(
      text_of(&call_const(id, "abcdef", 7, None).expect("past end")),
      ""
    );

    let null_len =
      call_params(id, &[Datum::Text("abcdef"), Datum::Int4(1), Datum::Null]).expect("null length");
    assert!(null_len.as_datum().is_null(), "{id}");
    let null_start = call_params(id, &[Datum::Text("abcdef"), Datum::Null]).expect("null start");
    assert!(null_start.as_datum().is_null(), "{id}");
  }
}
