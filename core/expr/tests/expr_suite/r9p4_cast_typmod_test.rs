//! r9p4 regressions: explicit character casts apply type modifiers.

use anydb_base::{Datum, OwnedDatum, SqlType};
use anydb_expr::{Error, EvalCtx, ExprId, ExprIr, ExprNode, eval_row};

fn cast_text_mod(raw: &'static str, to: SqlType, type_mod: i32) -> Result<OwnedDatum, Error> {
  let node_li = [
    ExprNode::Text(raw),
    ExprNode::Cast {
      arg: ExprId(0),
      to,
      type_mod,
    },
  ];
  let ir = ExprIr::from_node_li(&node_li);
  let ctx = EvalCtx::new(&[], &[]);
  eval_row(&ir, ExprId(1), &ctx).map(Datum::into_owned)
}

fn cast_int_mod(value: i32, to: SqlType, type_mod: i32) -> Result<OwnedDatum, Error> {
  let node_li = [
    ExprNode::Int4(value),
    ExprNode::Cast {
      arg: ExprId(0),
      to,
      type_mod,
    },
  ];
  let ir = ExprIr::from_node_li(&node_li);
  let ctx = EvalCtx::new(&[], &[]);
  eval_row(&ir, ExprId(1), &ctx).map(Datum::into_owned)
}

fn text_of(value: OwnedDatum) -> String {
  value
    .as_datum()
    .as_text()
    .expect("cast result is text")
    .to_owned()
}

#[test]
fn r9p4_varchar_truncates_overlong_text() {
  // `varchar(2)` encodes its width with a four-byte header.
  assert_eq!(
    text_of(cast_text_mod("abcdef", SqlType::Varchar, 6).expect("varchar")),
    "ab"
  );
  assert_eq!(
    text_of(cast_text_mod("ab", SqlType::Varchar, 6).expect("varchar")),
    "ab"
  );
  assert_eq!(
    text_of(cast_text_mod("汉字x", SqlType::Varchar, 6).expect("varchar")),
    "汉字"
  );
}

#[test]
fn r9p4_char_pads_and_truncates() {
  assert_eq!(
    text_of(cast_text_mod("ab", SqlType::Bpchar, 8).expect("char")),
    "ab  "
  );
  assert_eq!(
    text_of(cast_text_mod("abcdef", SqlType::Bpchar, 8).expect("char")),
    "abcd"
  );
  assert_eq!(
    text_of(cast_text_mod("汉", SqlType::Bpchar, 8).expect("char")),
    "汉   "
  );
}

#[test]
fn r9p4_explicit_narrowing_integer_overflow_errors() {
  assert!(matches!(
    cast_int_mod(40_000, SqlType::Int2, -1),
    Err(Error::NumericOutOfRange("arithmetic"))
  ));
  assert_eq!(
    cast_int_mod(1, SqlType::Int2, -1).expect("fits").as_datum(),
    Datum::Int2(1)
  );
}
