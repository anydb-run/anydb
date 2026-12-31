//! r9p4 regressions: explicit character casts apply type modifiers.

use std::error;

use anydb_base::{Datum, OwnedDatum};
use anydb_expr::{Error, EvalCtx, ExprId, ExprIr, ExprNode, eval_row};
use anydb_spi_type::SqlType;

type TestResult = Result<(), Box<dyn error::Error>>;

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

fn text_of(value: OwnedDatum) -> Result<String, Box<dyn error::Error>> {
  Ok(
    value
      .as_datum()
      .as_text()
      .ok_or("cast result is text")?
      .to_owned(),
  )
}

#[test]
fn r9p4_varchar_truncates_overlong_text() -> TestResult {
  // `varchar(2)` encodes its width with a four-byte header.
  assert_eq!(
    text_of(
      cast_text_mod("abcdef", SqlType::Varchar, 6).map_err(|err| format!("varchar: {err}"))?
    )?,
    "ab"
  );
  assert_eq!(
    text_of(cast_text_mod("ab", SqlType::Varchar, 6).map_err(|err| format!("varchar: {err}"))?)?,
    "ab"
  );
  assert_eq!(
    text_of(cast_text_mod("汉字x", SqlType::Varchar, 6).map_err(|err| format!("varchar: {err}"))?)?,
    "汉字"
  );
  Ok(())
}

#[test]
fn r9p4_char_pads_and_truncates() -> TestResult {
  assert_eq!(
    text_of(cast_text_mod("ab", SqlType::Bpchar, 8).map_err(|err| format!("char: {err}"))?)?,
    "ab  "
  );
  assert_eq!(
    text_of(cast_text_mod("abcdef", SqlType::Bpchar, 8).map_err(|err| format!("char: {err}"))?)?,
    "abcd"
  );
  assert_eq!(
    text_of(cast_text_mod("汉", SqlType::Bpchar, 8).map_err(|err| format!("char: {err}"))?)?,
    "汉   "
  );
  Ok(())
}

#[test]
fn r9p4_explicit_narrowing_integer_overflow_errors() -> TestResult {
  assert!(matches!(
    cast_int_mod(40_000, SqlType::Int2, -1),
    Err(Error::NumericOutOfRange("arithmetic"))
  ));
  assert_eq!(
    cast_int_mod(1, SqlType::Int2, -1)
      .map_err(|err| format!("fits: {err}"))?
      .as_datum(),
    Datum::Int2(1)
  );
  Ok(())
}

#[test]
fn character_array_casts_apply_the_element_width() -> Result<(), Error> {
  for (ty, short) in [(SqlType::VarcharArray, "文"), (SqlType::BpcharArray, "文 ")] {
    let nodes = [
      ExprNode::Text("{{树🌳长,NULL},{文,xy}}"),
      ExprNode::Cast {
        arg: ExprId(0),
        to: ty,
        type_mod: 9,
      },
      ExprNode::Cast {
        arg: ExprId(1),
        to: ty,
        type_mod: 6,
      },
    ];
    let ir = ExprIr::from_node_li(&nodes);
    let ctx = EvalCtx::new(&[], &[]);
    let Datum::Array(arr) = eval_row(&ir, ExprId(2), &ctx)? else {
      return Err(Error::InvalidArgument("expected character array"));
    };
    assert_eq!((arr.dim_len(0), arr.dim_len(1)), (Some(2), Some(2)));
    assert_eq!(arr.get_str(0), Some("树🌳"));
    assert!(arr.is_null(1));
    assert_eq!(arr.get_str(2), Some(short));
    assert_eq!(arr.get_str(3), Some("xy"));
  }
  Ok(())
}
