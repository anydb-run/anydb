//! Multi-engine cast spellings and wide unsigned conversions.

use anydb_base::{Datum, OwnedDatum, SqlType};
use anydb_expr::{Error, EvalCtx, ExprId, ExprIr, ExprNode, eval_row};

fn cast(node_li: &[ExprNode], root: ExprId) -> Result<OwnedDatum, Error> {
  let ir = ExprIr::from_node_li(node_li);
  let ctx = EvalCtx::new(&[], &[]);
  eval_row(&ir, root, &ctx).map(Datum::into_owned)
}

fn cast_text(raw: &'static str, to: SqlType) -> Result<OwnedDatum, Error> {
  cast(
    &[ExprNode::Text(raw), ExprNode::Cast { arg: ExprId(0), to }],
    ExprId(1),
  )
}

#[test]
fn engine_alias_maps_to_postgres_storage_class() {
  assert_eq!(
    cast_text("1.5", SqlType::BinaryFloat)
      .expect("binary_float")
      .as_datum(),
    Datum::Float4(1.5)
  );
  assert_eq!(
    cast_text("2.25", SqlType::BinaryDouble)
      .expect("binary_double")
      .as_datum(),
    Datum::Float8(2.25)
  );
  for to in [SqlType::Raw, SqlType::Blob, SqlType::Clob] {
    assert_eq!(
      cast_text("AB", to).expect("byte spelling").as_datum(),
      Datum::Bytea(b"AB"),
      "{to:?}"
    );
  }

  let year = cast_text("2024", SqlType::Year).expect("year text");
  assert_eq!(year.as_datum(), Datum::Int2(2024));
  let wide = cast(
    &[
      ExprNode::Int4(2024),
      ExprNode::Cast {
        arg: ExprId(0),
        to: SqlType::Year,
      },
    ],
    ExprId(1),
  );
  assert_eq!(wide.expect("year integer").as_datum(), Datum::Int2(2024));
  assert!(matches!(
    cast_text("40000", SqlType::Year),
    Err(Error::NumericOutOfRange(_))
  ));
}

#[test]
fn unsigned_128_above_i128_max_widens_to_double() {
  let high = (i128::MAX as u128) + 2;
  let value = cast(
    &[
      ExprNode::Uint128(high.into()),
      ExprNode::Cast {
        arg: ExprId(0),
        to: SqlType::Float8,
      },
    ],
    ExprId(1),
  )
  .expect("uint128 to float8");
  assert_eq!(value.as_datum(), Datum::Float8(high as f64));
}
