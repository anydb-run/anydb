//! Multi-engine cast spellings and wide unsigned conversions.

use anydb_base::{Datum, OwnedDatum};
use anydb_expr::{
  CastContext, Error, EvalCtx, ExprId, ExprIr, ExprNode, can_cast, datum_to_text, eval_row,
};
use anydb_spi_type::SqlType;

fn cast(node_li: &[ExprNode], root: ExprId) -> Result<OwnedDatum, Error> {
  let ir = ExprIr::from_node_li(node_li);
  let ctx = EvalCtx::new(&[], &[]);
  eval_row(&ir, root, &ctx).map(Datum::into_owned)
}

fn cast_text(raw: &'static str, to: SqlType) -> Result<OwnedDatum, Error> {
  cast(
    &[
      ExprNode::Text(raw),
      ExprNode::Cast {
        arg: ExprId(0),
        to,
        type_mod: -1,
      },
    ],
    ExprId(1),
  )
}

/// Casts through each type in `step_li` in order.
fn cast_chain(raw: &'static str, step_li: &[SqlType]) -> Result<OwnedDatum, Error> {
  let mut node_li = Vec::with_capacity(step_li.len() + 1);
  node_li.push(ExprNode::Text(raw));
  let mut prev = ExprId(0);
  for (index, to) in step_li.iter().enumerate() {
    let next = ExprId(u32::try_from(index + 1).expect("node index"));
    node_li.push(ExprNode::Cast {
      arg: prev,
      to: *to,
      type_mod: -1,
    });
    prev = next;
  }
  cast(&node_li, prev)
}

fn rendered_text(value: &OwnedDatum) -> String {
  value
    .as_datum()
    .as_text()
    .expect("cast result is text")
    .to_owned()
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
  for to in [SqlType::Raw, SqlType::Blob] {
    assert_eq!(
      cast_text("AB", to).expect("byte spelling").as_datum(),
      Datum::Bytea(b"AB"),
      "{to:?}"
    );
  }
  // `Clob` decodes as character data, matching the store's byte payload.
  assert_eq!(
    cast_text("AB", SqlType::Clob)
      .expect("clob text")
      .as_datum(),
    Datum::Text("AB")
  );
  // `Set64` shares the unsigned 64-bit runtime value with `u64`.
  assert_eq!(
    cast_text("18446744073709551615", SqlType::Set64)
      .expect("set64 text")
      .as_datum(),
    Datum::Uint8(u64::MAX)
  );
  assert_eq!(
    cast(
      &[
        ExprNode::Int4(7),
        ExprNode::Cast {
          arg: ExprId(0),
          to: SqlType::Set64,
          type_mod: -1,
        },
      ],
      ExprId(1),
    )
    .expect("set64 integer")
    .as_datum(),
    Datum::Uint8(7)
  );
  assert!(matches!(
    cast_text("18446744073709551616", SqlType::Set64),
    Err(Error::NumericOutOfRange(_))
  ));

  let year = cast_text("2024", SqlType::Year).expect("year text");
  assert_eq!(year.as_datum(), Datum::Int2(2024));
  let wide = cast(
    &[
      ExprNode::Int4(2024),
      ExprNode::Cast {
        arg: ExprId(0),
        to: SqlType::Year,
        type_mod: -1,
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
fn engine_array_spelling_round_trip() {
  let case_li = [
    (
      "{2024,1999}",
      SqlType::YearArray,
      SqlType::Year,
      "{2024,1999}",
    ),
    (
      "{1,18446744073709551615}",
      SqlType::Set64Array,
      SqlType::Set64,
      "{1,18446744073709551615}",
    ),
    (
      "{1.5,2.25}",
      SqlType::BinaryFloatArray,
      SqlType::BinaryFloat,
      "{1.5,2.25}",
    ),
    (
      "{1.5,2.25}",
      SqlType::BinaryDoubleArray,
      SqlType::BinaryDouble,
      "{1.5,2.25}",
    ),
    ("{AB}", SqlType::RawArray, SqlType::Raw, r#"{"\\x4142"}"#),
    ("{AB}", SqlType::BlobArray, SqlType::Blob, r#"{"\\x4142"}"#),
    ("{AB}", SqlType::ClobArray, SqlType::Clob, "{AB}"),
  ];
  for (raw, to, elem, expected) in case_li {
    let value = cast_chain(raw, &[to]).expect("array cast");
    let OwnedDatum::Array(array) = &value else {
      panic!("{to:?} must produce an array");
    };
    assert_eq!(array.as_ref().elem_type(), elem, "{to:?}");
    let text = cast_chain(raw, &[to, SqlType::Text]).expect("array text cast");
    assert_eq!(rendered_text(&text), expected, "{to:?}");
  }
}

#[test]
fn engine_array_element_converts_between_array() {
  let case_li = [
    (
      "{1,18446744073709551615}",
      SqlType::Uint8Array,
      SqlType::Set64Array,
      "{1,18446744073709551615}",
    ),
    ("{AB}", SqlType::ClobArray, SqlType::TextArray, "{AB}"),
  ];
  for (raw, from, to, expected) in case_li {
    let text = cast_chain(raw, &[from, to, SqlType::Text]).expect("array conversion");
    assert_eq!(rendered_text(&text), expected, "{from:?} -> {to:?}");
  }
}

#[test]
fn polymorphic_array_casts_cover_arrays_only() {
  for to in [SqlType::AnyArray, SqlType::AnyCompatibleArray] {
    assert!(can_cast(SqlType::TextArray, to, CastContext::Implicit));
    assert!(can_cast(to, SqlType::TextArray, CastContext::Implicit));
    assert!(can_cast(to, to, CastContext::Implicit));
    assert!(!can_cast(SqlType::Int4, to, CastContext::Implicit));
    assert!(!can_cast(SqlType::Text, to, CastContext::Implicit));
    assert!(!can_cast(SqlType::Text, to, CastContext::Explicit));
    assert!(!can_cast(to, SqlType::Int4, CastContext::Implicit));
  }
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
        type_mod: -1,
      },
    ],
    ExprId(1),
  )
  .expect("uint128 to float8");
  assert_eq!(value.as_datum(), Datum::Float8(high as f64));
}

#[test]
fn macaddr_macaddr8_and_pg_lsn_casts() {
  for (raw, expected) in [
    ("08:00:2B:01:02:03", "08:00:2b:01:02:03"),
    ("08-00-2b-01-02-03", "08:00:2b:01:02:03"),
    ("0800.2B01.0203", "08:00:2b:01:02:03"),
    ("08002b-010203", "08:00:2b:01:02:03"),
    (" 08002B010203 ", "08:00:2b:01:02:03"),
  ] {
    let mac = cast_text(raw, SqlType::MacAddr).expect("text to macaddr");
    assert!(matches!(mac, OwnedDatum::MacAddr(_)));
    assert_eq!(datum_to_text(mac.as_datum()).as_deref(), Some(expected));
    let back = cast_chain(raw, &[SqlType::MacAddr, SqlType::Text]).expect("macaddr to text");
    assert_eq!(rendered_text(&back), expected);
  }
  assert!(matches!(
    cast_text("08:00:2b:ff:fe:01:02:03", SqlType::MacAddr),
    Err(Error::InvalidText(_))
  ));
  assert!(matches!(
    cast_text("08:00:2b:01:02", SqlType::MacAddr),
    Err(Error::InvalidText(_))
  ));

  for (raw, expected) in [
    ("08:00:2B:01:02:03:04:05", "08:00:2b:01:02:03:04:05"),
    ("08-00-2b-01-02-03-04-05", "08:00:2b:01:02:03:04:05"),
    ("0800.2B01.0203.0405", "08:00:2b:01:02:03:04:05"),
    ("08002B01-02030405", "08:00:2b:01:02:03:04:05"),
    ("08002b0102030405", "08:00:2b:01:02:03:04:05"),
    ("08:00:2B:01:02:03", "08:00:2b:ff:fe:01:02:03"),
  ] {
    let mac8 = cast_text(raw, SqlType::MacAddr8).expect("text to macaddr8");
    assert!(matches!(mac8, OwnedDatum::MacAddr8(_)));
    assert_eq!(datum_to_text(mac8.as_datum()).as_deref(), Some(expected));
    let back = cast_chain(raw, &[SqlType::MacAddr8, SqlType::Text]).expect("macaddr8 to text");
    assert_eq!(rendered_text(&back), expected);
  }
  assert!(matches!(
    cast_text("zz:00:2b:01:02:03:04:05", SqlType::MacAddr8),
    Err(Error::InvalidText(_))
  ));

  let lsn = cast_text("16/B374D848", SqlType::PgLsn).expect("text to pg_lsn");
  assert_eq!(lsn.as_datum(), Datum::Uint8((0x16_u64 << 32) | 0xB374_D848));
  let zero_lsn = cast_text(" 0/0 ", SqlType::PgLsn).expect("0/0 to pg_lsn");
  assert_eq!(zero_lsn.as_datum(), Datum::Uint8(0));
  let lsn_id = cast(
    &[
      ExprNode::Uint8((0x16_u64 << 32) | 0xB374_D848),
      ExprNode::Cast {
        arg: ExprId(0),
        to: SqlType::PgLsn,
        type_mod: -1,
      },
    ],
    ExprId(1),
  )
  .expect("uint8 materialized pg_lsn identity");
  assert_eq!(
    lsn_id.as_datum(),
    Datum::Uint8((0x16_u64 << 32) | 0xB374_D848)
  );
  for bad in ["16", "16/", "/1", "123456789/0", "0/GGGG"] {
    assert!(matches!(
      cast_text(bad, SqlType::PgLsn),
      Err(Error::InvalidText(_))
    ));
  }
}
