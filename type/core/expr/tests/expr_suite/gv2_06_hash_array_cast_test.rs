//! Regression tests for `Hash16` and `Hash32` array expression evaluation and casts (`GV2_06`).

use anydb_base::{
  Datum, Hash16, Hash32, OwnedDatum, SqlArray, SqlArrayBuilder, SqlArrayRef, decode_datum,
  encode_datum,
};
use anydb_expr::{Error, EvalCtx, EvalPolicy, ExprId, ExprIr, ExprNode, FuncId, eval_row};
use anydb_spi_type::SqlType;
use uuid::Uuid;

use crate::support::eval_col;

fn sample_hash16(seed: u8) -> Hash16 {
  let mut raw = [0_u8; 16];
  for (idx, slot) in raw.iter_mut().enumerate() {
    *slot = seed.wrapping_add(idx as u8);
  }
  Hash16::new(raw)
}

fn sample_hash32(seed: u8) -> [u8; 32] {
  let mut raw = [0_u8; 32];
  for (idx, slot) in raw.iter_mut().enumerate() {
    *slot = seed.wrapping_add(idx as u8);
  }
  raw
}

fn eval_expr_with_cols(
  node_li: &[ExprNode],
  col_li: &[Datum<'_>],
  root: ExprId,
) -> Result<OwnedDatum, Error> {
  let ir = ExprIr::new(node_li, &[]);
  let ctx = EvalCtx::new(col_li, &[]);
  eval_row(&ir, root, &ctx).map(Datum::into_owned)
}

fn call_func(id: FuncId, col_li: &[Datum<'_>]) -> Result<OwnedDatum, Error> {
  let mut node_li = Vec::with_capacity(col_li.len() + 1);
  for idx in 0..col_li.len() {
    node_li.push(ExprNode::Column(idx as u32));
  }
  let len = col_li.len() as u32;
  node_li.push(ExprNode::FuncCall { id, arg_li: 0..len });
  let arg_li: Vec<ExprId> = (0..len).map(ExprId).collect();
  eval_col(&node_li, &arg_li, ExprId(len), col_li, EvalPolicy::PG)
}

#[test]
fn hash16_and_hash32_array_text_and_typed_casts_roundtrip() -> Result<(), Error> {
  let h32_a = sample_hash32(0x10);
  let h32_b = sample_hash32(0x50);
  let literal32 = format!(
    "{{\"\\{}\",NULL,\"\\{}\"}}",
    Hash32::new(h32_a),
    Hash32::new(h32_b)
  );

  let cast_nodes = [
    ExprNode::Column(0),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Hash32Array,
      type_mod: -1,
    },
    ExprNode::Cast {
      arg: ExprId(1),
      to: SqlType::TextArray,
      type_mod: -1,
    },
    ExprNode::Cast {
      arg: ExprId(2),
      to: SqlType::Hash32Array,
      type_mod: -1,
    },
    ExprNode::Cast {
      arg: ExprId(3),
      to: SqlType::ByteaArray,
      type_mod: -1,
    },
    ExprNode::Cast {
      arg: ExprId(4),
      to: SqlType::Hash32Array,
      type_mod: -1,
    },
  ];
  let roundtrip32 = eval_expr_with_cols(&cast_nodes, &[Datum::Text(&literal32)], ExprId(5))?;
  let OwnedDatum::Array(arr32) = roundtrip32 else {
    return Err(Error::InvalidArgument("expected hash32 array"));
  };
  assert_eq!(arr32.as_ref().elem_type(), SqlType::Hash32);
  assert_eq!(arr32.as_ref().len(), 3);
  assert_eq!(arr32.as_ref().get_datum(0), Some(Datum::Hash32(&h32_a)));
  assert_eq!(arr32.as_ref().get_datum(1), Some(Datum::Null));
  assert_eq!(arr32.as_ref().get_datum(2), Some(Datum::Hash32(&h32_b)));

  // Multidimensional Hash32 array cast preserves shape across Text[] and Bytea[].
  let mut md_builder = SqlArrayBuilder::with_dim_li(SqlType::Hash32, &[2, 2], &[-1, 3], true, 0)?;
  md_builder.push_datum(Datum::Hash32(&h32_a))?;
  md_builder.push_datum(Datum::Null)?;
  md_builder.push_datum(Datum::Hash32(&h32_b))?;
  md_builder.push_datum(Datum::Hash32(&h32_a))?;
  let md32 = md_builder.finish()?;
  let md_cast = eval_expr_with_cols(
    &[
      ExprNode::Column(0),
      ExprNode::Cast {
        arg: ExprId(0),
        to: SqlType::ByteaArray,
        type_mod: -1,
      },
      ExprNode::Cast {
        arg: ExprId(1),
        to: SqlType::Hash32Array,
        type_mod: -1,
      },
    ],
    &[Datum::Array(md32.as_ref())],
    ExprId(2),
  )?;
  assert_eq!(md_cast, OwnedDatum::Array(md32));

  // Hash16[] <-> Uuid[] <-> Text[] <-> Bytea[] casts.
  let h16_a = sample_hash16(0x20);
  let h16_b = sample_hash16(0x90);
  let src16 = SqlArray::from_datum_slice(
    SqlType::Hash16,
    &[Datum::Hash16(h16_a), Datum::Null, Datum::Hash16(h16_b)],
  )?;
  let uuid_roundtrip = eval_expr_with_cols(
    &[
      ExprNode::Column(0),
      ExprNode::Cast {
        arg: ExprId(0),
        to: SqlType::UuidArray,
        type_mod: -1,
      },
      ExprNode::Cast {
        arg: ExprId(1),
        to: SqlType::Hash16Array,
        type_mod: -1,
      },
      ExprNode::Cast {
        arg: ExprId(2),
        to: SqlType::TextArray,
        type_mod: -1,
      },
      ExprNode::Cast {
        arg: ExprId(3),
        to: SqlType::Hash16Array,
        type_mod: -1,
      },
    ],
    &[Datum::Array(src16.as_ref())],
    ExprId(4),
  )?;
  assert_eq!(uuid_roundtrip, OwnedDatum::Array(src16.clone()));

  // Invalid cast pairs and malformed bytea/text lengths fail closed.
  let uuid_only = eval_expr_with_cols(
    &[
      ExprNode::Column(0),
      ExprNode::Cast {
        arg: ExprId(0),
        to: SqlType::UuidArray,
        type_mod: -1,
      },
    ],
    &[Datum::Array(src16.as_ref())],
    ExprId(1),
  )?;
  let OwnedDatum::Array(uuid_arr) = uuid_only else {
    return Err(Error::InvalidArgument("expected uuid array"));
  };
  assert_eq!(
    uuid_arr.as_ref().get_datum(0),
    Some(Datum::Uuid(Uuid::from_bytes(h16_a.into_bytes())))
  );

  let bad_pair = eval_expr_with_cols(
    &[
      ExprNode::Column(0),
      ExprNode::Cast {
        arg: ExprId(0),
        to: SqlType::UuidArray,
        type_mod: -1,
      },
    ],
    &[Datum::Array(arr32.as_ref())],
    ExprId(1),
  );
  assert!(matches!(bad_pair, Err(Error::InvalidCast(_))));

  let bad_len_bytea = SqlArray::from_datum_slice(SqlType::Bytea, &[Datum::Bytea(&[1, 2, 3])])?;
  let bad_bytea_cast = eval_expr_with_cols(
    &[
      ExprNode::Column(0),
      ExprNode::Cast {
        arg: ExprId(0),
        to: SqlType::Hash32Array,
        type_mod: -1,
      },
    ],
    &[Datum::Array(bad_len_bytea.as_ref())],
    ExprId(1),
  );
  assert!(matches!(bad_bytea_cast, Err(Error::NumericInvalid(_))));
  Ok(())
}

#[test]
fn hash16_and_hash32_array_make_and_lookup_support_null_and_2d() -> Result<(), Error> {
  let h32_a = sample_hash32(0x11);
  let h32_b = sample_hash32(0x22);
  let h32_c = sample_hash32(0x33);

  let made_1d = call_func(
    FuncId::ArrayMake,
    &[Datum::Hash32(&h32_a), Datum::Null, Datum::Hash32(&h32_b)],
  )?;
  let OwnedDatum::Array(arr_1d) = made_1d else {
    return Err(Error::InvalidArgument("expected array_make hash32[]"));
  };
  assert_eq!(arr_1d.as_ref().elem_type(), SqlType::Hash32);
  assert_eq!(arr_1d.as_ref().len(), 3);
  assert_eq!(arr_1d.as_ref().get_datum(0), Some(Datum::Hash32(&h32_a)));
  assert_eq!(arr_1d.as_ref().get_datum(1), Some(Datum::Null));
  assert_eq!(arr_1d.as_ref().get_datum(2), Some(Datum::Hash32(&h32_b)));

  let got = call_func(
    FuncId::ArrayGet,
    &[Datum::Array(arr_1d.as_ref()), Datum::Int4(3)],
  )?;
  assert_eq!(got, OwnedDatum::Hash32(Box::new(Hash32::new(h32_b))));

  let pos = call_func(
    FuncId::ArrayPosition,
    &[Datum::Array(arr_1d.as_ref()), Datum::Hash32(&h32_b)],
  )?;
  assert_eq!(pos, OwnedDatum::Int4(3));

  let row0 = SqlArray::from_datum_slice(SqlType::Hash32, &[Datum::Hash32(&h32_a), Datum::Null])?;
  let row1 = SqlArray::from_datum_slice(
    SqlType::Hash32,
    &[Datum::Hash32(&h32_b), Datum::Hash32(&h32_c)],
  )?;
  let made_2d = call_func(
    FuncId::ArrayMake,
    &[Datum::Array(row0.as_ref()), Datum::Array(row1.as_ref())],
  )?;
  let OwnedDatum::Array(arr_2d) = made_2d else {
    return Err(Error::InvalidArgument("expected 2d array_make hash32[]"));
  };
  assert_eq!(arr_2d.as_ref().ndim(), 2);
  assert_eq!(arr_2d.as_ref().dim_len(0), Some(2));
  assert_eq!(arr_2d.as_ref().dim_len(1), Some(2));
  assert_eq!(arr_2d.as_ref().get_datum(0), Some(Datum::Hash32(&h32_a)));
  assert_eq!(arr_2d.as_ref().get_datum(1), Some(Datum::Null));
  assert_eq!(arr_2d.as_ref().get_datum(2), Some(Datum::Hash32(&h32_b)));
  assert_eq!(arr_2d.as_ref().get_datum(3), Some(Datum::Hash32(&h32_c)));

  let h16_a = sample_hash16(0x01);
  let h16_b = sample_hash16(0x02);
  let made_16 = call_func(
    FuncId::ArrayMake,
    &[Datum::Hash16(h16_a), Datum::Null, Datum::Hash16(h16_b)],
  )?;
  let OwnedDatum::Array(arr_16) = made_16 else {
    return Err(Error::InvalidArgument("expected array_make hash16[]"));
  };
  assert_eq!(arr_16.as_ref().elem_type(), SqlType::Hash16);
  assert_eq!(arr_16.as_ref().get_datum(0), Some(Datum::Hash16(h16_a)));
  assert_eq!(arr_16.as_ref().get_datum(1), Some(Datum::Null));
  assert_eq!(arr_16.as_ref().get_datum(2), Some(Datum::Hash16(h16_b)));
  Ok(())
}

#[test]
fn hash16_and_hash32_array_binary_roundtrip_and_multidim_cast() -> Result<(), Error> {
  let h16_a = sample_hash16(0x31);
  let h16_b = sample_hash16(0x7a);
  let mut md16_builder = SqlArrayBuilder::with_dim_li(SqlType::Hash16, &[2, 2], &[1, -2], true, 0)?;
  md16_builder.push_datum(Datum::Hash16(h16_a))?;
  md16_builder.push_datum(Datum::Null)?;
  md16_builder.push_datum(Datum::Hash16(h16_b))?;
  md16_builder.push_datum(Datum::Hash16(h16_a))?;
  let md16 = md16_builder.finish()?;

  // Multidimensional Hash16[] casts through Uuid[] preserve shape and bounds.
  let md16_cast = eval_expr_with_cols(
    &[
      ExprNode::Column(0),
      ExprNode::Cast {
        arg: ExprId(0),
        to: SqlType::UuidArray,
        type_mod: -1,
      },
      ExprNode::Cast {
        arg: ExprId(1),
        to: SqlType::Hash16Array,
        type_mod: -1,
      },
    ],
    &[Datum::Array(md16.as_ref())],
    ExprId(2),
  )?;
  assert_eq!(md16_cast, OwnedDatum::Array(md16.clone()));

  // Compact binary datum codec and flat container validation roundtrip.
  let mut wire16 = Vec::new();
  encode_datum(Datum::Array(md16.as_ref()), &mut wire16)?;
  let (decoded16, used16) = decode_datum(&wire16, 0)?;
  assert_eq!(used16, wire16.len());
  assert_eq!(decoded16, OwnedDatum::Array(md16.clone()));
  assert_eq!(
    SqlArrayRef::from_bytes(md16.as_bytes()),
    Some(md16.as_ref())
  );

  // Hash32[] produced by array_make survives the binary codec with NULL.
  let h32_a = sample_hash32(0x41);
  let h32_b = sample_hash32(0x91);
  let made = call_func(
    FuncId::ArrayMake,
    &[Datum::Hash32(&h32_a), Datum::Null, Datum::Hash32(&h32_b)],
  )?;
  let OwnedDatum::Array(arr32) = made else {
    return Err(Error::InvalidArgument("expected array_make hash32[]"));
  };
  let mut wire32 = Vec::new();
  encode_datum(Datum::Array(arr32.as_ref()), &mut wire32)?;
  let (decoded32, used32) = decode_datum(&wire32, 0)?;
  assert_eq!(used32, wire32.len());
  assert_eq!(decoded32, OwnedDatum::Array(arr32.clone()));
  assert_eq!(arr32.as_ref().get_datum(1), Some(Datum::Null));
  Ok(())
}
