//! Byte-level checks for schema rows, including sparse input and offset growth.

use anydb_spi_rel::SpiRowCodec;
use anydb_spi_type::{ColId, ColSchema, Datum, RowCodec, RowRef, RowScratch, SqlType, TypeErr};

const A: ColId = ColId::new(0);
const B: ColId = ColId::new(7);
const C: ColId = ColId::new(9);
const D: ColId = ColId::new(u32::MAX);
const SCHEMA: &[ColSchema] = &[
  ColSchema::new(A, "a", SqlType::Int4, false),
  ColSchema::new(B, "b", SqlType::Text, false),
  ColSchema::new(C, "c", SqlType::Int2, false),
  ColSchema::new(D, "d", SqlType::Bytea, false),
];

#[test]
fn schema_order_and_first_occurrence_determine_bytes() {
  let n = Datum::Int4(0x0403_0201);
  let text = Datum::Text("ab");
  let data = Datum::Bytea(b"c");
  for row in [
    RowRef::new(&[A, B, C, D], &[n, text, Datum::Null, data]),
    RowRef::new(&[D, B, A], &[data, text, n]),
    RowRef::new(&[D, B, A, B, C], &[data, text, n, Datum::Text("ignored")]),
    RowRef::new(
      &[A, B, ColId::new(5), D],
      &[n, text, Datum::Int2(0), data, Datum::Int2(1)],
    ),
  ] {
    let mut out = vec![0xaa];
    SpiRowCodec.encode_row(SCHEMA, &row, &mut out).unwrap();
    assert_eq!(
      &out[..17],
      [
        0xaa, 0xc5, 4, 4, 1, 2, 3, 4, 0, 0, 2, 0, 3, 0, b'a', b'b', b'c'
      ]
    );
    assert_eq!(out.len(), 17 + 13);
    assert_eq!(out[17], 0x0a);
  }
}

#[test]
fn missing_and_null_columns_have_the_same_layout() {
  let mut out = Vec::new();
  for row in [
    RowRef::new(&[], &[]),
    RowRef::new(&[A, B, C, D], &[Datum::Null; 4]),
  ] {
    out.clear();
    SpiRowCodec.encode_row(SCHEMA, &row, &mut out).unwrap();
    assert_eq!(&out[..13], [0xc5, 4, 15, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]);
    assert_eq!(out.len(), 13 + 13);
    assert_eq!(out[13], 0x0a);
  }
}

#[test]
fn variable_offsets_widen_after_null_and_nonempty_values() {
  let schema = [A, B, C, D].map(|id| ColSchema::new(id, "v", SqlType::Bytea, false));
  let mut scratch = RowScratch::new();
  for len in [65_535, 65_536] {
    let blob = vec![0x55; len - 5];
    let val_li = [
      Datum::Bytea(b"ab"),
      Datum::Null,
      Datum::Bytea(b"cde"),
      Datum::Bytea(&blob),
    ];
    let mut out = vec![0xdd];
    SpiRowCodec
      .encode_row(&schema, &RowRef::new(&[A, B, C, D], &val_li), &mut out)
      .unwrap();
    let mut want = vec![0xdd, if len == 65_535 { 0xc5 } else { 0xc7 }, 4, 2];
    for end in [2, 2, 5, len] {
      if len == 65_535 {
        want.extend_from_slice(&u16::try_from(end).unwrap().to_le_bytes());
      } else {
        want.extend_from_slice(&u32::try_from(end).unwrap().to_le_bytes());
      }
    }
    want.extend_from_slice(b"abcde");
    want.extend_from_slice(&blob);
    assert_eq!(&out[..want.len()], want);
    assert_eq!(out.len(), want.len() + 13);
    assert_eq!(out[want.len()], 0x0a);
    let decoded = SpiRowCodec
      .decode_row(&schema, &out[1..], &[], &mut scratch)
      .unwrap();
    for (col, val) in schema.iter().zip(val_li) {
      assert_eq!(decoded.get(col.col_id), Some(val));
    }
  }
}

#[test]
fn bad_fixed_width_does_not_modify_previous_rows() {
  let mut out = vec![7, 8, 9];
  let row = RowRef::new(&[A, B, C], &[Datum::Int4(1), Datum::Null, Datum::Int4(2)]);
  assert!(matches!(
    SpiRowCodec.encode_row(SCHEMA, &row, &mut out),
    Err(TypeErr::InvalidValue(_))
  ));
  assert_eq!(out, [7, 8, 9]);
}
