//! Native PG wire text/binary codec tests for `macaddr`, `macaddr8`, `bit`/`varbit`,
//! `tsvector`, and `tsquery` (`DF1_38` Wave 3 Lane 3D).

use core::str::from_utf8;

use anydb_base::{Datum, OwnedDatum, SqlArray};
use anydb_pg_proto::{
  DecodeBuf, FormatCode, ProtoError, decode_array_binary, decode_array_text, encode_array_binary,
  encode_array_text, encode_datum_binary, encode_datum_text, encode_datum_typed,
};
use anydb_spi_type::{OwnedBit, OwnedTsQuery, OwnedTsVector, SqlType};
use fts_kernel::{TsQuery, TsVector};

use super::common::{binary_round_trip, text_round_trip};

#[test]
fn macaddr_text_and_binary_round_trip() {
  let addr = [0x08, 0x00, 0x2b, 0x01, 0x02, 0x03];
  text_round_trip(Datum::MacAddr(addr), SqlType::MacAddr);
  binary_round_trip(Datum::MacAddr(addr), SqlType::MacAddr);

  let mut out = Vec::new();
  encode_datum_text(Datum::MacAddr(addr), &mut out).unwrap();
  assert_eq!(out, b"08:00:2b:01:02:03");

  let mut buf = DecodeBuf::new();
  for layout in [
    &b"08:00:2b:01:02:03"[..],
    b"08-00-2b-01-02-03",
    b"08002b:010203",
    b"08002b-010203",
    b"0800.2b01.0203",
    b"0800-2b01-0203",
    b"08002b010203",
    b"  08:00:2B:01:02:03 ",
  ] {
    let decoded = buf.decode_text(SqlType::MacAddr, layout).unwrap();
    assert_eq!(decoded, Datum::MacAddr(addr));
    assert_eq!(decoded.into_owned(), OwnedDatum::MacAddr(addr));
  }
  assert_eq!(
    buf.decode_text(SqlType::MacAddr, b"a:b:c:d:e:f").unwrap(),
    Datum::MacAddr([0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f])
  );

  for bad in [
    &b"08:00:2b:01:02"[..],
    b"08:00:2b:01:02:03:04",
    b"zz:00:2b:01:02:03",
    b"+8:00:2b:01:02:03",
    b"08:00:2b:01:02:03x",
  ] {
    assert!(matches!(
      buf.decode_text(SqlType::MacAddr, bad),
      Err(ProtoError::BadValue("macaddr"))
    ));
  }
  assert!(matches!(
    buf.decode_binary(SqlType::MacAddr, &[0x08, 0x00, 0x2b]),
    Err(ProtoError::Eof { need: 6, got: 3 })
  ));
}

#[test]
fn macaddr8_text_binary_and_eui64_conversion() {
  let addr8 = [0x08, 0x00, 0x2b, 0x01, 0x02, 0x03, 0x04, 0x05];
  text_round_trip(Datum::MacAddr8(addr8), SqlType::MacAddr8);
  binary_round_trip(Datum::MacAddr8(addr8), SqlType::MacAddr8);

  let mut out = Vec::new();
  encode_datum_text(Datum::MacAddr8(addr8), &mut out).unwrap();
  assert_eq!(out, b"08:00:2b:01:02:03:04:05");

  let eui64 = [0x08, 0x00, 0x2b, 0xff, 0xfe, 0x01, 0x02, 0x03];
  let mut buf = DecodeBuf::new();
  for layout in [
    &b"08:00:2b:01:02:03"[..],
    b"08-00-2b-01-02-03",
    b"0800.2b01.0203",
    b"08002b010203",
    b"08:00:2b:ff:fe:01:02:03",
    b"08-00-2b-ff-fe-01-02-03",
    b"0800.2bff.fe01.0203",
    b"08002bfffe010203",
  ] {
    let decoded = buf.decode_text(SqlType::MacAddr8, layout).unwrap();
    assert_eq!(decoded, Datum::MacAddr8(eui64));
    assert_eq!(decoded.into_owned(), OwnedDatum::MacAddr8(eui64));
  }
  assert_eq!(
    buf
      .decode_binary(SqlType::MacAddr8, &[0x08, 0x00, 0x2b, 0x01, 0x02, 0x03])
      .unwrap(),
    Datum::MacAddr8(eui64)
  );

  for bad in [
    &b"08:00-2b:01:02:03:04:05"[..],
    b"8:00:2b:01:02:03:04:05",
    b"08:00:2b:01:02:03:",
    b"08:00:2b:01:02",
  ] {
    assert!(matches!(
      buf.decode_text(SqlType::MacAddr8, bad),
      Err(ProtoError::BadValue("macaddr8"))
    ));
  }
  assert!(matches!(
    buf.decode_binary(SqlType::MacAddr8, &[0_u8; 7]),
    Err(ProtoError::Eof { need: 8, got: 7 })
  ));
}

#[test]
fn bit64_compact_storage_and_varbit_wire_fidelity() {
  let payload64 = [0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef];
  let owned64 = OwnedBit::from_bits(64, &payload64).unwrap();
  // Compact wire format uses 1-byte varint length + 8 payload bytes = 9 bytes (<= 10B DF1_38 target).
  assert!(owned64.len() <= 10, "bit(64) compact len={}", owned64.len());

  text_round_trip(Datum::Bit(owned64.as_view()), SqlType::Bit);
  text_round_trip(Datum::Bit(owned64.as_view()), SqlType::VarBit);
  binary_round_trip(Datum::Bit(owned64.as_view()), SqlType::Bit);
  binary_round_trip(Datum::Bit(owned64.as_view()), SqlType::VarBit);

  let mut out = Vec::new();
  encode_datum_binary(Datum::Bit(owned64.as_view()), &mut out).unwrap();
  assert_eq!(&out[..4], &64_i32.to_be_bytes());
  assert_eq!(&out[4..], &payload64);

  let empty = OwnedBit::from_bits(0, &[]).unwrap();
  text_round_trip(Datum::Bit(empty.as_view()), SqlType::VarBit);
  binary_round_trip(Datum::Bit(empty.as_view()), SqlType::VarBit);

  let odd = OwnedBit::from_bits(13, &[0b1011_0101, 0b1100_1000]).unwrap();
  text_round_trip(Datum::Bit(odd.as_view()), SqlType::Bit);
  binary_round_trip(Datum::Bit(odd.as_view()), SqlType::Bit);

  // PG varbit_recv clears unused low padding bits in the trailing byte.
  let mut buf = DecodeBuf::new();
  let mut raw_unpadded = Vec::new();
  raw_unpadded.extend_from_slice(&5_i32.to_be_bytes());
  raw_unpadded.push(0b1010_1111);
  let decoded = buf.decode_binary(SqlType::VarBit, &raw_unpadded).unwrap();
  let expected5 = OwnedBit::from_bits(5, &[0b1010_1000]).unwrap();
  assert_eq!(decoded, Datum::Bit(expected5.as_view()));
  assert_eq!(decoded.into_owned(), OwnedDatum::Bit(expected5));

  assert!(matches!(
    buf.decode_text(SqlType::Bit, b"10201"),
    Err(ProtoError::BadValue("varbit"))
  ));
  assert!(matches!(
    buf.decode_binary(SqlType::VarBit, &(-1_i32).to_be_bytes()),
    Err(ProtoError::BadNumber("varbit", -1))
  ));
}

#[test]
fn tsvector_text_and_pg_binary_wire_round_trip() {
  let vec = TsVector::parse("'cat':2B,5A 'fat' 'it''s':1 'rat':3").unwrap();
  let wire = vec.encode().unwrap().into_boxed_slice();
  let owned = OwnedTsVector::from_wire(wire).unwrap();

  text_round_trip(Datum::TsVector(owned.as_view()), SqlType::TsVector);
  binary_round_trip(Datum::TsVector(owned.as_view()), SqlType::TsVector);

  let mut out = Vec::new();
  encode_datum_text(Datum::TsVector(owned.as_view()), &mut out).unwrap();
  let text = from_utf8(&out).unwrap();
  assert!(text.contains("'cat':2B,5A"));
  assert!(text.contains("'fat'"));

  // Check exact PG tsvectorsend binary structure for `'cat':2B,5A 'fat'`.
  let simple = TsVector::parse("'cat':2B,5A 'fat'").unwrap();
  let simple_owned = OwnedTsVector::from_wire(simple.encode().unwrap().into_boxed_slice()).unwrap();
  out.clear();
  encode_datum_binary(Datum::TsVector(simple_owned.as_view()), &mut out).unwrap();
  let mut expected_pg = Vec::new();
  expected_pg.extend_from_slice(&2_i32.to_be_bytes());
  expected_pg.extend_from_slice(b"cat\0");
  expected_pg.extend_from_slice(&2_u16.to_be_bytes());
  expected_pg.extend_from_slice(&((2_u16 << 14) | 2).to_be_bytes()); // weight B (2), pos 2
  expected_pg.extend_from_slice(&((3_u16 << 14) | 5).to_be_bytes()); // weight A (3), pos 5
  expected_pg.extend_from_slice(b"fat\0");
  expected_pg.extend_from_slice(&0_u16.to_be_bytes());
  assert_eq!(out, expected_pg);

  let mut buf = DecodeBuf::new();
  let empty = TsVector::parse("").unwrap();
  let empty_owned = OwnedTsVector::from_wire(empty.encode().unwrap().into_boxed_slice()).unwrap();
  text_round_trip(Datum::TsVector(empty_owned.as_view()), SqlType::TsVector);
  binary_round_trip(Datum::TsVector(empty_owned.as_view()), SqlType::TsVector);

  let dec = buf.decode_binary(SqlType::TsVector, &expected_pg).unwrap();
  assert_eq!(dec, Datum::TsVector(simple_owned.as_view()));
  assert_eq!(dec.into_owned(), OwnedDatum::TsVector(simple_owned));

  // Invalid text/binary tsvector fails closed.
  assert!(matches!(
    buf.decode_text(SqlType::TsVector, b"'unterminated"),
    Err(ProtoError::BadValue("tsvector"))
  ));
  let mut bad_empty_lex = Vec::new();
  bad_empty_lex.extend_from_slice(&1_i32.to_be_bytes());
  bad_empty_lex.push(0);
  bad_empty_lex.extend_from_slice(&0_u16.to_be_bytes());
  assert!(matches!(
    buf.decode_binary(SqlType::TsVector, &bad_empty_lex),
    Err(ProtoError::BadValue("tsvector"))
  ));
}

#[test]
fn tsquery_text_and_pg_binary_wire_round_trip() {
  let query = TsQuery::parse("'fat':A & !('rat':* | 'cat':BC)").unwrap();
  let owned = OwnedTsQuery::from_wire(query.encode().into_boxed_slice()).unwrap();

  text_round_trip(Datum::TsQuery(owned.as_view()), SqlType::TsQuery);
  binary_round_trip(Datum::TsQuery(owned.as_view()), SqlType::TsQuery);

  // Verify PostgreSQL Polish wire order: `'first' <2> 'second'` emits [OP_PHRASE(2), RIGHT='second', LEFT='first'].
  let phrase = TsQuery::parse("'first' <2> 'second'").unwrap();
  let phrase_owned = OwnedTsQuery::from_wire(phrase.encode().into_boxed_slice()).unwrap();
  let mut pg_bin = Vec::new();
  encode_datum_binary(Datum::TsQuery(phrase_owned.as_view()), &mut pg_bin).unwrap();
  let mut expected = Vec::new();
  expected.extend_from_slice(&3_i32.to_be_bytes());
  expected.extend_from_slice(&[2, 4]); // QI_OPR, OP_PHRASE
  expected.extend_from_slice(&2_u16.to_be_bytes());
  expected.extend_from_slice(&[1, 0, 0]); // QI_VAL, weight=0, prefix=0
  expected.extend_from_slice(b"second\0");
  expected.extend_from_slice(&[1, 0, 0]); // QI_VAL, weight=0, prefix=0
  expected.extend_from_slice(b"first\0");
  assert_eq!(pg_bin, expected);

  let mut buf = DecodeBuf::new();
  let decoded = buf.decode_binary(SqlType::TsQuery, &pg_bin).unwrap();
  assert_eq!(decoded, Datum::TsQuery(phrase_owned.as_view()));
  assert_eq!(decoded.into_owned(), OwnedDatum::TsQuery(phrase_owned));

  // Empty tsquery.
  let empty = TsQuery::parse("").unwrap();
  let empty_owned = OwnedTsQuery::from_wire(empty.encode().into_boxed_slice()).unwrap();
  text_round_trip(Datum::TsQuery(empty_owned.as_view()), SqlType::TsQuery);
  binary_round_trip(Datum::TsQuery(empty_owned.as_view()), SqlType::TsQuery);

  assert!(matches!(
    buf.decode_text(SqlType::TsQuery, b"& &"),
    Err(ProtoError::BadValue("tsquery"))
  ));
  let mut bad_weight = Vec::new();
  bad_weight.extend_from_slice(&1_i32.to_be_bytes());
  bad_weight.extend_from_slice(&[1, 0x10, 0]);
  bad_weight.extend_from_slice(b"cat\0");
  assert!(matches!(
    buf.decode_binary(SqlType::TsQuery, &bad_weight),
    Err(ProtoError::BadValue("tsquery"))
  ));
}

#[test]
fn typed_array_codecs_cover_mac_bit_and_fts() {
  let mac = [0x00, 0x11, 0x22, 0x33, 0x44, 0x55];
  let mac8 = [0x00, 0x11, 0x22, 0xff, 0xfe, 0x33, 0x44, 0x55];
  let bits = OwnedBit::from_bits(5, &[0b1011_0000]).unwrap();
  let tsv = OwnedTsVector::from_wire(
    TsVector::parse("'alpha':1 'beta':2A")
      .unwrap()
      .encode()
      .unwrap()
      .into_boxed_slice(),
  )
  .unwrap();
  let tsq = OwnedTsQuery::from_wire(
    TsQuery::parse("'alpha' & 'beta'")
      .unwrap()
      .encode()
      .into_boxed_slice(),
  )
  .unwrap();

  let mut buf = Vec::new();
  encode_array_text(SqlType::MacAddr, &[Datum::MacAddr(mac)], &mut buf).unwrap();
  assert_eq!(
    decode_array_text(SqlType::MacAddr, &buf).unwrap(),
    [OwnedDatum::MacAddr(mac)]
  );

  buf.clear();
  encode_array_binary(SqlType::MacAddr8, &[Datum::MacAddr8(mac8)], &mut buf).unwrap();
  assert_eq!(
    decode_array_binary(SqlType::MacAddr8, &buf).unwrap(),
    [OwnedDatum::MacAddr8(mac8)]
  );

  buf.clear();
  encode_array_binary(SqlType::Bit, &[Datum::Bit(bits.as_view())], &mut buf).unwrap();
  assert_eq!(
    decode_array_binary(SqlType::Bit, &buf).unwrap(),
    [OwnedDatum::Bit(bits.clone())]
  );

  // Typed array text encoding emits human-readable PG text for tsvector[] and tsquery[].
  let tsv_arr =
    SqlArray::from_datum_slice(SqlType::TsVector, &[Datum::TsVector(tsv.as_view())]).unwrap();
  buf.clear();
  encode_datum_typed(
    SqlType::AnyArray,
    Datum::Array(tsv_arr.as_ref()),
    FormatCode::Text,
    &mut buf,
  )
  .unwrap();
  let tsv_arr_text = from_utf8(&buf).unwrap();
  assert!(tsv_arr_text.contains("'alpha':1"));
  assert_eq!(
    decode_array_text(SqlType::TsVector, &buf).unwrap(),
    [OwnedDatum::TsVector(tsv)]
  );

  let tsq_arr =
    SqlArray::from_datum_slice(SqlType::TsQuery, &[Datum::TsQuery(tsq.as_view())]).unwrap();
  buf.clear();
  encode_datum_typed(
    SqlType::AnyArray,
    Datum::Array(tsq_arr.as_ref()),
    FormatCode::Text,
    &mut buf,
  )
  .unwrap();
  assert_eq!(
    decode_array_text(SqlType::TsQuery, &buf).unwrap(),
    [OwnedDatum::TsQuery(tsq)]
  );

  // Repeated DecodeBuf & typed-encode cycles preserve reuse and reject bad payloads cleanly.
  let mut dec = DecodeBuf::new();
  for idx in 0..4_u8 {
    let bit_txt = if idx % 2 == 0 {
      b"1010101010101010".as_slice()
    } else {
      b"110".as_slice()
    };
    let d_bit = dec.decode_text(SqlType::VarBit, bit_txt).unwrap();
    let mut bin_bit = Vec::new();
    encode_datum_binary(d_bit, &mut bin_bit).unwrap();
    let d_bit_owned = d_bit.into_owned();
    let bin_bit_owned = dec
      .decode_binary(SqlType::VarBit, &bin_bit)
      .unwrap()
      .into_owned();
    assert_eq!(bin_bit_owned, d_bit_owned);

    let d_tsv = dec
      .decode_text(SqlType::TsVector, b"'alpha':1 'beta':2A")
      .unwrap();
    assert!(matches!(d_tsv, Datum::TsVector(_)));

    let mut typed_bin = Vec::new();
    encode_datum_typed(
      SqlType::TsVector,
      Datum::Text("'alpha':1 'beta':2A"),
      FormatCode::Binary,
      &mut typed_bin,
    )
    .unwrap();
    let bin_tsv = dec
      .decode_binary(SqlType::TsVector, &typed_bin)
      .unwrap()
      .into_owned();
    let txt_tsv = dec
      .decode_text(SqlType::TsVector, b"'alpha':1 'beta':2A")
      .unwrap()
      .into_owned();
    assert_eq!(bin_tsv, txt_tsv);

    typed_bin.clear();
    encode_datum_typed(
      SqlType::TsQuery,
      Datum::Text("'alpha' & 'beta'"),
      FormatCode::Binary,
      &mut typed_bin,
    )
    .unwrap();
    let bin_tsq = dec
      .decode_binary(SqlType::TsQuery, &typed_bin)
      .unwrap()
      .into_owned();
    let txt_tsq = dec
      .decode_text(SqlType::TsQuery, b"'alpha' & 'beta'")
      .unwrap()
      .into_owned();
    assert_eq!(bin_tsq, txt_tsq);
  }
}
