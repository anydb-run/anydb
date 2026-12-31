//! `macaddr`, `macaddr8`, `bit`/`varbit`, `tsvector` and `tsquery` array checks.

use core::cmp::Ordering;

use anydb_base::{
  BitRef, Datum, OwnedDatum, SqlArray, TsQueryRef, TsVectorRef, bit_cmp, encode_bit_wire,
  fixed_elem_width,
};
use anydb_spi_type::SqlType;

#[test]
fn mac_array_stores_fixed_width_bytes() {
  assert_eq!(fixed_elem_width(SqlType::MacAddr), Some(6));
  assert_eq!(fixed_elem_width(SqlType::MacAddr8), Some(8));

  let mac = [0x08, 0x00, 0x2b, 0x01, 0x02, 0x03];
  let next = [0x08, 0x00, 0x2b, 0x01, 0x02, 0x04];
  let arr = SqlArray::from_datum_slice(
    SqlType::MacAddr,
    &[Datum::MacAddr(mac), Datum::MacAddr(next)],
  )
  .unwrap();
  assert_eq!(arr.as_ref().raw_elem_slice(0).map(|raw| raw.len()), Some(6));
  assert_eq!(arr.as_ref().get_owned(0), Some(OwnedDatum::MacAddr(mac)));
  assert_eq!(arr.to_string(), "{08:00:2b:01:02:03,08:00:2b:01:02:04}");
  assert_eq!(arr.as_ref().any_eq(Datum::MacAddr(mac)), Some(true));
  let sub = SqlArray::from_datum_slice(SqlType::MacAddr, &[Datum::MacAddr(mac)]).unwrap();
  assert!(arr.as_ref().contains(sub.as_ref()));
  assert!(sub.as_ref().contained_by(arr.as_ref()));
  assert!(arr.as_ref().overlaps(sub.as_ref()));
  let parsed = SqlArray::parse_pg_text(SqlType::MacAddr, b"{08-00-2B-01-02-03}").unwrap();
  assert_eq!(parsed.as_ref().get_owned(0), Some(OwnedDatum::MacAddr(mac)));
  assert!(SqlArray::parse_pg_text(SqlType::MacAddr, b"{08:00:2b:01:02}").is_err());

  let mac8 = [0x08, 0x00, 0x2b, 0xff, 0xfe, 0x01, 0x02, 0x03];
  let arr8 = SqlArray::from_datum_slice(SqlType::MacAddr8, &[Datum::MacAddr8(mac8)]).unwrap();
  assert_eq!(
    arr8.as_ref().raw_elem_slice(0).map(|raw| raw.len()),
    Some(8)
  );
  assert_eq!(arr8.as_ref().get_owned(0), Some(OwnedDatum::MacAddr8(mac8)));
  assert_eq!(arr8.to_string(), "{08:00:2b:ff:fe:01:02:03}");
  let parsed8 = SqlArray::parse_pg_text(SqlType::MacAddr8, b"{08:00:2b:ff:fe:01:02:03}").unwrap();
  assert_eq!(parsed8, arr8);
}

#[test]
fn bit_array_uses_wire_bytes_and_postgres_order() {
  let w00 = encode_bit_wire(2, &[0x00]).unwrap();
  let w01 = encode_bit_wire(2, &[0x40]).unwrap();
  let w1 = encode_bit_wire(1, &[0x80]).unwrap();
  let b00 = BitRef::from_wire(&w00).unwrap();
  let b01 = BitRef::from_wire(&w01).unwrap();
  let b1 = BitRef::from_wire(&w1).unwrap();
  assert_eq!(bit_cmp(b00, b01), Ordering::Less);
  assert_eq!(bit_cmp(b01, b1), Ordering::Less);

  for ty in [SqlType::VarBit, SqlType::Bit] {
    let arr =
      SqlArray::from_datum_slice(ty, &[Datum::Bit(b00), Datum::Bit(b01), Datum::Bit(b1)]).unwrap();
    assert_eq!(arr.to_string(), "{00,01,1}");
    assert_eq!(
      arr.as_ref().get_owned(0),
      Some(OwnedDatum::Bit(b00.to_owned_buf()))
    );
    assert_eq!(arr.as_ref().any_eq(Datum::Bit(b01)), Some(true));
    let sub = SqlArray::from_datum_slice(ty, &[Datum::Bit(b01), Datum::Bit(b1)]).unwrap();
    assert!(arr.as_ref().contains(sub.as_ref()));
    assert!(sub.as_ref().contained_by(arr.as_ref()));
    let other = SqlArray::from_datum_slice(ty, &[Datum::Bit(b1), Datum::Bit(b1)]).unwrap();
    assert!(arr.as_ref().overlaps(other.as_ref()));
    let small = SqlArray::from_datum_slice(ty, &[Datum::Bit(b00)]).unwrap();
    let larger = SqlArray::from_datum_slice(ty, &[Datum::Bit(b01)]).unwrap();
    assert!(small < larger);
    let parsed = SqlArray::parse_pg_text(ty, b"{00,01,1}").unwrap();
    assert_eq!(parsed, arr);
  }
}

#[test]
fn tsvector_and_tsquery_arrays_keep_wire_bytes() {
  let tv_a = [1_u8, 3, b'f', b'o', b'o', 0, b'A'];
  let tv_b = [1_u8, 3, b'b', b'a', b'r', 0, b'B'];
  let ta = TsVectorRef::from_wire(&tv_a).unwrap();
  let tb = TsVectorRef::from_wire(&tv_b).unwrap();
  let arr = SqlArray::from_datum_slice(
    SqlType::TsVector,
    &[Datum::TsVector(ta), Datum::TsVector(tb)],
  )
  .unwrap();
  assert_eq!(
    arr.as_ref().get_owned(0),
    Some(OwnedDatum::TsVector(ta.to_owned_buf()))
  );
  assert_eq!(arr.as_ref().any_eq(Datum::TsVector(ta)), Some(true));
  let sub = SqlArray::from_datum_slice(SqlType::TsVector, &[Datum::TsVector(tb)]).unwrap();
  assert!(arr.as_ref().contains(sub.as_ref()));
  assert!(arr.as_ref().overlaps(sub.as_ref()));
  assert!(!sub.as_ref().contains(arr.as_ref()));
  assert!(arr.to_string().contains("\\x"));

  let q_a = [0x01_u8, 3, b'f', b'o', b'o'];
  let q_b = [0x01_u8, 3, b'b', b'a', b'r'];
  let qa = TsQueryRef::from_wire(&q_a).unwrap();
  let qb = TsQueryRef::from_wire(&q_b).unwrap();
  let qarr = SqlArray::from_datum_slice(SqlType::TsQuery, &[Datum::TsQuery(qa)]).unwrap();
  assert_eq!(
    qarr.as_ref().get_owned(0),
    Some(OwnedDatum::TsQuery(qa.to_owned_buf()))
  );
  assert_eq!(qarr.as_ref().any_eq(Datum::TsQuery(qa)), Some(true));
  assert_eq!(qarr.as_ref().any_eq(Datum::TsQuery(qb)), Some(false));
}
