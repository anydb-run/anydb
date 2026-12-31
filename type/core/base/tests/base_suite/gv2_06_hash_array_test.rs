//! Regression tests for `Hash16` and `Hash32` packed arrays (`GV2_06`).

use anydb_base::{
  Datum, Error, Hash16, Hash32, OwnedDatum, SqlArray, SqlArrayBuilder, SqlArrayRef, decode_datum,
  encode_datum, fixed_elem_width, parse_inet, write_mac,
};
use anydb_spi_type::SqlType;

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

#[test]
fn hash16_and_hash32_push_datum_with_nulls_and_roundtrips() -> Result<(), Error> {
  assert_eq!(fixed_elem_width(SqlType::Hash16), Some(16));
  assert_eq!(fixed_elem_width(SqlType::Hash32), Some(32));

  let h16_a = sample_hash16(0x10);
  let h16_b = sample_hash16(0x80);
  let mut b16 = SqlArrayBuilder::with_capacity(SqlType::Hash16, 3, false, 0)?;
  b16.push_datum(Datum::Hash16(h16_a))?;
  b16.push_datum(Datum::Null)?;
  b16.push_datum(Datum::Hash16(h16_b))?;
  let arr16 = b16.finish()?;

  assert_eq!(arr16.as_ref().elem_type(), SqlType::Hash16);
  assert_eq!(arr16.as_ref().len(), 3);
  assert!(arr16.as_ref().has_null());
  assert_eq!(arr16.as_ref().raw_elem_slice(0), Some(h16_a.as_slice()));
  assert_eq!(arr16.as_ref().raw_elem_slice(1), None);
  assert_eq!(arr16.as_ref().get_datum(0), Some(Datum::Hash16(h16_a)));
  assert_eq!(arr16.as_ref().get_datum(1), Some(Datum::Null));
  assert_eq!(arr16.as_ref().get_owned(2), Some(OwnedDatum::Hash16(h16_b)));

  // Validate exact PG array literal format produced by the borrowed Hash32/Hash16 fast path.
  let expected_arr16 = format!(
    "{{\"\\\\x{h16_a_hex}\",NULL,\"\\\\x{h16_b_hex}\"}}",
    h16_a_hex = h16_a.to_string().strip_prefix("\\x").unwrap_or(""),
    h16_b_hex = h16_b.to_string().strip_prefix("\\x").unwrap_or(""),
  );
  assert_eq!(arr16.to_string(), expected_arr16);
  let parsed16 = SqlArray::parse_pg_text(SqlType::Hash16, arr16.to_string().as_bytes())?;
  assert_eq!(parsed16, arr16);
  // Validate flat binary container and compact datum codec roundtrip for Hash16.
  let validated16 = SqlArrayRef::from_bytes(arr16.as_bytes()).ok_or(Error::DatumType)?;
  assert_eq!(validated16, arr16.as_ref());
  let mut wire16 = Vec::new();
  encode_datum(Datum::Array(arr16.as_ref()), &mut wire16)?;
  let (decoded16, used16) = decode_datum(&wire16, 0)?;
  assert_eq!(used16, wire16.len());
  assert_eq!(decoded16, OwnedDatum::Array(arr16.clone()));

  let h32_a = sample_hash32(0x00);
  let h32_b = sample_hash32(0x40);
  let mut b32 = SqlArrayBuilder::with_capacity(SqlType::Hash32, 3, false, 0)?;
  b32.push_datum(Datum::Hash32(&h32_a))?;
  b32.push_datum(Datum::Null)?;
  b32.push_datum(Datum::Hash32(&h32_b))?;
  let arr32 = b32.finish()?;

  assert_eq!(arr32.as_ref().elem_type(), SqlType::Hash32);
  assert_eq!(arr32.as_ref().len(), 3);
  assert!(arr32.as_ref().has_null());
  assert_eq!(arr32.as_ref().raw_elem_slice(0), Some(h32_a.as_slice()));
  assert_eq!(arr32.as_ref().raw_elem_slice(1), None);
  assert_eq!(arr32.as_ref().raw_elem_slice(2), Some(h32_b.as_slice()));
  assert_eq!(arr32.as_ref().get_datum(0), Some(Datum::Hash32(&h32_a)));
  assert_eq!(arr32.as_ref().get_datum(1), Some(Datum::Null));
  assert_eq!(
    arr32.as_ref().get_owned(2),
    Some(OwnedDatum::Hash32(Box::new(Hash32::new(h32_b))))
  );

  // Validate flat binary container validation and compact datum codec roundtrip.
  let validated = SqlArrayRef::from_bytes(arr32.as_bytes()).ok_or(Error::DatumType)?;
  assert_eq!(validated, arr32.as_ref());
  let mut wire = Vec::new();
  encode_datum(Datum::Array(arr32.as_ref()), &mut wire)?;
  let (decoded, used) = decode_datum(&wire, 0)?;
  assert_eq!(used, wire.len());
  assert_eq!(decoded, OwnedDatum::Array(arr32.clone()));

  // Validate PG text literal roundtrip (including NULL element) and exact Hash32 format.
  let expected_arr32 = format!(
    "{{\"\\\\x{a}\",NULL,\"\\\\x{b}\"}}",
    a = Hash32::new(h32_a)
      .to_string()
      .strip_prefix("\\x")
      .unwrap_or(""),
    b = Hash32::new(h32_b)
      .to_string()
      .strip_prefix("\\x")
      .unwrap_or(""),
  );
  assert_eq!(arr32.to_string(), expected_arr32);
  let text_roundtrip = SqlArray::parse_pg_text(SqlType::Hash32, arr32.to_string().as_bytes())?;
  assert_eq!(text_roundtrip, arr32);
  Ok(())
}

#[test]
fn hash16_and_hash32_multidimensional_and_slice_constructors() -> Result<(), Error> {
  let h32_li = [
    sample_hash32(1),
    sample_hash32(2),
    sample_hash32(3),
    sample_hash32(4),
  ];
  let mut builder = SqlArrayBuilder::with_dim_li(SqlType::Hash32, &[2, 2], &[-1, 2], true, 0)?;
  builder.push_datum(Datum::Hash32(&h32_li[0]))?;
  builder.push_datum(Datum::Null)?;
  builder.push_datum(Datum::Hash32(&h32_li[2]))?;
  builder.push_datum(Datum::Hash32(&h32_li[3]))?;
  let md32 = builder.finish()?;

  assert_eq!(md32.as_ref().ndim(), 2);
  assert_eq!(md32.as_ref().dim_len(0), Some(2));
  assert_eq!(md32.as_ref().dim_len(1), Some(2));
  assert_eq!(md32.as_ref().lbound(0), Some(-1));
  assert_eq!(md32.as_ref().lbound(1), Some(2));
  assert_eq!(md32.as_ref().get_datum(0), Some(Datum::Hash32(&h32_li[0])));
  assert_eq!(md32.as_ref().get_datum(1), Some(Datum::Null));
  assert_eq!(md32.as_ref().get_datum(3), Some(Datum::Hash32(&h32_li[3])));

  let md32_parsed = SqlArray::parse_pg_text(SqlType::Hash32, md32.to_string().as_bytes())?;
  assert_eq!(md32_parsed.as_ref().ndim(), 2);
  assert_eq!(md32_parsed.as_ref().dim_len(0), Some(2));
  assert_eq!(md32_parsed.as_ref().dim_len(1), Some(2));
  assert_eq!(
    md32_parsed.as_ref().get_datum(0),
    Some(Datum::Hash32(&h32_li[0]))
  );
  assert_eq!(md32_parsed.as_ref().get_datum(1), Some(Datum::Null));
  // Multidimensional binary codec roundtrip preserves dimensions and NULLs.
  let mut wire_md32 = Vec::new();
  encode_datum(Datum::Array(md32.as_ref()), &mut wire_md32)?;
  let (decoded_md32, used_md32) = decode_datum(&wire_md32, 0)?;
  assert_eq!(used_md32, wire_md32.len());
  assert_eq!(decoded_md32, OwnedDatum::Array(md32.clone()));

  let h16_a = sample_hash16(1);
  let h16_b = sample_hash16(2);
  let mut md16_builder = SqlArrayBuilder::with_dim_li(SqlType::Hash16, &[2, 1], &[1, 1], false, 0)?;
  md16_builder.push_datum(Datum::Hash16(h16_a))?;
  md16_builder.push_datum(Datum::Hash16(h16_b))?;
  let md16 = md16_builder.finish()?;
  assert_eq!(md16.as_ref().ndim(), 2);
  assert_eq!(md16.as_ref().get_datum(1), Some(Datum::Hash16(h16_b)));
  let mut wire_md16 = Vec::new();
  encode_datum(Datum::Array(md16.as_ref()), &mut wire_md16)?;
  let (decoded_md16, used_md16) = decode_datum(&wire_md16, 0)?;
  assert_eq!(used_md16, wire_md16.len());
  assert_eq!(decoded_md16, OwnedDatum::Array(md16.clone()));

  // Empty, slice constructors, containment and errors.
  let empty32 = SqlArray::from_datum_slice(SqlType::Hash32, &[])?;
  assert!(empty32.as_ref().is_empty());
  assert_eq!(empty32.to_string(), "{}");
  assert_eq!(SqlArray::parse_pg_text(SqlType::Hash32, b"{}")?, empty32);

  let arr32 = SqlArray::from_datum_slice(
    SqlType::Hash32,
    &[Datum::Hash32(&h32_li[0]), Datum::Hash32(&h32_li[1])],
  )?;
  let sub32 = SqlArray::from_owned_slice(
    SqlType::Hash32,
    &[OwnedDatum::Hash32(Box::new(Hash32::new(h32_li[1])))],
  )?;
  assert_eq!(arr32.as_ref().any_eq(Datum::Hash32(&h32_li[0])), Some(true));
  assert!(arr32.as_ref().contains(sub32.as_ref()));
  assert!(sub32.as_ref().contained_by(arr32.as_ref()));
  assert!(arr32.as_ref().overlaps(sub32.as_ref()));

  let mut err_builder = SqlArrayBuilder::with_capacity(SqlType::Hash32, 1, false, 0)?;
  assert!(matches!(
    err_builder.push_datum(Datum::Int4(1)),
    Err(Error::DatumType)
  ));
  err_builder.push_datum(Datum::Hash32(&h32_li[0]))?;
  assert!(matches!(
    err_builder.push_datum(Datum::Hash32(&h32_li[1])),
    Err(Error::InvalidParameter(_))
  ));

  assert!(matches!(
    SqlArray::parse_pg_text(SqlType::Hash32, b"{\\x0011}"),
    Err(Error::InvalidText(_))
  ));
  assert!(matches!(
    SqlArray::parse_pg_text(SqlType::Hash16, b"{\\x0011}"),
    Err(Error::InvalidText(_))
  ));
  Ok(())
}

#[test]
fn shared_write_mac_and_parse_inet_helpers() {
  let mut mac6 = String::new();
  assert!(write_mac(&mut mac6, &[0x08, 0x00, 0x2b, 0x01, 0x02, 0x03]).is_ok());
  assert_eq!(mac6, "08:00:2b:01:02:03");

  let mut mac8 = String::new();
  assert!(write_mac(&mut mac8, &[0x08, 0x00, 0x2b, 0xff, 0xfe, 0x01, 0x02, 0x03]).is_ok());
  assert_eq!(mac8, "08:00:2b:ff:fe:01:02:03");

  assert_eq!(
    parse_inet(" 192.168.1.5 ").map(|n| n.to_string()),
    Some("192.168.1.5/32".to_owned())
  );
  assert_eq!(
    parse_inet("10.0.0.0/8").map(|n| n.to_string()),
    Some("10.0.0.0/8".to_owned())
  );
  assert_eq!(
    parse_inet("fe80::1").map(|n| n.to_string()),
    Some("fe80::1/128".to_owned())
  );
  assert_eq!(parse_inet("not-an-ip"), None);
}
