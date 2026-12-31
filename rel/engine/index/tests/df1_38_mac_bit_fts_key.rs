//! DF1_38 tests: native `MacAddr`, `MacAddr8`, `Bit`/`VarBit`, `TsVector`, and
//! `TsQuery` index key ordering, B-tree rejection, `INCLUDE` roundtrip, and expression codec.

#[cfg(feature = "expr-index")]
use core::slice::from_ref;
use std::error;

use anydb_base::{
  ColId, IndexId, OrgId, OwnedBit, OwnedDatum, OwnedTsQuery, OwnedTsVector, bit_cmp,
};
#[cfg(feature = "expr-index")]
use anydb_expr::{ExprId, ExprNode};
use anydb_index::{
  Error, Handle, IndexKeyBuf, IndexSpec, Row, ScalarValue, encode_key_col_into, encode_value_datum,
  include_datum, index_key_order_preserving, key_datum,
};
#[cfg(feature = "expr-index")]
use anydb_index::{compile_expr, deparse_expr, encode_expr_with_params};
use anydb_spi_type::SqlType;
use anydb_tuple::{KeyDatum, encode_key, encode_value};

type TestResult = Result<(), Box<dyn error::Error>>;

fn sample_tsvector() -> Result<OwnedTsVector, Box<dyn error::Error>> {
  let raw = vec![0x01, 0x03, b'c', b'a', b't', 0x01, 0x04];
  Ok(OwnedTsVector::from_wire(raw.into_boxed_slice())?)
}

fn sample_tsquery() -> Result<OwnedTsQuery, Box<dyn error::Error>> {
  let raw = vec![0x01, 0x03, b'c', b'a', b't'];
  Ok(OwnedTsQuery::from_wire(raw.into_boxed_slice())?)
}

fn bytea_bytes(kd: KeyDatum<'_>) -> Result<Vec<u8>, Error> {
  match kd {
    KeyDatum::Bytea(raw) => Ok(raw.into_owned()),
    _ => Err(Error::InvalidSpec("expected bytea key datum")),
  }
}

#[test]
fn macaddr_and_macaddr8_index_keys_preserve_byte_order() -> TestResult {
  assert!(index_key_order_preserving(SqlType::MacAddr));
  assert!(index_key_order_preserving(SqlType::MacAddr8));
  assert!(ScalarValue::is_covering_include_type(SqlType::MacAddr));
  assert!(ScalarValue::is_covering_include_type(SqlType::MacAddr8));

  let mac6_spec = IndexSpec::new(OrgId::new(1), 4096, IndexId::new(1), vec![ColId::new(1)]);
  let mac6_li = [
    [0x00, 0x00, 0x00, 0x00, 0x00, 0x00],
    [0x00, 0x11, 0x22, 0x33, 0x44, 0x55],
    [0x00, 0x11, 0x22, 0x33, 0x44, 0xff],
    [0xff, 0xff, 0xff, 0xff, 0xff, 0xff],
  ];
  let mut mac6_keys = Vec::new();
  for mac in mac6_li {
    let owned = OwnedDatum::MacAddr(mac);
    let mut stack_key = IndexKeyBuf::new();
    encode_key_col_into(owned.as_datum(), &mut stack_key)?;
    let mut direct_key = Vec::new();
    encode_key(&key_datum(owned.as_datum())?, &mut direct_key)?;
    assert_eq!(stack_key.as_slice(), direct_key.as_slice());

    let row = Row::new().with_field(ColId::new(1), owned);
    let entry = mac6_spec
      .entry(&row, &Handle::Int(7))?
      .ok_or("missing mac6 entry")?;
    let decoded = mac6_spec.decode(&entry)?;
    assert_eq!(decoded.handle, Handle::Int(7));
    assert_eq!(decoded.key_li, vec![ScalarValue::Raw(mac.to_vec())]);
    mac6_keys.push((mac, entry.key));
  }
  for i in 0..mac6_keys.len() {
    for j in 0..mac6_keys.len() {
      assert_eq!(
        mac6_keys[i].0.cmp(&mac6_keys[j].0),
        mac6_keys[i].1.cmp(&mac6_keys[j].1)
      );
    }
  }

  let mac8_spec = IndexSpec::new(OrgId::new(1), 4096, IndexId::new(2), vec![ColId::new(1)]);
  let mac8_li = [
    [0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00],
    [0x02, 0x11, 0x22, 0xff, 0xfe, 0x33, 0x44, 0x55],
    [0x02, 0x11, 0x22, 0xff, 0xfe, 0x33, 0x44, 0x56],
    [0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff],
  ];
  let mut mac8_keys = Vec::new();
  for mac in mac8_li {
    let owned = OwnedDatum::MacAddr8(mac);
    let mut stack_key = IndexKeyBuf::new();
    encode_key_col_into(owned.as_datum(), &mut stack_key)?;
    let mut direct_key = Vec::new();
    encode_key(&key_datum(owned.as_datum())?, &mut direct_key)?;
    assert_eq!(stack_key.as_slice(), direct_key.as_slice());

    let row = Row::new().with_field(ColId::new(1), owned);
    let entry = mac8_spec
      .entry(&row, &Handle::Int(8))?
      .ok_or("missing mac8 entry")?;
    let decoded = mac8_spec.decode(&entry)?;
    assert_eq!(decoded.handle, Handle::Int(8));
    assert_eq!(decoded.key_li, vec![ScalarValue::Raw(mac.to_vec())]);
    mac8_keys.push((mac, entry.key));
  }
  for i in 0..mac8_keys.len() {
    for j in 0..mac8_keys.len() {
      assert_eq!(
        mac8_keys[i].0.cmp(&mac8_keys[j].0),
        mac8_keys[i].1.cmp(&mac8_keys[j].1)
      );
    }
  }
  Ok(())
}

#[test]
fn bit_and_varbit_index_keys_are_isomorphic_to_bit_cmp() -> TestResult {
  assert!(index_key_order_preserving(SqlType::Bit));
  assert!(index_key_order_preserving(SqlType::VarBit));
  assert!(ScalarValue::is_covering_include_type(SqlType::Bit));
  assert!(ScalarValue::is_covering_include_type(SqlType::VarBit));

  let bit_spec = IndexSpec::new(OrgId::new(1), 4096, IndexId::new(3), vec![ColId::new(1)]);
  let cases = [
    OwnedBit::from_bits(0, &[])?,
    OwnedBit::from_bits(1, &[0x00])?,
    OwnedBit::from_bits(2, &[0x00])?,
    OwnedBit::from_bits(8, &[0x00])?,
    OwnedBit::from_bits(9, &[0x00, 0x00])?,
    OwnedBit::from_bits(9, &[0x00, 0x80])?,
    OwnedBit::from_bits(16, &[0x00, 0x00])?,
    OwnedBit::from_bits(8, &[0x01])?,
    OwnedBit::from_bits(9, &[0x01, 0x00])?,
    OwnedBit::from_bits(9, &[0x01, 0x80])?,
    OwnedBit::from_bits(7, &[0x02])?,
    OwnedBit::from_bits(1, &[0x80])?,
    OwnedBit::from_bits(2, &[0x80])?,
    OwnedBit::from_bits(2, &[0xc0])?,
  ];

  let mut encoded = Vec::with_capacity(cases.len());
  for bit in &cases {
    let owned = OwnedDatum::Bit(bit.clone());
    let mut stack_key = IndexKeyBuf::new();
    encode_key_col_into(owned.as_datum(), &mut stack_key)?;
    let mut direct_key = Vec::new();
    encode_key(&key_datum(owned.as_datum())?, &mut direct_key)?;
    assert_eq!(stack_key.as_slice(), direct_key.as_slice());

    let row = Row::new().with_field(ColId::new(1), owned);
    let key = bit_spec
      .key_of(&row, &Handle::Int(1))?
      .ok_or("missing bit key")?;
    encoded.push((bit, key, stack_key.into_vec()));
  }

  for i in 0..encoded.len() {
    for j in 0..encoded.len() {
      let expected = bit_cmp(encoded[i].0.as_view(), encoded[j].0.as_view());
      assert_eq!(
        expected,
        encoded[i].1.cmp(&encoded[j].1),
        "entry key order mismatch for pair ({i}, {j})"
      );
      assert_eq!(
        expected,
        encoded[i].2.cmp(&encoded[j].2),
        "col key order mismatch for pair ({i}, {j})"
      );
    }
  }
  Ok(())
}

#[test]
fn tsvector_and_tsquery_reject_btree_keys_and_roundtrip_in_include() -> TestResult {
  assert!(!index_key_order_preserving(SqlType::TsVector));
  assert!(!index_key_order_preserving(SqlType::TsQuery));
  assert!(ScalarValue::is_covering_include_type(SqlType::TsVector));
  assert!(ScalarValue::is_covering_include_type(SqlType::TsQuery));

  let tsv = sample_tsvector()?;
  let tsq = sample_tsquery()?;
  let btree_spec = IndexSpec::new(OrgId::new(1), 4096, IndexId::new(4), vec![ColId::new(1)]);
  for owned in [
    OwnedDatum::TsVector(tsv.clone()),
    OwnedDatum::TsQuery(tsq.clone()),
  ] {
    let datum = owned.as_datum();
    assert!(matches!(key_datum(datum), Err(Error::InvalidSpec(_))));
    let mut stack_key = IndexKeyBuf::new();
    assert!(matches!(
      encode_key_col_into(datum, &mut stack_key),
      Err(Error::InvalidSpec(_))
    ));
    let row = Row::new().with_field(ColId::new(1), owned);
    assert!(matches!(
      btree_spec.entry(&row, &Handle::Int(1)),
      Err(Error::InvalidSpec(_))
    ));
    assert!(matches!(
      btree_spec.key_of(&row, &Handle::Int(1)),
      Err(Error::InvalidSpec(_))
    ));
  }

  let include_spec = IndexSpec::new(OrgId::new(1), 4096, IndexId::new(5), vec![ColId::new(1)])
    .with_include(vec![ColId::new(2)]);
  let bit = OwnedBit::from_bits(5, &[0xa8])?;
  let include_li = [
    OwnedDatum::MacAddr([0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff]),
    OwnedDatum::MacAddr8([0xaa, 0xbb, 0xcc, 0xff, 0xfe, 0xdd, 0xee, 0xff]),
    OwnedDatum::Bit(bit),
    OwnedDatum::TsVector(tsv),
    OwnedDatum::TsQuery(tsq),
  ];
  for owned in &include_li {
    let datum = owned.as_datum();
    let mut stack_value = Vec::new();
    encode_value_datum(datum, &mut stack_value)?;
    let mut direct_value = Vec::new();
    encode_value(&include_datum(datum)?, &mut direct_value)?;
    assert_eq!(stack_value, direct_value);

    let row = Row::new()
      .with_field(ColId::new(1), OwnedDatum::Int8(11))
      .with_field(ColId::new(2), owned.clone());
    let entry = include_spec
      .entry(&row, &Handle::Int(3))?
      .ok_or("missing include entry")?;
    let decoded = include_spec.decode(&entry)?;
    assert_eq!(decoded.key_li, vec![ScalarValue::Int(11)]);
    assert_eq!(
      decoded.include_li,
      vec![ScalarValue::Raw(bytea_bytes(include_datum(datum)?)?)]
    );
  }
  Ok(())
}

#[test]
#[cfg(feature = "expr-index")]
fn expr_codec_and_deparse_handle_new_scalar_params() -> TestResult {
  let mac6 = OwnedDatum::MacAddr([0x00, 0x1a, 0x2b, 0x3c, 0x4d, 0x5e]);
  let mac8 = OwnedDatum::MacAddr8([0x00, 0x1a, 0x2b, 0xff, 0xfe, 0x3c, 0x4d, 0x5e]);
  let bit = OwnedDatum::Bit(OwnedBit::from_bits(5, &[0xa8])?);
  for (param, want_sql) in [
    (mac6, "'00:1a:2b:3c:4d:5e'::macaddr"),
    (mac8, "'00:1a:2b:ff:fe:3c:4d:5e'::macaddr8"),
    (bit, "B'10101'"),
  ] {
    let raw = encode_expr_with_params(&[ExprNode::Param(0)], &[], ExprId(0), from_ref(&param))?;
    let plan = compile_expr(&raw, Vec::new())?;
    assert_eq!(plan.param_li(), &[param]);
    assert_eq!(deparse_expr(&plan, |_| None)?, want_sql);
  }

  for fts in [
    OwnedDatum::TsVector(sample_tsvector()?),
    OwnedDatum::TsQuery(sample_tsquery()?),
  ] {
    let raw = encode_expr_with_params(&[ExprNode::Param(0)], &[], ExprId(0), from_ref(&fts))?;
    let plan = compile_expr(&raw, Vec::new())?;
    assert_eq!(plan.param_li(), &[fts]);
    assert!(matches!(
      deparse_expr(&plan, |_| None),
      Err(Error::InvalidSpec(_))
    ));
  }
  Ok(())
}
