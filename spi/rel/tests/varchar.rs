//! Column modifiers must survive catalog conversion and both row encodings.

use anydb_spi_rel::{RelErr, RowBuilder, SpiRowCodec, TenantRow};
use anydb_spi_type::{
  CharacterWidth, ColId, ColSchema, Datum, RowCodec, RowRef, RowScratch, SqlType, TypeErr,
};

const ID: ColId = ColId::new(7);
const LABEL: ColId = ColId::new(19);
const SCHEMA: &[ColSchema] = &[
  ColSchema::new(ID, "id", SqlType::Uint8, true),
  ColSchema::varchar(LABEL, "label", CharacterWidth::new(2).unwrap(), false),
];

#[test]
fn both_row_formats_apply_the_column_width_without_changing_the_key() {
  let mut buf = Vec::new();
  let mut scratch = RowScratch::new();
  for text in [Datum::Text("树🌳"), Datum::Text(""), Datum::Null] {
    let val = [Datum::Uint8(1), text];
    let row = RowRef::new(&[ID, LABEL], &val);
    buf.clear();
    SpiRowCodec.encode_row(SCHEMA, &row, &mut buf).unwrap();
    let read = SpiRowCodec
      .decode_row(SCHEMA, &buf, &[], &mut scratch)
      .unwrap();
    assert_eq!(read.get(LABEL), Some(text));
    buf.clear();
    let mut out = RowBuilder::new(&mut buf);
    out.start_schema(SCHEMA);
    out.push_col(ID, val[0]).unwrap();
    out.push_col(LABEL, text).unwrap();
    let read = SpiRowCodec
      .decode_row(SCHEMA, &buf, &[], &mut scratch)
      .unwrap();
    assert_eq!(read.get(LABEL), Some(text));
  }
  for value in ["树🌳树", "ab ", "🌳🌳🌳"] {
    let fields = [Datum::Uint8(1), Datum::Text(value)];
    let row = RowRef::new(&[ID, LABEL], &fields);
    let before = buf.clone();
    assert_eq!(
      SpiRowCodec.encode_row(SCHEMA, &row, &mut buf),
      Err(TypeErr::StringTooLong(2))
    );
    assert_eq!(buf, before);
    let mut out = RowBuilder::new(&mut buf);
    out.start_schema(SCHEMA);
    out.push_col(ID, fields[0]).unwrap();
    assert!(
      matches!(out.push_col(LABEL, fields[1]), Err(RelErr::Type(err)) if *err == TypeErr::StringTooLong(2))
    );
    out.truncate(before.len());
    out.start_row(1);
    out
      .push_col(LABEL, fields[1])
      .expect("untyped row must not inherit the last schema");
  }
}

#[test]
fn unbounded_varchar_is_distinct_from_invalid_modifiers() {
  let mut col = ColSchema::new(LABEL, "label", SqlType::Varchar, true);
  assert_eq!(
    col.validate_value(Datum::Text(&"字".repeat(65_536))),
    Ok(())
  );
  assert_eq!(
    col.validate_value(Datum::Null),
    Err(TypeErr::InvalidValue("null in non-nullable varchar"))
  );
  assert_eq!(
    col.validate_value(Datum::Uint8(42)),
    Err(TypeErr::InvalidValue("expected a varchar string"))
  );
  for invalid in [i32::MIN, -2, 0, 4, i32::MAX] {
    col.typmod = invalid;
    assert_eq!(
      col.validate_value(Datum::Text("v")),
      Err(TypeErr::InvalidValue("invalid varchar type modifier")),
      "typmod={invalid}"
    );
  }
}

#[test]
fn tenant_schema_keeps_its_declared_varchar_width() {
  assert_eq!(TenantRow::VARCHAR_LIMIT.get(), 255);
  assert_eq!(TenantRow::VARCHAR_LIMIT.typmod(), 259);
}
