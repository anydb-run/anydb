//! Round trip one row through the self-describing and shared-schema paths.

use anydb_base::{ColId, Datum, RowSlice};
use anydb_fory::{
  FieldDef, ForyType, Frame, Projection, SplitHelper, TableCodec, TypeCatalog, TypeDef,
  decode_payload, encode_payload, encode_shared,
};

fn field(tag: u32, name: &str, ty: ForyType, nullable: bool) -> FieldDef {
  FieldDef::new(ColId::new(tag), name, ty, nullable).expect("valid field")
}

fn row_by_tag<'a>(schema: &TypeDef, value_li: &[(u32, Datum<'a>)]) -> RowSlice<'a> {
  let mut row = RowSlice::new();
  for field in &schema.field_li {
    let tag = field.tag_id().expect("table fields use tags");
    let datum = value_li
      .iter()
      .find(|(item, _)| *item == tag)
      .map_or(Datum::Null, |(_, datum)| *datum);
    row.push(datum);
  }
  row
}

fn main() {
  let schema = TypeDef::new(
    1,
    "User",
    vec![
      field(0, "id", ForyType::I64, false),
      field(1, "name", ForyType::Text, false),
      field(2, "rank", ForyType::I32, true),
    ],
  )
  .expect("valid schema");
  let catalog = TypeCatalog::new();
  let row = row_by_tag(
    &schema,
    &[
      (0, Datum::Int8(7)),
      (1, Datum::Text("Alice")),
      (2, Datum::Int4(3)),
    ],
  );

  let payload = encode_payload(&row, &schema, &catalog).expect("encode payload");
  let tag_li = [ColId::new(1), ColId::new(0)];
  let mut numeric_li = Vec::new();
  let projected = decode_payload(
    &payload,
    &schema,
    Projection::TagList(&tag_li),
    Datum::Null,
    &mut numeric_li,
  )
  .expect("decode projection");
  assert_eq!(projected.get(0), Some(Datum::Text("Alice")));
  assert_eq!(projected.get(1), Some(Datum::Int8(7)));

  let shared = encode_shared(&row, &schema, &catalog).expect("encode shared row");
  let mut shared_numeric_li = Vec::new();
  let decoded = TableCodec::new(&schema, &catalog)
    .decode(
      &shared,
      Projection::All,
      Datum::Null,
      &mut shared_numeric_li,
    )
    .expect("decode shared row");
  assert_eq!(decoded.get(0), Some(Datum::Int8(7)));
  assert_eq!(decoded.get(1), Some(Datum::Int4(3)));
  assert_eq!(decoded.get(2), Some(Datum::Text("Alice")));

  let framed = Frame::pack_adaptive(&payload).expect("frame payload");
  let part_li = SplitHelper::split(b"user/7", &framed).expect("split value");
  let joined = SplitHelper::join(part_li).expect("join parts");
  assert_eq!(joined.value, framed);
}
