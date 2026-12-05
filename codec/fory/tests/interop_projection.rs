#![expect(
  clippy::disallowed_types,
  clippy::disallowed_macros,
  reason = "the official fory derive expands to std collection and stdout macros in interop tests"
)]

use std::time::Instant;

use anydb_base::{ColId, Datum, RowSlice};
use anydb_fory::{
  FieldDef, ForyType, Projection, TableCodec, TypeCatalog, TypeDef, decode_payload, encode_shared,
};
use fory::{Fory, ForyStruct};

#[ctor::ctor(unsafe)]
fn init() {
  log_init::init();
}

fn field(tag: u32, name: &str, ty: ForyType, nullable: bool) -> FieldDef {
  FieldDef::new(ColId::new(tag), name, ty, nullable).unwrap()
}

#[test]
fn projection_returns_only_requested_tag() {
  let mut field_li = Vec::new();
  for tag in 0..100u32 {
    field_li.push(field(tag, "v", ForyType::I32, false));
  }
  let schema = TypeDef::new(50, "Wide", field_li).unwrap();
  let mut row = RowSlice::new();
  for value in 0..100i32 {
    row.push(Datum::Int4(value));
  }
  let catalog = TypeCatalog::new();
  let wire = encode_shared(&row, &schema, &catalog).unwrap();
  let tag_li = [ColId::new(3), ColId::new(97)];
  let mut numeric_li = Vec::new();
  let projected = TableCodec::new(&schema, &catalog)
    .decode(
      &wire,
      Projection::TagList(&tag_li),
      Datum::Null,
      &mut numeric_li,
    )
    .unwrap();
  assert_eq!(projected.len(), 2);
  assert_eq!(projected.get(0), Some(Datum::Int4(3)));
  assert_eq!(projected.get(1), Some(Datum::Int4(97)));

  let mask = [1u64 << 3];
  let mut numeric_li = Vec::new();
  let masked = TableCodec::new(&schema, &catalog)
    .decode(&wire, Projection::Mask(&mask), Datum::Null, &mut numeric_li)
    .unwrap();
  assert_eq!(masked.len(), 1);
  assert_eq!(masked.get(0), Some(Datum::Int4(3)));
}

#[test]
fn projection_is_faster_than_full_decode() {
  let mut field_li = Vec::new();
  for tag in 0..100u32 {
    field_li.push(field(tag, "v", ForyType::I64, false));
  }
  let schema = TypeDef::new(60, "Wide", field_li).unwrap();
  let mut row = RowSlice::new();
  for value in 0..100i64 {
    row.push(Datum::Int8(value));
  }
  let catalog = TypeCatalog::new();
  let wire = encode_shared(&row, &schema, &catalog).unwrap();
  let tag_li = [ColId::new(3), ColId::new(97)];
  let round_cnt = 20_000;
  let mut numeric_li = Vec::new();
  let start = Instant::now();
  for _ in 0..round_cnt {
    let value = TableCodec::new(&schema, &catalog)
      .decode(&wire, Projection::All, Datum::Null, &mut numeric_li)
      .unwrap();
    assert_eq!(value.len(), 100);
  }
  let full = start.elapsed();
  let mut numeric_li = Vec::new();
  let start = Instant::now();
  for _ in 0..round_cnt {
    let value = TableCodec::new(&schema, &catalog)
      .decode(
        &wire,
        Projection::TagList(&tag_li),
        Datum::Null,
        &mut numeric_li,
      )
      .unwrap();
    assert_eq!(value.len(), 2);
  }
  let projected = start.elapsed();
  assert!(projected < full, "projected {projected:?} vs full {full:?}");
}

#[derive(ForyStruct, Debug, PartialEq)]
struct InnerOfficial {
  #[fory(id = 0)]
  x: i32,
}

#[derive(ForyStruct, Debug, PartialEq)]
struct InnerListOfficial {
  #[fory(id = 0)]
  item_li: Vec<InnerOfficial>,
  #[fory(id = 1)]
  tail: i64,
}

#[test]
fn projection_skips_struct_list() {
  let mut fory = Fory::builder().xlang(true).build();
  fory.register::<InnerOfficial>(21).unwrap();
  fory.register::<InnerListOfficial>(24).unwrap();
  let official = fory
    .serialize(&InnerListOfficial {
      item_li: vec![InnerOfficial { x: 1 }, InnerOfficial { x: 2 }],
      tail: 9,
    })
    .unwrap();
  let schema = TypeDef::new(
    24,
    "InnerList",
    vec![
      field(
        0,
        "item_li",
        ForyType::List(Box::new(ForyType::Struct(21))),
        false,
      ),
      field(1, "tail", ForyType::I64, false),
    ],
  )
  .unwrap();
  let mut numeric_li = Vec::new();
  let projected = decode_payload(
    &official,
    &schema,
    Projection::TagList(&[ColId::new(1)]),
    Datum::Null,
    &mut numeric_li,
  )
  .unwrap();
  assert_eq!(projected.len(), 1);
  assert_eq!(projected.get(0), Some(Datum::Int8(9)));

  let mut numeric_li = Vec::new();
  let full = decode_payload(
    &official,
    &schema,
    Projection::All,
    Datum::Null,
    &mut numeric_li,
  )
  .unwrap();
  assert_eq!(full.get(0), Some(Datum::Int8(9)));
  assert!(matches!(full.get(1), Some(Datum::Bytea(_))));
}
