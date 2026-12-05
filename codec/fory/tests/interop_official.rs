#![expect(
  clippy::disallowed_types,
  clippy::disallowed_macros,
  reason = "the official fory derive expands to std collection and stdout macros in interop tests"
)]
use std::collections::HashMap;

use anydb_base::{ColId, Datum, RowSlice};
use anydb_fory::{
  FieldDef, ForyType, Projection, TypeCatalog, TypeDef, decode_payload, encode_payload,
};
use fory::{Fory, ForyEnum, ForyStruct, Timestamp as ForyTimestamp};
use jiff::Timestamp;

#[ctor::ctor(unsafe)]
fn init() {
  log_init::init();
}

#[derive(ForyStruct, Debug, PartialEq)]
struct BasicOfficial {
  #[fory(id = 0)]
  id: i64,
  #[fory(id = 1)]
  name: String,
  #[fory(id = 2)]
  rank: Option<i32>,
  #[fory(id = 3)]
  tag_li: Vec<String>,
  #[fory(id = 4)]
  flag: bool,
  #[fory(id = 5)]
  u: u64,
  #[fory(id = 6)]
  f: f64,
  #[fory(id = 7)]
  byte_li: Vec<u8>,
  #[fory(id = 8)]
  big: i128,
  #[fory(id = 9)]
  map: HashMap<String, i32>,
}

#[derive(ForyStruct, Debug, PartialEq)]
struct ExtraOfficial {
  #[fory(id = 0, bytes)]
  byte_li: Vec<u8>,
  #[fory(id = 1)]
  ts: ForyTimestamp,
  #[fory(id = 2)]
  status: StatusOfficial,
  #[fory(id = 3)]
  big_s: i128,
  #[fory(id = 4)]
  opt_str: Option<String>,
  #[fory(id = 5)]
  opt_list: Option<Vec<i32>>,
  #[fory(id = 6)]
  opt_map: Option<HashMap<String, i32>>,
}

#[derive(ForyEnum, Debug, PartialEq)]
enum StatusOfficial {
  Active,
  Frozen,
}

#[derive(ForyStruct, Debug, PartialEq)]
struct StampOfficial {
  #[fory(id = 0)]
  ts: ForyTimestamp,
}

#[derive(ForyStruct, Debug, PartialEq)]
struct InnerOfficial {
  #[fory(id = 0)]
  x: i32,
}

#[derive(ForyStruct, Debug, PartialEq)]
struct OuterOfficial {
  #[fory(id = 0)]
  inner: InnerOfficial,
  #[fory(id = 1)]
  opt: Option<InnerOfficial>,
}

const LIST_TEXT_BODY: [u8; 6] = [0x02, 0x0c, 0x06, 0x61, 0x06, 0x62];
const LIST_U8_BODY: [u8; 4] = [0x02, 0x0c, 0x01, 0x02];
const MAP_BODY: [u8; 6] = [0x01, 0x24, 0x01, 0x06, 0x6b, 0x12];
const OPT_LIST_BODY: [u8; 4] = [0x02, 0x0c, 0x02, 0x03];
const OPT_MAP_BODY: [u8; 6] = [0x01, 0x24, 0x01, 0x06, 0x6b, 0x12];

fn field(tag: u32, name: &str, ty: ForyType, nullable: bool) -> FieldDef {
  FieldDef::new(ColId::new(tag), name, ty, nullable).unwrap()
}

fn row_by_tag<'a>(schema: &TypeDef, value_li: &[(u32, Datum<'a>)]) -> RowSlice<'a> {
  let mut row = RowSlice::new();
  for field in &schema.field_li {
    let tag = field.tag_id().unwrap();
    let datum = value_li
      .iter()
      .find(|(item, _)| *item == tag)
      .map_or(Datum::Null, |(_, datum)| *datum);
    row.push(datum);
  }
  row
}

fn basic_schema() -> TypeDef {
  TypeDef::new(
    20,
    "Basic",
    vec![
      field(0, "id", ForyType::I64, false),
      field(1, "name", ForyType::Text, false),
      field(2, "rank", ForyType::I32, true),
      field(3, "tag_li", ForyType::List(Box::new(ForyType::Text)), false),
      field(4, "flag", ForyType::Bool, false),
      field(5, "u", ForyType::U64, false),
      field(6, "f", ForyType::F64, false),
      field(7, "raw", ForyType::List(Box::new(ForyType::U8)), false),
      field(8, "big", ForyType::I128, false),
      field(
        9,
        "map",
        ForyType::Map(Box::new(ForyType::Text), Box::new(ForyType::I32)),
        false,
      ),
    ],
  )
  .unwrap()
}

fn basic_official() -> BasicOfficial {
  let mut map = HashMap::new();
  map.insert("k".to_owned(), 9);
  BasicOfficial {
    id: 7,
    name: "hi".to_owned(),
    rank: Some(3),
    tag_li: vec!["a".to_owned(), "b".to_owned()],
    flag: true,
    u: 5,
    f: 1.5,
    byte_li: vec![1, 2],
    big: 123456789012345678901234567890,
    map,
  }
}

fn basic_row<'a>() -> RowSlice<'a> {
  let schema = basic_schema();
  row_by_tag(
    &schema,
    &[
      (0, Datum::Int8(7)),
      (1, Datum::Text("hi")),
      (2, Datum::Int4(3)),
      (3, Datum::Bytea(&LIST_TEXT_BODY)),
      (4, Datum::Bool(true)),
      (5, Datum::Uint8(5)),
      (6, Datum::Float8(1.5)),
      (7, Datum::Bytea(&LIST_U8_BODY)),
      (8, Datum::Int128(123456789012345678901234567890)),
      (9, Datum::Bytea(&MAP_BODY)),
    ],
  )
}

#[test]
fn basic_payload_match_official_wire() {
  let mut fory = Fory::builder().xlang(true).build();
  fory.register::<BasicOfficial>(20).unwrap();
  let official = fory.serialize(&basic_official()).unwrap();
  let ours = encode_payload(&basic_row(), &basic_schema(), &TypeCatalog::new()).unwrap();
  assert_eq!(ours, official);
}

#[test]
fn basic_payload_decode_official_wire() {
  let mut fory = Fory::builder().xlang(true).build();
  fory.register::<BasicOfficial>(20).unwrap();
  let official = fory.serialize(&basic_official()).unwrap();
  let mut numeric_li = Vec::new();
  let row = decode_payload(
    &official,
    &basic_schema(),
    Projection::All,
    Datum::Null,
    &mut numeric_li,
  )
  .unwrap();
  assert_eq!(
    row.get(0),
    Some(Datum::Int128(123456789012345678901234567890))
  );
  assert_eq!(row.get(1), Some(Datum::Float8(1.5)));
  assert_eq!(row.get(2), Some(Datum::Bool(true)));
  assert_eq!(row.get(3), Some(Datum::Int8(7)));
  assert_eq!(row.get(4), Some(Datum::Uint8(5)));
  assert_eq!(row.get(5), Some(Datum::Int4(3)));
  assert_eq!(row.get(6), Some(Datum::Text("hi")));
  assert_eq!(row.get(7), Some(Datum::Bytea(&LIST_TEXT_BODY)));
  assert_eq!(row.get(8), Some(Datum::Bytea(&LIST_U8_BODY)));
  assert_eq!(row.get(9), Some(Datum::Bytea(&MAP_BODY)));
}

fn extra_schema() -> TypeDef {
  TypeDef::new(
    30,
    "Extra",
    vec![
      field(0, "raw", ForyType::Bytes, false),
      field(1, "ts", ForyType::Timestamp, false),
      field(2, "status", ForyType::Enum(31), false),
      field(3, "big_s", ForyType::I128, false),
      field(4, "opt_str", ForyType::Text, true),
      field(5, "opt_list", ForyType::List(Box::new(ForyType::I32)), true),
      field(
        6,
        "opt_map",
        ForyType::Map(Box::new(ForyType::Text), Box::new(ForyType::I32)),
        true,
      ),
    ],
  )
  .unwrap()
}

fn extra_official() -> ExtraOfficial {
  let mut map = HashMap::new();
  map.insert("k".to_owned(), 9);
  ExtraOfficial {
    byte_li: vec![1, 2, 3],
    ts: ForyTimestamp::new(1_700_000_000, 123_456_789).unwrap(),
    status: StatusOfficial::Frozen,
    big_s: -170141183460469231731687303715884105728,
    opt_str: None,
    opt_list: Some(vec![1, -2]),
    opt_map: Some(map),
  }
}

fn extra_row<'a>() -> RowSlice<'a> {
  let schema = extra_schema();
  let timestamp = Timestamp::new(1_700_000_000, 123_456_789).unwrap();
  row_by_tag(
    &schema,
    &[
      (0, Datum::Bytea(&[1, 2, 3])),
      (1, Datum::Timestamp(timestamp)),
      (2, Datum::Int4(1)),
      (3, Datum::Int128(-170141183460469231731687303715884105728)),
      (4, Datum::Null),
      (5, Datum::Bytea(&OPT_LIST_BODY)),
      (6, Datum::Bytea(&OPT_MAP_BODY)),
    ],
  )
}

#[test]
fn extra_payload_match_official_wire() {
  let mut fory = Fory::builder().xlang(true).build();
  fory.register::<ExtraOfficial>(30).unwrap();
  fory.register::<StatusOfficial>(31).unwrap();
  let official = fory.serialize(&extra_official()).unwrap();
  let ours = encode_payload(&extra_row(), &extra_schema(), &TypeCatalog::new()).unwrap();
  assert_eq!(ours, official);
}

#[test]
fn extra_payload_decode_official_wire() {
  let mut fory = Fory::builder().xlang(true).build();
  fory.register::<ExtraOfficial>(30).unwrap();
  fory.register::<StatusOfficial>(31).unwrap();
  let official = fory.serialize(&extra_official()).unwrap();
  let mut numeric_li = Vec::new();
  let row = decode_payload(
    &official,
    &extra_schema(),
    Projection::All,
    Datum::Null,
    &mut numeric_li,
  )
  .unwrap();
  assert_eq!(
    row.get(0),
    Some(Datum::Int128(-170141183460469231731687303715884105728))
  );
  assert_eq!(row.get(1), Some(Datum::Bytea(&[1, 2, 3])));
  assert!(matches!(row.get(2), Some(Datum::Timestamp(_))));
  assert_eq!(row.get(3), Some(Datum::Int4(1)));
  assert_eq!(row.get(4), Some(Datum::Null));
  assert_eq!(row.get(5), Some(Datum::Bytea(&OPT_LIST_BODY)));
  assert_eq!(row.get(6), Some(Datum::Bytea(&OPT_MAP_BODY)));
}

fn stamp_schema() -> TypeDef {
  TypeDef::new(
    32,
    "Stamp",
    vec![field(0, "ts", ForyType::Timestamp, false)],
  )
  .unwrap()
}

#[test]
fn pre_epoch_timestamp_matches_official() {
  let mut fory = Fory::builder().xlang(true).build();
  fory.register::<StampOfficial>(32).unwrap();
  let official = fory
    .serialize(&StampOfficial {
      // -1.5 seconds uses the Xlang unsigned-nanosecond normalization.
      ts: ForyTimestamp::new(-2, 500_000_000).unwrap(),
    })
    .unwrap();
  let schema = stamp_schema();
  let timestamp = Timestamp::new(-1, -500_000_000).unwrap();
  let row = row_by_tag(&schema, &[(0, Datum::Timestamp(timestamp))]);
  let catalog = TypeCatalog::new();
  assert_eq!(encode_payload(&row, &schema, &catalog).unwrap(), official);

  let mut numeric_li = Vec::new();
  let decoded = decode_payload(
    &official,
    &schema,
    Projection::All,
    Datum::Null,
    &mut numeric_li,
  )
  .unwrap();
  assert_eq!(decoded.get(0), Some(Datum::Timestamp(timestamp)));
}

fn nested_catalog() -> TypeCatalog {
  let mut catalog = TypeCatalog::new();
  catalog
    .insert_type(TypeDef::new(21, "Inner", vec![field(0, "x", ForyType::I32, false)]).unwrap());
  catalog
}

fn outer_schema() -> TypeDef {
  TypeDef::new(
    22,
    "Outer",
    vec![
      field(0, "inner", ForyType::Struct(21), false),
      field(1, "opt", ForyType::Struct(21), true),
    ],
  )
  .unwrap()
}

#[test]
fn nested_payload_match_official_wire() {
  let mut fory = Fory::builder().xlang(true).build();
  fory.register::<InnerOfficial>(21).unwrap();
  fory.register::<OuterOfficial>(22).unwrap();
  let official = fory
    .serialize(&OuterOfficial {
      inner: InnerOfficial { x: 4 },
      opt: Some(InnerOfficial { x: 5 }),
    })
    .unwrap();
  let schema = outer_schema();
  let row = row_by_tag(
    &schema,
    &[(0, Datum::Bytea(&[0x08])), (1, Datum::Bytea(&[0x0a]))],
  );
  let ours = encode_payload(&row, &schema, &nested_catalog()).unwrap();
  assert_eq!(ours, official);
}

#[test]
fn nested_payload_decode_official_wire() {
  let mut fory = Fory::builder().xlang(true).build();
  fory.register::<InnerOfficial>(21).unwrap();
  fory.register::<OuterOfficial>(22).unwrap();
  let official = fory
    .serialize(&OuterOfficial {
      inner: InnerOfficial { x: 4 },
      opt: Some(InnerOfficial { x: 5 }),
    })
    .unwrap();
  let mut numeric_li = Vec::new();
  let row = decode_payload(
    &official,
    &outer_schema(),
    Projection::All,
    Datum::Null,
    &mut numeric_li,
  )
  .unwrap();
  assert_eq!(row.get(0), Some(Datum::Bytea(&[0x08])));
  assert_eq!(row.get(1), Some(Datum::Bytea(&[0x0a])));
}
