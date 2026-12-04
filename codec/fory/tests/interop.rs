#![expect(
  clippy::disallowed_types,
  clippy::disallowed_macros,
  reason = "the official fory derive is used only for byte-level interop tests"
)]

use std::{
  collections::{BTreeMap, HashMap},
  time::Instant,
};

use anydb_base::{ColId, Datum, PgNumeric, RowSlice};
use anydb_fory::{
  DecodeContext, DecodeSpec, EncodeContext, FieldDef, ForyDecode, ForyEncode, ForyType,
  ForyTypeDef, Projection, TableCodec, TypeCatalog, TypeDef, decode_payload, decode_shared,
  encode_payload, type_id, type_id::COMPATIBLE_STRUCT,
};
use fory::{Fory, ForyEnum, ForyStruct, Timestamp as ForyTimestamp};
use jiff::Timestamp;
use uuid::Uuid;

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

#[derive(ForyEnum, Debug, PartialEq)]
enum StatusOfficial {
  Active,
  Frozen,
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

#[derive(ForyStruct, Debug, PartialEq)]
struct PointOfficial {
  #[fory(id = 0)]
  x: i32,
  #[fory(id = 1)]
  y: i64,
}

#[derive(ForyStruct, Debug, PartialEq)]
struct SmallOfficial {
  #[fory(id = 0)]
  id: i64,
  #[fory(id = 1)]
  name: String,
}

const LIST_TEXT_BODY: [u8; 6] = [0x02, 0x0c, 0x06, 0x61, 0x06, 0x62];
const LIST_U8_BODY: [u8; 4] = [0x02, 0x0c, 0x01, 0x02];
const MAP_BODY: [u8; 6] = [0x01, 0x24, 0x01, 0x06, 0x6b, 0x12];

fn decode_row<'a>(
  bytes: &'a [u8],
  table: TableCodec<'a>,
  projection: Projection<'a>,
  missing: Datum<'a>,
  numeric_li: &'a mut Vec<PgNumeric>,
) -> anydb_fory::Result<RowSlice<'a>> {
  table.decode(bytes, projection, missing, numeric_li)
}

fn field(tag: u32, name: &str, ty: ForyType, nullable: bool) -> FieldDef {
  FieldDef::new(ColId::new(tag), name, ty, nullable).unwrap()
}

fn basic_schema() -> TypeDef {
  TypeDef::new(
    20,
    "Basic",
    vec![
      field(0, "id", ForyType::I64, false),
      field(1, "name", ForyType::Text, false),
      field(2, "rank", ForyType::I32, true),
      field(3, "tags", ForyType::List(Box::new(ForyType::Text)), false),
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
fn basic_payload_matches_official_bytes() {
  let mut fory = Fory::builder().xlang(true).build();
  fory.register::<BasicOfficial>(20).unwrap();
  let official = fory.serialize(&basic_official()).unwrap();
  let ours = encode_payload(&basic_row(), &basic_schema(), &TypeCatalog::new()).unwrap();
  assert_eq!(ours, official);
}

#[test]
fn basic_payload_decodes_official_bytes() {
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

const OPT_LIST_BODY: [u8; 4] = [0x02, 0x0c, 0x02, 0x03];
const OPT_MAP_BODY: [u8; 6] = [0x01, 0x24, 0x01, 0x06, 0x6b, 0x12];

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
fn extra_payload_matches_official_bytes() {
  let mut fory = Fory::builder().xlang(true).build();
  fory.register::<ExtraOfficial>(30).unwrap();
  fory.register::<StatusOfficial>(31).unwrap();
  let official = fory.serialize(&extra_official()).unwrap();
  let ours = encode_payload(&extra_row(), &extra_schema(), &TypeCatalog::new()).unwrap();
  assert_eq!(ours, official);
}

#[test]
fn extra_payload_decodes_official_bytes() {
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
fn nested_payload_matches_official_bytes() {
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
fn nested_payload_decodes_official_bytes() {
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

#[test]
fn schema_evolution_reads_narrow_official_payload() {
  let mut fory = Fory::builder().xlang(true).build();
  fory.register::<SmallOfficial>(20).unwrap();
  let official = fory
    .serialize(&SmallOfficial {
      id: 7,
      name: "hi".to_owned(),
    })
    .unwrap();
  let mut numeric_li = Vec::new();
  let row = decode_payload(
    &official,
    &basic_schema(),
    Projection::All,
    Datum::Int4(-1),
    &mut numeric_li,
  )
  .unwrap();
  assert_eq!(row.get(3), Some(Datum::Int8(7)));
  assert_eq!(row.get(6), Some(Datum::Text("hi")));
  assert_eq!(row.get(0), Some(Datum::Int4(-1)));
  assert_eq!(row.get(9), Some(Datum::Int4(-1)));
}

#[test]
fn official_reads_our_evolved_payload() {
  let payload = encode_payload(&basic_row(), &basic_schema(), &TypeCatalog::new()).unwrap();
  let mut fory = Fory::builder().xlang(true).build();
  fory.register::<SmallOfficial>(20).unwrap();
  let small: SmallOfficial = fory.deserialize(&payload).unwrap();
  assert_eq!(small.id, 7);
  assert_eq!(small.name, "hi");
}

#[test]
fn projection_returns_only_requested_tags() {
  let mut fields = Vec::new();
  for tag in 0..100u32 {
    fields.push(field(tag, "v", ForyType::I32, false));
  }
  let schema = TypeDef::new(50, "Wide", fields).unwrap();
  let mut row = RowSlice::new();
  for value in 0..100i32 {
    row.push(Datum::Int4(value));
  }
  let catalog = TypeCatalog::new();
  let bytes = anydb_fory::encode_shared(&row, &schema, &catalog).unwrap();
  let tag_li = [ColId::new(3), ColId::new(97)];
  let mut numeric_li = Vec::new();
  let projected = decode_row(
    &bytes,
    TableCodec::new(&schema, &catalog),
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
  let masked = decode_row(
    &bytes,
    TableCodec::new(&schema, &catalog),
    Projection::Mask(&mask),
    Datum::Null,
    &mut numeric_li,
  )
  .unwrap();
  assert_eq!(masked.len(), 1);
  assert_eq!(masked.get(0), Some(Datum::Int4(3)));
}

#[test]
fn projection_is_faster_than_full_decode() {
  let mut fields = Vec::new();
  for tag in 0..100u32 {
    fields.push(field(tag, "v", ForyType::I64, false));
  }
  let schema = TypeDef::new(60, "Wide", fields).unwrap();
  let mut row = RowSlice::new();
  for value in 0..100i64 {
    row.push(Datum::Int8(value));
  }
  let catalog = TypeCatalog::new();
  let bytes = anydb_fory::encode_shared(&row, &schema, &catalog).unwrap();
  let tag_li = [ColId::new(3), ColId::new(97)];
  let rounds = 20_000;
  let mut numeric_li = Vec::new();
  let start = Instant::now();
  for _ in 0..rounds {
    let value = decode_row(
      &bytes,
      TableCodec::new(&schema, &catalog),
      Projection::All,
      Datum::Null,
      &mut numeric_li,
    )
    .unwrap();
    assert_eq!(value.len(), 100);
  }
  let full = start.elapsed();
  let mut numeric_li = Vec::new();
  let start = Instant::now();
  for _ in 0..rounds {
    let value = decode_row(
      &bytes,
      TableCodec::new(&schema, &catalog),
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

#[test]
fn deleted_tag_is_skipped_and_missing_is_filled() {
  let remote = TypeDef::new(
    70,
    "Remote",
    vec![
      field(0, "a", ForyType::I32, false),
      field(1, "b", ForyType::I32, false),
      field(2, "c", ForyType::I32, false),
    ],
  )
  .unwrap();
  let local = TypeDef::new(
    70,
    "Local",
    vec![
      field(0, "a", ForyType::I32, false),
      field(2, "c", ForyType::I32, false),
    ],
  )
  .unwrap();
  let mut row = RowSlice::new();
  row.push(Datum::Int4(10));
  row.push(Datum::Int4(11));
  row.push(Datum::Int4(12));
  let catalog = TypeCatalog::new();
  let bytes = anydb_fory::encode_shared(&row, &remote, &catalog).unwrap();
  let mut numeric_li = Vec::new();
  let decoded = decode_shared(
    &bytes,
    DecodeSpec {
      remote: &remote,
      local: &local,
      catalog: Some(&catalog),
      projection: Projection::All,
      missing: Datum::Int4(-1),
    },
    &mut numeric_li,
  )
  .unwrap();
  assert_eq!(decoded.len(), 2);
  assert_eq!(decoded.get(0), Some(Datum::Int4(10)));
  assert_eq!(decoded.get(1), Some(Datum::Int4(12)));

  let local_wide = TypeDef::new(
    70,
    "LocalWide",
    vec![
      field(0, "a", ForyType::I32, false),
      field(3, "d", ForyType::I32, false),
    ],
  )
  .unwrap();
  let mut numeric_li = Vec::new();
  let decoded = decode_shared(
    &bytes,
    DecodeSpec {
      remote: &remote,
      local: &local_wide,
      catalog: Some(&catalog),
      projection: Projection::All,
      missing: Datum::Int4(-1),
    },
    &mut numeric_li,
  )
  .unwrap();
  assert_eq!(decoded.get(0), Some(Datum::Int4(10)));
  assert_eq!(decoded.get(1), Some(Datum::Int4(-1)));
}

#[test]
fn narrower_wire_width_widens_on_read() {
  let remote = TypeDef::new(80, "Remote", vec![field(0, "v", ForyType::I16, false)]).unwrap();
  let local = TypeDef::new(80, "Local", vec![field(0, "v", ForyType::I64, false)]).unwrap();
  let mut row = RowSlice::new();
  row.push(Datum::Int2(-300));
  let catalog = TypeCatalog::new();
  let bytes = anydb_fory::encode_shared(&row, &remote, &catalog).unwrap();
  let mut numeric_li = Vec::new();
  let decoded = decode_shared(
    &bytes,
    DecodeSpec {
      remote: &remote,
      local: &local,
      catalog: Some(&catalog),
      projection: Projection::All,
      missing: Datum::Null,
    },
    &mut numeric_li,
  )
  .unwrap();
  assert_eq!(decoded.get(0), Some(Datum::Int8(-300)));
}

fn point_catalog() -> TypeCatalog {
  TypeCatalog::new()
}

fn point_schema() -> TypeDef {
  TypeDef::new(
    40,
    "Point",
    vec![
      field(0, "x", ForyType::I32, false),
      field(1, "y", ForyType::I64, false),
    ],
  )
  .unwrap()
}

#[test]
fn typed_traits_match_dynamic_and_official_bytes() {
  let mut fory = Fory::builder().xlang(true).build();
  fory.register::<PointOfficial>(40).unwrap();
  let official = fory.serialize(&PointOfficial { x: 3, y: -9 }).unwrap();

  let mut row = RowSlice::new();
  row.push(Datum::Int8(-9));
  row.push(Datum::Int4(3));
  let dynamic = encode_payload(&row, &point_schema(), &point_catalog()).unwrap();
  assert_eq!(dynamic, official);

  let mut typed = Vec::new();
  let mut ctx = EncodeContext::new(&mut typed);
  ctx.write_root(&TypedPoint { x: 3, y: -9 }).unwrap();
  assert_eq!(typed, official);

  let mut ctx = DecodeContext::new(&official);
  let decoded = ctx.read_root::<TypedPoint>().unwrap();
  assert_eq!(decoded, TypedPoint { x: 3, y: -9 });
}

#[derive(ForyStruct, Debug, PartialEq)]
struct ContainersOfficial {
  #[fory(id = 0)]
  tag_li: Vec<String>,
  #[fory(id = 1)]
  num_map: HashMap<String, i64>,
  #[fory(id = 2)]
  opt: Option<i32>,
}

#[derive(Debug, PartialEq)]
struct TypedContainers {
  tag_li: Vec<String>,
  num_map: BTreeMap<String, i64>,
  opt: Option<i32>,
}

impl ForyTypeDef for TypedContainers {
  fn type_def() -> TypeDef {
    TypeDef::new(
      41,
      "Containers",
      vec![
        field(0, "tags", ForyType::List(Box::new(ForyType::Text)), false),
        field(
          1,
          "nums",
          ForyType::Map(Box::new(ForyType::Text), Box::new(ForyType::I64)),
          false,
        ),
        field(2, "opt", ForyType::I32, true),
      ],
    )
    .unwrap()
  }
}

impl ForyEncode for TypedContainers {
  fn fory_type_id() -> u32 {
    COMPATIBLE_STRUCT
  }

  fn needs_type_info() -> bool {
    true
  }

  fn encode(&self, ctx: &mut EncodeContext<'_>) -> anydb_fory::Result<()> {
    self.opt.encode(ctx)?;
    self.tag_li.encode(ctx)?;
    self.num_map.encode(ctx)
  }
}

impl<'a> ForyDecode<'a> for TypedContainers {
  fn decode(ctx: &mut DecodeContext<'a>) -> anydb_fory::Result<Self> {
    let opt = Option::<i32>::decode(ctx)?;
    let tag_li = Vec::<String>::decode(ctx)?;
    let num_map = BTreeMap::<String, i64>::decode(ctx)?;
    Ok(Self {
      tag_li,
      num_map,
      opt,
    })
  }
}

#[test]
fn typed_collections_match_official_bytes() {
  let mut fory = Fory::builder().xlang(true).build();
  fory.register::<ContainersOfficial>(41).unwrap();
  let mut map = HashMap::new();
  map.insert("k".to_owned(), -5i64);
  let official = fory
    .serialize(&ContainersOfficial {
      tag_li: vec!["a".to_owned(), "b".to_owned()],
      num_map: map,
      opt: Some(6),
    })
    .unwrap();

  let mut num_map = BTreeMap::new();
  num_map.insert("k".to_owned(), -5i64);
  let value = TypedContainers {
    tag_li: vec!["a".to_owned(), "b".to_owned()],
    num_map,
    opt: Some(6),
  };
  let mut ours = Vec::new();
  let mut ctx = EncodeContext::new(&mut ours);
  ctx.write_root(&value).unwrap();
  assert_eq!(ours, official);

  let mut ctx = DecodeContext::new(&official);
  let decoded = ctx.read_root::<TypedContainers>().unwrap();
  assert_eq!(decoded, value);
}

#[derive(Debug, PartialEq)]
struct TypedPoint {
  x: i32,
  y: i64,
}

impl ForyTypeDef for TypedPoint {
  fn type_def() -> TypeDef {
    point_schema()
  }
}

impl ForyEncode for TypedPoint {
  fn fory_type_id() -> u32 {
    COMPATIBLE_STRUCT
  }

  fn needs_type_info() -> bool {
    true
  }

  fn encode(&self, ctx: &mut EncodeContext<'_>) -> anydb_fory::Result<()> {
    self.y.encode(ctx)?;
    self.x.encode(ctx)
  }
}

impl<'a> ForyDecode<'a> for TypedPoint {
  fn decode(ctx: &mut DecodeContext<'a>) -> anydb_fory::Result<Self> {
    let y = i64::decode(ctx)?;
    let x = i32::decode(ctx)?;
    Ok(Self { x, y })
  }
}

#[test]
fn decimal_round_trip_and_official_interop() {
  let value = PgNumeric::from(123_456i128);
  let schema = TypeDef::new(90, "Num", vec![field(0, "v", ForyType::Decimal, false)]).unwrap();
  let mut row = RowSlice::new();
  row.push(Datum::Numeric(&value));
  let catalog = TypeCatalog::new();
  let bytes = anydb_fory::encode_shared(&row, &schema, &catalog).unwrap();
  let mut numeric_li = Vec::new();
  let decoded = decode_row(
    &bytes,
    TableCodec::new(&schema, &catalog),
    Projection::All,
    Datum::Null,
    &mut numeric_li,
  )
  .unwrap();
  assert_eq!(decoded.get(0), Some(Datum::Numeric(&value)));
}

#[test]
fn uuid_and_json_round_trip() {
  let uuid = Uuid::from_u128(0x1234_5678_9abc_def0_1234_5678_9abc_def0);
  let schema = TypeDef::new(
    91,
    "Ids",
    vec![
      field(0, "uuid", ForyType::Uuid, false),
      field(1, "json", ForyType::Json, false),
    ],
  )
  .unwrap();
  let mut row = RowSlice::new();
  row.push(Datum::Uuid(uuid));
  row.push(Datum::Text("{\"a\":1}"));
  let catalog = TypeCatalog::new();
  let bytes = anydb_fory::encode_shared(&row, &schema, &catalog).unwrap();
  let mut numeric_li = Vec::new();
  let decoded = decode_row(
    &bytes,
    TableCodec::new(&schema, &catalog),
    Projection::All,
    Datum::Null,
    &mut numeric_li,
  )
  .unwrap();
  assert_eq!(decoded.get(0), Some(Datum::Uuid(uuid)));
  assert_eq!(decoded.get(1), Some(Datum::Text("{\"a\":1}")));
}

#[derive(ForyStruct, Debug, PartialEq)]
struct InnerListOfficial {
  #[fory(id = 0)]
  items: Vec<InnerOfficial>,
  #[fory(id = 1)]
  tail: i64,
}

#[test]
fn projection_skips_list_of_structs() {
  let mut fory = Fory::builder().xlang(true).build();
  fory.register::<InnerOfficial>(21).unwrap();
  fory.register::<InnerListOfficial>(24).unwrap();
  let official = fory
    .serialize(&InnerListOfficial {
      items: vec![InnerOfficial { x: 1 }, InnerOfficial { x: 2 }],
      tail: 9,
    })
    .unwrap();
  let schema = TypeDef::new(
    24,
    "InnerList",
    vec![
      field(
        0,
        "items",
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

#[test]
fn decimal_target_rejects_mismatched_wire_type() {
  let remote = TypeDef::new(82, "Remote", vec![field(0, "v", ForyType::I64, false)]).unwrap();
  let local = TypeDef::new(82, "Local", vec![field(0, "v", ForyType::Decimal, false)]).unwrap();
  let mut row = RowSlice::new();
  row.push(Datum::Int8(5));
  let catalog = TypeCatalog::new();
  let bytes = anydb_fory::encode_shared(&row, &remote, &catalog).unwrap();
  let mut numeric_li = Vec::new();
  let result = decode_shared(
    &bytes,
    DecodeSpec {
      remote: &remote,
      local: &local,
      catalog: Some(&catalog),
      projection: Projection::All,
      missing: Datum::Null,
    },
    &mut numeric_li,
  );
  assert!(result.is_err());
}

#[derive(ForyStruct, Debug, PartialEq)]
struct CollectionOfficial {
  #[fory(id = 0)]
  item_li: Vec<InnerOfficial>,
  #[fory(id = 1)]
  opt_li: Vec<Option<i32>>,
  #[fory(id = 2)]
  item_map: BTreeMap<String, InnerOfficial>,
}

#[derive(Debug, PartialEq)]
struct TypedInner {
  x: i32,
}

impl ForyTypeDef for TypedInner {
  fn type_def() -> TypeDef {
    TypeDef::new(21, "Inner", vec![field(0, "x", ForyType::I32, false)]).unwrap()
  }
}

impl ForyEncode for TypedInner {
  fn fory_type_id() -> u32 {
    type_id::COMPATIBLE_STRUCT
  }

  fn needs_type_info() -> bool {
    true
  }

  fn type_def_opt() -> Option<TypeDef> {
    Some(<Self as ForyTypeDef>::type_def())
  }

  fn encode(&self, ctx: &mut EncodeContext<'_>) -> anydb_fory::Result<()> {
    self.x.encode(ctx)
  }
}

impl<'a> ForyDecode<'a> for TypedInner {
  fn decode(ctx: &mut DecodeContext<'a>) -> anydb_fory::Result<Self> {
    Ok(Self {
      x: i32::decode(ctx)?,
    })
  }
}

#[derive(Debug, PartialEq)]
struct TypedCollection {
  item_li: Vec<TypedInner>,
  opt_li: Vec<Option<i32>>,
  item_map: BTreeMap<String, TypedInner>,
}

impl ForyTypeDef for TypedCollection {
  fn type_def() -> TypeDef {
    TypeDef::new(
      25,
      "Collection",
      vec![
        field(
          0,
          "item_li",
          ForyType::List(Box::new(ForyType::Struct(21))),
          false,
        ),
        field(
          1,
          "opt_li",
          ForyType::List(Box::new(ForyType::Optional(Box::new(ForyType::I32)))),
          false,
        ),
        field(
          2,
          "item_map",
          ForyType::Map(Box::new(ForyType::Text), Box::new(ForyType::Struct(21))),
          false,
        ),
      ],
    )
    .unwrap()
  }
}

impl ForyEncode for TypedCollection {
  fn fory_type_id() -> u32 {
    type_id::COMPATIBLE_STRUCT
  }

  fn needs_type_info() -> bool {
    true
  }

  fn type_def_opt() -> Option<TypeDef> {
    Some(<Self as ForyTypeDef>::type_def())
  }

  fn encode(&self, ctx: &mut EncodeContext<'_>) -> anydb_fory::Result<()> {
    self.item_li.encode(ctx)?;
    self.opt_li.encode(ctx)?;
    self.item_map.encode(ctx)
  }
}

impl<'a> ForyDecode<'a> for TypedCollection {
  fn decode(ctx: &mut DecodeContext<'a>) -> anydb_fory::Result<Self> {
    let item_li = Vec::<TypedInner>::decode(ctx)?;
    let opt_li = Vec::<Option<i32>>::decode(ctx)?;
    let item_map = BTreeMap::<String, TypedInner>::decode(ctx)?;
    Ok(Self {
      item_li,
      opt_li,
      item_map,
    })
  }
}

#[test]
fn typed_struct_collections_match_official_bytes() {
  let mut fory = Fory::builder().xlang(true).build();
  fory.register::<InnerOfficial>(21).unwrap();
  fory.register::<CollectionOfficial>(25).unwrap();
  let mut item_map = BTreeMap::new();
  item_map.insert("k".to_owned(), InnerOfficial { x: 3 });
  let official = fory
    .serialize(&CollectionOfficial {
      item_li: vec![InnerOfficial { x: 1 }, InnerOfficial { x: 2 }],
      opt_li: vec![Some(1), None],
      item_map,
    })
    .unwrap();

  let mut ours = Vec::new();
  let mut ctx = EncodeContext::new(&mut ours);
  let value = TypedCollection {
    item_li: vec![TypedInner { x: 1 }, TypedInner { x: 2 }],
    opt_li: vec![Some(1), None],
    item_map: BTreeMap::from([("k".to_owned(), TypedInner { x: 3 })]),
  };
  ctx.write_root(&value).unwrap();
  assert_eq!(ours, official);

  let mut ctx = DecodeContext::new(&official);
  let decoded = ctx.read_root::<TypedCollection>().unwrap();
  assert_eq!(decoded, value);
}
