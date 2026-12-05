#![expect(
  clippy::disallowed_types,
  clippy::disallowed_macros,
  reason = "the official fory derive expands to std collection and stdout macros in interop tests"
)]
use std::collections::{BTreeMap, HashMap};

use anydb_base::{ColId, Datum, RowSlice, SqlDecimal};
use anydb_fory::{
  DecodeContext, EncodeContext, FieldDef, ForyDecode, ForyEncode, ForyType, ForyTypeDef,
  Projection, Result, TableCodec, TypeCatalog, TypeDef, encode_payload, encode_shared, type_id,
};
use fory::{Fory, ForyStruct};
use uuid::Uuid;

#[ctor::ctor(unsafe)]
fn init() {
  log_init::init();
}

fn field(tag: u32, name: &str, ty: ForyType, nullable: bool) -> FieldDef {
  FieldDef::new(ColId::new(tag), name, ty, nullable).unwrap()
}

#[derive(ForyStruct, Debug, PartialEq)]
struct PointOfficial {
  #[fory(id = 0)]
  x: i32,
  #[fory(id = 1)]
  y: i64,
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

#[derive(Debug, PartialEq)]
struct TypedPoint {
  x: i32,
  y: i64,
}

impl ForyTypeDef for TypedPoint {
  fn type_def() -> Result<TypeDef> {
    Ok(point_schema())
  }
}

impl ForyEncode for TypedPoint {
  fn fory_type_id() -> u32 {
    type_id::COMPATIBLE_STRUCT
  }

  fn needs_type_info() -> bool {
    true
  }

  fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()> {
    self.y.encode(ctx)?;
    self.x.encode(ctx)
  }
}

impl<'a> ForyDecode<'a> for TypedPoint {
  fn fory_type_id() -> u32 {
    type_id::COMPATIBLE_STRUCT
  }

  fn needs_type_info() -> bool {
    true
  }

  fn type_def_opt() -> Result<Option<TypeDef>> {
    Ok(Some(point_schema()))
  }

  fn decode(ctx: &mut DecodeContext<'a>) -> Result<Self> {
    let y = i64::decode(ctx)?;
    let x = i32::decode(ctx)?;
    Ok(Self { x, y })
  }
}

#[test]
fn typed_trait_match_dynamic_and_official_wire() {
  let mut fory = Fory::builder().xlang(true).build();
  fory.register::<PointOfficial>(40).unwrap();
  let official = fory.serialize(&PointOfficial { x: 3, y: -9 }).unwrap();

  let mut row = RowSlice::new();
  row.push(Datum::Int8(-9));
  row.push(Datum::Int4(3));
  let dynamic = encode_payload(&row, &point_schema(), &TypeCatalog::new()).unwrap();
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
struct ContainerOfficial {
  #[fory(id = 0)]
  tag_li: Vec<String>,
  #[fory(id = 1)]
  num_map: HashMap<String, i64>,
  #[fory(id = 2)]
  opt: Option<i32>,
}

#[derive(Debug, PartialEq)]
struct TypedContainer {
  tag_li: Vec<String>,
  num_map: BTreeMap<String, i64>,
  opt: Option<i32>,
}

impl ForyTypeDef for TypedContainer {
  fn type_def() -> Result<TypeDef> {
    Ok(
      TypeDef::new(
        41,
        "Containers",
        vec![
          field(0, "tag_li", ForyType::List(Box::new(ForyType::Text)), false),
          field(
            1,
            "num_map",
            ForyType::Map(Box::new(ForyType::Text), Box::new(ForyType::I64)),
            false,
          ),
          field(2, "opt", ForyType::I32, true),
        ],
      )
      .unwrap(),
    )
  }
}

impl ForyEncode for TypedContainer {
  fn fory_type_id() -> u32 {
    type_id::COMPATIBLE_STRUCT
  }

  fn needs_type_info() -> bool {
    true
  }

  fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()> {
    self.opt.encode(ctx)?;
    self.tag_li.encode(ctx)?;
    self.num_map.encode(ctx)
  }
}

impl<'a> ForyDecode<'a> for TypedContainer {
  fn fory_type_id() -> u32 {
    type_id::COMPATIBLE_STRUCT
  }

  fn needs_type_info() -> bool {
    true
  }

  fn type_def_opt() -> Result<Option<TypeDef>> {
    <Self as ForyTypeDef>::type_def().map(Some)
  }

  fn decode(ctx: &mut DecodeContext<'a>) -> Result<Self> {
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
fn typed_collection_match_official_wire() {
  let mut fory = Fory::builder().xlang(true).build();
  fory.register::<ContainerOfficial>(41).unwrap();
  let mut map = HashMap::new();
  map.insert("k".to_owned(), -5i64);
  let official = fory
    .serialize(&ContainerOfficial {
      tag_li: vec!["a".to_owned(), "b".to_owned()],
      num_map: map,
      opt: Some(6),
    })
    .unwrap();

  let mut num_map = BTreeMap::new();
  num_map.insert("k".to_owned(), -5i64);
  let value = TypedContainer {
    tag_li: vec!["a".to_owned(), "b".to_owned()],
    num_map,
    opt: Some(6),
  };
  let mut ours = Vec::new();
  let mut ctx = EncodeContext::new(&mut ours);
  ctx.write_root(&value).unwrap();
  assert_eq!(ours, official);

  let mut ctx = DecodeContext::new(&official);
  let decoded = ctx.read_root::<TypedContainer>().unwrap();
  assert_eq!(decoded, value);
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

#[derive(ForyStruct, Debug, PartialEq)]
struct InnerOfficial {
  #[fory(id = 0)]
  x: i32,
}

#[derive(Debug, PartialEq)]
struct TypedInner {
  x: i32,
}

impl ForyTypeDef for TypedInner {
  fn type_def() -> Result<TypeDef> {
    Ok(TypeDef::new(21, "Inner", vec![field(0, "x", ForyType::I32, false)]).unwrap())
  }
}

impl ForyEncode for TypedInner {
  fn fory_type_id() -> u32 {
    type_id::COMPATIBLE_STRUCT
  }

  fn needs_type_info() -> bool {
    true
  }

  fn type_def_opt() -> Result<Option<TypeDef>> {
    Ok(Some(<Self as ForyTypeDef>::type_def()?))
  }

  fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()> {
    self.x.encode(ctx)
  }
}

impl<'a> ForyDecode<'a> for TypedInner {
  fn fory_type_id() -> u32 {
    type_id::COMPATIBLE_STRUCT
  }

  fn needs_type_info() -> bool {
    true
  }

  fn type_def_opt() -> Result<Option<TypeDef>> {
    <Self as ForyTypeDef>::type_def().map(Some)
  }

  fn decode(ctx: &mut DecodeContext<'a>) -> Result<Self> {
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
  fn type_def() -> Result<TypeDef> {
    Ok(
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
      .unwrap(),
    )
  }
}

impl ForyEncode for TypedCollection {
  fn fory_type_id() -> u32 {
    type_id::COMPATIBLE_STRUCT
  }

  fn needs_type_info() -> bool {
    true
  }

  fn type_def_opt() -> Result<Option<TypeDef>> {
    Ok(Some(<Self as ForyTypeDef>::type_def()?))
  }

  fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()> {
    self.item_li.encode(ctx)?;
    self.opt_li.encode(ctx)?;
    self.item_map.encode(ctx)
  }
}

impl<'a> ForyDecode<'a> for TypedCollection {
  fn fory_type_id() -> u32 {
    type_id::COMPATIBLE_STRUCT
  }

  fn needs_type_info() -> bool {
    true
  }

  fn type_def_opt() -> Result<Option<TypeDef>> {
    <Self as ForyTypeDef>::type_def().map(Some)
  }

  fn decode(ctx: &mut DecodeContext<'a>) -> Result<Self> {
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
fn typed_struct_collection_match_official_wire() {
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

#[test]
fn decimal_round_trip_and_official_interop() {
  let value = SqlDecimal::from(123_456i128);
  let schema = TypeDef::new(90, "Num", vec![field(0, "v", ForyType::Decimal, false)]).unwrap();
  let mut row = RowSlice::new();
  row.push(Datum::Numeric(&value));
  let catalog = TypeCatalog::new();
  let wire = encode_shared(&row, &schema, &catalog).unwrap();
  let mut numeric_li = Vec::new();
  let decoded = TableCodec::new(&schema, &catalog)
    .decode(&wire, Projection::All, Datum::Null, &mut numeric_li)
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
  let wire = encode_shared(&row, &schema, &catalog).unwrap();
  let mut numeric_li = Vec::new();
  let decoded = TableCodec::new(&schema, &catalog)
    .decode(&wire, Projection::All, Datum::Null, &mut numeric_li)
    .unwrap();
  assert_eq!(decoded.get(0), Some(Datum::Uuid(uuid)));
  assert_eq!(decoded.get(1), Some(Datum::Text("{\"a\":1}")));
}
