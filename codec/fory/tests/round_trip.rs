use anydb_base::{ColId, Datum, RowSlice, SqlDecimal};
use anydb_fory::{
  DecodeSpec, FieldDef, ForyType, Projection, TableCodec, TypeCatalog, TypeDef, decode_payload,
  decode_shared, encode_payload, encode_shared,
};
use jiff::Timestamp;
use uuid::Uuid;

#[ctor::ctor(unsafe)]
fn init() {
  log_init::init();
}

fn decode_row<'a>(
  raw: &'a [u8],
  table: TableCodec<'a>,
  projection: Projection<'a>,
  missing: Datum<'a>,
  numeric_li: &'a mut Vec<SqlDecimal>,
) -> anydb_fory::Result<RowSlice<'a>> {
  table.decode(raw, projection, missing, numeric_li)
}

fn field(tag: u32, name: &str, ty: ForyType, nullable: bool) -> FieldDef {
  FieldDef::new(ColId::new(tag), name, ty, nullable).unwrap()
}

fn scalar_schema() -> TypeDef {
  TypeDef::new(
    100,
    "Scalars",
    vec![
      field(0, "b", ForyType::Bool, false),
      field(1, "i8", ForyType::I8, false),
      field(2, "u8", ForyType::U8, false),
      field(3, "i16", ForyType::I16, false),
      field(4, "u16", ForyType::U16, false),
      field(5, "i32", ForyType::I32, false),
      field(6, "u32", ForyType::U32, false),
      field(7, "i64", ForyType::I64, false),
      field(8, "u64", ForyType::U64, false),
      field(9, "i128", ForyType::I128, false),
      field(10, "u128", ForyType::U128, false),
      field(11, "f32", ForyType::F32, false),
      field(12, "f64", ForyType::F64, false),
      field(13, "text", ForyType::Text, false),
      field(14, "byte_li", ForyType::Bytes, false),
      field(15, "uuid", ForyType::Uuid, false),
      field(16, "ts", ForyType::Timestamp, false),
      field(17, "num", ForyType::Decimal, false),
      field(18, "json", ForyType::Json, false),
      field(19, "jsonb", ForyType::Jsonb, false),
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

fn timestamp_schema() -> TypeDef {
  TypeDef::new(
    101,
    "Stamp",
    vec![field(0, "ts", ForyType::Timestamp, false)],
  )
  .unwrap()
}

#[test]
fn pre_epoch_timestamp_round_trips() {
  let schema = timestamp_schema();
  // -1.5 seconds: jiff stores this as (-1 s, -500_000_000 ns).
  let timestamp = Timestamp::new(-1, -500_000_000).unwrap();
  let row = row_by_tag(&schema, &[(0, Datum::Timestamp(timestamp))]);
  let catalog = TypeCatalog::new();
  let wire = encode_shared(&row, &schema, &catalog).unwrap();
  let mut numeric_li = Vec::new();
  let decoded = decode_row(
    &wire,
    TableCodec::new(&schema, &catalog),
    Projection::All,
    Datum::Null,
    &mut numeric_li,
  )
  .unwrap();
  assert_eq!(decoded.get(0), Some(Datum::Timestamp(timestamp)));
}

#[test]
fn all_scalar_round_trip() {
  let schema = scalar_schema();
  let uuid = Uuid::from_u128(0x1234_5678_9abc_def0_1234_5678_9abc_def0);
  let ts = Timestamp::new(1_700_000_000, 123_456_789).unwrap();
  let num = SqlDecimal::from(987_654_321i128);
  let row = row_by_tag(
    &schema,
    &[
      (0, Datum::Bool(true)),
      (1, Datum::Int1(-7)),
      (2, Datum::Uint1(250)),
      (3, Datum::Int2(-30000)),
      (4, Datum::Uint2(60000)),
      (5, Datum::Int4(-2_000_000_000)),
      (6, Datum::Uint4(4_000_000_000)),
      (7, Datum::Int8(-9_000_000_000_000)),
      (8, Datum::Uint8(18_000_000_000_000_000_000)),
      (9, Datum::Int128(i128::MIN)),
      (10, Datum::Uint128(u128::MAX)),
      (11, Datum::Float4(1.25)),
      (12, Datum::Float8(-2.5)),
      (13, Datum::Text("hello")),
      (14, Datum::Bytea(&[1, 2, 3])),
      (15, Datum::Uuid(uuid)),
      (16, Datum::Timestamp(ts)),
      (17, Datum::Numeric(&num)),
      (18, Datum::Text("{\"a\":[1,2]}")),
      (19, Datum::Jsonb(b"{\"b\":true}")),
    ],
  );

  let catalog = TypeCatalog::new();
  let wire = encode_shared(&row, &schema, &catalog).unwrap();
  let mut numeric_li = Vec::new();
  let decoded = decode_row(
    &wire,
    TableCodec::new(&schema, &catalog),
    Projection::All,
    Datum::Null,
    &mut numeric_li,
  )
  .unwrap();
  for index in 0..row.len() {
    match (row.get(index), decoded.get(index)) {
      (Some(Datum::Float4(left)), Some(Datum::Float4(right))) => {
        assert!((left - right).abs() < f32::EPSILON);
      }
      (left, right) => assert_eq!(left, right, "field {index}"),
    }
  }
  assert_eq!(decoded.len(), 20);
}

#[test]
fn decimal_special_round_trip() {
  let schema = TypeDef::new(
    101,
    "Special",
    vec![field(0, "num", ForyType::Decimal, false)],
  )
  .unwrap();
  for value in [
    SqlDecimal::NaN,
    SqlDecimal::Infinity,
    SqlDecimal::NegInfinity,
  ] {
    let mut row = RowSlice::new();
    row.push(Datum::Numeric(&value));
    let catalog = TypeCatalog::new();
    let wire = encode_shared(&row, &schema, &catalog).unwrap();
    let mut numeric_li = Vec::new();
    let decoded = decode_row(
      &wire,
      TableCodec::new(&schema, &catalog),
      Projection::All,
      Datum::Null,
      &mut numeric_li,
    )
    .unwrap();
    assert_eq!(decoded.get(0), Some(Datum::Numeric(&value)));
  }
}

#[test]
fn payload_round_trip_with_nested_struct() {
  let mut catalog = TypeCatalog::new();
  catalog.insert_type(
    TypeDef::new(
      111,
      "Inner",
      vec![
        field(0, "x", ForyType::I32, false),
        field(1, "ok", ForyType::Bool, false),
      ],
    )
    .unwrap(),
  );
  let schema = TypeDef::new(
    110,
    "Outer",
    vec![
      field(0, "inner", ForyType::Struct(111), false),
      field(1, "opt", ForyType::Struct(111), true),
    ],
  )
  .unwrap();
  let mut inner = RowSlice::new();
  inner.push(Datum::Int4(42));
  inner.push(Datum::Bool(true));
  let inner_wire = encode_shared(&inner, catalog.get_type(111).unwrap(), &catalog).unwrap();
  let mut row = RowSlice::new();
  row.push(Datum::Bytea(&inner_wire));
  row.push(Datum::Bytea(&inner_wire));
  let wire = encode_payload(&row, &schema, &catalog).unwrap();
  let mut numeric_li = Vec::new();
  let decoded = decode_payload(
    &wire,
    &schema,
    Projection::All,
    Datum::Null,
    &mut numeric_li,
  )
  .unwrap();
  assert_eq!(decoded.get(0), Some(Datum::Bytea(&inner_wire)));
  assert_eq!(decoded.get(1), Some(Datum::Bytea(&inner_wire)));
}

#[test]
fn payload_round_trip_with_collection() {
  let schema = TypeDef::new(
    120,
    "Collections",
    vec![
      field(0, "tag_li", ForyType::List(Box::new(ForyType::Text)), false),
      field(
        1,
        "num_map",
        ForyType::Map(Box::new(ForyType::Text), Box::new(ForyType::I64)),
        false,
      ),
    ],
  )
  .unwrap();
  const TAG_BODY: [u8; 8] = [0x03, 0x0c, 0x06, 0x61, 0x06, 0x62, 0x06, 0x63];
  const NUM_BODY: [u8; 6] = [0x01, 0x24, 0x01, 0x06, 0x6b, 0x0e];
  let mut row = RowSlice::new();
  row.push(Datum::Bytea(&TAG_BODY));
  row.push(Datum::Bytea(&NUM_BODY));
  let catalog = TypeCatalog::new();
  let wire = encode_payload(&row, &schema, &catalog).unwrap();
  let mut numeric_li = Vec::new();
  let decoded = decode_payload(
    &wire,
    &schema,
    Projection::All,
    Datum::Null,
    &mut numeric_li,
  )
  .unwrap();
  assert_eq!(decoded.get(0), Some(Datum::Bytea(&TAG_BODY)));
  assert_eq!(decoded.get(1), Some(Datum::Bytea(&NUM_BODY)));
}

#[test]
fn payload_rejects_collections_with_nested_structs() {
  let mut catalog = TypeCatalog::new();
  catalog
    .insert_type(TypeDef::new(801, "Inner", vec![field(0, "x", ForyType::I32, false)]).unwrap());
  let type_li = [
    (181u32, ForyType::List(Box::new(ForyType::Struct(801)))),
    (
      182u32,
      ForyType::Map(Box::new(ForyType::Text), Box::new(ForyType::Struct(801))),
    ),
  ];
  for (type_id, ty) in type_li {
    let schema = TypeDef::new(type_id, "Holder", vec![field(0, "v", ty, false)]).unwrap();
    let raw = [0u8];
    let mut row = RowSlice::new();
    row.push(Datum::Bytea(&raw));
    assert!(
      encode_payload(&row, &schema, &catalog).is_err(),
      "type {type_id}"
    );
  }
}

#[test]
fn metadata_hash_rejects_corruption() {
  let schema = TypeDef::new(130, "Corrupt", vec![field(0, "v", ForyType::I64, false)]).unwrap();
  let mut row = RowSlice::new();
  row.push(Datum::Int8(7));
  let mut wire = encode_payload(&row, &schema, &TypeCatalog::new()).unwrap();
  wire[12] ^= 0x01;
  let mut numeric_li = Vec::new();
  assert!(
    decode_payload(
      &wire,
      &schema,
      Projection::All,
      Datum::Null,
      &mut numeric_li,
    )
    .is_err()
  );
}

#[test]
fn table_codec_resolves_shared_version() {
  let schema = TypeDef::new(140, "Versioned", vec![field(0, "v", ForyType::I64, false)]).unwrap();
  let mut context = TypeCatalog::new();
  context.insert(7, 3, schema.clone());
  let codec = context.codec(7, 3).unwrap();
  let mut row = RowSlice::new();
  row.push(Datum::Int8(11));
  let wire = codec.encode(&row).unwrap();
  let mut numeric_li = Vec::new();
  let decoded = codec
    .decode(&wire, Projection::All, Datum::Null, &mut numeric_li)
    .unwrap();
  assert_eq!(decoded.get(0), Some(Datum::Int8(11)));
  assert!(context.codec(7, 4).is_err());
}

#[test]
fn large_typedef_body_round_trips() {
  let mut field_li = Vec::new();
  for tag in 0..150u32 {
    field_li.push(field(tag, "value", ForyType::I64, false));
  }
  let schema = TypeDef::new(160, "Large", field_li).unwrap();
  let mut row = RowSlice::new();
  for value in 0..150i64 {
    row.push(Datum::Int8(value));
  }
  let wire = encode_payload(&row, &schema, &TypeCatalog::new()).unwrap();
  let mut numeric_li = Vec::new();
  let decoded = decode_payload(
    &wire,
    &schema,
    Projection::All,
    Datum::Null,
    &mut numeric_li,
  )
  .unwrap();
  assert_eq!(decoded.len(), 150);
  assert_eq!(decoded.get(0), Some(Datum::Int8(0)));
  assert_eq!(decoded.get(149), Some(Datum::Int8(149)));
}

#[test]
fn duplicate_tag_projection_fills_all_slot() {
  let schema = TypeDef::new(
    170,
    "Dup",
    vec![
      field(0, "a", ForyType::I32, false),
      field(1, "b", ForyType::I32, false),
    ],
  )
  .unwrap();
  let mut row = RowSlice::new();
  row.push(Datum::Int4(11));
  row.push(Datum::Int4(22));
  let catalog = TypeCatalog::new();
  let wire = encode_shared(&row, &schema, &catalog).unwrap();
  let tag_li = [ColId::new(1), ColId::new(1)];
  let mut numeric_li = Vec::new();
  let decoded = decode_shared(
    &wire,
    DecodeSpec {
      remote: &schema,
      local: &schema,
      catalog: Some(&catalog),
      projection: Projection::TagList(&tag_li),
      missing: Datum::Null,
    },
    &mut numeric_li,
  )
  .unwrap();
  assert_eq!(decoded.len(), 2);
  assert_eq!(decoded.get(0), Some(Datum::Int4(22)));
  assert_eq!(decoded.get(1), Some(Datum::Int4(22)));
}

#[test]
fn enum_negative_ordinal_is_rejected() {
  for value in [Datum::Int1(-1), Datum::Int2(-2)] {
    let schema = TypeDef::new(
      171,
      "EnumRow",
      vec![field(0, "v", ForyType::Enum(9), false)],
    )
    .unwrap();
    let mut row = RowSlice::new();
    row.push(value);
    let catalog = TypeCatalog::new();
    assert!(encode_shared(&row, &schema, &catalog).is_err());
  }
}

#[test]
fn jsonb_accepts_non_utf8_binary() {
  let schema = TypeDef::new(172, "JsonbRow", vec![field(0, "v", ForyType::Jsonb, false)]).unwrap();
  let raw = [0xff, 0x00, 0xfe];
  let mut row = RowSlice::new();
  row.push(Datum::Jsonb(&raw));
  let catalog = TypeCatalog::new();
  let wire = encode_shared(&row, &schema, &catalog).unwrap();
  let mut numeric_li = Vec::new();
  let decoded = decode_shared(
    &wire,
    DecodeSpec {
      remote: &schema,
      local: &schema,
      catalog: Some(&catalog),
      projection: Projection::All,
      missing: Datum::Null,
    },
    &mut numeric_li,
  )
  .unwrap();
  assert_eq!(decoded.get(0), Some(Datum::Jsonb(&raw)));
}

#[test]
fn uuid_wire_payload_is_fixed_16() {
  let schema = TypeDef::new(173, "UuidRow", vec![field(0, "v", ForyType::Uuid, false)]).unwrap();
  let mut row = RowSlice::new();
  row.push(Datum::Bytea(&[1, 2, 3]));
  let catalog = TypeCatalog::new();
  assert!(encode_shared(&row, &schema, &catalog).is_err());
}

#[test]
fn extra_row_value_is_rejected() {
  let schema = TypeDef::new(180, "One", vec![field(0, "v", ForyType::I64, false)]).unwrap();
  let mut row = RowSlice::new();
  row.push(Datum::Int8(1));
  row.push(Datum::Int8(2));
  assert!(encode_shared(&row, &schema, &TypeCatalog::new()).is_err());
}

#[test]
fn raw_body_with_trailing_byte_is_rejected() {
  let schema = TypeDef::new(
    121,
    "Wrapped",
    vec![field(
      0,
      "list",
      ForyType::List(Box::new(ForyType::Text)),
      false,
    )],
  )
  .unwrap();
  // One string element followed by a stray byte.
  let raw = [0x01, 0x0c, 0x06, 0x61, 0xff];
  let mut row = RowSlice::new();
  row.push(Datum::Bytea(&raw));
  assert!(encode_shared(&row, &schema, &TypeCatalog::new()).is_err());
}
