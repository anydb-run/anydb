#![expect(
  clippy::disallowed_types,
  clippy::disallowed_macros,
  reason = "the official fory derive expands to std collection and stdout macros in interop tests"
)]

use anydb_base::{ColId, Datum, RowSlice};
use anydb_fory::{
  DecodeSpec, FieldDef, ForyType, Projection, TypeCatalog, TypeDef, decode_payload, decode_shared,
  encode_payload, encode_shared,
};
use fory::{Fory, ForyStruct};

#[ctor::ctor(unsafe)]
fn init() {
  log_init::init();
}

fn field(tag: u32, name: &str, ty: ForyType, nullable: bool) -> FieldDef {
  FieldDef::new(ColId::new(tag), name, ty, nullable).unwrap()
}

#[derive(ForyStruct, Debug, PartialEq)]
struct SmallOfficial {
  #[fory(id = 0)]
  id: i64,
  #[fory(id = 1)]
  name: String,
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
  const LIST_TEXT_BODY: [u8; 6] = [0x02, 0x0c, 0x06, 0x61, 0x06, 0x62];
  const LIST_U8_BODY: [u8; 4] = [0x02, 0x0c, 0x01, 0x02];
  const MAP_BODY: [u8; 6] = [0x01, 0x24, 0x01, 0x06, 0x6b, 0x12];
  let schema = basic_schema();
  let mut row = RowSlice::new();
  for field in &schema.field_li {
    let tag = field.tag_id().unwrap();
    row.push(match tag {
      0 => Datum::Int8(7),
      1 => Datum::Text("hi"),
      2 => Datum::Int4(3),
      3 => Datum::Bytea(&LIST_TEXT_BODY),
      4 => Datum::Bool(true),
      5 => Datum::Uint8(5),
      6 => Datum::Float8(1.5),
      7 => Datum::Bytea(&LIST_U8_BODY),
      8 => Datum::Int128(123456789012345678901234567890),
      _ => Datum::Bytea(&MAP_BODY),
    });
  }
  let payload = encode_payload(&row, &schema, &TypeCatalog::new()).unwrap();
  let mut fory = Fory::builder().xlang(true).build();
  fory.register::<SmallOfficial>(20).unwrap();
  let small: SmallOfficial = fory.deserialize(&payload).unwrap();
  assert_eq!(small.id, 7);
  assert_eq!(small.name, "hi");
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
  let wire = encode_shared(&row, &remote, &catalog).unwrap();
  let mut numeric_li = Vec::new();
  let decoded = decode_shared(
    &wire,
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
    &wire,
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
  let wire = encode_shared(&row, &remote, &catalog).unwrap();
  let mut numeric_li = Vec::new();
  let decoded = decode_shared(
    &wire,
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

#[test]
fn decimal_target_rejects_mismatched_wire_type() {
  let remote = TypeDef::new(82, "Remote", vec![field(0, "v", ForyType::I64, false)]).unwrap();
  let local = TypeDef::new(82, "Local", vec![field(0, "v", ForyType::Decimal, false)]).unwrap();
  let mut row = RowSlice::new();
  row.push(Datum::Int8(5));
  let catalog = TypeCatalog::new();
  let wire = encode_shared(&row, &remote, &catalog).unwrap();
  let mut numeric_li = Vec::new();
  let result = decode_shared(
    &wire,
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
struct EncodedOfficial {
  #[fory(id = 0, encoding = "fixed")]
  fix32: i32,
  #[fory(id = 1, encoding = "tagged")]
  tag64: i64,
  #[fory(id = 2)]
  plain: i64,
}

fn encoded_official() -> EncodedOfficial {
  EncodedOfficial {
    fix32: -2_000_000_000,
    tag64: -9_000_000_000_000,
    plain: 42,
  }
}

fn encoded_payload() -> Vec<u8> {
  let mut fory = Fory::builder().xlang(true).build();
  fory.register::<EncodedOfficial>(83).unwrap();
  fory.serialize(&encoded_official()).unwrap()
}

#[test]
fn fixed_and_tagged_integer_decode_by_wire_encoding() {
  let schema = TypeDef::new(
    83,
    "Encoded",
    vec![
      field(0, "fix32", ForyType::I32, false),
      field(1, "tag64", ForyType::I64, false),
      field(2, "plain", ForyType::I64, false),
    ],
  )
  .unwrap();
  let tag_li = [ColId::new(0), ColId::new(1), ColId::new(2)];
  let payload = encoded_payload();
  let mut numeric_li = Vec::new();
  let row = decode_payload(
    &payload,
    &schema,
    Projection::TagList(&tag_li),
    Datum::Null,
    &mut numeric_li,
  )
  .unwrap();
  assert_eq!(row.get(0), Some(Datum::Int4(-2_000_000_000)));
  assert_eq!(row.get(1), Some(Datum::Int8(-9_000_000_000_000)));
  assert_eq!(row.get(2), Some(Datum::Int8(42)));
}

#[test]
fn fixed_and_tagged_field_skip_by_wire_encoding() {
  let local = TypeDef::new(
    83,
    "EncodedLocal",
    vec![field(2, "plain", ForyType::I64, false)],
  )
  .unwrap();
  let payload = encoded_payload();
  let mut numeric_li = Vec::new();
  let row = decode_payload(
    &payload,
    &local,
    Projection::All,
    Datum::Null,
    &mut numeric_li,
  )
  .unwrap();
  assert_eq!(row.get(0), Some(Datum::Int8(42)));
}

#[derive(ForyStruct, Debug, PartialEq)]
struct ArrayOfficial {
  #[fory(id = 0, array)]
  num_li: Vec<i32>,
  #[fory(id = 1)]
  tail: i64,
}

#[test]
fn unmapped_wire_type_stay_skippable() {
  let mut fory = Fory::builder().xlang(true).build();
  fory.register::<ArrayOfficial>(84).unwrap();
  let official = fory
    .serialize(&ArrayOfficial {
      num_li: vec![1, -2, 3],
      tail: 77,
    })
    .unwrap();
  let local = TypeDef::new(
    84,
    "ArrayLocal",
    vec![field(1, "tail", ForyType::I64, false)],
  )
  .unwrap();
  let mut numeric_li = Vec::new();
  let row = decode_payload(
    &official,
    &local,
    Projection::All,
    Datum::Null,
    &mut numeric_li,
  )
  .unwrap();
  assert_eq!(row.get(0), Some(Datum::Int8(77)));
}
