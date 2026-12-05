use std::collections::BTreeMap;

use anydb_base::{ColId, Datum, RowSlice};
use anydb_fory::{
  DecodeContext, DecodeSpec, EncodeContext, Error, FRAME_MAGIC, FRAME_RAW_MAX, FRAME_VERSION,
  FieldDef, ForyDecode, ForyEncode, ForyType, Frame, MetaRead, MetaWrite, Projection, Reader,
  Result, TableCodec, TypeCatalog, TypeDef, decode_payload, decode_shared, encode_shared, type_id,
};

#[ctor::ctor(unsafe)]
fn init() {
  log_init::init();
}

fn field(tag: u32, name: &str, ty: ForyType, nullable: bool) -> FieldDef {
  FieldDef::new(ColId::new(tag), name, ty, nullable).unwrap()
}

/// Encodes a TypeDef frame and reads it back through the streaming reader.
fn type_def_round_trip(type_def: &TypeDef) -> TypeDef {
  let mut out = Vec::new();
  MetaWrite::default()
    .write_type_info(&mut out, type_def)
    .unwrap();
  let mut reader = Reader::new(&out);
  let mut meta = MetaRead::default();
  let info = meta.read_wire_info(&mut reader, 0).unwrap();
  meta.type_def(info.type_def.unwrap()).unwrap().clone()
}

#[test]
fn latin1_string_rejects_non_ascii() {
  let mut reader = Reader::new(&[0x04, 0xff]);
  assert!(reader.read_str().is_err());
}

#[test]
fn latin1_string_accepts_ascii() {
  let mut reader = Reader::new(&[0x04, b'A']);
  assert_eq!(reader.read_str().unwrap(), "A");
}

#[test]
fn utf8_string_accepts_multibyte() {
  let mut reader = Reader::new(&[0x0a, 0xc3, 0xa9]);
  assert_eq!(reader.read_str().unwrap(), "é");
}

#[test]
fn projection_skips_non_ascii_latin1_and_utf16_string() {
  let schema = TypeDef::new(
    310,
    "StrSkip",
    vec![
      field(0, "text", ForyType::Text, false),
      field(1, "num", ForyType::I32, false),
    ],
  )
  .unwrap();
  let catalog = TypeCatalog::new();
  // The primitive field sorts first; the skipped string follows it.
  let latin1 = [0x12u8, 0x04, 0xe9];
  let utf16 = [0x12u8, 0x11, 0xe9, 0x00, 0x41, 0x00];
  for wire in [latin1.as_slice(), utf16.as_slice()] {
    let mut numeric_li = Vec::new();
    let decoded = decode_shared(
      wire,
      DecodeSpec {
        remote: &schema,
        local: &schema,
        catalog: Some(&catalog),
        projection: Projection::TagList(&[ColId::new(1)]),
        missing: Datum::Null,
      },
      &mut numeric_li,
    )
    .unwrap();
    assert_eq!(decoded.len(), 1);
    assert_eq!(decoded.get(0), Some(Datum::Int4(9)));
  }
}

#[test]
fn skipped_string_rejects_unknown_encoding() {
  let schema = TypeDef::new(
    311,
    "BadStrSkip",
    vec![
      field(0, "text", ForyType::Text, false),
      field(1, "num", ForyType::I32, false),
    ],
  )
  .unwrap();
  let catalog = TypeCatalog::new();
  let mut numeric_li = Vec::new();
  assert!(
    decode_shared(
      &[0x12, 0x03],
      DecodeSpec {
        remote: &schema,
        local: &schema,
        catalog: Some(&catalog),
        projection: Projection::TagList(&[ColId::new(1)]),
        missing: Datum::Null,
      },
      &mut numeric_li,
    )
    .is_err()
  );
}

#[test]
fn oversized_varuint32_is_rejected() {
  let mut reader = Reader::new(&[0xff, 0xff, 0xff, 0xff, 0x10]);
  assert!(reader.read_var_u32().is_err());

  let mut ok = Reader::new(&[0xff, 0xff, 0xff, 0xff, 0x0f]);
  assert_eq!(ok.read_var_u32().unwrap(), u32::MAX);
}

#[test]
fn crafted_vec_length_does_not_preallocate() {
  let wire = [
    0x80,
    0x80,
    0x80,
    0x08, // 1 << 24
    type_id::IS_SAME_TYPE | type_id::DECL_ELEMENT_TYPE,
  ];
  let mut ctx = DecodeContext::new(&wire);
  assert!(<Vec<u8> as ForyDecode>::decode(&mut ctx).is_err());
}

#[test]
fn crafted_list_length_does_not_preallocate() {
  // A huge declared length with no element bytes must fail fast instead of
  // reserving gigabytes or spinning.
  let mut wire = Vec::new();
  wire.extend_from_slice(&[0x80, 0x80, 0x80, 0x08]); // 1 << 24 as var_u32
  wire.push(type_id::IS_SAME_TYPE | type_id::DECL_ELEMENT_TYPE);
  let mut numeric_li = Vec::new();
  let schema = TypeDef::new(
    301,
    "ListGuard",
    vec![field(0, "v", ForyType::List(Box::new(ForyType::U8)), false)],
  )
  .unwrap();
  let catalog = TypeCatalog::new();
  let spec = DecodeSpec {
    remote: &schema,
    local: &schema,
    catalog: Some(&catalog),
    projection: Projection::All,
    missing: Datum::Null,
  };
  assert!(decode_shared(&wire, spec, &mut numeric_li).is_err());
}

#[test]
fn empty_struct_element_hit_unbacked_budget() {
  let mut catalog = TypeCatalog::new();
  catalog.insert_type(TypeDef::new(410, "Empty", Vec::new()).unwrap());
  let schema = TypeDef::new(
    411,
    "Holder",
    vec![field(
      0,
      "item_li",
      ForyType::List(Box::new(ForyType::Struct(410))),
      false,
    )],
  )
  .unwrap();
  // Declared same-type struct elements with a huge count consume zero wire.
  let mut wire = Vec::new();
  wire.extend_from_slice(&[0x80, 0x80, 0x80, 0x08]); // 1 << 24
  wire.push(type_id::IS_SAME_TYPE | type_id::DECL_ELEMENT_TYPE);
  let mut numeric_li = Vec::new();
  let spec = DecodeSpec {
    remote: &schema,
    local: &schema,
    catalog: Some(&catalog),
    projection: Projection::All,
    missing: Datum::Null,
  };
  assert!(decode_shared(&wire, spec, &mut numeric_li).is_err());
}

#[test]
fn root_header_rejects_non_xlang_bitmap() {
  let schema = TypeDef::new(903, "NonXlang", vec![field(0, "v", ForyType::I32, false)]).unwrap();
  let mut numeric_li = Vec::new();
  let result = decode_payload(
    &[0x00, type_id::REF_NOT_NULL as u8],
    &schema,
    Projection::All,
    Datum::Null,
    &mut numeric_li,
  );
  assert!(matches!(
    result,
    Err(Error::Corrupt("non-xlang payloads are unsupported"))
  ));
}

#[test]
fn metadata_back_reference_kind_mismatch_is_rejected() {
  let type_def = TypeDef::new(904, "BackRef", vec![field(0, "v", ForyType::I32, false)]).unwrap();
  let mut wire = Vec::new();
  MetaWrite::default()
    .write_type_info(&mut wire, &type_def)
    .unwrap();
  // Reuse slot 0 as a non-struct kind; the wire kind must match the slot.
  wire.push(type_id::NAMED_ENUM as u8);
  wire.push(1);
  let mut reader = Reader::new(&wire);
  let mut meta = MetaRead::default();
  assert!(meta.read_wire_info(&mut reader, 0).is_ok());
  assert!(matches!(
    meta.read_wire_info(&mut reader, 0),
    Err(Error::Corrupt(
      "metadata back-reference kind does not match"
    ))
  ));
}

#[test]
fn metadata_body_limit_is_enforced() {
  let mut wire = vec![type_id::COMPATIBLE_STRUCT as u8, 0];
  // Inline size marker 255 plus an extra length that exceeds the 1 MiB cap.
  let mut header = [0u8; 8];
  header[0] = 255;
  wire.extend_from_slice(&header);
  wire.extend_from_slice(&[0x80, 0x80, 0x40]); // 1 << 20
  let mut meta = MetaRead::default();
  let mut reader = Reader::new(&wire);
  assert!(meta.read_wire_info(&mut reader, 0).is_err());
}

// Official Apache Fory NAMED_ENUM TypeMeta frame: type id, inline index, a
// 15-byte non-struct body carrying the UTF-8 namespace and type name.
const NAMED_ENUM_FRAME: [u8; 25] = [
  0x1a, 0x00, 0x0f, 0xa0, 0x18, 0x00, 0x8a, 0x79, 0x6a, 0x72, 0x01, 0x18, 0xe4, 0xbe, 0x8b, 0xe5,
  0xad, 0x90, 0x18, 0xe7, 0x8a, 0xb6, 0xe6, 0x80, 0x81,
];

#[test]
fn root_type_info_rejects_named_enum_metadata() {
  let mut wire = vec![type_id::HEAD_XLANG, type_id::REF_NOT_NULL as u8];
  wire.extend_from_slice(&NAMED_ENUM_FRAME);
  wire.push(1); // enum ordinal
  let schema = TypeDef::new(900, "Root", vec![field(0, "v", ForyType::I32, false)]).unwrap();
  let mut numeric_li = Vec::new();
  let result = decode_payload(
    &wire,
    &schema,
    Projection::All,
    Datum::Null,
    &mut numeric_li,
  );
  assert!(matches!(
    result,
    Err(Error::UnsupportedType(id)) if id == type_id::NAMED_ENUM
  ));
}

#[test]
fn struct_type_info_requires_the_struct_body_flag() {
  let mut wire = NAMED_ENUM_FRAME;
  wire[0] = type_id::COMPATIBLE_STRUCT as u8;
  let mut reader = Reader::new(&wire);
  assert!(MetaRead::default().read_wire_info(&mut reader, 0).is_err());
}

#[test]
fn non_struct_type_info_rejects_the_struct_body_flag() {
  let schema = TypeDef::new(901, "Body", vec![field(0, "v", ForyType::I32, false)]).unwrap();
  let mut wire = Vec::new();
  MetaWrite::default()
    .write_type_info(&mut wire, &schema)
    .unwrap();
  wire[0] = type_id::NAMED_ENUM as u8;
  let mut reader = Reader::new(&wire);
  assert!(MetaRead::default().read_wire_info(&mut reader, 0).is_err());
}

#[test]
fn catalog_registration_keeps_old_version() {
  let v1 = TypeDef::new(500, "V1", vec![field(0, "a", ForyType::I64, false)]).unwrap();
  let v2 = TypeDef::new(500, "V2", vec![field(0, "b", ForyType::Text, false)]).unwrap();
  let mut catalog = TypeCatalog::new();
  catalog.insert(9, 1, v1.clone());
  catalog.insert(9, 2, v2.clone());
  assert_eq!(catalog.get(9, 1), Some(&v1));
  assert_eq!(catalog.get(9, 2), Some(&v2));
  // The first nested definition wins instead of being overwritten.
  assert_eq!(catalog.get_type(500), Some(&v1));
}

#[test]
fn top_level_optional_is_normalized_to_nullable() {
  let field = FieldDef::new(
    ColId::new(1),
    "x",
    ForyType::Optional(Box::new(ForyType::I32)),
    false,
  )
  .unwrap();
  assert!(field.nullable);
  assert_eq!(field.ty, ForyType::I32);
  let schema = TypeDef::new(902, "OptionalTag", vec![field]).unwrap();
  let back = type_def_round_trip(&schema);
  assert_eq!(back.field_li[0].nullable, schema.field_li[0].nullable);
  assert_eq!(back.field_li[0].ty, schema.field_li[0].ty);

  let named = FieldDef::by_name("y", ForyType::Optional(Box::new(ForyType::Text)), false);
  assert!(named.nullable);
  assert_eq!(named.ty, ForyType::Text);
  let schema = TypeDef::new(u32::MAX, "OptionalNamed", vec![named]).unwrap();
  let back = type_def_round_trip(&schema);
  assert_eq!(back.field_li[0].nullable, schema.field_li[0].nullable);
  assert_eq!(back.field_li[0].ty, schema.field_li[0].ty);
}

#[test]
fn acronym_name_identified_field_match() {
  let remote = TypeDef::new(
    600,
    "Remote",
    vec![FieldDef::by_name("userID", ForyType::I32, false)],
  )
  .unwrap();
  let local = TypeDef::new(
    600,
    "Local",
    vec![FieldDef::by_name("user_id", ForyType::I32, false)],
  )
  .unwrap();
  let mut row = RowSlice::new();
  row.push(Datum::Int4(9));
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
  assert_eq!(decoded.get(0), Some(Datum::Int4(9)));
}

#[test]
fn jsonb_decodes_to_jsonb() {
  let schema = TypeDef::new(601, "JsonbRow", vec![field(0, "v", ForyType::Jsonb, false)]).unwrap();
  let raw = b"{\"a\":1}";
  let mut row = RowSlice::new();
  row.push(Datum::Jsonb(raw));
  let catalog = TypeCatalog::new();
  let wire = encode_shared(&row, &schema, &catalog).unwrap();
  let mut numeric_li = Vec::new();
  let decoded = TableCodec::new(&schema, &catalog)
    .decode(&wire, Projection::All, Datum::Null, &mut numeric_li)
    .unwrap();
  assert_eq!(decoded.get(0), Some(Datum::Jsonb(raw)));
}

#[test]
fn typedef_new_normalizes_optional_literal() {
  let schema = TypeDef::new(
    602,
    "OptionalLiteral",
    vec![FieldDef {
      tag: 1,
      name: String::from("x"),
      ty: ForyType::Optional(Box::new(ForyType::I32)),
      nullable: false,
    }],
  )
  .unwrap();
  let field = &schema.field_li[0];
  assert!(field.nullable);
  assert_eq!(field.ty, ForyType::I32);
  let back = type_def_round_trip(&schema);
  assert_eq!(back.field_li[0].nullable, field.nullable);
  assert_eq!(back.field_li[0].ty, field.ty);
}

#[test]
fn name_registered_type_get_distinct_index() {
  let first = TypeDef::new(
    u32::MAX,
    "com.example.A",
    vec![field(0, "x", ForyType::I32, false)],
  )
  .unwrap();
  let second = TypeDef::new(
    u32::MAX,
    "com.example.B",
    vec![field(0, "y", ForyType::Text, false)],
  )
  .unwrap();
  let mut out = Vec::new();
  let mut writer = MetaWrite::default();
  writer.write_type_info(&mut out, &first).unwrap();
  writer.write_type_info(&mut out, &second).unwrap();

  let mut reader = Reader::new(&out);
  let mut meta = MetaRead::default();
  let first_info = meta.read_wire_info(&mut reader, 0).unwrap();
  let second_info = meta.read_wire_info(&mut reader, 0).unwrap();
  assert_ne!(first_info.type_def, second_info.type_def);
  let first_back = meta.type_def(first_info.type_def.unwrap()).unwrap();
  let second_back = meta.type_def(second_info.type_def.unwrap()).unwrap();
  assert_eq!(first_back.name, "com.example.A");
  assert_eq!(second_back.name, "com.example.B");
  assert_eq!(first_back.type_id, u32::MAX);
  assert_eq!(second_back.type_id, u32::MAX);
}

#[test]
fn name_identified_field_register_by_name() {
  let type_def = TypeDef::new(
    91,
    "Named",
    vec![FieldDef::by_name("userID", ForyType::I32, false)],
  )
  .unwrap();
  let mut out = Vec::new();
  let mut writer = MetaWrite::default();
  writer.write_type_info(&mut out, &type_def).unwrap();

  let mut reader = Reader::new(&out);
  let mut meta = MetaRead::default();
  let info = meta.read_wire_info(&mut reader, 0).unwrap();
  let decoded = meta.type_def(info.type_def.unwrap()).unwrap();
  assert_eq!(decoded.type_id, u32::MAX);
  assert_eq!(decoded.name, "Named");
  assert_eq!(decoded.field_li[0].tag, -1);
  assert_eq!(decoded.field_li[0].name, "userID");
  assert_eq!(decoded.index_by_snake_name("user_id"), Some(0));
}

#[test]
fn frame_body_limit_is_enforced() {
  let mut frame = Vec::new();
  frame.extend_from_slice(&FRAME_MAGIC);
  frame.push(FRAME_VERSION);
  frame.push(1);
  frame.extend_from_slice(&[0, 0]);
  frame.extend_from_slice(&(FRAME_RAW_MAX + 1).to_le_bytes());
  frame.extend_from_slice(&0u32.to_le_bytes());
  frame.extend_from_slice(&[0u8; 4]);
  assert!(Frame::unpack(&frame).is_err());
  assert!(Frame::unpack_with_max(&frame, FRAME_RAW_MAX as usize + 1).is_err());
}

struct Nest(Vec<Nest>);

impl ForyEncode for Nest {
  fn fory_type_id() -> u32 {
    type_id::LIST
  }

  fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()> {
    self.0.encode(ctx)
  }
}

impl<'a> ForyDecode<'a> for Nest {
  fn fory_type_id() -> u32 {
    type_id::LIST
  }

  fn decode(ctx: &mut DecodeContext<'a>) -> Result<Self> {
    Ok(Self(Vec::<Nest>::decode(ctx)?))
  }
}

struct MapNest(BTreeMap<String, MapNest>);

impl ForyEncode for MapNest {
  fn fory_type_id() -> u32 {
    type_id::MAP
  }

  fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()> {
    self.0.encode(ctx)
  }
}

impl<'a> ForyDecode<'a> for MapNest {
  fn fory_type_id() -> u32 {
    type_id::MAP
  }

  fn decode(ctx: &mut DecodeContext<'a>) -> Result<Self> {
    Ok(Self(BTreeMap::<String, MapNest>::decode(ctx)?))
  }
}

fn nest_payload(depth: usize) -> Vec<u8> {
  let value = (0..depth).fold(Nest(Vec::new()), |inner, _| Nest(vec![inner]));
  let mut out = Vec::new();
  value.encode(&mut EncodeContext::new(&mut out)).unwrap();
  out
}

fn map_payload(depth: usize) -> Vec<u8> {
  let value = (0..depth).fold(MapNest(BTreeMap::new()), |inner, _| {
    MapNest(BTreeMap::from([(String::from("k"), inner)]))
  });
  let mut out = Vec::new();
  value.encode(&mut EncodeContext::new(&mut out)).unwrap();
  out
}

#[test]
fn nested_container_hit_depth_limit() {
  let shallow = nest_payload(8);
  assert!(Nest::decode(&mut DecodeContext::new(&shallow)).is_ok());
  let deep = nest_payload(70);
  assert!(Nest::decode(&mut DecodeContext::new(&deep)).is_err());

  let shallow = map_payload(4);
  assert!(MapNest::decode(&mut DecodeContext::new(&shallow)).is_ok());
  let deep = map_payload(70);
  assert!(MapNest::decode(&mut DecodeContext::new(&deep)).is_err());
}

#[test]
fn tag_field_skips_snake_name_indexing() {
  let schema = TypeDef::new(92, "Tagged", vec![field(0, "userID", ForyType::I32, false)]).unwrap();
  assert!(schema.index_by_snake_name("user_id").is_none());
}

#[test]
fn duplicate_snake_name_is_rejected() {
  let result = TypeDef::new(
    93,
    "DuplicateSnake",
    vec![
      FieldDef::by_name("userID", ForyType::I32, false),
      FieldDef::by_name("user_id", ForyType::Text, false),
    ],
  );
  assert!(result.is_err());
}

#[test]
fn numeric_type_id_rejects_the_reserved_value() {
  // COMPATIBLE_STRUCT marker (0), 8-byte TypeDef header, then numeric type_id == u32::MAX.
  let wire = [
    type_id::COMPATIBLE_STRUCT as u8,
    0,
    6,
    208,
    175,
    138,
    106,
    50,
    144,
    107,
    0xc0,
    0xff,
    0xff,
    0xff,
    0xff,
    0x0f,
  ];
  let mut reader = Reader::new(&wire);
  let mut meta = MetaRead::default();
  assert!(matches!(
    meta.read_wire_info(&mut reader, 0),
    Err(Error::Corrupt("numeric type id is reserved"))
  ));
}
