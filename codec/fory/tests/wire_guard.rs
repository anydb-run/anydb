use anydb_base::{ColId, Datum, RowSlice};
use anydb_fory::{
  DecodeContext, DecodeSpec, FieldDef, ForyDecode, ForyType, MetaRead, Projection, Reader,
  TableCodec, TypeCatalog, TypeDef, decode_shared, encode_shared, type_id,
};

#[ctor::ctor(unsafe)]
fn init() {
  log_init::init();
}

fn field(tag: u32, name: &str, ty: ForyType, nullable: bool) -> FieldDef {
  FieldDef::new(ColId::new(tag), name, ty, nullable).unwrap()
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
  let bytes = [
    0x80,
    0x80,
    0x80,
    0x08, // 1 << 24
    type_id::IS_SAME_TYPE | type_id::DECL_ELEMENT_TYPE,
  ];
  let mut ctx = DecodeContext::new(&bytes);
  assert!(<Vec<u8> as ForyDecode>::decode(&mut ctx).is_err());
}

#[test]
fn crafted_list_length_does_not_preallocate() {
  // A huge declared length with no element bytes must fail fast instead of
  // reserving gigabytes or spinning.
  let mut bytes = Vec::new();
  bytes.extend_from_slice(&[0x80, 0x80, 0x80, 0x08]); // 1 << 24 as var_u32
  bytes.push(type_id::IS_SAME_TYPE | type_id::DECL_ELEMENT_TYPE);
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
  assert!(decode_shared(&bytes, spec, &mut numeric_li).is_err());
}

#[test]
fn empty_struct_elements_hit_the_unbacked_budget() {
  let mut catalog = TypeCatalog::new();
  catalog.insert_type(TypeDef::new(410, "Empty", Vec::new()).unwrap());
  let schema = TypeDef::new(
    411,
    "Holder",
    vec![field(
      0,
      "items",
      ForyType::List(Box::new(ForyType::Struct(410))),
      false,
    )],
  )
  .unwrap();
  // Declared same-type struct elements with a huge count consume zero bytes.
  let mut bytes = Vec::new();
  bytes.extend_from_slice(&[0x80, 0x80, 0x80, 0x08]); // 1 << 24
  bytes.push(type_id::IS_SAME_TYPE | type_id::DECL_ELEMENT_TYPE);
  let mut numeric_li = Vec::new();
  let spec = DecodeSpec {
    remote: &schema,
    local: &schema,
    catalog: Some(&catalog),
    projection: Projection::All,
    missing: Datum::Null,
  };
  assert!(decode_shared(&bytes, spec, &mut numeric_li).is_err());
}

#[test]
fn metadata_body_limit_is_enforced() {
  let mut bytes = vec![type_id::COMPATIBLE_STRUCT as u8, 0];
  // Inline size marker 255 plus an extra length that exceeds the 1 MiB cap.
  let mut header = [0u8; 8];
  header[0] = 255;
  bytes.extend_from_slice(&header);
  bytes.extend_from_slice(&[0x80, 0x80, 0x40]); // 1 << 20
  let mut meta = MetaRead::default();
  let mut reader = Reader::new(&bytes);
  assert!(meta.read_wire_info(&mut reader, 0).is_err());
}

#[test]
fn catalog_registration_does_not_clobber_versions() {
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
  assert_eq!(field.field_type().nullable, field.nullable);

  let named = FieldDef::by_name("y", ForyType::Optional(Box::new(ForyType::Text)), false);
  assert!(named.nullable);
  assert_eq!(named.ty, ForyType::Text);
}

#[test]
fn acronym_name_identified_fields_match() {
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
  let bytes = encode_shared(&row, &remote, &catalog).unwrap();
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
  assert_eq!(decoded.get(0), Some(Datum::Int4(9)));
}

#[test]
fn jsonb_decodes_to_jsonb() {
  let schema = TypeDef::new(601, "JsonbRow", vec![field(0, "v", ForyType::Jsonb, false)]).unwrap();
  let raw = b"{\"a\":1}";
  let mut row = RowSlice::new();
  row.push(Datum::Jsonb(raw));
  let catalog = TypeCatalog::new();
  let bytes = encode_shared(&row, &schema, &catalog).unwrap();
  let mut numeric_li = Vec::new();
  let decoded = TableCodec::new(&schema, &catalog)
    .decode(&bytes, Projection::All, Datum::Null, &mut numeric_li)
    .unwrap();
  assert_eq!(decoded.get(0), Some(Datum::Jsonb(raw)));
}

#[test]
fn typedef_new_normalizes_optional_literals() {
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
  assert_eq!(field.field_type().nullable, field.nullable);
}
