use std::collections::BTreeMap;

use anydb_base::ColId;
use anydb_fory::{
  DecodeContext, EncodeContext, Error, FieldDef, ForyDecode, ForyEncode, ForyType, ForyTypeDef,
  MetaRead, MetaWrite, Reader, Result, TypeDef, type_id,
};

#[ctor::ctor(unsafe)]
fn init() {
  log_init::init();
}

fn field(tag: u32, name: &str, ty: ForyType, nullable: bool) -> FieldDef {
  FieldDef::new(ColId::new(tag), name, ty, nullable).unwrap()
}

fn wire(type_def: &TypeDef) -> Vec<u8> {
  let mut out = vec![type_id::HEAD_XLANG, type_id::REF_NOT_NULL as u8];
  let mut writer = MetaWrite::default();
  writer.write_type_info(&mut out, type_def).unwrap();
  // i32 value 5 in ZigZag LEB128 form.
  out.push(0x0a);
  out
}

fn decode<T: for<'a> ForyDecode<'a> + ForyTypeDef>(raw: &[u8]) -> Result<T> {
  DecodeContext::new(raw).read_root::<T>()
}

/// Builds a root payload whose TypeDef and body come from the remote schema.
fn wire_value(type_def: &TypeDef, value: &impl ForyEncode) -> Vec<u8> {
  let mut out = vec![type_id::HEAD_XLANG, type_id::REF_NOT_NULL as u8];
  MetaWrite::default()
    .write_type_info(&mut out, type_def)
    .unwrap();
  value.encode(&mut EncodeContext::new(&mut out)).unwrap();
  out
}

fn list_schema(type_id: u32, name: &str, elem: ForyType) -> TypeDef {
  TypeDef::new(
    type_id,
    name,
    vec![field(0, "v", ForyType::List(Box::new(elem)), false)],
  )
  .unwrap()
}

fn map_schema(type_id: u32, name: &str, key: ForyType, value: ForyType) -> TypeDef {
  TypeDef::new(
    type_id,
    name,
    vec![field(
      0,
      "v",
      ForyType::Map(Box::new(key), Box::new(value)),
      false,
    )],
  )
  .unwrap()
}

struct NonNullInt;

impl ForyTypeDef for NonNullInt {
  fn type_def() -> Result<TypeDef> {
    TypeDef::new(
      700,
      "Nullability",
      vec![field(0, "v", ForyType::I32, false)],
    )
  }
}

impl<'a> ForyDecode<'a> for NonNullInt {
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
    let _ = i32::decode(ctx)?;
    Ok(Self)
  }
}

struct NamedA;

impl ForyTypeDef for NamedA {
  fn type_def() -> Result<TypeDef> {
    TypeDef::new(
      u32::MAX,
      "com.example.A",
      vec![field(0, "v", ForyType::I32, false)],
    )
  }
}

impl<'a> ForyDecode<'a> for NamedA {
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
    let _ = i32::decode(ctx)?;
    Ok(Self)
  }
}

struct NamedB;

impl ForyTypeDef for NamedB {
  fn type_def() -> Result<TypeDef> {
    TypeDef::new(
      u32::MAX,
      "com.example.B",
      vec![field(0, "v", ForyType::I32, false)],
    )
  }
}

impl<'a> ForyDecode<'a> for NamedB {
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
    let _ = i32::decode(ctx)?;
    Ok(Self)
  }
}

struct NamedAlpha;

impl ForyTypeDef for NamedAlpha {
  fn type_def() -> Result<TypeDef> {
    TypeDef::new(
      u32::MAX,
      "NamedFields",
      vec![FieldDef::by_name("alpha", ForyType::I32, false)],
    )
  }
}

impl<'a> ForyDecode<'a> for NamedAlpha {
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
    let _ = i32::decode(ctx)?;
    Ok(Self)
  }
}

struct NamedBeta;

impl ForyTypeDef for NamedBeta {
  fn type_def() -> Result<TypeDef> {
    TypeDef::new(
      u32::MAX,
      "NamedFields",
      vec![FieldDef::by_name("beta", ForyType::I32, false)],
    )
  }
}

impl<'a> ForyDecode<'a> for NamedBeta {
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
    let _ = i32::decode(ctx)?;
    Ok(Self)
  }
}

struct MixedNamed;

impl ForyTypeDef for MixedNamed {
  fn type_def() -> Result<TypeDef> {
    TypeDef::new(
      701,
      "Mixed",
      vec![FieldDef::by_name("alpha", ForyType::I32, false)],
    )
  }
}

impl<'a> ForyDecode<'a> for MixedNamed {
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
    let _ = i32::decode(ctx)?;
    Ok(Self)
  }
}

const LIST_ID: u32 = 710;
const MAP_ID: u32 = 711;

struct VecI8;

impl ForyTypeDef for VecI8 {
  fn type_def() -> Result<TypeDef> {
    Ok(list_schema(LIST_ID, "VecI8", ForyType::I8))
  }
}

impl<'a> ForyDecode<'a> for VecI8 {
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
    let _ = Vec::<i8>::decode(ctx)?;
    Ok(Self)
  }
}

struct VecI32;

impl ForyTypeDef for VecI32 {
  fn type_def() -> Result<TypeDef> {
    Ok(list_schema(LIST_ID, "VecI32", ForyType::I32))
  }
}

impl<'a> ForyDecode<'a> for VecI32 {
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
    let _ = Vec::<i32>::decode(ctx)?;
    Ok(Self)
  }
}

struct MapI32;

impl ForyTypeDef for MapI32 {
  fn type_def() -> Result<TypeDef> {
    Ok(map_schema(MAP_ID, "MapI32", ForyType::I32, ForyType::I32))
  }
}

impl<'a> ForyDecode<'a> for MapI32 {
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
    let _ = BTreeMap::<i32, i32>::decode(ctx)?;
    Ok(Self)
  }
}

#[test]
fn nullable_mismatch_is_rejected() {
  let remote = TypeDef::new(
    700,
    "Nullability",
    vec![FieldDef {
      tag: 0,
      name: String::from("v"),
      ty: ForyType::I32,
      nullable: true,
    }],
  )
  .unwrap();
  let raw = wire(&remote);
  assert!(decode::<NonNullInt>(&raw).is_err());
}

#[test]
fn named_type_requires_the_declared_name() {
  let raw = wire(&NamedA::type_def().unwrap());
  assert!(decode::<NamedA>(&raw).is_ok());
  assert!(decode::<NamedB>(&raw).is_err());
}

#[test]
fn named_field_requires_the_declared_snake_name() {
  let raw = wire(&NamedAlpha::type_def().unwrap());
  assert!(decode::<NamedAlpha>(&raw).is_ok());
  assert!(decode::<NamedBeta>(&raw).is_err());
}

#[test]
fn named_definition_uses_the_named_marker() {
  let mut named = Vec::new();
  MetaWrite::default()
    .write_type_info(&mut named, &NamedA::type_def().unwrap())
    .unwrap();
  assert_eq!(named[0], type_id::NAMED_COMPATIBLE_STRUCT as u8);

  let mut numeric = Vec::new();
  MetaWrite::default()
    .write_type_info(&mut numeric, &NonNullInt::type_def().unwrap())
    .unwrap();
  assert_eq!(numeric[0], type_id::COMPATIBLE_STRUCT as u8);
}

#[test]
fn numeric_id_with_name_field_registers_by_name() {
  let type_def = TypeDef::new(
    701,
    "Mixed",
    vec![FieldDef::by_name("alpha", ForyType::I32, false)],
  )
  .unwrap();
  let mut raw = Vec::new();
  MetaWrite::default()
    .write_type_info(&mut raw, &type_def)
    .unwrap();
  assert_eq!(raw[0], type_id::NAMED_COMPATIBLE_STRUCT as u8);

  let mut ctx = DecodeContext::new(&raw);
  let mut meta = MetaRead::default();
  let info = meta.read_wire_info(ctx.reader(), 0).unwrap();
  let decoded = meta.type_def(info.type_def.unwrap()).unwrap();
  assert_eq!(decoded.type_id, u32::MAX);
  assert_eq!(decoded.name, "Mixed");
  assert_eq!(decoded.field_li[0].tag, -1);
}

#[test]
fn numeric_definition_with_named_field_decodes() {
  // The wire registers this definition by name because it declares a
  // name-identified field, even though its local id is numeric.
  let raw = wire(&MixedNamed::type_def().unwrap());
  assert!(decode::<MixedNamed>(&raw).is_ok());
}

#[test]
fn list_element_signedness_mismatch_is_rejected() {
  let remote = list_schema(LIST_ID, "RemoteU8", ForyType::U8);
  let raw = wire_value(&remote, &vec![1u8]);
  assert!(matches!(
    decode::<VecI8>(&raw),
    Err(Error::Corrupt("wire field type does not match"))
  ));
}

#[test]
fn list_optional_element_mismatch_is_rejected() {
  let remote = list_schema(
    LIST_ID,
    "RemoteOptional",
    ForyType::Optional(Box::new(ForyType::I32)),
  );
  let raw = wire_value(&remote, &vec![Some(7i32)]);
  assert!(matches!(
    decode::<VecI32>(&raw),
    Err(Error::Corrupt("wire field nullability does not match"))
  ));
}

#[test]
fn map_key_type_mismatch_is_rejected() {
  let remote = map_schema(MAP_ID, "RemoteMap", ForyType::U32, ForyType::U32);
  let raw = wire_value(&remote, &BTreeMap::from([(1u32, 2u32)]));
  assert!(matches!(
    decode::<MapI32>(&raw),
    Err(Error::Corrupt("wire field type does not match"))
  ));
}

#[test]
fn empty_list_element_mismatch_is_rejected() {
  let remote = list_schema(LIST_ID, "RemoteText", ForyType::Text);
  let raw = wire_value(&remote, &Vec::<String>::new());
  assert!(matches!(
    decode::<VecI32>(&raw),
    Err(Error::Corrupt("wire field type does not match"))
  ));
}

const TARGET_ID: u32 = 720;
const WRONG_ID: u32 = 721;

struct TargetStruct;
struct WrongStruct;

impl ForyTypeDef for TargetStruct {
  fn type_def() -> Result<TypeDef> {
    TypeDef::new(
      TARGET_ID,
      "Target",
      vec![field(0, "v", ForyType::I32, false)],
    )
  }
}

impl ForyEncode for TargetStruct {
  fn fory_type_id() -> u32 {
    type_id::COMPATIBLE_STRUCT
  }

  fn needs_type_info() -> bool {
    true
  }

  fn type_def_opt() -> Result<Option<TypeDef>> {
    <Self as ForyTypeDef>::type_def().map(Some)
  }

  fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()> {
    1i32.encode(ctx)
  }
}

impl<'a> ForyDecode<'a> for TargetStruct {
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
    let _ = i32::decode(ctx)?;
    Ok(Self)
  }
}

impl ForyTypeDef for WrongStruct {
  fn type_def() -> Result<TypeDef> {
    TypeDef::new(WRONG_ID, "Wrong", vec![field(0, "v", ForyType::I64, false)])
  }
}

impl ForyEncode for WrongStruct {
  fn fory_type_id() -> u32 {
    type_id::COMPATIBLE_STRUCT
  }

  fn needs_type_info() -> bool {
    true
  }

  fn type_def_opt() -> Result<Option<TypeDef>> {
    <Self as ForyTypeDef>::type_def().map(Some)
  }

  fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()> {
    1i64.encode(ctx)
  }
}

fn encode_value<T: ForyEncode>(value: &T) -> Vec<u8> {
  let mut out = Vec::new();
  value.encode(&mut EncodeContext::new(&mut out)).unwrap();
  out
}

fn decode_value<T: for<'a> ForyDecode<'a>>(raw: &[u8]) -> Result<T> {
  T::decode(&mut DecodeContext::new(raw))
}

#[test]
fn list_struct_element_type_mismatch_is_rejected() {
  let raw = encode_value(&vec![WrongStruct]);
  assert!(matches!(
    decode_value::<Vec<TargetStruct>>(&raw),
    Err(Error::Corrupt(
      "wire type id does not match the declared type"
    ))
  ));
}

#[test]
fn map_struct_value_type_mismatch_is_rejected() {
  let raw = encode_value(&BTreeMap::from([("k".to_owned(), WrongStruct)]));
  assert!(matches!(
    decode_value::<BTreeMap<String, TargetStruct>>(&raw),
    Err(Error::Corrupt(
      "wire type id does not match the declared type"
    ))
  ));
}

#[test]
fn declared_struct_element_requires_metadata() {
  let mut raw = encode_value(&vec![TargetStruct]);
  raw[1] |= type_id::DECL_ELEMENT_TYPE;
  assert!(matches!(
    decode_value::<Vec<TargetStruct>>(&raw),
    Err(Error::Corrupt(
      "collection element type metadata is required"
    ))
  ));
}

#[test]
fn scalar_element_with_inline_string_metadata_is_rejected() {
  let raw = [0x01, type_id::IS_SAME_TYPE, type_id::STRING as u8];
  assert!(matches!(
    decode_value::<Vec<i32>>(&raw[..]),
    Err(Error::Corrupt(
      "wire collection element type does not match"
    ))
  ));
}

#[test]
fn name_registered_type_rejects_empty_name() {
  let result = TypeDef::new(u32::MAX, "", Vec::new());
  assert!(matches!(
    result,
    Err(Error::Schema("name-registered type must have a name"))
  ));
}

#[test]
fn name_registered_type_rejects_empty_name_part() {
  for name in [".Foo", "Foo.", ".", ""] {
    let result = TypeDef::new(u32::MAX, name, Vec::new());
    assert!(
      matches!(result, Err(Error::Schema(_))),
      "name {name:?} must be rejected"
    );
  }
}

#[test]
fn numeric_id_with_empty_named_field_is_rejected() {
  let result = TypeDef::new(
    732,
    "NumericNamed",
    vec![FieldDef::by_name("", ForyType::I32, false)],
  );
  assert!(matches!(
    result,
    Err(Error::Schema("name-identified field must have a name"))
  ));
}

#[test]
fn numeric_id_with_named_field_requires_a_type_name() {
  for name in ["", ".", "ns."] {
    let result = TypeDef::new(
      731,
      name,
      vec![FieldDef::by_name("v", ForyType::I32, false)],
    );
    assert!(
      matches!(
        result,
        Err(Error::Schema("name-registered type must have a name"))
      ),
      "name {name:?} must be rejected"
    );
  }
}

// Valid TypeMeta frames the encoder produces for the names "." and "ns.";
// both carry an empty local name that the reader must reject.
const EMPTY_TYPE_NAME_FRAME: [u8; 13] = [30, 0, 3, 224, 48, 22, 47, 90, 205, 51, 224, 0, 0];
const EMPTY_LOCAL_NAME_FRAME: [u8; 15] = [
  30, 0, 5, 112, 175, 36, 168, 100, 237, 84, 224, 8, 110, 115, 0,
];

#[test]
fn wire_name_registered_type_rejects_empty_local_name() {
  for wire in [
    EMPTY_TYPE_NAME_FRAME.as_slice(),
    EMPTY_LOCAL_NAME_FRAME.as_slice(),
  ] {
    let mut reader = Reader::new(wire);
    assert!(matches!(
      MetaRead::default().read_wire_info(&mut reader, 0),
      Err(Error::Corrupt("name-registered type must have a name"))
    ));
  }
}

#[test]
fn optional_map_key_is_rejected_on_decode() {
  // The encoder already rejects optional keys; an empty map must fail the
  // same way before any entry is read.
  let result = BTreeMap::<Option<i32>, i32>::decode(&mut DecodeContext::new(&[0]));
  assert!(matches!(
    result,
    Err(Error::Value("map keys cannot be optional"))
  ));
}

#[test]
fn name_identified_field_is_ordered_by_snake_case() {
  let type_def = TypeDef::new(
    730,
    "MixedCase",
    vec![
      FieldDef::by_name("userName", ForyType::Text, false),
      FieldDef::by_name("user_a", ForyType::Text, false),
    ],
  )
  .unwrap();
  let name_li: Vec<&str> = type_def
    .field_li
    .iter()
    .map(|field| field.name.as_str())
    .collect();
  assert_eq!(name_li, ["user_a", "userName"]);
}
