use std::collections::BTreeMap;

use anydb_base::ColId;
use anydb_fory::{
  DecodeContext, EncodeContext, Error, FieldDef, ForyDecode, ForyEncode, ForyType, ForyTypeDef,
  MetaRead, MetaWrite, Result, TypeDef, type_id,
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
  const TYPE_ID: u32 = 700;

  fn type_def() -> Result<TypeDef> {
    TypeDef::new(
      700,
      "Nullability",
      vec![field(0, "v", ForyType::I32, false)],
    )
  }
}

impl<'a> ForyDecode<'a> for NonNullInt {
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
  fn decode(ctx: &mut DecodeContext<'a>) -> Result<Self> {
    let _ = i32::decode(ctx)?;
    Ok(Self)
  }
}

struct MixedNamed;

impl ForyTypeDef for MixedNamed {
  const TYPE_ID: u32 = 701;

  fn type_def() -> Result<TypeDef> {
    TypeDef::new(
      701,
      "Mixed",
      vec![FieldDef::by_name("alpha", ForyType::I32, false)],
    )
  }
}

impl<'a> ForyDecode<'a> for MixedNamed {
  fn decode(ctx: &mut DecodeContext<'a>) -> Result<Self> {
    let _ = i32::decode(ctx)?;
    Ok(Self)
  }
}

const LIST_ID: u32 = 710;
const MAP_ID: u32 = 711;

struct VecI8;

impl ForyTypeDef for VecI8 {
  const TYPE_ID: u32 = LIST_ID;

  fn type_def() -> Result<TypeDef> {
    Ok(list_schema(LIST_ID, "VecI8", ForyType::I8))
  }
}

impl<'a> ForyDecode<'a> for VecI8 {
  fn decode(ctx: &mut DecodeContext<'a>) -> Result<Self> {
    let _ = Vec::<i8>::decode(ctx)?;
    Ok(Self)
  }
}

struct VecI32;

impl ForyTypeDef for VecI32 {
  const TYPE_ID: u32 = LIST_ID;

  fn type_def() -> Result<TypeDef> {
    Ok(list_schema(LIST_ID, "VecI32", ForyType::I32))
  }
}

impl<'a> ForyDecode<'a> for VecI32 {
  fn decode(ctx: &mut DecodeContext<'a>) -> Result<Self> {
    let _ = Vec::<i32>::decode(ctx)?;
    Ok(Self)
  }
}

struct MapI32;

impl ForyTypeDef for MapI32 {
  const TYPE_ID: u32 = MAP_ID;

  fn type_def() -> Result<TypeDef> {
    Ok(map_schema(MAP_ID, "MapI32", ForyType::I32, ForyType::I32))
  }
}

impl<'a> ForyDecode<'a> for MapI32 {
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
