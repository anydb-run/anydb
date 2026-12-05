use anydb_base::ColId;
use anydb_fory::{
  DecodeContext, FieldDef, ForyDecode, ForyType, ForyTypeDef, MetaRead, MetaWrite, Result, TypeDef,
  type_id,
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
