use std::collections::BTreeMap;

use anydb_fory::{
  DecodeContext, EncodeContext, Error, FieldDef, ForyDecode, ForyEncode, ForyType, ForyTypeDef,
  Result, TypeDef, type_id,
};

fn tag_field(tag: i32, name: &str, ty: ForyType, nullable: bool) -> FieldDef {
  FieldDef {
    tag,
    name: name.to_owned(),
    ty,
    nullable,
  }
}

fn named_field(name: &str, ty: ForyType, nullable: bool) -> FieldDef {
  FieldDef {
    tag: -1,
    name: name.to_owned(),
    ty,
    nullable,
  }
}

fn encode_root<T: ForyEncode + ForyTypeDef>(value: &T) -> Vec<u8> {
  let mut out = Vec::new();
  EncodeContext::new(&mut out).write_root(value).unwrap();
  out
}

fn decode_root<T: for<'a> ForyDecode<'a> + ForyTypeDef>(raw: &[u8]) -> Result<T> {
  DecodeContext::new(raw).read_root::<T>()
}

fn encode_value<T: ForyEncode>(value: &T) -> Vec<u8> {
  let mut out = Vec::new();
  value.encode(&mut EncodeContext::new(&mut out)).unwrap();
  out
}

fn decode_value<T: for<'a> ForyDecode<'a>>(raw: &[u8]) -> Result<T> {
  T::decode(&mut DecodeContext::new(raw))
}

/// Generates a one-field struct decoder whose body decodes `$value`.
macro_rules! decode_wrapper {
  ($ty:ident, $type_id:expr, $name:expr, $fory_ty:expr, $value:ty) => {
    impl ForyTypeDef for $ty {
      fn type_def() -> Result<TypeDef> {
        TypeDef::new($type_id, $name, vec![tag_field(0, "v", $fory_ty, false)])
      }
    }

    impl<'a> ForyDecode<'a> for $ty {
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
        let _ = <$value as ForyDecode<'a>>::decode(ctx)?;
        Ok(Self)
      }
    }
  };
}

/// Generates a one-field struct encoder that writes its wrapped value.
macro_rules! encode_wrapper {
  ($ty:ident, $type_id:expr, $name:expr, $fory_ty:expr) => {
    impl ForyTypeDef for $ty {
      fn type_def() -> Result<TypeDef> {
        TypeDef::new($type_id, $name, vec![tag_field(0, "v", $fory_ty, false)])
      }
    }

    impl ForyEncode for $ty {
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
        self.0.encode(ctx)
      }
    }
  };
}

struct NullableValue(Option<i32>);

impl ForyTypeDef for NullableValue {
  fn type_def() -> Result<TypeDef> {
    TypeDef::new(
      700,
      "Nullability",
      vec![tag_field(0, "v", ForyType::I32, true)],
    )
  }
}

impl ForyEncode for NullableValue {
  fn fory_type_id() -> u32 {
    type_id::COMPATIBLE_STRUCT
  }

  fn needs_type_info() -> bool {
    true
  }

  fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()> {
    self.0.encode(ctx)
  }
}

struct NonNullInt;
decode_wrapper!(NonNullInt, 700, "Nullability", ForyType::I32, i32);

struct NamedA;
struct NamedB;

impl ForyTypeDef for NamedA {
  fn type_def() -> Result<TypeDef> {
    TypeDef::new(
      u32::MAX,
      "com.example.A",
      vec![tag_field(0, "v", ForyType::I32, false)],
    )
  }
}

impl ForyEncode for NamedA {
  fn fory_type_id() -> u32 {
    type_id::COMPATIBLE_STRUCT
  }

  fn needs_type_info() -> bool {
    true
  }

  fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()> {
    5i32.encode(ctx)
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

impl ForyTypeDef for NamedB {
  fn type_def() -> Result<TypeDef> {
    TypeDef::new(
      u32::MAX,
      "com.example.B",
      vec![tag_field(0, "v", ForyType::I32, false)],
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

macro_rules! named_value {
  ($ty:ident, $field:expr) => {
    impl ForyTypeDef for $ty {
      fn type_def() -> Result<TypeDef> {
        Ok(TypeDef::new(u32::MAX, "NamedFields", vec![$field]).unwrap())
      }
    }

    impl ForyEncode for $ty {
      fn fory_type_id() -> u32 {
        type_id::COMPATIBLE_STRUCT
      }

      fn needs_type_info() -> bool {
        true
      }

      fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()> {
        5i32.encode(ctx)
      }
    }

    impl<'a> ForyDecode<'a> for $ty {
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
  };
}

struct NamedAlpha;
struct NamedBeta;
named_value!(NamedAlpha, named_field("alpha", ForyType::I32, false));
named_value!(NamedBeta, named_field("beta", ForyType::I32, false));

struct MixedNamed;

impl ForyTypeDef for MixedNamed {
  fn type_def() -> Result<TypeDef> {
    TypeDef::new(
      701,
      "Mixed",
      vec![named_field("alpha", ForyType::I32, false)],
    )
  }
}

impl ForyEncode for MixedNamed {
  fn fory_type_id() -> u32 {
    type_id::COMPATIBLE_STRUCT
  }

  fn needs_type_info() -> bool {
    true
  }

  fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()> {
    5i32.encode(ctx)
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

struct MixedSame;
struct MixedOther;
struct VecI8;
struct VecI32;
struct MapI32;

impl ForyTypeDef for MixedSame {
  fn type_def() -> Result<TypeDef> {
    TypeDef::new(
      999,
      "Mixed",
      vec![named_field("alpha", ForyType::I32, false)],
    )
  }
}

impl<'a> ForyDecode<'a> for MixedSame {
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

impl ForyTypeDef for MixedOther {
  fn type_def() -> Result<TypeDef> {
    TypeDef::new(
      701,
      "Other",
      vec![named_field("alpha", ForyType::I32, false)],
    )
  }
}

impl<'a> ForyDecode<'a> for MixedOther {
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

decode_wrapper!(
  VecI8,
  710,
  "VecI8",
  ForyType::List(Box::new(ForyType::I8)),
  Vec<i8>
);
decode_wrapper!(
  VecI32,
  710,
  "VecI32",
  ForyType::List(Box::new(ForyType::I32)),
  Vec<i32>
);
decode_wrapper!(
  MapI32,
  711,
  "MapI32",
  ForyType::Map(Box::new(ForyType::I32), Box::new(ForyType::I32)),
  BTreeMap<i32, i32>
);

struct RemoteVecU8(Vec<u8>);
struct RemoteOptional(Vec<Option<i32>>);
struct RemoteMap(BTreeMap<u32, u32>);
struct RemoteText(Vec<String>);

encode_wrapper!(
  RemoteVecU8,
  710,
  "RemoteU8",
  ForyType::List(Box::new(ForyType::U8))
);
encode_wrapper!(
  RemoteOptional,
  710,
  "RemoteOptional",
  ForyType::List(Box::new(ForyType::Optional(Box::new(ForyType::I32))))
);
encode_wrapper!(
  RemoteMap,
  711,
  "RemoteMap",
  ForyType::Map(Box::new(ForyType::U32), Box::new(ForyType::U32))
);
encode_wrapper!(
  RemoteText,
  710,
  "RemoteText",
  ForyType::List(Box::new(ForyType::Text))
);

struct TargetStruct;
struct WrongStruct;

impl ForyTypeDef for TargetStruct {
  fn type_def() -> Result<TypeDef> {
    TypeDef::new(720, "Target", vec![tag_field(0, "v", ForyType::I32, false)])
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
    TypeDef::new(721, "Wrong", vec![tag_field(0, "v", ForyType::I64, false)])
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

#[test]
fn nullable_mismatch_is_rejected() {
  let raw = encode_root(&NullableValue(Some(5)));
  assert!(decode_root::<NonNullInt>(&raw).is_err());
}

#[test]
fn named_type_requires_the_declared_name() {
  let raw = encode_root(&NamedA);
  assert!(decode_root::<NamedA>(&raw).is_ok());
  assert!(decode_root::<NamedB>(&raw).is_err());
}

#[test]
fn named_field_requires_the_declared_snake_name() {
  let raw = encode_root(&NamedAlpha);
  assert!(decode_root::<NamedAlpha>(&raw).is_ok());
  assert!(decode_root::<NamedBeta>(&raw).is_err());
}

#[test]
fn numeric_id_with_name_field_registers_by_name() {
  let raw = encode_root(&MixedNamed);
  assert!(decode_root::<MixedSame>(&raw).is_ok());
  assert!(decode_root::<MixedOther>(&raw).is_err());
  assert!(decode_root::<MixedNamed>(&raw).is_ok());
}

#[test]
fn list_element_signedness_mismatch_is_rejected() {
  let raw = encode_root(&RemoteVecU8(vec![1]));
  assert!(matches!(
    decode_root::<VecI8>(&raw),
    Err(Error::Corrupt("wire field type does not match"))
  ));
}

#[test]
fn list_optional_element_mismatch_is_rejected() {
  let raw = encode_root(&RemoteOptional(vec![Some(7)]));
  assert!(matches!(
    decode_root::<VecI32>(&raw),
    Err(Error::Corrupt("wire field nullability does not match"))
  ));
}

#[test]
fn map_key_type_mismatch_is_rejected() {
  let raw = encode_root(&RemoteMap(BTreeMap::from([(1u32, 2u32)])));
  assert!(matches!(
    decode_root::<MapI32>(&raw),
    Err(Error::Corrupt("wire field type does not match"))
  ));
}

#[test]
fn empty_list_element_mismatch_is_rejected() {
  let raw = encode_root(&RemoteText(Vec::new()));
  assert!(matches!(
    decode_root::<VecI32>(&raw),
    Err(Error::Corrupt("wire field type does not match"))
  ));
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
  // Mark the header as declaring the element type without inline metadata.
  raw[1] |= 0b100;
  assert!(matches!(
    decode_value::<Vec<TargetStruct>>(&raw),
    Err(Error::Corrupt(
      "collection element type metadata is required"
    ))
  ));
}

#[test]
fn scalar_element_with_inline_binary_metadata_is_rejected() {
  // Same-type header followed by an inline BINARY element type.
  let raw = [0x01, 0b1000, type_id::BINARY as u8];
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
    vec![named_field("", ForyType::I32, false)],
  );
  assert!(matches!(
    result,
    Err(Error::Schema("name-identified field must have a name"))
  ));
}

#[test]
fn numeric_id_with_named_field_requires_a_type_name() {
  for name in ["", ".", "ns."] {
    let result = TypeDef::new(731, name, vec![named_field("v", ForyType::I32, false)]);
    assert!(
      matches!(
        result,
        Err(Error::Schema("name-registered type must have a name"))
      ),
      "name {name:?} must be rejected"
    );
  }
}

#[test]
fn duplicate_snake_name_is_rejected() {
  let result = TypeDef::new(
    93,
    "DuplicateSnake",
    vec![
      named_field("userID", ForyType::I32, false),
      named_field("user_id", ForyType::Text, false),
    ],
  );
  assert!(result.is_err());
}
