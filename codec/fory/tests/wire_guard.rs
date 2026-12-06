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

fn decode_value<T: for<'a> ForyDecode<'a>>(raw: &[u8]) -> Result<T> {
  T::decode(&mut DecodeContext::new(raw))
}

fn decode_root<T: for<'a> ForyDecode<'a> + ForyTypeDef>(raw: &[u8]) -> Result<T> {
  DecodeContext::new(raw).read_root::<T>()
}

struct Root;

impl ForyTypeDef for Root {
  fn type_def() -> Result<TypeDef> {
    TypeDef::new(900, "Root", vec![tag_field(0, "v", ForyType::I32, false)])
  }
}

impl<'a> ForyDecode<'a> for Root {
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

#[test]
fn latin1_string_rejects_non_ascii() {
  assert!(decode_value::<String>(&[0x04, 0xff]).is_err());
}

#[test]
fn latin1_string_accepts_ascii() {
  assert_eq!(decode_value::<String>(&[0x04, b'A']).unwrap(), "A");
}

#[test]
fn utf8_string_accepts_multibyte() {
  assert_eq!(decode_value::<String>(&[0x0a, 0xc3, 0xa9]).unwrap(), "é");
}

#[test]
fn oversized_varuint32_is_rejected() {
  assert!(decode_value::<u32>(&[0xff, 0xff, 0xff, 0xff, 0x10]).is_err());
  assert_eq!(
    decode_value::<u32>(&[0xff, 0xff, 0xff, 0xff, 0x0f]).unwrap(),
    u32::MAX
  );
}

#[test]
fn crafted_vec_length_does_not_preallocate() {
  // 1 << 24 length followed by the same-type and declared-element header.
  let wire = [0x80, 0x80, 0x80, 0x08, 0x0c];
  assert!(decode_value::<Vec<u8>>(&wire).is_err());
}

#[test]
fn root_header_rejects_non_xlang_bitmap() {
  let wire = [0x00, type_id::REF_NOT_NULL as u8];
  assert!(matches!(
    decode_root::<Root>(&wire),
    Err(Error::Corrupt("non-xlang payloads are unsupported"))
  ));
}

#[test]
fn root_header_rejects_null_root() {
  let wire = [0x01, type_id::REF_NULL as u8];
  assert!(matches!(
    decode_root::<Root>(&wire),
    Err(Error::Corrupt("root value is null"))
  ));
}

#[test]
fn numeric_type_id_rejects_the_reserved_value() {
  // COMPATIBLE_STRUCT marker, inline index zero, then a numeric type id set
  // to u32::MAX through the eight-byte TypeDef header and its length suffix.
  let wire = [
    0x01,
    type_id::REF_NOT_NULL as u8,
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
  assert!(matches!(
    decode_root::<Root>(&wire),
    Err(Error::Corrupt("numeric type id is reserved"))
  ));
}

#[test]
fn metadata_body_limit_is_enforced() {
  let mut wire = vec![
    0x01,
    type_id::REF_NOT_NULL as u8,
    type_id::COMPATIBLE_STRUCT as u8,
    0,
  ];
  let mut header = [0u8; 8];
  header[0] = 255;
  wire.extend_from_slice(&header);
  // Inline size marker 255 plus an extra length that exceeds the 1 MiB cap.
  wire.extend_from_slice(&[0x80, 0x80, 0x40]);
  assert!(decode_root::<Root>(&wire).is_err());
}

// Official Apache Fory NAMED_ENUM TypeMeta frame: type id, inline index, a
// 15-byte non-struct body carrying the UTF-8 namespace and type name.
const NAMED_ENUM_FRAME: [u8; 25] = [
  0x1a, 0x00, 0x0f, 0xa0, 0x18, 0x00, 0x8a, 0x79, 0x6a, 0x72, 0x01, 0x18, 0xe4, 0xbe, 0x8b, 0xe5,
  0xad, 0x90, 0x18, 0xe7, 0x8a, 0xb6, 0xe6, 0x80, 0x81,
];

fn root_with(frame: &[u8]) -> Vec<u8> {
  let mut wire = vec![0x01, type_id::REF_NOT_NULL as u8];
  wire.extend_from_slice(frame);
  wire
}

#[test]
fn root_type_info_rejects_named_enum_metadata() {
  // The wire id 26 names a NAMED_ENUM, which the root reader rejects.
  assert!(matches!(
    decode_root::<Root>(&root_with(&NAMED_ENUM_FRAME)),
    Err(Error::UnsupportedType(26))
  ));
}

#[test]
fn struct_type_info_requires_the_struct_body_flag() {
  let mut frame = NAMED_ENUM_FRAME;
  frame[0] = type_id::COMPATIBLE_STRUCT as u8;
  assert!(decode_root::<Root>(&root_with(&frame)).is_err());
}

#[test]
fn non_struct_type_info_rejects_the_struct_body_flag() {
  let mut wire = Vec::new();
  EncodeContext::new(&mut wire).write_root(&RootWire).unwrap();
  // Turn the struct marker into a named enum while keeping the struct body.
  wire[2] = 26;
  assert!(decode_root::<Root>(&wire).is_err());
}

struct RootWire;

impl ForyTypeDef for RootWire {
  fn type_def() -> Result<TypeDef> {
    TypeDef::new(901, "Body", vec![tag_field(0, "v", ForyType::I32, false)])
  }
}

impl ForyEncode for RootWire {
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

#[test]
fn top_level_optional_is_normalized_to_nullable() {
  let optional = TypeDef::new(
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
  let plain = TypeDef::new(
    602,
    "OptionalLiteral",
    vec![tag_field(1, "x", ForyType::I32, true)],
  )
  .unwrap();
  assert_eq!(optional, plain);

  let named_optional = TypeDef::new(
    u32::MAX,
    "OptionalNamed",
    vec![FieldDef {
      tag: -1,
      name: String::from("y"),
      ty: ForyType::Optional(Box::new(ForyType::Text)),
      nullable: false,
    }],
  )
  .unwrap();
  let named_plain = TypeDef::new(
    u32::MAX,
    "OptionalNamed",
    vec![named_field("y", ForyType::Text, true)],
  )
  .unwrap();
  assert_eq!(named_optional, named_plain);
}

struct RemoteName;

impl ForyTypeDef for RemoteName {
  fn type_def() -> Result<TypeDef> {
    TypeDef::new(
      u32::MAX,
      "Names",
      vec![named_field("userID", ForyType::I32, false)],
    )
  }
}

impl ForyEncode for RemoteName {
  fn fory_type_id() -> u32 {
    type_id::COMPATIBLE_STRUCT
  }

  fn needs_type_info() -> bool {
    true
  }

  fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()> {
    9i32.encode(ctx)
  }
}

struct LocalName;

impl ForyTypeDef for LocalName {
  fn type_def() -> Result<TypeDef> {
    TypeDef::new(
      u32::MAX,
      "Names",
      vec![named_field("user_id", ForyType::I32, false)],
    )
  }
}

impl<'a> ForyDecode<'a> for LocalName {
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

#[test]
fn acronym_name_identified_field_match() {
  let mut wire = Vec::new();
  EncodeContext::new(&mut wire)
    .write_root(&RemoteName)
    .unwrap();
  assert!(decode_root::<LocalName>(&wire).is_ok());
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
