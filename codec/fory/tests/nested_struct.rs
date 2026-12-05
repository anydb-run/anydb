use anydb_base::{ColId, Datum, RowSlice};
use anydb_fory::{
  DecodeContext, DecodeSpec, EncodeContext, FieldDef, ForyDecode, ForyEncode, ForyType,
  ForyTypeDef, Projection, Result, TypeCatalog, TypeDef, decode_payload, decode_shared,
  encode_payload, encode_shared, type_id,
};

#[ctor::ctor(unsafe)]
fn init() {
  log_init::init();
}

fn field(tag: u32, name: &str, ty: ForyType, nullable: bool) -> FieldDef {
  FieldDef::new(ColId::new(tag), name, ty, nullable).unwrap()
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

fn leaf_schema() -> TypeDef {
  TypeDef::new(201, "Leaf", vec![field(0, "x", ForyType::I32, false)]).unwrap()
}

fn mid_schema() -> TypeDef {
  TypeDef::new(
    202,
    "Mid",
    vec![
      field(0, "leaf", ForyType::Struct(201), false),
      field(1, "tail", ForyType::I64, false),
    ],
  )
  .unwrap()
}

fn root_schema() -> TypeDef {
  TypeDef::new(
    203,
    "Root",
    vec![
      field(0, "mid", ForyType::Struct(202), false),
      field(1, "opt", ForyType::Struct(202), true),
    ],
  )
  .unwrap()
}

struct Leaf {
  x: i32,
}

impl ForyTypeDef for Leaf {
  const TYPE_ID: u32 = 201;

  fn type_def() -> Result<TypeDef> {
    Ok(leaf_schema())
  }
}

impl ForyEncode for Leaf {
  fn fory_type_id() -> u32 {
    type_id::COMPATIBLE_STRUCT
  }

  fn needs_type_info() -> bool {
    true
  }

  fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()> {
    self.x.encode(ctx)
  }
}

impl<'a> ForyDecode<'a> for Leaf {
  fn fory_type_id() -> u32 {
    type_id::COMPATIBLE_STRUCT
  }

  fn needs_type_info() -> bool {
    true
  }

  fn type_def_opt() -> Result<Option<TypeDef>> {
    Ok(Some(leaf_schema()))
  }

  fn decode(ctx: &mut DecodeContext<'a>) -> Result<Self> {
    Ok(Self {
      x: i32::decode(ctx)?,
    })
  }
}

struct Mid {
  leaf: Leaf,
  tail: i64,
}

impl ForyTypeDef for Mid {
  const TYPE_ID: u32 = 202;

  fn type_def() -> Result<TypeDef> {
    Ok(mid_schema())
  }
}

impl ForyEncode for Mid {
  fn fory_type_id() -> u32 {
    type_id::COMPATIBLE_STRUCT
  }

  fn needs_type_info() -> bool {
    true
  }

  fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()> {
    // Canonical field order puts the primitive tail before the struct leaf.
    self.tail.encode(ctx)?;
    ctx.write_struct_field(&self.leaf)
  }
}

impl<'a> ForyDecode<'a> for Mid {
  fn fory_type_id() -> u32 {
    type_id::COMPATIBLE_STRUCT
  }

  fn needs_type_info() -> bool {
    true
  }

  fn type_def_opt() -> Result<Option<TypeDef>> {
    Ok(Some(mid_schema()))
  }

  fn decode(ctx: &mut DecodeContext<'a>) -> Result<Self> {
    let tail = i64::decode(ctx)?;
    let leaf = ctx.read_struct_field::<Leaf>()?;
    Ok(Self { leaf, tail })
  }
}

struct Root {
  mid: Mid,
  opt: Option<Mid>,
}

impl ForyTypeDef for Root {
  const TYPE_ID: u32 = 203;

  fn type_def() -> Result<TypeDef> {
    Ok(root_schema())
  }
}

impl ForyEncode for Root {
  fn fory_type_id() -> u32 {
    type_id::COMPATIBLE_STRUCT
  }

  fn needs_type_info() -> bool {
    true
  }

  fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()> {
    ctx.write_struct_field(&self.mid)?;
    ctx.write_opt_struct_field(&self.opt)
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
    Ok(Some(root_schema()))
  }

  fn decode(ctx: &mut DecodeContext<'a>) -> Result<Self> {
    let mid = ctx.read_struct_field::<Mid>()?;
    let opt = ctx.read_opt_struct_field::<Mid>()?;
    Ok(Self { mid, opt })
  }
}

fn nested_catalog() -> TypeCatalog {
  let mut catalog = TypeCatalog::new();
  catalog.insert_type(leaf_schema());
  catalog.insert_type(mid_schema());
  catalog
}

/// Builds a self-describing payload whose two nested levels are row bodies.
fn nested_payload(catalog: &TypeCatalog) -> Vec<u8> {
  let leaf = leaf_schema();
  let mid = mid_schema();
  let root = root_schema();
  let mut leaf_row = RowSlice::new();
  leaf_row.push(Datum::Int4(7));
  let leaf_wire = encode_shared(&leaf_row, &leaf, catalog).unwrap();
  let mid_row = row_by_tag(&mid, &[(0, Datum::Bytea(&leaf_wire)), (1, Datum::Int8(-9))]);
  let mid_wire = encode_shared(&mid_row, &mid, catalog).unwrap();
  let root_row = row_by_tag(
    &root,
    &[(0, Datum::Bytea(&mid_wire)), (1, Datum::Bytea(&mid_wire))],
  );
  encode_payload(&root_row, &root, catalog).unwrap()
}

#[test]
fn shared_struct_body_uses_remote_type_id() {
  let mut catalog = TypeCatalog::new();
  let remote_leaf =
    TypeDef::new(700, "RemoteLeaf", vec![field(0, "x", ForyType::I32, false)]).unwrap();
  let local_leaf = TypeDef::new(
    701,
    "LocalLeaf",
    vec![
      field(0, "x", ForyType::I32, false),
      field(1, "y", ForyType::I32, false),
    ],
  )
  .unwrap();
  catalog.insert_type(remote_leaf.clone());
  catalog.insert_type(local_leaf);
  let remote = TypeDef::new(
    702,
    "RemoteRoot",
    vec![field(0, "leaf", ForyType::Struct(700), false)],
  )
  .unwrap();
  let local = TypeDef::new(
    703,
    "LocalRoot",
    vec![field(0, "leaf", ForyType::Struct(701), false)],
  )
  .unwrap();
  let mut leaf_row = RowSlice::new();
  leaf_row.push(Datum::Int4(5));
  let body = encode_shared(&leaf_row, &remote_leaf, &catalog).unwrap();
  let mut root_row = RowSlice::new();
  root_row.push(Datum::Bytea(&body));
  let wire = encode_shared(&root_row, &remote, &catalog).unwrap();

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
  assert_eq!(decoded.get(0), Some(Datum::Bytea(&body)));
}

#[test]
fn nested_payload_decodes_with_typed_reader() {
  let catalog = nested_catalog();
  let payload = nested_payload(&catalog);

  let mut ctx = DecodeContext::new(&payload);
  let value = ctx.read_root::<Root>().unwrap();
  assert_eq!(value.mid.tail, -9);
  assert_eq!(value.mid.leaf.x, 7);
  let opt = value.opt.expect("optional struct round trips");
  assert_eq!(opt.tail, -9);
  assert_eq!(opt.leaf.x, 7);
}

#[test]
fn nested_payload_round_trips_through_dynamic_codec() {
  let catalog = nested_catalog();
  let payload = nested_payload(&catalog);
  assert_eq!(nested_payload(&catalog), payload);

  let mut numeric_li = Vec::new();
  let decoded = decode_payload(
    &payload,
    &root_schema(),
    Projection::All,
    Datum::Null,
    &mut numeric_li,
  )
  .unwrap();
  assert_eq!(decoded.len(), 2);
  for index in 0..2 {
    assert!(matches!(decoded.get(index), Some(Datum::Bytea(raw)) if !raw.is_empty()));
  }
}

#[test]
fn nested_payload_skips_deep_struct_field() {
  let catalog = nested_catalog();
  let payload = nested_payload(&catalog);

  let mut numeric_li = Vec::new();
  let projected = decode_payload(
    &payload,
    &root_schema(),
    Projection::TagList(&[ColId::new(1)]),
    Datum::Null,
    &mut numeric_li,
  )
  .unwrap();
  assert_eq!(projected.len(), 1);
  assert!(matches!(projected.get(0), Some(Datum::Bytea(raw)) if !raw.is_empty()));
}
