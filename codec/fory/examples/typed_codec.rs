//! Round trip one typed struct through the Fory codec and a compression frame.

use anydb_fory::{
  DecodeContext, EncodeContext, FieldDef, ForyDecode, ForyEncode, ForyType, ForyTypeDef, Frame,
  FrameBody, Result, TypeDef, type_id,
};

struct Point {
  x: i32,
  y: i64,
}

impl ForyTypeDef for Point {
  fn type_def() -> Result<TypeDef> {
    TypeDef::new(
      1,
      "Point",
      vec![
        FieldDef {
          tag: 0,
          name: String::from("x"),
          ty: ForyType::I32,
          nullable: false,
        },
        FieldDef {
          tag: 1,
          name: String::from("y"),
          ty: ForyType::I64,
          nullable: false,
        },
      ],
    )
  }
}

impl ForyEncode for Point {
  fn fory_type_id() -> u32 {
    type_id::COMPATIBLE_STRUCT
  }

  fn needs_type_info() -> bool {
    true
  }

  fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()> {
    // Canonical order places the wider primitive before the compressed i32.
    self.y.encode(ctx)?;
    self.x.encode(ctx)
  }
}

impl<'a> ForyDecode<'a> for Point {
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
    let y = i64::decode(ctx)?;
    let x = i32::decode(ctx)?;
    Ok(Self { x, y })
  }
}

fn main() -> Result<()> {
  let point = Point { x: 3, y: -9 };
  let mut raw = Vec::new();
  EncodeContext::new(&mut raw).write_root(&point)?;

  let decoded = DecodeContext::new(&raw).read_root::<Point>()?;
  assert_eq!((decoded.x, decoded.y), (point.x, point.y));

  // Short payloads stay raw and borrow the input.
  let framed = Frame::pack_adaptive(&raw)?;
  match Frame::unpack(&framed)? {
    FrameBody::Borrowed(body) => assert_eq!(body, raw.as_slice()),
    FrameBody::Owned(body) => assert_eq!(body, raw),
  }

  // Repeated payloads compress into an owned body.
  let dense = vec![7u8; 4096];
  let framed = Frame::pack_adaptive(&dense)?;
  match Frame::unpack(&framed)? {
    FrameBody::Owned(body) => assert_eq!(body, dense),
    FrameBody::Borrowed(_) => panic!("dense payload must compress"),
  }
  Ok(())
}
