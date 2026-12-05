//! Pure Rust serialization traits and the self-describing encode/decode
//! context shared by generated models and the dynamic row codec.

mod collection;
mod context;
mod scalar;

pub use context::{DecodeContext, EncodeContext};

use crate::{
  error::{Error, Result},
  schema::TypeDef,
};

/// Largest accepted element count in one list or map.
pub(crate) const MAX_CONTAINER_ITEM: usize = 1 << 24;
/// Largest run of zero-byte items accepted before an element budget failure.
pub(crate) const MAX_UNBACKED_ITEM: usize = 1 << 16;
/// Initial list capacity is capped so a crafted length never preallocates.
pub(crate) const LIST_CAPACITY_MAX: usize = 4096;

/// A value that writes its own Fory body.
pub trait ForyEncode {
  /// Wire type id written into field metadata.
  fn fory_type_id() -> u32;

  /// Whether a collection owner must write this value's type metadata once.
  #[inline]
  fn needs_type_info() -> bool {
    false
  }

  /// Whether this value is an optional wrapper.
  #[inline]
  fn is_option() -> bool {
    false
  }

  /// Whether this value is a null optional.
  #[inline]
  fn is_none(&self) -> bool {
    false
  }

  /// Static TypeDef for a collection element that needs inline metadata.
  #[inline]
  fn type_def_opt() -> Result<Option<TypeDef>> {
    Ok(None)
  }

  /// Writes the value body.
  fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()>;

  /// Writes an element body, optionally including a null flag.
  #[inline]
  fn encode_nullable(&self, ctx: &mut EncodeContext<'_>, nullable: bool) -> Result<()> {
    let _ = nullable;
    self.encode(ctx)
  }
}

/// A value that reads its own Fory body.
pub trait ForyDecode<'a>: Sized {
  /// Wire type id this decoder accepts in inline collection metadata.
  fn fory_type_id() -> u32;

  /// Whether a collection owner must carry this value's type metadata.
  #[inline]
  fn needs_type_info() -> bool {
    false
  }

  /// Static TypeDef used to validate inline collection metadata.
  #[inline]
  fn type_def_opt() -> Result<Option<TypeDef>> {
    Ok(None)
  }

  /// Whether this value is an optional wrapper.
  #[inline]
  fn is_option() -> bool {
    false
  }

  /// Reads one value body.
  fn decode(ctx: &mut DecodeContext<'a>) -> Result<Self>;

  /// Reads an element body, optionally including a null flag.
  #[inline]
  fn decode_nullable(ctx: &mut DecodeContext<'a>, nullable: bool) -> Result<Self> {
    let _ = nullable;
    Self::decode(ctx)
  }

  /// Builds the value stored for an explicit null entry.
  #[inline]
  fn null_value() -> Result<Self> {
    Err(Error::Value("null value is unsupported"))
  }
}

/// A struct that describes its Fory TypeDef.
pub trait ForyTypeDef {
  /// Known user type id, letting a stream reuse a previous table entry.
  const TYPE_ID: u32 = u32::MAX;

  /// Static TypeDef used for the first value in a stream.
  fn type_def() -> Result<TypeDef>;
}
