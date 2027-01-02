#![cfg_attr(docsrs, feature(doc_cfg))]
#![doc = "Columnar binary serializer: endian-stable, extensible structs.\n\nWire Contract Note (Non-Canonical Encoding): `icode` encodes adaptive representations (for example `SHORT_ZERO`/`CONST`/`SHORT_U8`/`RAW` for integer runs and adaptive `DICT`/`RAW` modes for strings). Multiple distinct byte streams can decode to the same logical value, so callers MUST NOT hash raw `icode::encode` bytes as a canonical cluster identity or deduplication digest."]

mod buffer;
mod builtin;
mod coder;
mod error;
mod fast;
mod num;
mod pack;
mod simd;
pub mod varint;

pub use buffer::Buffer;
pub use coder::{Decode, DecodeOwned, Encode};
pub use error::{Error, Result};
#[cfg(feature = "derive")]
#[cfg_attr(docsrs, doc(cfg(feature = "derive")))]
pub use icode_derive::{Decode, Encode};

/// Encodes `v` into a new `Vec<u8>`.
pub fn encode<T: Encode + ?Sized>(v: &T) -> Vec<u8> {
  let mut enc = T::Enc::default();
  let mut out = coder::Out::default();
  buffer::run_encode(&mut enc, v, &mut out);
  out.buf
}

/// Default maximum flattened element count or string byte count per length column.
pub const DEFAULT_LIMIT: usize = 1 << 24;

/// Default total decoded allocation budget in bytes (`64 MiB`).
pub const DEFAULT_MAX_ALLOC_BYTES: usize = 64 * 1024 * 1024;

/// Decodes a `T`, borrowing strings from `raw` when `T` holds `&str`.
pub fn decode<'a, T: Decode<'a>>(raw: &'a [u8]) -> Result<T> {
  decode_with_budget(raw, DEFAULT_LIMIT, DEFAULT_MAX_ALLOC_BYTES)
}

/// Overrides the per-column element limit while enforcing [`DEFAULT_MAX_ALLOC_BYTES`].
pub fn decode_with_limit<'a, T: Decode<'a>>(raw: &'a [u8], max_len: usize) -> Result<T> {
  decode_with_budget(raw, max_len, DEFAULT_MAX_ALLOC_BYTES)
}

/// Decodes a `T` with explicit per-column element limit `max_len` and byte budget `max_bytes`.
///
/// The byte budget covers logical decoded allocations, including reference counts and padding
/// for shared pointers, conservative ordered-tree node costs and minimum heap block bounds for
/// short owned buffers. Process RSS may differ.
pub fn decode_with_budget<'a, T: Decode<'a>>(
  raw: &'a [u8],
  max_len: usize,
  max_bytes: usize,
) -> Result<T> {
  buffer::run_decode(&mut T::Dec::default(), raw, max_len, max_bytes)
}

/// Items used by derive macro expansions. Not public API.
#[doc(hidden)]
pub mod __private {
  pub use crate::{
    Result,
    builtin::{EXTENSIBLE_OTHER_TAG, VarDec, VarEnc, never},
    coder::{Decode, Decoder, Encode, Encoder, In, Out},
    fast::{ColView, FastVec},
    pack::float::FloatDec,
  };
}
