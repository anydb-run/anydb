//! Pure row, key, and tokenizer contracts.

use crate::{
  error::TypeResult,
  id::ColId,
  row::{ColSchema, DecodedRow, RowRef, RowScratch},
  value::Datum,
};

/// Schema-driven row encoder and zero-copy projected decoder.
pub trait RowCodec {
  /// Encodes `row` into `out` according to `schema`.
  fn encode_row(
    &self,
    schema: &[ColSchema],
    row: &RowRef<'_>,
    out: &mut Vec<u8>,
  ) -> TypeResult<()>;

  /// Decodes projected columns `col_li` from `bytes` into `scratch`.
  ///
  /// The returned view borrows from both `bytes` and `scratch` without
  /// allocating a per-row `Vec<Datum<'a>>`.
  fn decode_row<'a>(
    &self,
    schema: &[ColSchema],
    bytes: &'a [u8],
    col_li: &[ColId],
    scratch: &'a mut RowScratch,
  ) -> TypeResult<DecodedRow<'a>>;
}

/// Order-preserving key datum codec.
pub trait KeyCodec {
  /// Appends an order-preserving encoding of `datum` to `out`.
  fn encode_datum(&self, out: &mut Vec<u8>, datum: &Datum<'_>) -> TypeResult<()>;

  /// Decodes one datum from the front of `bytes`, advancing the slice.
  fn decode_datum<'a>(&self, bytes: &mut &'a [u8]) -> TypeResult<Datum<'a>>;

  /// Writes the exclusive upper bound for a prefix scan starting at `prefix`.
  ///
  /// Returns `false` when `prefix` has no finite successor (empty or all `0xFF`).
  fn prefix_end(&self, prefix: &[u8], out: &mut Vec<u8>) -> bool;
}

/// Single borrowed token emitted by a [`Tokenizer`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Token<'a> {
  /// Borrowed token text slice.
  pub text: &'a str,
  /// Byte offset of the token start inside the input text.
  pub offset: u32,
  /// Zero-based token position in the emitted stream.
  pub pos: u32,
}

/// Zero-allocation full-text tokenizer contract.
pub trait Tokenizer {
  /// Tokenizes `text`, appending borrowed tokens into `out`.
  fn tokenize<'a>(&self, text: &'a str, out: &mut Vec<Token<'a>>);
}
