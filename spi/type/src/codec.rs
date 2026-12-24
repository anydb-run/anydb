//! Pure row codec contract.

use crate::{
  error::TypeResult,
  id::ColId,
  row::{ColSchema, DecodedRow, RowRef, RowScratch},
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
