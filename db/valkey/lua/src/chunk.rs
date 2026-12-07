//! Owned script source kept in an `hio_buf` allocation.
//!
//! The source buffer lives beside the compiled prototype so `SCRIPT LOAD` can
//! return the original chunk and `EVAL` diagnostics can quote the exact text
//! without a second heap copy per execution.

use hio::buf::LocalBuf;

/// One loaded Lua script source body.
pub struct LuaChunk {
  source: LocalBuf,
}

impl LuaChunk {
  /// Copies script bytes into a fresh buffer.
  #[inline]
  #[must_use]
  pub fn new(raw: &[u8]) -> Self {
    Self {
      source: LocalBuf::copy_from_slice(raw),
    }
  }

  /// Borrows the source bytes.
  #[inline]
  #[must_use]
  pub fn as_bytes(&self) -> &[u8] {
    self.source.as_slice()
  }

  /// Source byte length.
  #[inline]
  #[must_use]
  pub fn len(&self) -> usize {
    self.source.len()
  }

  /// Whether the script body is empty.
  #[inline]
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.source.is_empty()
  }
}
