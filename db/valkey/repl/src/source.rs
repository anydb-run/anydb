use crate::error::{Error, Result};

/// Width of a Valkey replication identifier.
pub const REPL_ID_LEN: usize = 40;
/// Durable Valkey `(replid, offset)` checkpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplPos {
  /// Replication identifier.
  pub repl_id: [u8; REPL_ID_LEN],
  /// Stream offset inside the identifier.
  pub offset: u64,
}

impl Default for ReplPos {
  #[inline]
  fn default() -> Self {
    Self {
      repl_id: [0; REPL_ID_LEN],
      offset: 0,
    }
  }
}

impl ReplPos {
  /// Builds one checkpoint.
  #[inline]
  #[must_use]
  pub const fn new(repl_id: [u8; REPL_ID_LEN], offset: u64) -> Self {
    Self { repl_id, offset }
  }

  /// Validates and builds a checkpoint from a 40-byte hexadecimal replication id.
  pub fn parse(repl_id: &[u8], offset: u64) -> Result<Self> {
    let arr: [u8; REPL_ID_LEN] = repl_id.try_into().map_err(|_| Error::ReplId)?;
    if !arr.iter().all(is_lower_hex) {
      return Err(Error::ReplId);
    }
    Ok(Self::new(arr, offset))
  }
}

fn is_lower_hex(byte: &u8) -> bool {
  matches!(byte, b'0'..=b'9' | b'a'..=b'f')
}

pub(crate) fn is_repl_id(raw: &[u8]) -> bool {
  raw.len() == REPL_ID_LEN && raw.iter().all(is_lower_hex)
}
