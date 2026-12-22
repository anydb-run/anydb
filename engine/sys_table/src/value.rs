//! Versioned `icode` record value for every system table row.

use crate::{Error, Result};

/// Explicit version tag of stored control-plane records.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
pub enum ValueVer {
  /// First versioned record layout.
  #[default]
  V1,
}

/// One secondary index entry stored with its primary row.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct IndexEntry {
  /// Secondary index definition id.
  pub id: u8,
  /// Order-preserving encoded index value.
  pub key: Vec<u8>,
}

/// Stored envelope holding the caller payload and index maintenance metadata.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct StoredValue {
  /// Explicit record version.
  pub ver: ValueVer,
  /// Caller payload bytes.
  pub payload: Vec<u8>,
  /// Secondary index entries maintained for this row.
  pub index_li: Vec<IndexEntry>,
}

/// Encodes one stored value with `icode`.
pub fn encode_stored(value: &StoredValue) -> Vec<u8> {
  icode::encode(value)
}

/// Decodes one stored value with `icode`.
pub fn decode_stored(raw: &[u8]) -> Result<StoredValue> {
  icode::decode(raw).map_err(|err| Error::Decode(err.to_string()))
}
