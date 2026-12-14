//! Catalog wire adapter over the shared base codec.
//!
//! The byte layout is owned by `anydb_base::wire`; this module only adapts the
//! few catalog spellings (`Reader::text`, owned optional byte strings) and keeps
//! the `TimeoutCeiling` field order used by persisted metadata values. Envelope
//! types are re-exported unchanged, so a catalog value and a shared protocol
//! value never grow two incompatible envelope implementations.

use core::ops::{Deref, DerefMut};

pub use anydb_base::{
  ENVELOPE_HEADER_LEN, EnvelopeReader, EnvelopeWriter, TLV_CRITICAL, TLV_HEADER_LEN, TLV_TAG_MASK,
  Tlv, tlv_critical, tlv_id, tlv_is_critical,
};
use anydb_base::{TimeoutCeiling, WireReader, WireWriter};
use hipstr::LocalHipStr;

use crate::error::Result;

/// Append-only writer reused from the shared base codec.
pub type Writer = WireWriter;

/// Bounds-checked reader with the catalog string and optional-byte helpers.
#[derive(Debug, Clone, Copy)]
pub struct Reader<'a>(WireReader<'a>);

impl<'a> Reader<'a> {
  /// Creates a reader over `data`.
  #[inline]
  pub const fn new(data: &'a [u8]) -> Self {
    Self(WireReader::new(data))
  }

  /// Wraps a shared base reader so envelope core bodies keep the catalog
  /// string and optional-byte spellings.
  #[inline]
  pub const fn from_wire(reader: WireReader<'a>) -> Self {
    Self(reader)
  }

  /// Reads a length-prefixed UTF-8 string into an owned local string.
  pub fn text(&mut self) -> Result<LocalHipStr<'static>> {
    Ok(LocalHipStr::from(self.0.str_ref()?))
  }

  /// Reads an optional length-prefixed byte string into an owned vector.
  ///
  /// The shared reader borrows the payload; persisted catalog descriptors own
  /// their expression and predicate bytes, so the adapter copies them once.
  pub fn opt_raw(&mut self) -> Result<Option<Vec<u8>>> {
    Ok(self.0.opt_raw()?.map(<[u8]>::to_vec))
  }
}

impl<'a> Deref for Reader<'a> {
  type Target = WireReader<'a>;

  #[inline]
  fn deref(&self) -> &Self::Target {
    &self.0
  }
}

impl DerefMut for Reader<'_> {
  #[inline]
  fn deref_mut(&mut self) -> &mut Self::Target {
    &mut self.0
  }
}

/// Appends one timeout ceiling in the persisted catalog field order.
pub fn encode_timeout_ceiling(w: &mut Writer, ceiling: TimeoutCeiling) {
  w.u64(ceiling.statement_ms);
  w.u64(ceiling.transaction_ms);
  w.u64(ceiling.idle_in_txn_ms);
  w.u64(ceiling.lock_ms);
  w.u64(ceiling.idle_session_ms);
  w.u64(ceiling.lock_ttl_cap_ms);
}

/// Decodes one timeout ceiling in the persisted catalog field order.
pub fn decode_timeout_ceiling(r: &mut Reader<'_>) -> Result<TimeoutCeiling> {
  Ok(TimeoutCeiling {
    statement_ms: r.u64()?,
    transaction_ms: r.u64()?,
    idle_in_txn_ms: r.u64()?,
    lock_ms: r.u64()?,
    idle_session_ms: r.u64()?,
    lock_ttl_cap_ms: r.u64()?,
  })
}
