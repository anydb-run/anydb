//! Valkey API v2 keyspace wrapper.
//!
//! Every logical key built by [`crate::key`] stays inside the dedicated
//! `<prefix>_valkey` keyspace; this type injects and strips the TiKV API v2
//! prefix exactly once.

use anydb_base::KeyspaceId;
use anydb_kv::KeyspaceCodec;

use crate::Result;

/// Physical keyspace view of the Valkey engine plane.
#[derive(Debug, Clone)]
pub struct ValkeyKeyspace {
  codec: KeyspaceCodec,
}

impl ValkeyKeyspace {
  /// Binds one TiKV API v2 keyspace and its display name.
  #[inline]
  #[must_use]
  pub fn new(id: KeyspaceId, name: &str) -> Self {
    Self {
      codec: KeyspaceCodec::new(id, name),
    }
  }

  /// Underlying keyspace codec.
  #[inline]
  #[must_use]
  pub const fn codec(&self) -> &KeyspaceCodec {
    &self.codec
  }

  /// Prefixes a logical key with the API v2 keyspace marker.
  #[inline]
  #[must_use]
  pub fn pack(&self, logical: &[u8]) -> Vec<u8> {
    self.codec.pack_key(logical)
  }

  /// Removes the API v2 prefix from a physical key.
  pub fn strip<'a>(&self, physical: &'a [u8]) -> Result<&'a [u8]> {
    Ok(self.codec.strip_key(physical)?)
  }

  /// Exclusive end key of the keyspace.
  #[inline]
  #[must_use]
  pub fn end_key(&self) -> &[u8] {
    self.codec.end_key()
  }
}
