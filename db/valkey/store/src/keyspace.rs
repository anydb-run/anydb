//! Valkey API v2 keyspace wrapper and non-bypassable namespace guard.
//!
//! Every logical key built by [`crate::key`] stays inside the dedicated
//! `<prefix>_valkey` keyspace; this type injects and strips the TiKV API v2
//! prefix exactly once. The guard rejects the reserved tenant, foreign
//! databases, other SQL `SYS_*` prefixes and any range that leaves the
//! `v{tid}{did}` or `SYS_VALKEY_GC` namespace before a request is built.

use anydb_base::{DatabaseId, KeyspaceId, TenantId};
use anydb_kv::KeyspaceCodec;

use crate::{
  Error, Result,
  key::{ByteRange, db_end, db_prefix, gc_queue_end, gc_queue_prefix, version_end, version_start},
};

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

  /// Rejects the reserved system tenant.
  #[inline]
  pub fn validate_tenant(&self, tenant_id: TenantId) -> Result<()> {
    if tenant_id.get() == 0 {
      return Err(Error::ZeroTenant);
    }
    Ok(())
  }

  /// Accepts only a key of one `v{tid}{did}` database namespace.
  pub fn guard_user_key(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    logical: &[u8],
  ) -> Result<()> {
    self.validate_tenant(tenant_id)?;
    let prefix = db_prefix(tenant_id, db_id);
    if logical.starts_with(prefix.as_slice()) {
      Ok(())
    } else {
      Err(Error::Namespace)
    }
  }

  /// Accepts only a half-open range fully contained in one database namespace.
  pub fn guard_user_range(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    begin: &[u8],
    end: &[u8],
  ) -> Result<()> {
    self.validate_tenant(tenant_id)?;
    let prefix = db_prefix(tenant_id, db_id);
    let bound = db_end(tenant_id, db_id);
    if begin.starts_with(prefix.as_slice())
      && begin < bound.as_slice()
      && begin < end
      && end <= bound.as_slice()
    {
      Ok(())
    } else {
      Err(Error::Namespace)
    }
  }

  /// Accepts only a task key of one tenant/database GC queue.
  pub fn guard_gc_key(&self, tenant_id: TenantId, db_id: DatabaseId, logical: &[u8]) -> Result<()> {
    self.validate_tenant(tenant_id)?;
    let prefix = gc_queue_prefix(tenant_id, db_id);
    if logical.len() == prefix.len() + 8 && logical.starts_with(prefix.as_slice()) {
      Ok(())
    } else {
      Err(Error::Namespace)
    }
  }

  /// Accepts only a half-open range inside one tenant/database GC queue.
  pub fn guard_gc_range(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    begin: &[u8],
    end: &[u8],
  ) -> Result<()> {
    self.validate_tenant(tenant_id)?;
    let prefix = gc_queue_prefix(tenant_id, db_id);
    let bound = gc_queue_end(tenant_id, db_id);
    if begin >= prefix.as_slice() && begin < end && end <= bound.as_slice() {
      Ok(())
    } else {
      Err(Error::Namespace)
    }
  }

  /// Validates one version interval before a GC sweep touches it.
  ///
  /// The returned bounds are logical keys; the caller must still pack them
  /// through this keyspace. A version sweep never escapes the tenant and
  /// database it was enqueued for.
  pub fn validate_version_range(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    version: u64,
  ) -> Result<ByteRange> {
    let begin = version_start(tenant_id, db_id, version);
    let end = version_end(tenant_id, db_id, version);
    self.guard_user_range(tenant_id, db_id, &begin, &end)?;
    Ok((begin, end))
  }
}
