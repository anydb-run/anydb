//! Valkey API v2 keyspace wrapper and non-bypassable namespace guard.
//!
//! Every logical key built by [`crate::key`] stays inside the dedicated
//! `<prefix>_valkey` keyspace; this type injects and strips the TiKV API v2
//! prefix exactly once. The guard rejects the reserved tenant, foreign
//! databases, other SQL `SYS_*` prefixes and any range that leaves the
//! `v{tid}{did}` or `SYS_VALKEY_GC` namespace before a request is built.

use core::mem::size_of;

use anydb_base::{KeyspaceId, TenantId};
use anydb_kv::KeyspaceCodec;
use zerocopy::{FromBytes, IntoBytes, byteorder::big_endian::U64};

use crate::{
  Error, Result,
  gc_stamp::{SYS_VALKEY_DROP_TS, SYS_VALKEY_DROP_TS_END},
  key::{
    ByteRange, KEYSPACE_HEAD_LEN, KeyspaceHead, SYS_VALKEY_DB_DIR, SYS_VALKEY_DB_DIR_END,
    SYS_VALKEY_DB_MAP, SYS_VALKEY_DB_MAP_END, SYS_VALKEY_FUNC, SYS_VALKEY_FUNC_END, SYS_VALKEY_GC,
    SYS_VALKEY_GC_END, SYS_VALKEY_PREFIX_LI, SYS_VALKEY_PUBSUB, SYS_VALKEY_PUBSUB_END,
    SYS_VALKEY_SCRIPT, SYS_VALKEY_SCRIPT_END, TenantDbHead, db_end, gc_queue_end, gc_queue_prefix,
    version_end, version_start,
  },
  phys_db::PhysDb,
  system_key::{DbMapKey, FuncKeyHead, PubSubKeyHead, ScriptKeyHead, TenantKeyHead},
};

/// Inclusive reserved prefix and its exclusive end.
type SystemRange = (&'static [u8], &'static [u8]);

/// Maps one system key onto its reserved prefix and exclusive end.
fn system_prefix_of(logical: &[u8]) -> Option<SystemRange> {
  let pair_li = [
    (SYS_VALKEY_GC, SYS_VALKEY_GC_END),
    (SYS_VALKEY_DROP_TS, SYS_VALKEY_DROP_TS_END),
    (SYS_VALKEY_SCRIPT, SYS_VALKEY_SCRIPT_END),
    (SYS_VALKEY_FUNC, SYS_VALKEY_FUNC_END),
    (SYS_VALKEY_PUBSUB, SYS_VALKEY_PUBSUB_END),
    (SYS_VALKEY_DB_MAP, SYS_VALKEY_DB_MAP_END),
    (SYS_VALKEY_DB_DIR, SYS_VALKEY_DB_DIR_END),
  ];
  pair_li
    .into_iter()
    .find(|(prefix, _)| logical.starts_with(prefix))
}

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

  /// Stack-resident `v{tid}{space}{did}` prefix of one database namespace.
  #[inline]
  #[must_use]
  pub fn keyspace_head(tenant_id: TenantId, phys: PhysDb) -> [u8; KEYSPACE_HEAD_LEN] {
    let mut out = [0_u8; KEYSPACE_HEAD_LEN];
    out.copy_from_slice(KeyspaceHead::new(tenant_id, phys).as_bytes());
    out
  }

  /// Accepts only a key of one `v{tid}{space}{did}` database namespace.
  ///
  /// A logical user key can never start with a reserved `SYS_VALKEY_*` prefix;
  /// checking it here stops a client key from ever aliasing cluster metadata.
  pub fn guard_user_key(&self, tenant_id: TenantId, phys: PhysDb, logical: &[u8]) -> Result<()> {
    self.validate_tenant(tenant_id)?;
    if SYS_VALKEY_PREFIX_LI
      .iter()
      .any(|prefix| logical.starts_with(prefix))
    {
      return Err(Error::Namespace);
    }
    let head = Self::keyspace_head(tenant_id, phys);
    if logical.starts_with(&head) {
      Ok(())
    } else {
      Err(Error::Namespace)
    }
  }

  /// Accepts only a key below one reserved tenant system prefix.
  ///
  /// The fixed head of every system layout carries the owning tenant, so a key
  /// of another tenant is rejected even when its prefix is reserved.
  pub fn guard_system_key(&self, tenant_id: TenantId, logical: &[u8]) -> Result<SystemRange> {
    self.validate_tenant(tenant_id)?;
    let (prefix, end) = system_prefix_of(logical).ok_or(Error::Namespace)?;
    let raw = logical.get(prefix.len()..).ok_or(Error::Namespace)?;
    let owner = (if prefix == SYS_VALKEY_GC || prefix == SYS_VALKEY_DROP_TS {
      TenantDbHead::ref_from_prefix(raw)
        .map(|(head, _)| head.tenant_id.get())
        .ok()
    } else if prefix == SYS_VALKEY_SCRIPT {
      ScriptKeyHead::ref_from_prefix(raw)
        .map(|(head, _)| head.tenant_id.get())
        .ok()
    } else if prefix == SYS_VALKEY_FUNC {
      FuncKeyHead::ref_from_prefix(raw)
        .map(|(head, _)| head.tenant_id.get())
        .ok()
    } else if prefix == SYS_VALKEY_PUBSUB {
      PubSubKeyHead::ref_from_prefix(raw)
        .map(|(head, _)| head.tenant_id.get())
        .ok()
    } else {
      // The directory epoch key is the tenant head alone, while every logical
      // map key starts with the same head followed by the logical identifier,
      // so the common tenant head decodes both layouts.
      TenantKeyHead::ref_from_prefix(raw)
        .map(|(head, _)| head.tenant_id.get())
        .ok()
    })
    .ok_or(Error::Namespace)?;
    if owner != tenant_id.get() {
      return Err(Error::Namespace);
    }
    Ok((prefix, end))
  }

  /// Accepts only a half-open range inside one tenant's reserved system prefix.
  ///
  /// The fixed head of every system layout carries the owning tenant, so a
  /// range must stay between `prefix || tenant_id` and
  /// `prefix || (tenant_id + 1)`. Without that inner bound a range rooted at one
  /// tenant could scan another tenant's rows sharing the same reserved prefix.
  pub fn guard_system_range(
    &self,
    tenant_id: TenantId,
    prefix: &[u8],
    begin: &[u8],
    end: &[u8],
  ) -> Result<()> {
    self.validate_tenant(tenant_id)?;
    let Some((reserved, reserved_end)) = system_prefix_of(prefix) else {
      return Err(Error::Namespace);
    };
    if reserved != prefix {
      return Err(Error::Namespace);
    }
    let head = TenantKeyHead {
      tenant_id: U64::new(tenant_id.get()),
    };
    let mut tenant_begin = prefix.to_vec();
    tenant_begin.extend_from_slice(head.as_bytes());
    let tenant_end = if tenant_id.get() == u64::MAX {
      reserved_end.to_vec()
    } else {
      let bound = TenantKeyHead {
        tenant_id: U64::new(tenant_id.get() + 1),
      };
      let mut out = prefix.to_vec();
      out.extend_from_slice(bound.as_bytes());
      out
    };
    if begin < tenant_begin.as_slice() || begin >= end || end > tenant_end.as_slice() {
      return Err(Error::Namespace);
    }
    Ok(())
  }

  /// Validates one script cache key of the bound tenant.
  pub fn guard_script_key(&self, tenant_id: TenantId, logical: &[u8]) -> Result<()> {
    self.validate_tenant(tenant_id)?;
    let raw = logical
      .strip_prefix(SYS_VALKEY_SCRIPT)
      .ok_or(Error::Namespace)?;
    let (head, _) = ScriptKeyHead::ref_from_prefix(raw).map_err(|_| Error::Namespace)?;
    if head.tenant_id.get() != tenant_id.get() {
      return Err(Error::Namespace);
    }
    Ok(())
  }

  /// Validates one function library key of the bound tenant.
  pub fn guard_func_key(&self, tenant_id: TenantId, logical: &[u8]) -> Result<()> {
    self.validate_tenant(tenant_id)?;
    let raw = logical
      .strip_prefix(SYS_VALKEY_FUNC)
      .ok_or(Error::Namespace)?;
    let (head, _) = FuncKeyHead::ref_from_prefix(raw).map_err(|_| Error::Namespace)?;
    if head.tenant_id.get() != tenant_id.get() {
      return Err(Error::Namespace);
    }
    Ok(())
  }

  /// Validates one pub/sub registry key of the bound tenant.
  pub fn guard_pubsub_key(&self, tenant_id: TenantId, logical: &[u8]) -> Result<()> {
    self.validate_tenant(tenant_id)?;
    let raw = logical
      .strip_prefix(SYS_VALKEY_PUBSUB)
      .ok_or(Error::Namespace)?;
    let (head, _) = PubSubKeyHead::ref_from_prefix(raw).map_err(|_| Error::Namespace)?;
    if head.tenant_id.get() != tenant_id.get() {
      return Err(Error::Namespace);
    }
    Ok(())
  }

  /// Validates one logical-to-physical database map key of the bound tenant.
  pub fn guard_db_map_key(&self, tenant_id: TenantId, logical: &[u8]) -> Result<()> {
    self.validate_tenant(tenant_id)?;
    let raw = logical
      .strip_prefix(SYS_VALKEY_DB_MAP)
      .ok_or(Error::Namespace)?;
    let (head, _) = DbMapKey::ref_from_prefix(raw).map_err(|_| Error::Namespace)?;
    if raw.len() != size_of::<DbMapKey>() || head.tenant_id.get() != tenant_id.get() {
      return Err(Error::Namespace);
    }
    Ok(())
  }

  /// Accepts only a half-open range fully contained in one database namespace.
  pub fn guard_user_range(
    &self,
    tenant_id: TenantId,
    phys: PhysDb,
    begin: &[u8],
    end: &[u8],
  ) -> Result<()> {
    self.validate_tenant(tenant_id)?;
    let head = Self::keyspace_head(tenant_id, phys);
    let bound = db_end(tenant_id, phys);
    if begin.starts_with(&head)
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
  pub fn guard_gc_key(&self, tenant_id: TenantId, phys: PhysDb, logical: &[u8]) -> Result<()> {
    self.validate_tenant(tenant_id)?;
    let prefix = gc_queue_prefix(tenant_id, phys);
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
    phys: PhysDb,
    begin: &[u8],
    end: &[u8],
  ) -> Result<()> {
    self.validate_tenant(tenant_id)?;
    let prefix = gc_queue_prefix(tenant_id, phys);
    let bound = gc_queue_end(tenant_id, phys);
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
    phys: PhysDb,
    version: u64,
  ) -> Result<ByteRange> {
    let begin = version_start(tenant_id, phys, version);
    let end = version_end(tenant_id, phys, version);
    self.guard_user_range(tenant_id, phys, &begin, &end)?;
    Ok((begin, end))
  }
}
