//! Object-level catalog entries.

use anydb_base::{DatabaseId, SchemaId, TenantId};
use hipstr::LocalHipStr;

use crate::{
  codec,
  error::Result,
  key::{
    SYS_META_ENUM, SYS_META_EXT, SYS_META_POLICY, SYS_META_PUB, SYS_META_SEQ, SYS_META_SUB,
    SYS_META_TRIGGER, SYS_META_VIEW,
  },
  model::key::TableKey,
};

/// Object-level catalog table served by the shared four-level key layout.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetaKind {
  /// Views and materialized views.
  View,
  /// Sequences.
  Sequence,
  /// User-defined enum and composite types.
  Enum,
  /// Row-level security policies.
  Policy,
  /// User triggers.
  Trigger,
  /// Logical replication publications.
  Publication,
  /// Logical replication subscriptions.
  Subscription,
  /// Installed extensions.
  Extension,
}

impl MetaKind {
  /// Physical table id of this object kind.
  #[inline]
  pub const fn table_id(self) -> i64 {
    match self {
      Self::View => SYS_META_VIEW,
      Self::Sequence => SYS_META_SEQ,
      Self::Enum => SYS_META_ENUM,
      Self::Policy => SYS_META_POLICY,
      Self::Trigger => SYS_META_TRIGGER,
      Self::Publication => SYS_META_PUB,
      Self::Subscription => SYS_META_SUB,
      Self::Extension => SYS_META_EXT,
    }
  }

  /// Resolves one object kind from its physical table id.
  #[inline]
  pub const fn from_table_id(table_id: i64) -> Option<Self> {
    match table_id {
      SYS_META_VIEW => Some(Self::View),
      SYS_META_SEQ => Some(Self::Sequence),
      SYS_META_ENUM => Some(Self::Enum),
      SYS_META_POLICY => Some(Self::Policy),
      SYS_META_TRIGGER => Some(Self::Trigger),
      SYS_META_PUB => Some(Self::Publication),
      SYS_META_SUB => Some(Self::Subscription),
      SYS_META_EXT => Some(Self::Extension),
      _ => None,
    }
  }
}

/// Four-level identity of one object-level metadata row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MetaObjectKey {
  /// Object kind and its physical table.
  pub kind: MetaKind,
  /// Tenant owning the object.
  pub tenant_id: TenantId,
  /// Database owning the object.
  pub db_id: DatabaseId,
  /// Schema owning the object.
  pub schema_id: SchemaId,
  /// Object identifier inside the schema.
  pub object_id: u64,
}

impl MetaObjectKey {
  /// Builds one object identity.
  #[inline]
  pub const fn new(
    kind: MetaKind,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    object_id: u64,
  ) -> Self {
    Self {
      kind,
      tenant_id,
      db_id,
      schema_id,
      object_id,
    }
  }
}

/// One object-level metadata row with an opaque kind-specific payload.
///
/// The shared prefix keeps every object table point-addressable by its
/// four-level identity, while the payload stays owned by the subsystem that
/// interprets it. There is exactly one canonical value layout.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetaObject {
  /// Tenant owning the object.
  pub tenant_id: TenantId,
  /// Database owning the object.
  pub db_id: DatabaseId,
  /// Schema owning the object.
  pub schema_id: SchemaId,
  /// Object identifier inside the schema.
  pub object_id: u64,
  /// Unqualified object name.
  pub name: LocalHipStr<'static>,
  /// PostgreSQL OID, or zero for a non-PG object.
  pub pg_oid: u32,
  /// Monotonic revision of this row.
  pub version: u64,
  /// Kind-specific encoded descriptor.
  pub payload: Vec<u8>,
}

impl MetaObject {
  /// Encodes the canonical single-version value.
  pub fn encode(&self) -> Result<Vec<u8>> {
    codec::encode_meta_object(self)
  }

  /// Decodes the canonical single-version value.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    codec::decode_meta_object(raw)
  }

  /// Four-level identity of this object.
  #[inline]
  pub fn table_key(&self) -> TableKey {
    TableKey {
      tenant_id: self.tenant_id.get(),
      db_id: self.db_id.get(),
      schema_id: self.schema_id.get(),
      table_id: self.object_id,
    }
  }
}
