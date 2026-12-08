//! Stateless key layout of one `(tenant, database)` Valkey Search scope.
//!
//! Every persisted row carries the tenant and database identifiers, so two
//! stateless compute nodes that share one TiKV cluster resolve the same rows
//! without any resident registry. Logical keys stay relative to the API v2
//! keyspace; the backend injects the physical `x{keyspace}` prefix.

use anydb_base::{DatabaseId, TenantId};
use anydb_valkey_store::{SubTag, ValkeyKeyspace, sub_key};

use crate::codec::put_bytes;

/// Root tag of the Valkey Search row family.
const ROOT_TAG: u8 = b'S';
/// Index definition row.
const RECORD_TAG: u8 = b'I';
/// Alias row and scan prefix.
const ALIAS_TAG: u8 = b'A';
/// Document payload row.
const DOC_TAG: u8 = b'D';
/// Document key to internal node mapping.
const KEY_TAG: u8 = b'K';
/// Stable document number to internal node mapping.
const ID_TAG: u8 = b'N';
/// Index-wide statistics row.
const STATS_TAG: u8 = b'S';
/// Per-field statistics row.
const FIELD_STATS_TAG: u8 = b'F';
/// Numeric ordering row.
const NUMERIC_TAG: u8 = b'B';
/// Tag inverted posting row.
const TAG_TAG: u8 = b'T';
/// Cursor state row.
const CURSOR_TAG: u8 = b'C';

/// Tenant, database and container version owning one search row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RowScope {
  /// Tenant id.
  pub tenant_id: TenantId,
  /// Database id.
  pub db_id: DatabaseId,
  /// Container version.
  pub version: u64,
}

impl RowScope {
  /// Builds one row scope.
  #[inline]
  #[must_use]
  pub const fn new(tenant_id: TenantId, db_id: DatabaseId, version: u64) -> Self {
    Self {
      tenant_id,
      db_id,
      version,
    }
  }
}

/// Logical key builders of one stateless search scope.
#[derive(Debug, Clone)]
pub struct ValkeySearchKey {
  keyspace: ValkeyKeyspace,
  scope: RowScope,
}

impl ValkeySearchKey {
  /// Binds the key layout to one keyspace and row scope.
  #[inline]
  #[must_use]
  pub const fn new(keyspace: ValkeyKeyspace, scope: RowScope) -> Self {
    Self { keyspace, scope }
  }

  /// Bound keyspace.
  #[inline]
  #[must_use]
  pub const fn keyspace(&self) -> &ValkeyKeyspace {
    &self.keyspace
  }

  /// Bound row scope.
  #[inline]
  #[must_use]
  pub const fn scope(&self) -> RowScope {
    self.scope
  }

  /// Injects the API v2 prefix into one logical key.
  #[inline]
  #[must_use]
  pub fn pack(&self, logical: &[u8]) -> Vec<u8> {
    self.keyspace.pack(logical)
  }

  /// Root logical prefix of every search row.
  #[must_use]
  pub fn root(&self) -> Vec<u8> {
    self.logical(&[ROOT_TAG])
  }

  /// Prefix of every index definition row.
  #[must_use]
  pub fn record_prefix(&self) -> Vec<u8> {
    self.logical(&[ROOT_TAG, RECORD_TAG])
  }

  /// Definition row of one index name.
  #[must_use]
  pub fn record_key(&self, name: &str) -> Vec<u8> {
    let mut payload = vec![ROOT_TAG, RECORD_TAG];
    put_bytes(&mut payload, name.as_bytes());
    self.logical(&payload)
  }

  /// Prefix of every alias row.
  #[must_use]
  pub fn alias_prefix(&self) -> Vec<u8> {
    self.logical(&[ROOT_TAG, ALIAS_TAG])
  }

  /// Alias row binding `alias` to one index name.
  #[must_use]
  pub fn alias_key(&self, alias: &str) -> Vec<u8> {
    let mut payload = vec![ROOT_TAG, ALIAS_TAG];
    put_bytes(&mut payload, alias.as_bytes());
    self.logical(&payload)
  }

  /// Document payload row of one internal node.
  #[must_use]
  pub fn doc_key(&self, index_id: u64, node_id: u64) -> Vec<u8> {
    let mut payload = Vec::with_capacity(18);
    payload.extend_from_slice(&[ROOT_TAG, DOC_TAG]);
    payload.extend_from_slice(&index_id.to_be_bytes());
    payload.extend_from_slice(&node_id.to_be_bytes());
    self.logical(&payload)
  }

  /// Prefix covering every document payload row of one index.
  #[must_use]
  pub fn doc_prefix(&self, index_id: u64) -> Vec<u8> {
    let mut payload = Vec::with_capacity(10);
    payload.extend_from_slice(&[ROOT_TAG, DOC_TAG]);
    payload.extend_from_slice(&index_id.to_be_bytes());
    self.logical(&payload)
  }

  /// Mapping row from one binary-safe user key to its internal node.
  #[must_use]
  pub fn by_key_key(&self, index_id: u64, user_key: &[u8]) -> Vec<u8> {
    let mut payload = Vec::with_capacity(11 + user_key.len());
    payload.extend_from_slice(&[ROOT_TAG, KEY_TAG]);
    payload.extend_from_slice(&index_id.to_be_bytes());
    put_bytes(&mut payload, user_key);
    self.logical(&payload)
  }

  /// Prefix covering every key-mapping row of one index.
  #[must_use]
  pub fn by_key_prefix(&self, index_id: u64) -> Vec<u8> {
    let mut payload = Vec::with_capacity(10);
    payload.extend_from_slice(&[ROOT_TAG, KEY_TAG]);
    payload.extend_from_slice(&index_id.to_be_bytes());
    self.logical(&payload)
  }

  /// Prefix covering every stable-number mapping row of one index.
  #[must_use]
  pub fn by_id_prefix(&self, index_id: u64) -> Vec<u8> {
    let mut payload = Vec::with_capacity(10);
    payload.extend_from_slice(&[ROOT_TAG, ID_TAG]);
    payload.extend_from_slice(&index_id.to_be_bytes());
    self.logical(&payload)
  }

  /// Mapping row from one stable document number to its internal node.
  #[must_use]
  pub fn by_id_key(&self, index_id: u64, doc_id: u64) -> Vec<u8> {
    let mut payload = Vec::with_capacity(18);
    payload.extend_from_slice(&[ROOT_TAG, ID_TAG]);
    payload.extend_from_slice(&index_id.to_be_bytes());
    payload.extend_from_slice(&doc_id.to_be_bytes());
    self.logical(&payload)
  }

  /// Index-wide statistics row.
  #[must_use]
  pub fn stats_key(&self, index_id: u64) -> Vec<u8> {
    let mut payload = Vec::with_capacity(10);
    payload.extend_from_slice(&[ROOT_TAG, STATS_TAG]);
    payload.extend_from_slice(&index_id.to_be_bytes());
    self.logical(&payload)
  }

  /// Statistics row of one text field.
  #[must_use]
  pub fn field_stats_key(&self, index_id: u64, field_id: u32) -> Vec<u8> {
    let mut payload = Vec::with_capacity(14);
    payload.extend_from_slice(&[ROOT_TAG, FIELD_STATS_TAG]);
    payload.extend_from_slice(&index_id.to_be_bytes());
    payload.extend_from_slice(&field_id.to_be_bytes());
    self.logical(&payload)
  }

  /// Sortable numeric posting row of `(field, value, node)`.
  #[must_use]
  pub fn numeric_key(&self, index_id: u64, field_id: u32, sortable: u64, node_id: u64) -> Vec<u8> {
    let mut payload = Vec::with_capacity(30);
    payload.extend_from_slice(&[ROOT_TAG, NUMERIC_TAG]);
    payload.extend_from_slice(&index_id.to_be_bytes());
    payload.extend_from_slice(&field_id.to_be_bytes());
    payload.extend_from_slice(&sortable.to_be_bytes());
    payload.extend_from_slice(&node_id.to_be_bytes());
    self.logical(&payload)
  }

  /// Prefix covering every numeric posting row of one field.
  #[must_use]
  pub fn numeric_prefix(&self, index_id: u64, field_id: u32) -> Vec<u8> {
    let mut payload = Vec::with_capacity(14);
    payload.extend_from_slice(&[ROOT_TAG, NUMERIC_TAG]);
    payload.extend_from_slice(&index_id.to_be_bytes());
    payload.extend_from_slice(&field_id.to_be_bytes());
    self.logical(&payload)
  }

  /// Tag posting row of `(field, tag, node)`.
  #[must_use]
  pub fn tag_key(&self, index_id: u64, field_id: u32, tag: &[u8], node_id: u64) -> Vec<u8> {
    let mut payload = Vec::with_capacity(23 + tag.len());
    payload.extend_from_slice(&[ROOT_TAG, TAG_TAG]);
    payload.extend_from_slice(&index_id.to_be_bytes());
    payload.extend_from_slice(&field_id.to_be_bytes());
    put_bytes(&mut payload, tag);
    payload.extend_from_slice(&node_id.to_be_bytes());
    self.logical(&payload)
  }

  /// Prefix covering every tag posting row of one field.
  #[must_use]
  pub fn tag_prefix(&self, index_id: u64, field_id: u32) -> Vec<u8> {
    let mut payload = Vec::with_capacity(14);
    payload.extend_from_slice(&[ROOT_TAG, TAG_TAG]);
    payload.extend_from_slice(&index_id.to_be_bytes());
    payload.extend_from_slice(&field_id.to_be_bytes());
    self.logical(&payload)
  }

  /// Prefix covering every posting row of one exact tag.
  #[must_use]
  pub fn tag_value_prefix(&self, index_id: u64, field_id: u32, tag: &[u8]) -> Vec<u8> {
    let mut payload = Vec::with_capacity(15 + tag.len());
    payload.extend_from_slice(&[ROOT_TAG, TAG_TAG]);
    payload.extend_from_slice(&index_id.to_be_bytes());
    payload.extend_from_slice(&field_id.to_be_bytes());
    put_bytes(&mut payload, tag);
    self.logical(&payload)
  }

  /// Prefix covering every cursor row of one index.
  #[must_use]
  pub fn cursor_prefix(&self, index_id: u64) -> Vec<u8> {
    let mut payload = Vec::with_capacity(10);
    payload.extend_from_slice(&[ROOT_TAG, CURSOR_TAG]);
    payload.extend_from_slice(&index_id.to_be_bytes());
    self.logical(&payload)
  }

  /// Cursor state row.
  #[must_use]
  pub fn cursor_key(&self, index_id: u64, cursor_id: u64) -> Vec<u8> {
    let mut payload = Vec::with_capacity(18);
    payload.extend_from_slice(&[ROOT_TAG, CURSOR_TAG]);
    payload.extend_from_slice(&index_id.to_be_bytes());
    payload.extend_from_slice(&cursor_id.to_be_bytes());
    self.logical(&payload)
  }

  /// Wraps a payload in the tenant/database/version keyspace interval.
  fn logical(&self, payload: &[u8]) -> Vec<u8> {
    sub_key(
      self.scope.tenant_id,
      self.scope.db_id,
      self.scope.version,
      SubTag::Index,
      payload,
    )
  }
}
