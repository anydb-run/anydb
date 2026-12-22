//! Order-preserving system table key layout for tenant shards and global entries.

use anydb_spi_type::{TableId, TenantId};
use ordkey::{KeyCursor, KeyEncoder, encode_bytes};

#[inline]
fn wire_table_id(table: TableId) -> u16 {
  u16::try_from(table.get()).unwrap_or(u16::MAX)
}

/// Prefix of the tenant shard family.
pub const SYS_PREFIX: u8 = b's';
/// Prefix of the hashed global entry family.
pub const GLOBAL_PREFIX: u8 = b'g';

const KIND_MAIN: u8 = 0x01;
const KIND_INDEX: u8 = 0x03;

/// Decoded tenant-shard key components.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TenantKey {
  /// Owning tenant shard.
  pub tenant_id: TenantId,
  /// Target control-plane table.
  pub table: TableId,
  /// Whether this row belongs to a secondary index.
  pub is_index: bool,
  /// Optional secondary index id.
  pub index_id: Option<u8>,
  /// Remaining opaque row or index bytes.
  pub row_key: Vec<u8>,
}

/// Tenant shard prefix shared by every control-plane row of `tenant_id`.
pub fn tenant_shard_prefix(tenant_id: TenantId) -> Vec<u8> {
  KeyEncoder::new()
    .u8(SYS_PREFIX)
    .u64(tenant_id.get())
    .finish()
}

/// Prefix covering primary rows of `table` in one tenant shard.
pub fn tenant_main_prefix(tenant_id: TenantId, table: TableId) -> Vec<u8> {
  KeyEncoder::new()
    .u8(SYS_PREFIX)
    .u64(tenant_id.get())
    .u8(KIND_MAIN)
    .u16(wire_table_id(table))
    .finish()
}

/// Full primary row key.
pub fn tenant_row_key(tenant_id: TenantId, table: TableId, primary_key: &[u8]) -> Vec<u8> {
  let mut out = tenant_main_prefix(tenant_id, table);
  out.extend_from_slice(primary_key);
  out
}

/// Prefix covering one secondary index of `table` in one tenant shard.
pub fn tenant_index_prefix(tenant_id: TenantId, table: TableId, index_id: u8) -> Vec<u8> {
  KeyEncoder::new()
    .u8(SYS_PREFIX)
    .u64(tenant_id.get())
    .u8(KIND_INDEX)
    .u16(wire_table_id(table))
    .u8(index_id)
    .finish()
}

/// Full secondary index row key.
///
/// Unique index keys contain only the encoded index value; normal indexes
/// append the encoded primary key so multiple rows may share one index value.
pub fn tenant_index_key(
  tenant_id: TenantId,
  table: TableId,
  index_id: u8,
  index_value: &[u8],
  primary_key: &[u8],
  unique: bool,
) -> Vec<u8> {
  let mut out = tenant_index_prefix(tenant_id, table, index_id);
  encode_bytes(index_value, &mut out);
  if !unique {
    encode_bytes(primary_key, &mut out);
  }
  out
}

/// Hashed global entry prefix for one reverse lookup route key.
pub fn global_entry_prefix(table: TableId, route_key: &[u8]) -> Vec<u8> {
  KeyEncoder::new()
    .u8(GLOBAL_PREFIX)
    .u64(ihash::hash64(route_key))
    .u16(wire_table_id(table))
    .finish()
}

/// Full global entry key carrying the original route key and row suffix.
pub fn global_entry_key(table: TableId, route_key: &[u8], row_suffix: &[u8]) -> Vec<u8> {
  let mut out = global_entry_prefix(table, route_key);
  encode_bytes(route_key, &mut out);
  out.extend_from_slice(row_suffix);
  out
}

/// Decodes the tenant shard, table and index kind from one encoded key.
pub fn decode_tenant_key(key: &[u8]) -> Option<TenantKey> {
  let mut cur = KeyCursor::new(key);
  if cur.u8().ok()? != SYS_PREFIX {
    return None;
  }
  let tenant_raw = cur.u64().ok()?;
  let tenant_id = TenantId::new(tenant_raw)?;
  let kind = cur.u8().ok()?;
  let table = TableId::new(u64::from(cur.u16().ok()?));
  match kind {
    KIND_MAIN => Some(TenantKey {
      tenant_id,
      table,
      is_index: false,
      index_id: None,
      row_key: cur.remaining().to_vec(),
    }),
    KIND_INDEX => {
      let index_id = cur.u8().ok()?;
      Some(TenantKey {
        tenant_id,
        table,
        is_index: true,
        index_id: Some(index_id),
        row_key: cur.remaining().to_vec(),
      })
    }
    _ => None,
  }
}

/// Decodes a global entry key prefix into `(table, route_hash)` if present.
pub fn decode_global_key(key: &[u8]) -> Option<(u16, u64)> {
  let mut cur = KeyCursor::new(key);
  if cur.u8().ok()? != GLOBAL_PREFIX {
    return None;
  }
  let route_hash = cur.u64().ok()?;
  let table = cur.u16().ok()?;
  Some((table, route_hash))
}

/// Computes the exact exclusive upper bound for a prefix key.
pub fn prefix_upper(prefix: &[u8]) -> Option<Vec<u8>> {
  ordkey::prefix_end(prefix)
}
