//! Order-preserving primary keys and index values of tenant control tables.

use anydb_sys_table::{global_entry_key, tenant_index_key, tenant_row_key};
use anydb_spi_type::TenantId;
use anydb_spi_tenant::{SysTableId, sys_table_id};
use ordkey::{KeyCursor, KeyEncoder};

const TAG_TENANT: u8 = 1;
const TAG_CHILD_ENTRY: u8 = 3;
const TAG_RETIRE_TASK: u8 = 4;
const R03_SYS_PREFIX: u8 = b's';
const R03_ROW_TAG: u8 = b'r';
const R03_TENANT_SHARD_LEN: u16 = 8;
const R03_OUTBOX_PREFIX_LEN: usize = 1 + 2 + 8 + 8 + 1;
const R03_OUTBOX_KEY_LEN: usize = R03_OUTBOX_PREFIX_LEN + 16;

/// Internal table id of the tenant-shard trigger outbox.
pub const OUTBOX_TABLE: SysTableId = SysTableId::new(99);
/// Internal table id of global allocator records.
pub const ALLOC_TABLE: SysTableId = SysTableId::new(250);

/// Primary key of one tenant metadata row.
pub fn tenant_pk(tenant_id: TenantId) -> Vec<u8> {
  KeyEncoder::new()
    .u8(TAG_TENANT)
    .u64(tenant_id.get())
    .finish()
}

/// Extracts a tenant id from a tenant metadata primary key.
pub fn decode_tenant_pk(raw: &[u8]) -> Option<TenantId> {
  let mut cur = KeyCursor::new(raw);
  if cur.u8().ok()? != TAG_TENANT {
    return None;
  }
  let raw_id = cur.u64().ok()?;
  cur.finish().ok()?;
  TenantId::new(raw_id)
}

/// Primary key of one cascade retirement task stored in the root shard.
pub fn retire_task_pk(tenant_id: TenantId) -> Vec<u8> {
  KeyEncoder::new()
    .u8(TAG_RETIRE_TASK)
    .u64(tenant_id.get())
    .finish()
}

/// Prefix of all cascade retirement task keys stored in the root shard.
pub fn retire_task_prefix() -> Vec<u8> {
  KeyEncoder::new().u8(TAG_RETIRE_TASK).finish()
}

/// Primary key of one direct child directory entry stored in the parent shard.
pub fn child_entry_pk(name: &str) -> Vec<u8> {
  KeyEncoder::new()
    .u8(TAG_CHILD_ENTRY)
    .bytes(name.as_bytes())
    .finish()
}

/// Prefix of all direct child directory entries stored in a parent shard.
pub fn child_entry_prefix() -> Vec<u8> {
  KeyEncoder::new().u8(TAG_CHILD_ENTRY).finish()
}

/// Decodes the child display name from one direct child directory key.
pub fn decode_child_entry_pk(raw: &[u8]) -> Option<String> {
  let mut cur = KeyCursor::new(raw);
  if cur.u8().ok()? != TAG_CHILD_ENTRY {
    return None;
  }
  let name = cur.bytes().ok()?;
  cur.finish().ok()?;
  String::from_utf8(name).ok()
}

/// Extracts a tenant id from a retirement task key.
pub fn decode_retire_pk(raw: &[u8]) -> Option<TenantId> {
  let mut cur = KeyCursor::new(raw);
  if cur.u8().ok()? != TAG_RETIRE_TASK {
    return None;
  }
  let raw_id = cur.u64().ok()?;
  cur.finish().ok()?;
  TenantId::new(raw_id)
}

/// Unique sibling-name index value `(parent, name)`.
pub fn tenant_name_index_value(parent_id: u64, name: &str) -> Vec<u8> {
  KeyEncoder::new()
    .u64(parent_id)
    .bytes(name.as_bytes())
    .finish()
}

/// Direct-child non-unique index value `(parent, child)`.
pub fn tenant_child_index_value(parent_id: u64, child_id: u64) -> Vec<u8> {
  KeyEncoder::new().u64(parent_id).u64(child_id).finish()
}

/// Global route-slug entry key.
pub fn route_slug_key(slug: &str) -> Vec<u8> {
  global_entry_key(SysTableId::TENANT, slug.as_bytes(), &[])
}

/// Global resource-id entry key carrying the owning tenant.
pub fn resource_global_key(resource_id: u64, tenant_id: TenantId) -> Vec<u8> {
  let id_bytes = resource_id.to_be_bytes();
  global_entry_key(
    SysTableId::RESOURCE,
    &id_bytes,
    &tenant_id.get().to_be_bytes(),
  )
}

/// Prefix of all global resource entries for lookup scans.
pub fn resource_global_prefix(resource_id: u64) -> Vec<u8> {
  let id_bytes = resource_id.to_be_bytes();
  let mut out = anydb_sys_table::global_entry_prefix(SysTableId::RESOURCE, &id_bytes);
  ordkey::encode_bytes(&id_bytes, &mut out);
  out
}

/// Global allocator record key for `category`.
pub fn alloc_key(category: &[u8]) -> Vec<u8> {
  global_entry_key(ALLOC_TABLE, category, &[])
}

/// Primary key of one principal row.
pub fn principal_pk(principal_id: u64) -> Vec<u8> {
  KeyEncoder::new().u64(principal_id).finish()
}

/// Unique principal-name index value.
pub fn principal_name_value(name: &str) -> Vec<u8> {
  KeyEncoder::new().bytes(name.as_bytes()).finish()
}

/// Primary key of one credential row.
pub fn credential_pk(credential_id: u64) -> Vec<u8> {
  KeyEncoder::new().u64(credential_id).finish()
}

/// Non-unique credential index value `(principal, engine)`.
pub fn credential_index_value(principal_id: u64, engine_id: u16) -> Vec<u8> {
  KeyEncoder::new().u64(principal_id).u16(engine_id).finish()
}

/// Primary key of one resource row.
pub fn resource_pk(resource_id: u64) -> Vec<u8> {
  KeyEncoder::new().u64(resource_id).finish()
}

/// Unique resource index value `(namespace, engine, name)`.
pub fn resource_name_value(namespace: &str, engine_id: u16, name: &str) -> Vec<u8> {
  KeyEncoder::new()
    .bytes(namespace.as_bytes())
    .u16(engine_id)
    .bytes(name.as_bytes())
    .finish()
}

/// Primary key of one grant row.
pub fn grant_pk(resource_id: u64, principal_id: u64) -> Vec<u8> {
  KeyEncoder::new()
    .u64(resource_id)
    .u64(principal_id)
    .finish()
}

/// Primary key of one trigger rule row.
pub fn trigger_rule_pk(rule_id: u64) -> Vec<u8> {
  KeyEncoder::new().u64(rule_id).finish()
}

/// Primary key of one trigger error row.
pub fn trigger_error_pk(error_id: u64) -> Vec<u8> {
  KeyEncoder::new().u64(error_id).finish()
}

/// Primary key of one usage row.
pub fn usage_pk(engine_id: u16, resource_id: u64) -> Vec<u8> {
  KeyEncoder::new().u16(engine_id).u64(resource_id).finish()
}

/// Primary key of one outbox row ordered by next attempt time.
pub fn outbox_pk(next_attempt_ms: u64, event_id: u64) -> Vec<u8> {
  KeyEncoder::new()
    .u64(next_attempt_ms)
    .u64(event_id)
    .finish()
}

/// R03 colocated binary outbox row prefix for one tenant shard.
///
/// Layout: `b's' || 8u16 BE || tenant_id(u64 BE) || 99u64 BE || b'r'`.
pub(crate) fn outbox_prefix(origin: TenantId) -> [u8; R03_OUTBOX_PREFIX_LEN] {
  let mut out = [0u8; R03_OUTBOX_PREFIX_LEN];
  out[0] = R03_SYS_PREFIX;
  out[1..3].copy_from_slice(&R03_TENANT_SHARD_LEN.to_be_bytes());
  out[3..11].copy_from_slice(&origin.get().to_be_bytes());
  out[11..19].copy_from_slice(&sys_table_id::OUTBOX.get().to_be_bytes());
  out[19] = R03_ROW_TAG;
  out
}

/// R03 colocated binary outbox row key matching `worker/trigger`.
///
/// Layout: `b's' || 8u16 BE || tenant_id(u64 BE) || 99u64 BE || b'r' || next_attempt_ms(u64 BE) || event_id(u64 BE)`.
pub fn outbox_key(origin: TenantId, next_attempt_ms: u64, event_id: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(R03_OUTBOX_KEY_LEN);
  out.extend_from_slice(&outbox_prefix(origin));
  out.extend_from_slice(&outbox_pk(next_attempt_ms, event_id));
  out
}

/// Full encoded tenant row key for an arbitrary table and primary key.
pub fn row_key(tenant_id: TenantId, table: SysTableId, primary_key: &[u8]) -> Vec<u8> {
  tenant_row_key(tenant_id, table, primary_key)
}

/// Full encoded tenant index key.
pub fn index_key(
  tenant_id: TenantId,
  table: SysTableId,
  index_id: u8,
  index_value: &[u8],
  primary_key: &[u8],
  unique: bool,
) -> Vec<u8> {
  tenant_index_key(tenant_id, table, index_id, index_value, primary_key, unique)
}
