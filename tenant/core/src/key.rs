//! R03 `KvRelEngine` mounting, static-table helpers, and global allocator categories.

use std::borrow::Cow;

use anydb_rel_sys::{
  CONTROL_PLANE_SCHEMA_LI, OUTBOX_SCHEMA, OutboxEntryKey, ResourceRow, TenantChildRow,
};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{
  ColumnMeta, IndexMeta, PutMode, RelKey, RelRow, RelTable, RelTxn, RowBuilder, RowBytes,
  SpiRowCodec, TableMeta, TableSchema,
};
use anydb_spi_type::{
  DatabaseId, OrgId, RowCodec, RowScratch, SchemaId, SchemaVer, TableId, TenantId,
};
use anydb_store::{KvRelEngine, KvRelTable};

use crate::error::{Error, Result};

/// Allocator category discriminants in `global_alloc` (table 250).
pub(crate) const ALLOC_TENANT: u8 = 1;
pub(crate) const ALLOC_PRINCIPAL: u8 = 2;
pub(crate) const ALLOC_CREDENTIAL: u8 = 3;
pub(crate) const ALLOC_RESOURCE: u8 = 4;
pub(crate) const ALLOC_RULE: u8 = 5;
pub(crate) const ALLOC_ERROR: u8 = 6;
pub(crate) const ALLOC_EVENT: u8 = 7;
pub(crate) const ALLOC_RETIRE_TASK: u8 = 8;
/// Atomic bootstrap completion marker in `global_alloc` (category 255).
pub(crate) const ALLOC_BOOTSTRAP_COMPLETED: u8 = 255;

/// Global route kinds in `global_route` (table 251).
pub(crate) const ROUTE_KIND_TENANT_SLUG: u8 = 1;
pub(crate) const ROUTE_KIND_RESOURCE_OWNER: u8 = 2;
pub(crate) const ROUTE_KIND_RETIRE_DONE: u8 = 3;

/// Global name kinds in `global_name` (table 252).
pub(crate) const GLOBAL_NAME_KIND_INC: u8 = 1;

/// Maps named allocation keys onto fixed single-byte `global_alloc` categories.
pub(crate) fn alloc_category(category: &[u8]) -> u8 {
  match category {
    b"tenant_id" => ALLOC_TENANT,
    b"principal_id" => ALLOC_PRINCIPAL,
    b"credential_id" => ALLOC_CREDENTIAL,
    b"resource_id" => ALLOC_RESOURCE,
    b"trigger_rule" => ALLOC_RULE,
    b"trigger_error" => ALLOC_ERROR,
    b"event_id" => ALLOC_EVENT,
    b"retire_task" => ALLOC_RETIRE_TASK,
    _ => {
      let bucket = (ihash::hash64(category) % 120) as u8;
      128 + bucket
    }
  }
}

/// Converts a static `TableSchema` into a `TableMeta` compatible with `KvRelEngine`.
pub(crate) fn schema_to_table_meta(schema: &TableSchema) -> TableMeta {
  let column_li = schema
    .col_li
    .iter()
    .map(|col| {
      let mut meta = ColumnMeta::new(col.col_id, Cow::Borrowed(col.name), col.ty);
      meta.not_null = col.not_null;
      meta
    })
    .collect();
  let index_li = schema
    .index_li
    .iter()
    .map(|idx| {
      IndexMeta::new(idx.index_id, idx.name, idx.key_col_li.to_vec()).with_unique(idx.unique)
    })
    .collect();
  TableMeta {
    org_id: OrgId::new(0),
    db_id: DatabaseId::new(0),
    schema_id: SchemaId::new(0),
    table_id: schema.table_id,
    name: schema.name.to_owned(),
    kind: schema.kind,
    version: SchemaVer::new(1),
    handle: schema.handle.to_handle_layout(),
    shard_by: schema.shard_by.to_vec(),
    colocation_group: None,
    column_li,
    index_li,
    partition: None,
    rls: false,
    force_rls: false,
  }
}

/// Creates a `KvRelEngine` with all 21 R03 static control-plane schemas mounted.
pub(crate) fn mount_control_plane_rel<S: KvStore + Clone>(store: S) -> KvRelEngine<S> {
  let rel = KvRelEngine::new(store);
  for schema in CONTROL_PLANE_SCHEMA_LI {
    rel.register_static_table(schema);
    rel.register_table(schema_to_table_meta(schema));
  }
  rel
}

/// Strict `CreateOnly` insertion inside an active `RelTxn` (never overwrites).
pub(crate) async fn insert_only<R: RelRow, T: RelTxn>(txn: &mut T, row: &R) -> Result<()> {
  let key = row.key();
  let shard = key.shard_key();
  let handle = key.to_handle();
  let mut encoded = Vec::new();
  let mut builder = RowBuilder::new(&mut encoded);
  row.encode(&mut builder)?;
  let bytes = RowBytes::new(handle.as_slice(), &encoded);
  txn.put(R::TABLE, &shard, bytes, PutMode::Insert).await?;
  Ok(())
}

/// Decodes raw `SROW` bytes into a typed static-table row struct using caller-reused `scratch`.
pub(crate) fn decode_row_bytes<R: RelRow>(raw: &[u8], scratch: &mut RowScratch) -> Result<R> {
  let decoded = SpiRowCodec
    .decode_row(&[], raw, &[], scratch)
    .map_err(|_| Error::InvalidRow("srow payload decode failed"))?;
  Ok(R::decode(&decoded)?)
}

/// Builds the colocated parent child-quota counter key (`b'q'` tag inside `parent_id` shard).
pub(crate) fn child_quota_key(parent_id: TenantId) -> Vec<u8> {
  colocated_quota_key(parent_id, TenantChildRow::TABLE)
}

/// Builds the colocated tenant resource-quota counter key (`b'q'` tag inside `tenant_id` shard).
pub(crate) fn resource_quota_key(tenant_id: TenantId) -> Vec<u8> {
  colocated_quota_key(tenant_id, ResourceRow::TABLE)
}

fn colocated_quota_key(tenant_id: TenantId, table: TableId) -> Vec<u8> {
  let mut out = Vec::with_capacity(19);
  out.push(b's');
  out.push(8);
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
  out.extend_from_slice(&table.get().to_be_bytes());
  out.push(b'q');
  out
}

/// Decodes an 8-byte big-endian quota counter (`0` when absent).
pub(crate) fn decode_quota_cnt(raw: Option<&[u8]>) -> Result<u64> {
  match raw {
    None => Ok(0),
    Some(bytes) => {
      let arr: [u8; 8] = bytes
        .try_into()
        .map_err(|_| Error::InvalidRow("corrupt quota counter"))?;
      Ok(u64::from_be_bytes(arr))
    }
  }
}

pub(crate) type KeyBounds = (Vec<u8>, Vec<u8>);

/// Computes the exclusive upper bound prefix covering every colocated row & index of `tenant_id`.
pub(crate) fn tenant_colocation_range(tenant_id: TenantId) -> Result<KeyBounds> {
  let mut start = Vec::with_capacity(10);
  start.push(b's');
  start.push(8);
  start.extend_from_slice(&tenant_id.get().to_be_bytes());
  let end = ordkey::prefix_end(&start).ok_or(Error::InvalidRow("unbounded tenant range"))?;
  Ok((start, end))
}

/// Parses `(tenant_id, table_id, tag)` from an R02/R03 colocated KV key (`b's' || u8(8)`).
pub(crate) fn parse_colocated_key(key: &[u8]) -> Option<(TenantId, TableId, u8)> {
  if key.len() < 19 || key[0] != b's' || key[1] != 8 {
    return None;
  }
  let tenant_raw: [u8; 8] = key[2..10].try_into().ok()?;
  let table_raw: [u8; 8] = key[10..18].try_into().ok()?;
  let tenant_id = TenantId::new(u64::from_be_bytes(tenant_raw))?;
  let table_id = TableId::new(u64::from_be_bytes(table_raw));
  Some((tenant_id, table_id, key[18]))
}

/// Builds the R03 colocated KV row key for an `outbox` (table 99) entry.
pub fn outbox_key(origin: TenantId, next_attempt_ms: u64, event_id: u64) -> Result<Vec<u8>> {
  let table = KvRelTable::new(schema_to_table_meta(&OUTBOX_SCHEMA));
  let pk = OutboxEntryKey {
    tenant_id: origin.get(),
    next_attempt_ms,
    event_id,
  };
  let shard = pk.shard_key();
  let handle = pk.to_handle();
  Ok(table.row_key(&shard, &handle)?.into_vec())
}

pub(crate) type EncodedKvRow = (Vec<u8>, Vec<u8>);

/// Encodes any static R03 table row without secondary indexes into `(kv_key, srow_bytes)`.
pub(crate) fn encode_static_row<S: KvStore + Clone, R: RelRow>(
  rel: &KvRelEngine<S>,
  row: &R,
) -> Result<EncodedKvRow> {
  let table = rel.table_handle(R::TABLE)?;
  let key_parts = row.key();
  let shard = key_parts.shard_key();
  let handle = key_parts.to_handle();
  let key = table.row_key(&shard, &handle)?.into_vec();
  let mut val = Vec::new();
  let mut builder = RowBuilder::new(&mut val);
  row.encode(&mut builder)?;
  Ok((key, val))
}
