//! R03 `KvRelEngine` mounting, static-table helpers, and global allocator categories.

use anydb_rel_sys::{
  CONTROL_PLANE_SCHEMA_LI, OUTBOX_SCHEMA, OutboxEntryKey, ResourceRow, TenantChildRow, TenantRow,
};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{
  PutMode, RawRow, RelKey, RelRow, RelTable, RelTxn, RowBuilder, RowBytes, RowKeyAad, ShardKey,
  SpiRowCodec, static_row_aad_key,
};
pub use anydb_spi_tenant::AllocCategory;
use anydb_spi_type::{KeyspaceId, RowScratch, TableId, TenantId};
use anydb_store::{DecodedKey, KvRelEngine, KvRelTable, decode_kv_key, rel_table_range};

use crate::{
  error::{Error, Result},
  model::SourceBinding,
};

/// Atomic bootstrap completion marker in `global_alloc` (category 255).
pub(crate) const ALLOC_BOOTSTRAP_COMPLETED: u8 = 255;

/// Global route kinds in `global_route` (table 251).
pub(crate) const ROUTE_KIND_TENANT_SLUG: u8 = 1;
pub(crate) const ROUTE_KIND_RESOURCE_OWNER: u8 = 2;
pub(crate) const ROUTE_KIND_RETIRE_DONE: u8 = 3;

/// Global name kinds in `global_name` (table 252).
pub(crate) const GLOBAL_NAME_KIND_INC: u8 = 1;
pub(crate) const GLOBAL_NAME_KIND_RES_ACTIVE: u8 = 3;

/// Encodes `(tenant_id, namespace, name)` with `ordkey` length/terminator framing into lowercase hex.
pub(crate) fn resource_scoped_global_name(
  tenant_id: TenantId,
  namespace: &str,
  name: &str,
) -> String {
  let mut raw = Vec::with_capacity(8 + namespace.len() + name.len() + 8);
  raw.extend_from_slice(&ordkey::encode_u64_arr(tenant_id.get()));
  ordkey::encode_bytes(namespace.as_bytes(), &mut raw);
  ordkey::encode_bytes(name.as_bytes(), &mut raw);
  byte_hex::encode_hex(&raw)
}

/// Encodes fixed-width `(tenant_id, resource_id)` with `ordkey` into 32-char lowercase hex.
pub(crate) fn resource_cred_global_name(tenant_id: TenantId, resource_id: u64) -> String {
  let mut raw = [0_u8; 16];
  raw[..8].copy_from_slice(&ordkey::encode_u64_arr(tenant_id.get()));
  raw[8..].copy_from_slice(&ordkey::encode_u64_arr(resource_id));
  byte_hex::encode_hex(&raw)
}

/// Encodes split `(source, binding)` columns with `ordkey` into 32-char lowercase hex.
pub(crate) fn source_binding_global_name(binding: SourceBinding) -> String {
  let mut raw = [0_u8; 16];
  raw[..8].copy_from_slice(&ordkey::encode_u64_arr(binding.source));
  raw[8..].copy_from_slice(&ordkey::encode_u64_arr(binding.binding));
  byte_hex::encode_hex(&raw)
}

/// Encodes `(tenant_id, source, binding)` directory key with `ordkey` into 48-char lowercase hex.
pub(crate) fn tenant_dir_global_name(tenant_id: u64, binding: SourceBinding) -> String {
  let mut raw = [0_u8; 24];
  raw[..8].copy_from_slice(&ordkey::encode_u64_arr(tenant_id));
  raw[8..16].copy_from_slice(&ordkey::encode_u64_arr(binding.source));
  raw[16..].copy_from_slice(&ordkey::encode_u64_arr(binding.binding));
  byte_hex::encode_hex(&raw)
}

/// Returns inclusive/exclusive `global_name.name` prefix bounds for `tenant_id`'s directory.
pub(crate) fn tenant_dir_prefix_bounds(tenant_id: u64) -> Result<(String, String)> {
  let start = byte_hex::encode_hex(&ordkey::encode_u64_arr(tenant_id));
  let end_bytes = ordkey::prefix_end(start.as_bytes())
    .ok_or(Error::InvalidRow("unbounded tenant directory range"))?;
  let end = String::from_utf8(end_bytes)
    .map_err(|_| Error::InvalidRow("invalid tenant directory bound"))?;
  Ok((start, end))
}

/// Decodes a `GLOBAL_NAME_TENANT_DIR` entry key and verifies its owning `tenant_id`.
pub(crate) fn decode_tenant_dir_global_name(
  name: &str,
  expected_tenant_id: u64,
) -> Result<SourceBinding> {
  let raw = byte_hex::decode_hex_array::<24>(name.as_bytes())
    .ok_or(Error::InvalidRow("invalid tenant directory entry"))?;
  let tid_arr: [u8; 8] = raw[..8]
    .try_into()
    .map_err(|_| Error::InvalidRow("invalid tenant directory entry"))?;
  if ordkey::decode_u64_arr(tid_arr) != expected_tenant_id {
    return Err(Error::Conflict);
  }
  let src_arr: [u8; 8] = raw[8..16]
    .try_into()
    .map_err(|_| Error::InvalidRow("invalid tenant directory entry"))?;
  let bind_arr: [u8; 8] = raw[16..24]
    .try_into()
    .map_err(|_| Error::InvalidRow("invalid tenant directory entry"))?;
  SourceBinding::new(
    ordkey::decode_u64_arr(src_arr),
    ordkey::decode_u64_arr(bind_arr),
  )
}

/// Creates a `KvRelEngine` with all 21 R03 static control-plane schemas mounted.
pub(crate) fn mount_control_plane_rel<S: KvStore + Clone>(store: S) -> KvRelEngine<S> {
  let rel = KvRelEngine::new(store);
  for schema in CONTROL_PLANE_SCHEMA_LI {
    rel.register_static_table(schema);
    rel.register_table(schema.to_table_meta());
  }
  rel
}

/// Strict `CreateOnly` insertion inside an active `RelTxn` (never overwrites).
pub(crate) async fn insert_only<R: RelRow, T: RelTxn>(txn: &mut T, row: &R) -> Result<()> {
  let key = row.key();
  let shard = key.shard_key();
  let handle = key.to_handle();
  let kv_key = static_row_aad_key(R::TABLE, shard.as_slice(), handle.as_slice())?;
  let mut encoded = Vec::new();
  let aad = RowKeyAad::new(KeyspaceId::default(), &kv_key);
  let mut builder = RowBuilder::new_with_aad(&mut encoded, aad);
  row.encode(&mut builder)?;
  let bytes = RowBytes::new(handle.as_slice(), &encoded);
  txn.put(R::TABLE, &shard, bytes, PutMode::Insert).await?;
  Ok(())
}

/// Decodes raw `SROW` bytes bound to physical key `kv_key` into typed row `R`.
pub(crate) fn decode_row_bytes<R: RelRow>(
  kv_key: &[u8],
  raw: &[u8],
  scratch: &mut RowScratch,
) -> Result<R> {
  let aad = RowKeyAad::new(KeyspaceId::default(), kv_key);
  let decoded = SpiRowCodec
    .decode_row_with_aad(&[], raw, &[], scratch, aad)
    .map_err(|_| Error::InvalidRow("srow payload decode failed"))?;
  Ok(R::decode(&decoded)?)
}

/// Decodes one scanned row buffer through its physical location AAD.
pub(crate) fn decode_row_buf<R: RelRow>(row: RawRow<'_>, scratch: &mut RowScratch) -> Result<R> {
  let kv_key = static_row_aad_key(R::TABLE, row.shard, row.handle)?;
  decode_row_bytes::<R>(&kv_key, row.val, scratch)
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
  let shard = ShardKey::from_u64(tenant_id.get());
  let (start, _) = rel_table_range(true, shard.as_slice(), TableId::new(0))?;
  let (_, end) = rel_table_range(true, shard.as_slice(), TableId::new(u64::MAX))?;
  Ok((start, end))
}

/// Parses `(tenant_id, table_id)` from an R03 colocated row key via `anydb_store::decode_kv_key`.
pub(crate) fn parse_colocated_row_key(key: &[u8]) -> Result<Option<(TenantId, TableId)>> {
  let Some(decoded) = decode_kv_key(key)? else {
    return Ok(None);
  };
  let DecodedKey::Row { table, shard, .. } = decoded else {
    if decoded.table() == TenantRow::TABLE {
      return Err(Error::InvalidRow("invalid tenant record kind"));
    }
    return Ok(None);
  };
  let Ok(tenant_raw) = <[u8; 8]>::try_from(shard) else {
    if table == TenantRow::TABLE {
      return Err(Error::InvalidRow("invalid tenant shard length"));
    }
    return Ok(None);
  };
  let Some(tenant_id) = TenantId::new(u64::from_be_bytes(tenant_raw)) else {
    if table == TenantRow::TABLE {
      return Err(Error::InvalidRow("zero tenant id in row key"));
    }
    return Ok(None);
  };
  Ok(Some((tenant_id, table)))
}

/// Builds the R03 colocated KV row key for an `outbox` (table 99) entry.
pub fn outbox_key(origin: TenantId, next_attempt_ms: u64, event_id: u64) -> Result<Vec<u8>> {
  let table = KvRelTable::new(OUTBOX_SCHEMA.to_table_meta());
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
  {
    let aad = RowKeyAad::new(KeyspaceId::default(), &key);
    let mut builder = RowBuilder::new_with_aad(&mut val, aad);
    row.encode(&mut builder)?;
  }
  Ok((key, val))
}
