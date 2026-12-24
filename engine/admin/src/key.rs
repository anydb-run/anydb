//! R03 static-table key layout and `KvRelEngine` mounting for admin control plane.

use anydb_base::{KeyBound, KeyRange, PrefixRange};
use anydb_rel_sys::{
  CREDENTIAL_SCHEMA, GLOBAL_ALLOC_SCHEMA, GLOBAL_NAME_SCHEMA, GRANT_SCHEMA, PRINCIPAL_MEMBER_SCHEMA,
  PRINCIPAL_PG_SCHEMA, PRINCIPAL_SCHEMA, RESOURCE_SCHEMA, TENANT_CHILD_SCHEMA, TENANT_SCHEMA,
  USAGE_PUB_SCHEMA, UsagePubRow, UsagePubRowKey,
};
pub(crate) use anydb_rel_sys::schema_to_table_meta;
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{RelKey, RelRow, RelTable, ShardKey, SpiRowCodec, TableSchema};
use anydb_spi_type::{EngineId, KeyBuf, RowCodec, RowScratch, TableId};
use anydb_store::{KvRelEngine, KvRelTable};
use anydb_usage::SUBJECT_DB;

use crate::error::{Error, Result};

/// `global_alloc` categories aligned with `anydb_tenant`.
pub(crate) const ALLOC_TENANT: u8 = 1;
pub(crate) const ALLOC_PRINCIPAL: u8 = 2;
pub(crate) const ALLOC_CREDENTIAL: u8 = 3;
pub(crate) const ALLOC_RESOURCE: u8 = 4;

/// `global_name` kind for `(source, binding) -> tenant_id`.
pub(crate) const GLOBAL_NAME_SOURCE_BINDING: u8 = 10;
/// `global_name` kind for `(tenant_id, engine_id, source, binding) -> resource_id`.
pub(crate) const GLOBAL_NAME_DB_REQ: u8 = 11;
/// `global_name` kind for `(resource_id) -> tenant_id`.
pub(crate) const GLOBAL_NAME_RESOURCE_ORG: u8 = 13;
/// `global_name` kind for `(principal_id) -> tenant_id`.
pub(crate) const GLOBAL_NAME_PRINCIPAL_ORG: u8 = 14;

/// `principal` kind discriminants.
pub(crate) const PRINCIPAL_USER: u8 = 1;

/// Mounts all R03 static tables consumed by `KvAdminPlane` onto a `KvRelEngine`.
pub(crate) fn mount_admin_rel<S: KvStore + Clone>(store: S) -> KvRelEngine<S> {
  let rel = KvRelEngine::new(store);
  for schema in [
    &TENANT_SCHEMA,
    &PRINCIPAL_SCHEMA,
    &CREDENTIAL_SCHEMA,
    &RESOURCE_SCHEMA,
    &GRANT_SCHEMA,
    &TENANT_CHILD_SCHEMA,
    &PRINCIPAL_PG_SCHEMA,
    &USAGE_PUB_SCHEMA,
    &PRINCIPAL_MEMBER_SCHEMA,
    &GLOBAL_ALLOC_SCHEMA,
    &GLOBAL_NAME_SCHEMA,
  ] {
    rel.register_static_table(schema);
    rel.register_table(schema_to_table_meta(schema));
  }
  rel
}

/// Decodes one `SROW` byte slice into a typed R03 static row.
pub(crate) fn decode_rel_row<R: RelRow>(raw: &[u8]) -> Result<R> {
  let mut scratch = RowScratch::new();
  let decoded = SpiRowCodec
    .decode_row(&[], raw, &[], &mut scratch)
    .map_err(|_| Error::Corrupt)?;
  R::decode(&decoded).map_err(|_| Error::Corrupt)
}

/// Builds the full KV row key for any R03 `RelKey`.
pub(crate) fn rel_row_key<K: RelKey>(schema: &'static TableSchema, key: &K) -> Result<KeyBuf> {
  let tbl = KvRelTable::new(schema_to_table_meta(schema));
  let shard = key.shard_key();
  let handle = key.to_handle();
  let key = tbl.row_key(&shard, &handle).map_err(|_| Error::Corrupt)?;
  Ok(KeyBuf::from(key.into_vec()))
}

/// Half-open KV range over every row of `schema` inside `shard`.
pub(crate) fn table_shard_range(schema: &'static TableSchema, shard: ShardKey) -> Result<KeyRange> {
  let tbl = KvRelTable::new(schema_to_table_meta(schema));
  let spi = tbl.row_range(&shard).map_err(|_| Error::Corrupt)?;
  Ok(KeyRange::new(spi.start, spi.end))
}

pub(crate) type RelRowKeyParts<'a> = (u8, u64, TableId, &'a [u8]);

/// Parses `(shard_tag, shard_u64, table_id, handle)` from a colocated/system key.
#[inline]
pub(crate) fn parse_rel_row_key(key: &[u8]) -> Option<RelRowKeyParts<'_>> {
  let &kind = key.first()?;
  if kind == b's' && key.len() >= 19 && key[1] == 8 && key[18] == b'r' {
    let shard = u64::from_be_bytes(key[2..10].try_into().ok()?);
    let table = TableId::new(u64::from_be_bytes(key[10..18].try_into().ok()?));
    return Some((kind, shard, table, &key[19..]));
  }
  if kind == b'g' && key.len() >= 10 && key[9] == b'r' {
    let table = TableId::new(u64::from_be_bytes(key[1..9].try_into().ok()?));
    return Some((kind, 0, table, &key[10..]));
  }
  None
}

/// Builds a half-open scan range inside `[start, end)` optionally resuming strictly after `after_key`.
#[inline]
pub fn scan_range_from(prefix: &[u8], after: Option<&[u8]>) -> KeyRange {
  let (_, end_opt) = PrefixRange::new(prefix).into_bound();
  let start = match after {
    Some(last) => {
      let mut key = Vec::with_capacity(prefix.len() + last.len() + 1);
      key.extend_from_slice(prefix);
      key.extend_from_slice(last);
      key.push(0);
      key
    }
    None => prefix.to_vec(),
  };
  let end = end_opt.map_or(KeyBound::Unbounded, KeyBound::Excluded);
  KeyRange::with_bound(KeyBound::Included(start), end)
}

/// Canonical R03 `usage_pub` (`13`) key for a published database usage manifest.
#[must_use]
pub fn usage_pub_manifest_key(
  org_id: u64,
  month: u32,
  engine: EngineId,
  db_id: u64,
) -> Vec<u8> {
  let pk = UsagePubRowKey {
    tenant_id: org_id,
    period_ts: u64::from(month),
    engine_id: engine.get(),
    subject_kind: SUBJECT_DB,
    subject_id: db_id,
  };
  let handle = pk.to_handle();
  let mut out = Vec::with_capacity(19 + handle.as_slice().len());
  out.push(b's');
  out.push(8);
  out.extend_from_slice(&org_id.to_be_bytes());
  out.extend_from_slice(&USAGE_PUB_SCHEMA.table_id.get().to_be_bytes());
  out.push(b'r');
  out.extend_from_slice(handle.as_slice());
  out
}

/// Extracts `(org_id, month, engine, db_id)` from an encoded R03 `usage_pub` manifest key.
#[must_use]
pub fn parse_usage_pub_manifest_key(key: &[u8]) -> Option<(u64, u32, EngineId, u64)> {
  let (_, tenant_id, table_id, handle) = parse_rel_row_key(key)?;
  if table_id != UsagePubRow::TABLE {
    return None;
  }
  let mut pk = UsagePubRowKey::decode(handle).ok()?;
  pk.tenant_id = tenant_id;
  if pk.subject_kind != SUBJECT_DB || pk.subject_id == 0 {
    return None;
  }
  let month = u32::try_from(pk.period_ts).ok()?;
  Some((
    tenant_id,
    month,
    EngineId::new(pk.engine_id),
    pk.subject_id,
  ))
}
