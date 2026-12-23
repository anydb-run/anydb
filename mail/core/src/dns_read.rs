//! Generic `RelCatalog` / `RelTxn` reader for `dns_record` (table 17)
//! without taking a crate dependency on `anydb_dns_core`.

use anydb_spi_kv::KvStore;
use anydb_spi_rel::{
  RelCatalog, RelScan, RelTxn, RowBatch, RowRange, ShardKey, SpiRowCodec, TableSchema,
};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{ColId, Datum, RowCodec, RowRef, RowScratch, TenantId};
use anydb_store::KvRelEngine;

use crate::error::{Error, Result};

const SCAN_BATCH_SIZE: usize = 256;

/// Cached column IDs of `dns_record` (17) resolved via `RelCatalog::static_schema`.
#[derive(Debug, Clone, Copy)]
pub struct DnsRecordCols {
  /// Primary key `record_id`.
  pub record_id: ColId,
  /// Sharding `tenant_id`.
  pub tenant_id: ColId,
  /// Owning `zone_id`.
  pub zone_id: ColId,
  /// Normalized `owner_norm`.
  pub owner_norm: ColId,
  /// Wire `rtype`.
  pub rtype: ColId,
  /// Record TTL.
  pub ttl: ColId,
  /// Wire RDATA bytes.
  pub rdata_wire: ColId,
}

fn find_col(schema: &'static TableSchema, name: &'static str) -> Result<ColId> {
  schema
    .col_li
    .iter()
    .find(|col| col.name == name)
    .map(|col| col.col_id)
    .ok_or(Error::InvalidRow("missing expected dns_record column"))
}

impl DnsRecordCols {
  /// Resolves and caches `dns_record` column slots at startup.
  pub fn from_catalog<C: RelCatalog>(catalog: &C) -> Result<Self> {
    let schema = catalog
      .static_schema(sys_table_id::DNS_RECORD)
      .ok_or(Error::NotFound)?;
    Ok(Self {
      record_id: find_col(schema, "record_id")?,
      tenant_id: find_col(schema, "tenant_id")?,
      zone_id: find_col(schema, "zone_id")?,
      owner_norm: find_col(schema, "owner_norm")?,
      rtype: find_col(schema, "rtype")?,
      ttl: find_col(schema, "ttl")?,
      rdata_wire: find_col(schema, "rdata_wire")?,
    })
  }
}

/// Decoded read-only projection of a `dns_record` row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DnsRecordView {
  /// Record identifier.
  pub record_id: u64,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Owning zone identifier.
  pub zone_id: u64,
  /// Normalized owner domain name.
  pub owner_norm: String,
  /// Numeric DNS resource record type.
  pub rtype: u16,
  /// Time-to-live in seconds.
  pub ttl: u32,
  /// Wire-encoded RDATA bytes.
  pub rdata_wire: Vec<u8>,
}

fn decode_row_ref<T>(val: &[u8], f: impl FnOnce(&RowRef<'_>) -> Result<T>) -> Result<T> {
  let mut scratch = RowScratch::new();
  let decoded = SpiRowCodec
    .decode_row(&[], val, &[], &mut scratch)
    .map_err(|_| Error::InvalidRow("malformed dns_record encoding"))?;
  let mut col_li = Vec::with_capacity(decoded.len());
  let mut datum_li = Vec::with_capacity(decoded.len());
  for (cid, datum) in decoded.iter() {
    col_li.push(cid);
    datum_li.push(datum);
  }
  f(&RowRef::new(&col_li, &datum_li))
}

fn get_u64(row: &RowRef<'_>, col: ColId) -> Result<u64> {
  match row.get(col) {
    Some(Datum::Uint8(v)) => Ok(v),
    _ => Err(Error::InvalidRow("expected u64 dns_record column")),
  }
}

fn get_u32(row: &RowRef<'_>, col: ColId) -> Result<u32> {
  match row.get(col) {
    Some(Datum::Uint4(v)) => Ok(v),
    _ => Err(Error::InvalidRow("expected u32 dns_record column")),
  }
}

fn get_u16(row: &RowRef<'_>, col: ColId) -> Result<u16> {
  match row.get(col) {
    Some(Datum::Uint2(v)) => Ok(v),
    _ => Err(Error::InvalidRow("expected u16 dns_record column")),
  }
}

fn get_str(row: &RowRef<'_>, col: ColId) -> Result<String> {
  match row.get(col) {
    Some(Datum::Text(v)) => Ok(v.to_owned()),
    _ => Err(Error::InvalidRow("expected text dns_record column")),
  }
}

fn get_bytes(row: &RowRef<'_>, col: ColId) -> Result<Vec<u8>> {
  match row.get(col) {
    Some(Datum::Bytea(v)) => Ok(v.to_vec()),
    _ => Err(Error::InvalidRow("expected bytea dns_record column")),
  }
}

/// Reads matching `dns_record` (17) rows for `tenant_id` and `owner_name` via generic `RelTxn`.
pub async fn read_dns_records_for_owner<S: KvStore + Clone>(
  rel: &KvRelEngine<S>,
  cols: &DnsRecordCols,
  tenant_id: TenantId,
  owner_name: &str,
  rtype: Option<u16>,
) -> Result<Vec<DnsRecordView>> {
  let owner_norm = owner_name.trim_end_matches('.').to_ascii_lowercase();
  if owner_norm.is_empty() || owner_norm.len() > 253 {
    return Err(Error::InvalidArgument("dns owner name length"));
  }
  let txn = rel
    .begin(
      tenant_id,
      anydb_spi_type::DatabaseId::new(1),
      anydb_spi_type::SchemaId::new(1),
      sys_table_id::DNS_RECORD,
    )
    .await?;
  let shard = ShardKey::from_u64(tenant_id.get());
  let mut scan = txn
    .scan(
      sys_table_id::DNS_RECORD,
      &RowRange::all_in_shard(shard, usize::MAX),
    )
    .await?;
  let mut batch = RowBatch::new();
  let mut out = Vec::new();
  loop {
    let count = scan.next_batch(&mut batch, SCAN_BATCH_SIZE).await?;
    if count == 0 {
      break;
    }
    for raw in batch.iter() {
      let row = decode_row_ref(raw.val, |view| {
        Ok(DnsRecordView {
          record_id: get_u64(view, cols.record_id)?,
          tenant_id: get_u64(view, cols.tenant_id)?,
          zone_id: get_u64(view, cols.zone_id)?,
          owner_norm: get_str(view, cols.owner_norm)?,
          rtype: get_u16(view, cols.rtype)?,
          ttl: get_u32(view, cols.ttl)?,
          rdata_wire: get_bytes(view, cols.rdata_wire)?,
        })
      })?;
      if row.owner_norm == owner_norm && rtype.is_none_or(|kind| kind == row.rtype) {
        out.push(row);
      }
    }
  }
  out.sort_by_key(|row| row.record_id);
  Ok(out)
}
