//! Generic `RelCatalog` / `RelTxn` reader for `dns_record` (table 17)
//! without taking a crate dependency on `anydb_dns_core`.

use anydb_spi_kv::KvStore;
use anydb_spi_rel::{
  RelCatalog, RelScan, RelTxn, RowBatch, RowRange, ShardKey, decode_row_ref_at, get_bytes, get_str,
  get_u16, get_u32, get_u64,
};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{ColId, DatabaseId, RowScratch, SchemaId, TenantId};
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

impl DnsRecordCols {
  /// Resolves and caches `dns_record` column slots at startup.
  pub fn from_catalog<C: RelCatalog>(catalog: &C) -> Result<Self> {
    let schema = catalog
      .static_schema(sys_table_id::DNS_RECORD)
      .ok_or(Error::NotFound)?;
    Ok(Self {
      record_id: schema
        .find_col("record_id")
        .ok_or(Error::InvalidRow("missing expected dns_record column"))?,
      tenant_id: schema
        .find_col("tenant_id")
        .ok_or(Error::InvalidRow("missing expected dns_record column"))?,
      zone_id: schema
        .find_col("zone_id")
        .ok_or(Error::InvalidRow("missing expected dns_record column"))?,
      owner_norm: schema
        .find_col("owner_norm")
        .ok_or(Error::InvalidRow("missing expected dns_record column"))?,
      rtype: schema
        .find_col("rtype")
        .ok_or(Error::InvalidRow("missing expected dns_record column"))?,
      ttl: schema
        .find_col("ttl")
        .ok_or(Error::InvalidRow("missing expected dns_record column"))?,
      rdata_wire: schema
        .find_col("rdata_wire")
        .ok_or(Error::InvalidRow("missing expected dns_record column"))?,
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
      DatabaseId::new(1),
      SchemaId::new(1),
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
  // One scratch buffer decodes every row of the scan without per-row allocation.
  let mut scratch = RowScratch::new();
  let mut out = Vec::new();
  loop {
    let count = scan.next_batch(&mut batch, SCAN_BATCH_SIZE).await?;
    if count == 0 {
      break;
    }
    for raw in batch.iter() {
      let row = decode_row_ref_at(
        sys_table_id::DNS_RECORD,
        raw.shard,
        raw.handle,
        raw.val,
        &mut scratch,
        |view| {
          Ok(DnsRecordView {
            record_id: get_u64(view, cols.record_id)?,
            tenant_id: get_u64(view, cols.tenant_id)?,
            zone_id: get_u64(view, cols.zone_id)?,
            owner_norm: get_str(view, cols.owner_norm)?.to_owned(),
            rtype: get_u16(view, cols.rtype)?,
            ttl: get_u32(view, cols.ttl)?,
            rdata_wire: get_bytes(view, cols.rdata_wire)?.to_vec(),
          })
        },
      )?;
      if row.owner_norm == owner_norm && rtype.is_none_or(|kind| kind == row.rtype) {
        out.push(row);
      }
    }
  }
  out.sort_by_key(|row| row.record_id);
  Ok(out)
}
