//! Catalog physical-identity scan used by cross-shard backup root watermarks (`ST1_15`).

use anydb_spi_rel::CatalogBackupScan;
use anydb_spi_type::KeyspaceId;

use super::*;
use crate::key::{parse_obj_key, table_range};

/// Committed catalog physical-identity scan for backup root export.
impl<B: KvStore> Catalog<B> {
  /// Scans every committed table descriptor and returns preserved physical table ids plus
  /// the highest observed physical table id and PostgreSQL OID.
  ///
  /// The scan is ordered and bounded by the shared catalog paging limits. Callers combine
  /// the observed maximum with the durable allocator watermarks so a restored cluster never
  /// reuses an identifier or loses a non-contiguous physical identity.
  pub async fn backup_catalog_scan(&self, budget: TimeoutBudget) -> Result<CatalogBackupScan> {
    let range = table_range(SYS_META_OBJ);
    let ts = self.store_ts_u64(budget).await?;
    let pair_li = match range.try_to_kv_bounds() {
      Some((begin, end)) => self.scan_at(&begin, &end, ts, budget).await?,
      None => Vec::new(),
    };
    let mut preserved_phys_id_li = Vec::with_capacity(pair_li.len());
    let mut max_phys_table_id = 0_i64;
    let mut max_pg_oid = 0_u32;
    for (key, raw) in pair_li {
      let (k_org, k_db, k_schema, k_table) = parse_obj_key(&key).ok_or(Error::CorruptKey)?;
      let meta = TableMeta::decode_for(
        KeyspaceId::DEFAULT,
        OrgId::new(k_org),
        DatabaseId::new(k_db),
        SchemaId::new(k_schema),
        TableId::new(k_table),
        &raw,
      )?;
      preserved_phys_id_li.push(meta.phys_table_id);
      max_phys_table_id = max_phys_table_id.max(meta.phys_table_id);
      max_pg_oid = max_pg_oid.max(meta.pg_oid);
    }
    preserved_phys_id_li.sort_unstable();
    preserved_phys_id_li.dedup();
    Ok(CatalogBackupScan {
      preserved_phys_id_li,
      max_phys_table_id,
      max_pg_oid,
    })
  }
}
