//! DNS zones, explicit records, global lookup, and cascade cleanup over `rel` static tables.

use core::ops::ControlFlow;

use anydb_rel_sys::{GlobalNameRow, GlobalNameRowKey};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{
  PutMode, RelIndex, RelKey, RelRow, RelScan, RelStaticTable, RelTxn, RowBatch, RowBuilder,
  RowBytes, RowRange, ShardKey, StaticTable, decode_static_row_at, static_row_aad_key,
};
use anydb_spi_tenant::AncestorPath;
use anydb_spi_type::{
  DatabaseId, Datum, EngineId, IndexId, KeyspaceId, RowKeyAad, RowScratch, SchemaId, TableId,
  TenantId,
};

use crate::{
  error::{Error, Result},
  model::{
    DnsAllocCategory, RecordRecord, RecordRecordKey, ZONE_SYSTEM, ZONE_TENANT, ZoneRecord,
    ZoneRecordKey,
  },
  platform::DnsPlane,
  validate::{DnsRowOp, validate_record_row, validate_zone_row},
};

const GLOBAL_NAME_KIND_ZONE: u8 = 1;
const ZONE_IDX_NAME: IndexId = IndexId::new(1);
const RECORD_IDX_OWNER_RTYPE: IndexId = IndexId::new(1);
const RECORD_IDX_OWNER: IndexId = IndexId::new(2);
const RECORD_IDX_ZONE: IndexId = IndexId::new(3);
const SCAN_BATCH_SIZE: usize = 256;
// Each RelTxn::delete removes the primary row key plus every active secondary index key.
// Keep cascade purge batches within both the 256-row and 512-KV-key per-transaction budgets.
const PURGE_MAX_KV_DELETE: usize = 512;
const ZONE_KV_DELETE_PER_ROW: usize =
  (1 + ZoneRecord::SCHEMA.index_li.len()) + (1 + GlobalNameRow::SCHEMA.index_li.len());
const RECORD_KV_DELETE_PER_ROW: usize = 1 + RecordRecord::SCHEMA.index_li.len();
const ZONE_PURGE_BATCH: usize = purge_batch_for(ZONE_KV_DELETE_PER_ROW);
const RECORD_PURGE_BATCH: usize = purge_batch_for(RECORD_KV_DELETE_PER_ROW);

const fn purge_batch_for(kv_deletes_per_row: usize) -> usize {
  let by_kv = PURGE_MAX_KV_DELETE / kv_deletes_per_row;
  let capped = if by_kv < SCAN_BATCH_SIZE {
    by_kv
  } else {
    SCAN_BATCH_SIZE
  };
  if capped == 0 { 1 } else { capped }
}

/// Request arguments for inserting one explicit DNS record.
pub struct RecordReq<'a> {
  /// Owning tenant.
  pub tenant_id: TenantId,
  /// Owning zone identifier.
  pub zone_id: u64,
  /// Raw owner name.
  pub owner_name: &'a str,
  /// Numeric record type.
  pub rtype: u16,
  /// Time to live in seconds.
  pub ttl: u32,
  /// Wire-format RDATA bytes.
  pub rdata_wire: &'a [u8],
  /// Creation timestamp.
  pub now_ms: u64,
}

fn decode_row_val<R: RelRow>(shard: &[u8], handle: &[u8], val: &[u8]) -> Result<R> {
  let mut scratch = RowScratch::new();
  Ok(decode_static_row_at::<R>(
    R::TABLE,
    shard,
    handle,
    val,
    &mut scratch,
  )?)
}

type EncodedRow = (Vec<u8>, Vec<u8>);

fn encode_row_bytes<R: RelRow>(row: &R) -> Result<EncodedRow> {
  let key = row.key();
  let shard = key.shard_key();
  let handle = key.to_handle();
  let kv_key = static_row_aad_key(R::TABLE, shard.as_slice(), handle.as_slice())?;
  let mut val = Vec::new();
  {
    let aad = RowKeyAad::new(KeyspaceId::default(), &kv_key);
    let mut builder = RowBuilder::new_with_aad(&mut val, aad);
    row.encode(&mut builder)?;
  }
  Ok((handle.into_vec(), val))
}

impl<S: KvStore + Clone> DnsPlane<S> {
  pub(super) async fn begin_for(
    &self,
    tenant_id: TenantId,
    table: TableId,
  ) -> Result<anydb_store::KvRelTxn<S>> {
    Ok(
      self
        .rel
        .begin(tenant_id, DatabaseId::new(1), SchemaId::new(1), table)
        .await?,
    )
  }

  /// Creates one authoritative zone with a global unique name claim in `global_name` (252).
  pub async fn create_zone(
    &self,
    tenant_id: TenantId,
    raw_zone: &str,
    is_system: bool,
    now_ms: u64,
  ) -> Result<ZoneRecord> {
    if is_system && !tenant_id.is_root() {
      return Err(Error::PermissionDenied);
    }
    let zone_norm = dns_wire::normalize_name(raw_zone)?;
    if zone_norm.is_empty() {
      return Err(Error::InvalidArgument("empty zone name"));
    }
    let zone_kind = if is_system { ZONE_SYSTEM } else { ZONE_TENANT };
    let candidate = ZoneRecord {
      zone_id: 1,
      tenant_id: tenant_id.get(),
      zone_norm: zone_norm.clone(),
      zone_kind,
      created_ms: now_ms,
      updated_ms: now_ms,
    };
    validate_zone_row(&candidate, DnsRowOp::Insert, false)?;
    let zone_id = self.alloc_id(DnsAllocCategory::Zone).await?;
    let mut txn = self.begin_for(tenant_id, ZoneRecord::TABLE).await?;
    let global_row = GlobalNameRow {
      kind: GLOBAL_NAME_KIND_ZONE,
      engine_id: EngineId::DNS.get(),
      name: zone_norm.clone(),
      tenant_id: tenant_id.get(),
      subject_id: zone_id,
    };
    let (g_handle, g_val) = encode_row_bytes(&global_row)?;
    txn
      .put(
        GlobalNameRow::TABLE,
        &ShardKey::empty(),
        RowBytes::new(&g_handle, &g_val),
        PutMode::Insert,
      )
      .await?;

    let record = ZoneRecord {
      zone_id,
      tenant_id: tenant_id.get(),
      zone_norm,
      zone_kind,
      created_ms: now_ms,
      updated_ms: now_ms,
    };
    let (z_handle, z_val) = encode_row_bytes(&record)?;
    txn
      .put(
        ZoneRecord::TABLE,
        &ShardKey::from_u64(tenant_id.get()),
        RowBytes::new(&z_handle, &z_val),
        PutMode::Insert,
      )
      .await?;
    txn.commit().await?;
    Ok(record)
  }

  /// Resolves a normalized zone name via `global_name` (252) to `(tenant_id, zone_id)`.
  pub async fn find_zone_global(&self, zone_norm: &str) -> Result<Option<(TenantId, u64)>> {
    let txn = self.begin_for(TenantId::ROOT, GlobalNameRow::TABLE).await?;
    let key = GlobalNameRowKey {
      kind: GLOBAL_NAME_KIND_ZONE,
      engine_id: EngineId::DNS.get(),
      name: zone_norm.to_ascii_lowercase(),
    };
    let Some(row) = GlobalNameRow::get(&txn, &key).await? else {
      return Ok(None);
    };
    let Some(tenant_id) = TenantId::new(row.tenant_id) else {
      return Err(Error::InvalidRow("zero zone tenant_id"));
    };
    Ok(Some((tenant_id, row.subject_id)))
  }

  /// Resolves the longest matching zone and its owning tenant for `qname_norm` in one transaction.
  pub async fn find_zone(&self, qname_norm: &str) -> Result<Option<(TenantId, ZoneRecord)>> {
    Ok(self.find_zone_with_probes(qname_norm).await?.0)
  }

  /// Resolves the longest matching zone for `qname_norm` and returns every candidate zone
  /// name probed while selecting it, from `qname_norm` down to the matched suffix.
  pub async fn find_zone_with_probes(
    &self,
    qname_norm: &str,
  ) -> Result<(Option<(TenantId, ZoneRecord)>, Vec<String>)> {
    let txn = self.begin_for(TenantId::ROOT, GlobalNameRow::TABLE).await?;
    let mut candidate = qname_norm;
    let mut probes = Vec::new();
    loop {
      if !candidate.is_empty() {
        let probe = candidate.to_ascii_lowercase();
        probes.push(probe.clone());
        let key = GlobalNameRowKey {
          kind: GLOBAL_NAME_KIND_ZONE,
          engine_id: EngineId::DNS.get(),
          name: probe,
        };
        if let Some(row) = GlobalNameRow::get(&txn, &key).await? {
          let Some(tenant_id) = TenantId::new(row.tenant_id) else {
            return Err(Error::InvalidRow("zero zone tenant_id"));
          };
          let zkey = ZoneRecordKey {
            tenant_id: tenant_id.get(),
            zone_id: row.subject_id,
          };
          if let Some(zone) = ZoneRecord::get(&txn, &zkey).await? {
            return Ok((Some((tenant_id, zone)), probes));
          }
        }
      }
      let Some((_, rest)) = candidate.split_once('.') else {
        break;
      };
      candidate = rest;
    }
    Ok((None, probes))
  }

  /// Loads one zone row.
  pub async fn get_zone(&self, tenant_id: TenantId, zone_id: u64) -> Result<Option<ZoneRecord>> {
    let txn = self.begin_for(tenant_id, ZoneRecord::TABLE).await?;
    let key = ZoneRecordKey {
      tenant_id: tenant_id.get(),
      zone_id,
    };
    Ok(ZoneRecord::get(&txn, &key).await?)
  }

  /// Looks up one zone by normalized name within a tenant shard.
  pub async fn zone_by_name(
    &self,
    tenant_id: TenantId,
    raw_zone: &str,
  ) -> Result<Option<ZoneRecord>> {
    let zone_norm = dns_wire::normalize_name(raw_zone)?;
    let txn = self.begin_for(tenant_id, ZoneRecord::TABLE).await?;
    let key_li = [
      Datum::Uint8(tenant_id.get()),
      Datum::Text(zone_norm.as_str()),
    ];
    let shard = ShardKey::from_u64(tenant_id.get());
    let handle_li = txn
      .lookup(ZoneRecord::TABLE, &shard, ZONE_IDX_NAME, &key_li)
      .await?;
    let shard = ShardKey::from_u64(tenant_id.get());
    for handle in handle_li {
      let decoded_key = ZoneRecordKey::decode(handle.as_slice())?;
      let key = ZoneRecordKey {
        tenant_id: tenant_id.get(),
        zone_id: decoded_key.zone_id,
      };
      if let Some(zone) = ZoneRecord::get(&txn, &key).await?
        && zone.zone_norm == zone_norm
      {
        return Ok(Some(zone));
      }
    }
    let mut found = None;
    self
      .visit_shard_rows_until::<ZoneRecord, _>(&txn, &shard, |zone| {
        if zone.zone_norm == zone_norm {
          found = Some(zone);
          ControlFlow::Break(())
        } else {
          ControlFlow::Continue(())
        }
      })
      .await?;
    Ok(found)
  }

  /// Deletes one zone and all its explicit records, releasing the global zone key.
  pub async fn delete_zone(&self, tenant_id: TenantId, zone_id: u64) -> Result<bool> {
    let mut txn = self.begin_for(tenant_id, ZoneRecord::TABLE).await?;
    let zkey = ZoneRecordKey {
      tenant_id: tenant_id.get(),
      zone_id,
    };
    let Some(zone) = ZoneRecord::get(&txn, &zkey).await? else {
      return Ok(false);
    };
    if zone.zone_kind == ZONE_SYSTEM && !tenant_id.is_root() {
      return Err(Error::PermissionDenied);
    }
    let gkey = GlobalNameRowKey {
      kind: GLOBAL_NAME_KIND_ZONE,
      engine_id: EngineId::DNS.get(),
      name: zone.zone_norm,
    };
    if let Some(global) = GlobalNameRow::get(&txn, &gkey).await?
      && global.tenant_id == tenant_id.get()
      && global.subject_id == zone_id
    {
      GlobalNameRow::remove(&mut txn, &gkey).await?;
    }
    let record_key_li = [Datum::Uint8(tenant_id.get()), Datum::Uint8(zone_id)];
    let shard = ShardKey::from_u64(tenant_id.get());
    let handle_li = txn
      .lookup(RecordRecord::TABLE, &shard, RECORD_IDX_ZONE, &record_key_li)
      .await?;
    if handle_li.is_empty() {
      let mut record_ids = Vec::new();
      self
        .visit_shard_rows_until::<RecordRecord, _>(&txn, &shard, |record| {
          if record.zone_id == zone_id {
            record_ids.push(record.record_id);
          }
          ControlFlow::Continue(())
        })
        .await?;
      for record_id in record_ids {
        let full_key = RecordRecordKey {
          tenant_id: tenant_id.get(),
          record_id,
        };
        RecordRecord::remove(&mut txn, &full_key).await?;
      }
    } else {
      for handle in handle_li {
        let rkey = RecordRecordKey::decode(handle.as_slice())?;
        let full_key = RecordRecordKey {
          tenant_id: tenant_id.get(),
          record_id: rkey.record_id,
        };
        RecordRecord::remove(&mut txn, &full_key).await?;
      }
    }
    ZoneRecord::remove(&mut txn, &zkey).await?;
    txn.commit().await?;
    Ok(true)
  }

  /// Deletes a zone when `caller` lies on the target tenant ancestor path.
  pub async fn delete_zone_managed(
    &self,
    caller: TenantId,
    target_ancestor_li: &[TenantId],
    target_tenant: TenantId,
    zone_id: u64,
  ) -> Result<bool> {
    let path = AncestorPath::from_slice(target_ancestor_li)?;
    if !path.contains(caller) {
      return Err(Error::PermissionDenied);
    }
    if let Some(zone) = self.get_zone(target_tenant, zone_id).await?
      && zone.zone_kind == ZONE_SYSTEM
      && !caller.is_root()
    {
      return Err(Error::PermissionDenied);
    }
    self.delete_zone(target_tenant, zone_id).await
  }

  /// Inserts one explicit record after checking zone ownership and wire payload.
  pub async fn put_record(&self, req: &RecordReq<'_>) -> Result<RecordRecord> {
    let Some(zone) = self.get_zone(req.tenant_id, req.zone_id).await? else {
      return Err(Error::NotFound);
    };
    let owner_norm = dns_wire::normalize_name(req.owner_name)?;
    if owner_norm.is_empty() {
      return Err(Error::InvalidArgument("empty owner name"));
    }
    let mut record = RecordRecord {
      record_id: 1,
      tenant_id: req.tenant_id.get(),
      zone_id: req.zone_id,
      owner_norm,
      rtype: req.rtype,
      ttl: req.ttl,
      rdata_wire: req.rdata_wire.to_vec(),
      created_ms: req.now_ms,
      updated_ms: req.now_ms,
    };
    validate_record_row(&record, DnsRowOp::Insert, Some(&zone))?;
    record.record_id = self.alloc_id(DnsAllocCategory::Record).await?;
    let mut txn = self.begin_for(req.tenant_id, RecordRecord::TABLE).await?;
    let (handle, val) = encode_row_bytes(&record)?;
    txn
      .put(
        RecordRecord::TABLE,
        &ShardKey::from_u64(req.tenant_id.get()),
        RowBytes::new(&handle, &val),
        PutMode::Insert,
      )
      .await?;
    txn.commit().await?;
    Ok(record)
  }

  /// Opens a read transaction scoped to `dns_record` for multi-owner lookups.
  pub async fn begin_record_read(&self, tenant_id: TenantId) -> Result<anydb_store::KvRelTxn<S>> {
    self.begin_for(tenant_id, RecordRecord::TABLE).await
  }

  /// Returns explicit records matching one owner and optional record type.
  pub async fn lookup_explicit(
    &self,
    tenant_id: TenantId,
    zone_id: u64,
    raw_owner: &str,
    rtype: Option<u16>,
  ) -> Result<Vec<RecordRecord>> {
    let txn = self.begin_record_read(tenant_id).await?;
    self
      .lookup_explicit_in(&txn, tenant_id, zone_id, raw_owner, rtype)
      .await
  }

  /// Returns explicit records matching one owner and optional record type inside `txn`.
  pub async fn lookup_explicit_in(
    &self,
    txn: &anydb_store::KvRelTxn<S>,
    tenant_id: TenantId,
    zone_id: u64,
    raw_owner: &str,
    rtype: Option<u16>,
  ) -> Result<Vec<RecordRecord>> {
    let owner_norm = dns_wire::normalize_name(raw_owner)?;
    let shard = ShardKey::from_u64(tenant_id.get());
    let handle_li = match rtype {
      Some(code) => {
        let key_li = [
          Datum::Uint8(tenant_id.get()),
          Datum::Uint8(zone_id),
          Datum::Text(owner_norm.as_str()),
          Datum::Uint2(code),
        ];
        txn
          .lookup(RecordRecord::TABLE, &shard, RECORD_IDX_OWNER_RTYPE, &key_li)
          .await?
      }
      None => {
        let key_li = [
          Datum::Uint8(tenant_id.get()),
          Datum::Uint8(zone_id),
          Datum::Text(owner_norm.as_str()),
        ];
        txn
          .lookup(RecordRecord::TABLE, &shard, RECORD_IDX_OWNER, &key_li)
          .await?
      }
    };
    let mut out = Vec::with_capacity(handle_li.len());
    if handle_li.is_empty() {
      self
        .visit_shard_rows_until::<RecordRecord, _>(txn, &shard, |record| {
          if record.zone_id == zone_id
            && record.owner_norm == owner_norm
            && rtype.is_none_or(|kind| kind == record.rtype)
          {
            out.push(record);
          }
          ControlFlow::Continue(())
        })
        .await?;
    } else {
      for handle in handle_li {
        let decoded_key = RecordRecordKey::decode(handle.as_slice())?;
        let key = RecordRecordKey {
          tenant_id: tenant_id.get(),
          record_id: decoded_key.record_id,
        };
        if let Some(record) = RecordRecord::get(txn, &key).await?
          && record.zone_id == zone_id
          && record.owner_norm == owner_norm
          && rtype.is_none_or(|kind| kind == record.rtype)
        {
          out.push(record);
        }
      }
    }
    out.sort_by_key(|record| record.record_id);
    Ok(out)
  }

  /// Releases all global DNS keys of one retired tenant and removes its DNS table rows
  /// across bounded paginated transactions (`<= 256` rows and `<= 512` KV keys per transaction).
  pub async fn cascade_purge_tenant(&self, tenant_id: TenantId) -> Result<usize> {
    let mut removed = 0usize;
    let shard = ShardKey::from_u64(tenant_id.get());

    let mut zone_cursor = Vec::new();
    let mut batch = RowBatch::new();
    loop {
      let mut txn = self.begin_for(tenant_id, ZoneRecord::TABLE).await?;
      let (page_cnt, next_cursor, zone_li) = {
        let mut scan = txn
          .scan(
            ZoneRecord::TABLE,
            &RowRange::forward(shard.clone(), zone_cursor, Vec::new(), ZONE_PURGE_BATCH),
          )
          .await?;
        let cnt = scan.next_batch(&mut batch, ZONE_PURGE_BATCH).await?;
        let mut next = Vec::new();
        let mut rows = Vec::with_capacity(cnt);
        for raw in batch.iter() {
          next = raw.handle.to_vec();
          rows.push(decode_row_val::<ZoneRecord>(
            raw.shard, raw.handle, raw.val,
          )?);
        }
        next.push(0);
        (cnt, next, rows)
      };
      if page_cnt == 0 {
        let _ = txn.rollback().await;
        break;
      }
      for zone in &zone_li {
        let gkey = GlobalNameRowKey {
          kind: GLOBAL_NAME_KIND_ZONE,
          engine_id: EngineId::DNS.get(),
          name: zone.zone_norm.clone(),
        };
        if let Some(global) = GlobalNameRow::get(&txn, &gkey).await?
          && global.tenant_id == tenant_id.get()
          && global.subject_id == zone.zone_id
        {
          GlobalNameRow::remove(&mut txn, &gkey).await?;
          removed += 1;
        }
        ZoneRecord::remove(&mut txn, &zone.key()).await?;
        removed += 1;
      }
      txn.commit().await?;
      if page_cnt < ZONE_PURGE_BATCH {
        break;
      }
      zone_cursor = next_cursor;
    }

    let mut record_cursor = Vec::new();
    loop {
      let mut txn = self.begin_for(tenant_id, RecordRecord::TABLE).await?;
      let (page_cnt, next_cursor, key_li) = {
        let mut scan = txn
          .scan(
            RecordRecord::TABLE,
            &RowRange::forward(shard.clone(), record_cursor, Vec::new(), RECORD_PURGE_BATCH),
          )
          .await?;
        let cnt = scan.next_batch(&mut batch, RECORD_PURGE_BATCH).await?;
        let mut next = Vec::new();
        let mut keys = Vec::with_capacity(cnt);
        for raw in batch.iter() {
          next = raw.handle.to_vec();
          let decoded = decode_row_val::<RecordRecord>(raw.shard, raw.handle, raw.val)?;
          keys.push(decoded.key());
        }
        next.push(0);
        (cnt, next, keys)
      };
      if page_cnt == 0 {
        let _ = txn.rollback().await;
        break;
      }
      for key in &key_li {
        RecordRecord::remove(&mut txn, key).await?;
        removed += 1;
      }
      txn.commit().await?;
      if page_cnt < RECORD_PURGE_BATCH {
        break;
      }
      record_cursor = next_cursor;
    }

    Ok(removed)
  }

  pub(super) async fn visit_shard_rows_until<R: RelRow, F>(
    &self,
    txn: &anydb_store::KvRelTxn<S>,
    shard: &ShardKey,
    mut on_row: F,
  ) -> Result<()>
  where
    F: FnMut(R) -> ControlFlow<()>,
  {
    let mut cursor = Vec::new();
    let mut batch = RowBatch::new();
    loop {
      let mut scan = txn
        .scan(
          R::TABLE,
          &RowRange::forward(shard.clone(), cursor, Vec::new(), SCAN_BATCH_SIZE),
        )
        .await?;
      let cnt = scan.next_batch(&mut batch, SCAN_BATCH_SIZE).await?;
      if cnt == 0 {
        break;
      }
      let mut next = Vec::new();
      for raw in batch.iter() {
        next = raw.handle.to_vec();
        let row = decode_row_val::<R>(raw.shard, raw.handle, raw.val)?;
        if on_row(row).is_break() {
          return Ok(());
        }
      }
      if cnt < SCAN_BATCH_SIZE {
        break;
      }
      next.push(0);
      cursor = next;
    }
    Ok(())
  }
}
