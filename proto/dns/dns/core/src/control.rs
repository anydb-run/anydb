//! Controlled zone and record upsert/delete primitives over `dns_zone` and `dns_record`.

use core::ops::ControlFlow;

use anydb_rel_sys::{GlobalNameRow, GlobalNameRowKey};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{
  PutMode, RelKey, RelRow, RelStaticTable, RelTxn, RowBuilder, RowBytes, ShardKey,
  static_row_aad_key,
};
use anydb_spi_type::{EngineId, KeyspaceId, RowKeyAad, TenantId};

use crate::{
  error::{Error, Result},
  model::{DnsAllocCategory, RecordRecord, RecordRecordKey, ZoneRecord, ZoneRecordKey},
  platform::DnsPlane,
  validate::{DnsRowOp, validate_record_row, validate_zone_row},
};

const GLOBAL_NAME_KIND_ZONE: u8 = 1;

/// Request arguments for inserting or updating one explicit DNS record.
pub struct RecordUpsertReq<'a> {
  /// Existing record identifier, or `0` to allocate a new one.
  pub record_id: u64,
  /// Owning zone identifier inside the tenant shard.
  pub zone_id: u64,
  /// Raw owner name, normalized before persistence.
  pub owner_name: &'a str,
  /// Numeric record type.
  pub rtype: u16,
  /// Time to live in seconds.
  pub ttl: u32,
  /// Wire-format RDATA bytes.
  pub rdata_wire: &'a [u8],
  /// Update timestamp in Unix milliseconds.
  pub now_ms: u64,
}

fn zone_global_key(name: &str) -> GlobalNameRowKey {
  GlobalNameRowKey {
    kind: GLOBAL_NAME_KIND_ZONE,
    engine_id: EngineId::DNS.get(),
    name: name.to_owned(),
  }
}

fn encode_global_name_row(row: &GlobalNameRow) -> Result<(Vec<u8>, Vec<u8>)> {
  let key = row.key();
  let shard = key.shard_key();
  let handle = key.to_handle();
  let kv_key = static_row_aad_key(GlobalNameRow::TABLE, shard.as_slice(), handle.as_slice())?;
  let mut val = Vec::new();
  {
    let aad = RowKeyAad::new(KeyspaceId::default(), &kv_key);
    let mut builder = RowBuilder::new_with_aad(&mut val, aad);
    row.encode(&mut builder)?;
  }
  Ok((handle.into_vec(), val))
}

impl<S: KvStore + Clone> DnsPlane<S> {
  /// Inserts or updates one authoritative zone and synchronizes its global name claim.
  pub async fn upsert_zone(
    &self,
    tenant_id: TenantId,
    zone_id: u64,
    raw_zone: &str,
    zone_kind: u8,
    now_ms: u64,
  ) -> Result<ZoneRecord> {
    let zone_norm = dns_wire::normalize_name(raw_zone)?;
    let mut txn = self.begin_for(tenant_id, ZoneRecord::TABLE).await?;
    let outcome: Result<ZoneRecord> = async {
      let shard = ShardKey::from_u64(tenant_id.get());
      let existing = if zone_id > 0 {
        ZoneRecord::get(
          &txn,
          &ZoneRecordKey {
            tenant_id: tenant_id.get(),
            zone_id,
          },
        )
        .await?
      } else {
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
        found
      };
      let zone_id = match existing.as_ref() {
        Some(zone) => zone.zone_id,
        None if zone_id > 0 => zone_id,
        None => self.alloc_id(DnsAllocCategory::Zone).await?,
      };
      let created_ms = existing.as_ref().map_or(now_ms, |zone| zone.created_ms);
      let row = ZoneRecord {
        zone_id,
        tenant_id: tenant_id.get(),
        zone_norm: zone_norm.clone(),
        zone_kind,
        created_ms,
        updated_ms: now_ms,
      };
      let op = if existing.is_some() {
        DnsRowOp::Update
      } else {
        DnsRowOp::Insert
      };
      validate_zone_row(&row, op, false)?;
      let new_gkey = zone_global_key(row.zone_norm.as_str());
      match GlobalNameRow::get(&txn, &new_gkey).await? {
        Some(global) => {
          if global.tenant_id != tenant_id.get() {
            return Err(Error::PermissionDenied);
          }
          if global.subject_id != row.zone_id {
            return Err(Error::Conflict);
          }
        }
        None => {
          let global = GlobalNameRow {
            kind: GLOBAL_NAME_KIND_ZONE,
            engine_id: EngineId::DNS.get(),
            name: row.zone_norm.clone(),
            tenant_id: tenant_id.get(),
            subject_id: row.zone_id,
          };
          let (handle, val) = encode_global_name_row(&global)?;
          txn
            .put(
              GlobalNameRow::TABLE,
              &ShardKey::empty(),
              RowBytes::new(&handle, &val),
              PutMode::Insert,
            )
            .await?;
        }
      }
      if let Some(old) = existing.as_ref()
        && old.zone_norm != row.zone_norm
      {
        let old_gkey = zone_global_key(old.zone_norm.as_str());
        if let Some(global) = GlobalNameRow::get(&txn, &old_gkey).await?
          && global.tenant_id == tenant_id.get()
          && global.subject_id == old.zone_id
        {
          GlobalNameRow::remove(&mut txn, &old_gkey).await?;
        }
      }
      ZoneRecord::put(&mut txn, &row).await?;
      Ok(row)
    }
    .await;
    match outcome {
      Ok(row) => {
        txn.commit().await?;
        Ok(row)
      }
      Err(err) => {
        let _ = txn.rollback().await;
        Err(err)
      }
    }
  }

  /// Deletes one zone after verifying it has no active records and releasing its global name.
  pub async fn delete_zone_checked(
    &self,
    tenant_id: TenantId,
    zone_id: u64,
    raw_zone: &str,
  ) -> Result<Option<u64>> {
    let mut txn = self.begin_for(tenant_id, ZoneRecord::TABLE).await?;
    let outcome: Result<Option<u64>> = async {
      let shard = ShardKey::from_u64(tenant_id.get());
      let zone = if zone_id > 0 {
        ZoneRecord::get(
          &txn,
          &ZoneRecordKey {
            tenant_id: tenant_id.get(),
            zone_id,
          },
        )
        .await?
      } else {
        let zone_norm = dns_wire::normalize_name(raw_zone)?;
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
        found
      };
      let Some(zone) = zone else {
        return Ok(None);
      };
      let mut has_active_record = false;
      self
        .visit_shard_rows_until::<RecordRecord, _>(&txn, &shard, |record| {
          if record.zone_id == zone.zone_id {
            has_active_record = true;
            ControlFlow::Break(())
          } else {
            ControlFlow::Continue(())
          }
        })
        .await?;
      validate_zone_row(&zone, DnsRowOp::Delete, has_active_record)?;
      let gkey = zone_global_key(zone.zone_norm.as_str());
      if let Some(global) = GlobalNameRow::get(&txn, &gkey).await?
        && global.tenant_id == tenant_id.get()
        && global.subject_id == zone.zone_id
      {
        GlobalNameRow::remove(&mut txn, &gkey).await?;
      }
      let zkey = ZoneRecordKey {
        tenant_id: tenant_id.get(),
        zone_id: zone.zone_id,
      };
      ZoneRecord::remove(&mut txn, &zkey).await?;
      Ok(Some(zone.zone_id))
    }
    .await;
    match outcome {
      Ok(Some(removed)) => {
        txn.commit().await?;
        Ok(Some(removed))
      }
      Ok(None) => {
        let _ = txn.rollback().await;
        Ok(None)
      }
      Err(err) => {
        let _ = txn.rollback().await;
        Err(err)
      }
    }
  }

  /// Inserts or updates one explicit record after validating it against its owning zone.
  pub async fn upsert_record(
    &self,
    tenant_id: TenantId,
    req: &RecordUpsertReq<'_>,
  ) -> Result<RecordRecord> {
    let owner_norm = dns_wire::normalize_name(req.owner_name)?;
    let record_id = if req.record_id == 0 {
      self.alloc_id(DnsAllocCategory::Record).await?
    } else {
      req.record_id
    };
    let mut txn = self.begin_for(tenant_id, RecordRecord::TABLE).await?;
    let outcome: Result<RecordRecord> = async {
      let zone = ZoneRecord::get(
        &txn,
        &ZoneRecordKey {
          tenant_id: tenant_id.get(),
          zone_id: req.zone_id,
        },
      )
      .await?;
      let existing = if req.record_id > 0 {
        RecordRecord::get(
          &txn,
          &RecordRecordKey {
            tenant_id: tenant_id.get(),
            record_id: req.record_id,
          },
        )
        .await?
      } else {
        None
      };
      let record = RecordRecord {
        record_id,
        tenant_id: tenant_id.get(),
        zone_id: req.zone_id,
        owner_norm: owner_norm.clone(),
        rtype: req.rtype,
        ttl: req.ttl,
        rdata_wire: req.rdata_wire.to_vec(),
        created_ms: existing
          .as_ref()
          .map_or(req.now_ms, |record| record.created_ms),
        updated_ms: req.now_ms,
      };
      let op = if existing.is_some() {
        DnsRowOp::Update
      } else {
        DnsRowOp::Insert
      };
      validate_record_row(&record, op, zone.as_ref())?;
      RecordRecord::put(&mut txn, &record).await?;
      Ok(record)
    }
    .await;
    match outcome {
      Ok(record) => {
        txn.commit().await?;
        Ok(record)
      }
      Err(err) => {
        let _ = txn.rollback().await;
        Err(err)
      }
    }
  }

  /// Deletes one explicit record after validating it against its owning zone.
  pub async fn delete_record(&self, tenant_id: TenantId, record_id: u64) -> Result<bool> {
    let mut txn = self.begin_for(tenant_id, RecordRecord::TABLE).await?;
    let key = RecordRecordKey {
      tenant_id: tenant_id.get(),
      record_id,
    };
    let Some(record) = RecordRecord::get(&txn, &key).await? else {
      let _ = txn.rollback().await;
      return Ok(false);
    };
    let zone_key = ZoneRecordKey {
      tenant_id: tenant_id.get(),
      zone_id: record.zone_id,
    };
    let zone = ZoneRecord::get(&txn, &zone_key).await?;
    if let Err(err) = validate_record_row(&record, DnsRowOp::Delete, zone.as_ref()) {
      let _ = txn.rollback().await;
      return Err(err);
    }
    RecordRecord::remove(&mut txn, &key).await?;
    txn.commit().await?;
    Ok(true)
  }
}
