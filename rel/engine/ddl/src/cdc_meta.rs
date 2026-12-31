//! Shared control-plane CDC range definitions, invalidation projection, and GC barriers.

use core::{cell::RefCell, mem::take, result::Result as StdResult};
use std::time::Instant;

use anydb_base::{DatabaseId, OrgId, SchemaId, TableId, Tso};
use anydb_catalog::{
  CatalogInvalidation, META_STREAM_END, MetaStream, SYS_ADVISORY_LOCK, SYS_AUTOID,
  SYS_CANCEL_SIGNAL, SYS_META_DB, SYS_NODE_LEASE, is_advisory_key, is_db_aux_key, is_system_key,
  parse_autoid_key, parse_db_name_key, parse_meta_name_key, table_boundary, table_id_of,
};
use anydb_cdc::{CdcChange, Error as CdcError, InvalidationKey, PipelineCfg};
use anydb_rel_sys::{
  CredentialRow, GlobalNameRow, GlobalRouteRow, GrantRow, PrincipalMemberRow, PrincipalPgRow,
  PrincipalRow, ResourceRow, TenantChildRow, TenantRow,
};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{RelRow, RowKeyAad, SpiRowCodec, StaticTable};
use anydb_spi_type::{
  EngineId, KeyspaceCodec, KeyspaceId, KeyspaceSlot, RowScratch, TableId as SpiTableId,
};
use anydb_store::{decode_kv_key, rel_colocated_domain_range, rel_table_range};
use ihash::{HashMap, hash64};

use crate::{GcQueue, GcRun, GcTarget, Result, SafePointPlane};

/// Half-open logical key range of one control-plane subscription.
pub type ControlKeyRange = (Vec<u8>, Vec<u8>);

/// Mutable queue of catalog rows awaiting safe-point destruction.
pub type CatalogGcQueue = GcQueue;

/// Table id for `database_ext` (`pg_engine` static control-plane extension table 22).
const DATABASE_EXT_TABLE_ID: SpiTableId = SpiTableId::new(22);

/// Control-plane `anydb_rel_sys` tables projected onto tenant invalidations.
const REL_SYS_CONTROL_TABLES: [SpiTableId; 8] = [
  TenantRow::SCHEMA.table_id,
  PrincipalRow::SCHEMA.table_id,
  CredentialRow::SCHEMA.table_id,
  ResourceRow::SCHEMA.table_id,
  GrantRow::SCHEMA.table_id,
  PrincipalPgRow::SCHEMA.table_id,
  PrincipalMemberRow::SCHEMA.table_id,
  DATABASE_EXT_TABLE_ID,
];

/// Global non-colocated name/route directory tables.
const REL_SYS_GLOBAL_NAME_TABLES: [SpiTableId; 2] = [
  GlobalRouteRow::SCHEMA.table_id,
  GlobalNameRow::SCHEMA.table_id,
];

/// Decodes a `TenantRow` from a `SpiRowCodec`-encoded row value using the caller's scratch arena.
fn decode_tenant_row(
  kv_key: &[u8],
  raw: &[u8],
  scratch: &mut RowScratch,
) -> StdResult<TenantRow, String> {
  let aad = RowKeyAad::new(KeyspaceId::default(), kv_key);
  let decoded = SpiRowCodec
    .decode_row_with_aad(TenantRow::SCHEMA.col_li, raw, &[], scratch, aad)
    .map_err(|err| err.to_string())?;
  TenantRow::decode(&decoded).map_err(|err| err.to_string())
}

/// Whether `raw` matches a static `R03` control-plane table that can also appear
/// under the non-colocated `b't'` domain.
fn is_rel_sys_table_id(raw: i64) -> bool {
  let Ok(id) = u64::try_from(raw) else {
    return false;
  };
  let table_id = SpiTableId::new(id);
  REL_SYS_CONTROL_TABLES.contains(&table_id)
    || REL_SYS_GLOBAL_NAME_TABLES.contains(&table_id)
    || table_id == TenantChildRow::SCHEMA.table_id
}

/// Projects one committed change onto every cache family it invalidates.
///
/// Catalog/system keys (`b't'` below `SYSTEM_TABLE_END`) are matched by their
/// typed catalog/system parsers before `decode_kv_key`, while non-colocated
/// `R03` control-plane rows sharing low numeric table IDs (`1..=5`, e.g.
/// `TENANT` vs `SYS_META_DB` or `PRINCIPAL` vs `SYS_META_SCHEMA`) fall through
/// cleanly to `decode_kv_key`. Fails closed with `warn!` on corrupt `TENANT`
/// payloads or corrupt `R03` control-plane keys.
pub fn push_change_invalidation_li(
  change: &CdcChange,
  row_scratch: &mut RowScratch,
  out_li: &mut Vec<InvalidationKey>,
) {
  let key = change.key.as_slice();
  if is_system_key(key) {
    if is_advisory_key(key) {
      if change.value().is_none() {
        out_li.push(InvalidationKey::Advisory);
      }
      return;
    }
    if let Some(parsed) = parse_autoid_key(key) {
      let watermark = change
        .value()
        .and_then(|raw| <[u8; 8]>::try_from(raw).ok())
        .map(i64::from_be_bytes);
      out_li.push(InvalidationKey::AutoId {
        org_id: OrgId::new(parsed.org_id),
        db_id: DatabaseId::new(parsed.db_id),
        kind: parsed.kind,
        object_id: parsed.object_id,
        sub_id: parsed.sub_id,
        watermark,
      });
      return;
    }
    let value = change.value().unwrap_or(&[]);
    if let Some(msg) = MetaStream::invalidation_of(key, value) {
      let invalidation = if change.value().is_none()
        && table_id_of(key) == Some(SYS_META_DB)
        && let CatalogInvalidation::Database { org_id, db_id } = msg
      {
        InvalidationKey::DatabaseDropped {
          org_id: OrgId::new(org_id),
          db_id: DatabaseId::new(db_id),
        }
      } else {
        msg.to_invalidation_key()
      };
      out_li.push(invalidation);
      return;
    }
    let is_catalog_aux_key = parse_db_name_key(key).is_some()
      || parse_meta_name_key(key).is_some()
      || is_db_aux_key(key)
      || table_id_of(key).is_some_and(|table_id| !is_rel_sys_table_id(table_id));
    if is_catalog_aux_key {
      return;
    }
  }

  match decode_kv_key(key) {
    Ok(Some(decoded)) => {
      let rel_table = decoded.table();
      let tid = TenantRow::SCHEMA.table_id;
      let is_name_dir = rel_table == TenantChildRow::SCHEMA.table_id
        || rel_table == GlobalRouteRow::SCHEMA.table_id
        || rel_table == GlobalNameRow::SCHEMA.table_id;
      let is_control = REL_SYS_CONTROL_TABLES.contains(&rel_table) || is_name_dir;
      if is_control {
        if is_name_dir {
          out_li.push(InvalidationKey::OrgName {
            name_hash: hash64(key),
          });
        }
        let tenant_opt = <[u8; 8]>::try_from(decoded.shard())
          .ok()
          .map(u64::from_be_bytes);
        if let Some(raw_tid) = tenant_opt {
          let org_id = OrgId::new(raw_tid);
          if rel_table == tid && decoded.is_row() {
            match change.value() {
              None => {
                for engine in EngineId::CORE {
                  out_li.push(InvalidationKey::OrgRevoked { org_id, engine });
                }
              }
              Some(raw) => match decode_tenant_row(key, raw, row_scratch) {
                Ok(row) => {
                  let mut revoked = false;
                  for engine in EngineId::CORE {
                    let bit = 1_u64.checked_shl(u32::from(engine.get())).unwrap_or(0);
                    if row.suspended || (row.engine_mask & bit) == 0 {
                      out_li.push(InvalidationKey::OrgRevoked { org_id, engine });
                      revoked = true;
                    }
                  }
                  if !revoked {
                    out_li.push(InvalidationKey::Org { org_id });
                  }
                }
                Err(err) => {
                  log::warn!(
                    "corrupt TENANT payload in CDC for org {}; revoking all engines fail-closed: {err}",
                    org_id.get()
                  );
                  for engine in EngineId::CORE {
                    out_li.push(InvalidationKey::OrgRevoked { org_id, engine });
                  }
                }
              },
            }
          } else {
            out_li.push(InvalidationKey::Org { org_id });
          }
        } else if rel_table != GlobalRouteRow::SCHEMA.table_id
          && rel_table != GlobalNameRow::SCHEMA.table_id
        {
          out_li.push(InvalidationKey::All);
        }
      }
    }
    Err(err) => {
      log::warn!(
        "corrupt R03 control-plane CDC key (len={}); invalidating all caches fail-closed: {err}",
        key.len()
      );
      out_li.push(InvalidationKey::All);
    }
    Ok(None) => {}
  }
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum CoalesceSlot {
  Exact(InvalidationKey),
  Table(OrgId, DatabaseId, SchemaId, TableId),
}

/// Coalesces one CDC batch into unique invalidations while preserving emit order.
pub fn coalesce_batch_invalidation_li(
  change_li: &[CdcChange],
  out_li: &mut Vec<(InvalidationKey, Tso)>,
) {
  out_li.clear();
  if change_li.is_empty() {
    return;
  }
  let mut slot_map: HashMap<CoalesceSlot, usize> = HashMap::default();
  let mut scratch: Vec<InvalidationKey> = Vec::new();
  let mut row_scratch = RowScratch::new();
  for change in change_li.iter().rev() {
    scratch.clear();
    push_change_invalidation_li(change, &mut row_scratch, &mut scratch);
    for &key in scratch.iter().rev() {
      match key {
        InvalidationKey::Table {
          org_id,
          db_id,
          schema_id,
          table_id,
          new_epoch,
        } => {
          let slot = CoalesceSlot::Table(org_id, db_id, schema_id, table_id);
          if let Some(&idx) = slot_map.get(&slot) {
            if let InvalidationKey::Table {
              new_epoch: prev_epoch,
              ..
            } = &mut out_li[idx].0
            {
              *prev_epoch = (*prev_epoch).max(new_epoch);
            }
          } else {
            let idx = out_li.len();
            out_li.push((key, change.commit_ts));
            slot_map.insert(slot, idx);
          }
        }
        _ => {
          let slot = CoalesceSlot::Exact(key);
          slot_map.entry(slot).or_insert_with(|| {
            let idx = out_li.len();
            out_li.push((key, change.commit_ts));
            idx
          });
        }
      }
    }
  }
  out_li.reverse();
}

/// Logical key ranges scanned by the shared control-plane metadata feed.
pub fn sys_meta_range() -> Vec<ControlKeyRange> {
  let mut range_li = Vec::with_capacity(1 + REL_SYS_CONTROL_TABLES.len() + 5);
  range_li.push(rel_colocated_domain_range());
  for table in REL_SYS_CONTROL_TABLES {
    if let Ok(range) = rel_table_range(false, &[], table) {
      range_li.push(range);
    }
  }
  range_li.extend([
    (table_boundary(SYS_META_DB), table_boundary(META_STREAM_END)),
    (
      table_boundary(SYS_NODE_LEASE),
      table_boundary(SYS_NODE_LEASE.saturating_add(1)),
    ),
    (
      table_boundary(SYS_ADVISORY_LOCK),
      table_boundary(SYS_ADVISORY_LOCK.saturating_add(1)),
    ),
    (
      table_boundary(SYS_CANCEL_SIGNAL),
      table_boundary(SYS_CANCEL_SIGNAL.saturating_add(1)),
    ),
    (
      table_boundary(SYS_AUTOID),
      table_boundary(SYS_AUTOID.saturating_add(1)),
    ),
  ]);
  range_li
}

/// Appends the non-colocated global route/name control table ranges to `cfg`.
#[must_use]
pub fn append_global_name_route_ranges(mut cfg: PipelineCfg) -> PipelineCfg {
  for table in REL_SYS_GLOBAL_NAME_TABLES {
    if let Ok((start, end)) = rel_table_range(false, &[], table) {
      cfg = cfg.with_key_range(start, end);
    }
  }
  cfg
}

/// Builds the control-plane subscription configuration for `SYS` metadata and catalog tables.
#[must_use]
pub fn sys_meta_cfg(start_ts: Tso) -> PipelineCfg {
  let mut cfg = PipelineCfg::for_slot(KeyspaceSlot::Sys, start_ts);
  cfg.old_value = false;
  cfg.filter_loop = false;
  for (start, end) in sys_meta_range() {
    cfg = cfg.with_key_range(start, end);
  }
  cfg
}

/// Builds a tight R03 control-plane + `SYS_AUTOID` subscription for dedicated `SYS` keyspace feeds.
#[must_use]
pub fn sys_control_cfg(start_ts: Tso) -> PipelineCfg {
  let mut cfg = PipelineCfg::for_slot(KeyspaceSlot::Sys, start_ts);
  cfg.old_value = false;
  cfg.filter_loop = false;
  let (coloc_start, coloc_end) = rel_colocated_domain_range();
  cfg = cfg.with_key_range(coloc_start, coloc_end);
  for table in REL_SYS_CONTROL_TABLES {
    if let Ok((start, end)) = rel_table_range(false, &[], table) {
      cfg = cfg.with_key_range(start, end);
    }
  }
  cfg = append_global_name_route_ranges(cfg);
  cfg.with_key_range(
    table_boundary(SYS_AUTOID),
    table_boundary(SYS_AUTOID.saturating_add(1)),
  )
}

/// Restores the temporarily moved GC queue even when the drain future is cancelled.
struct QueueGuard<'a> {
  slot: &'a RefCell<CatalogGcQueue>,
  queue: CatalogGcQueue,
}

impl<'a> QueueGuard<'a> {
  fn take(slot: &'a RefCell<CatalogGcQueue>) -> Self {
    Self {
      slot,
      queue: take(&mut *slot.borrow_mut()),
    }
  }
}

impl Drop for QueueGuard<'_> {
  fn drop(&mut self) {
    *self.slot.borrow_mut() = take(&mut self.queue);
  }
}

/// Advances the safe point of `keyspace` and drains eligible GC tasks.
pub async fn advance_gc<P: SafePointPlane, B: KvStore>(
  slot: &RefCell<CatalogGcQueue>,
  keyspace: &KeyspaceCodec,
  safe_point: &P,
  backend: &B,
  run: GcRun<'_>,
) -> Result<usize> {
  if run.policy.ttl <= 0 {
    return Err(CdcError::InvalidSafePointTtl.into());
  }
  let mut guard = QueueGuard::take(slot);
  guard
    .queue
    .advance_and_drain(keyspace, safe_point, backend, run)
    .await
}

/// Advances the safe point of `keyspace` and drains routed multi-keyspace targets.
pub async fn advance_gc_routed<P: SafePointPlane, B: KvStore>(
  slot: &RefCell<CatalogGcQueue>,
  target_li: &[GcTarget<'_, B>],
  keyspace: &KeyspaceCodec,
  safe_point: &P,
  backend: &B,
  run: GcRun<'_>,
) -> Result<usize> {
  if run.policy.ttl <= 0 {
    return Err(CdcError::InvalidSafePointTtl.into());
  }
  let mut guard = QueueGuard::take(slot);
  guard
    .queue
    .advance_and_drain_routed(target_li, keyspace, safe_point, backend, run)
    .await
}

/// Installs or renews one keyspace-namespaced GC barrier on `plane`.
pub fn set_gc_barrier<P: SafePointPlane>(
  plane: &P,
  keyspace_id: u32,
  service_id: &str,
  safe_point: Tso,
  ttl_s: i64,
) -> Result<Tso> {
  let installed = plane.set_barrier(
    keyspace_id,
    service_id,
    safe_point.get(),
    ttl_s,
    Instant::now(),
  )?;
  Ok(Tso::new(installed))
}

/// Removes one keyspace-namespaced GC barrier and returns the remaining floor.
pub fn delete_gc_barrier<P: SafePointPlane>(
  plane: &P,
  keyspace_id: u32,
  service_id: &str,
) -> Result<Option<Tso>> {
  let floor = plane.delete_barrier(keyspace_id, service_id, Instant::now())?;
  Ok(floor.map(Tso::new))
}
