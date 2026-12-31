//! Ordered catalog CDC feed wiring for the embedded PostgreSQL instance.
//!
//! The feed body lives in [`anydb_cdc`] and [`crate::cdc_feed`]; this file
//! binds it to the store, restarts it after a terminal poll failure, and fences
//! tenant retry growth.

use core::{result::Result as CoreResult, time::Duration};
use std::rc::Rc;

mod tenant;

use anydb_base::{DatabaseId, OrgId, RoleId, TableId, Tso};
use anydb_catalog::{
  CatalogInvalidation, SYS_NODE_LEASE, SYS_NOTIFY_LOG, SYS_STATS, decode_table_lock_guard_mask,
  parse_table_lock_guard_key, parse_table_lock_holder_key, table_boundary, table_id_of,
};
use anydb_cdc::{
  CdcChange, CdcChangeBatch, DEFAULT_PENDING_CAP, Error as CdcError, InvalidationKey,
  OwnedMutation, WatchRouter, tso_to_hlc,
};
use anydb_rel_sys::{
  CredentialRow, GrantRow, PrincipalMemberRow, PrincipalPgRow, PrincipalPgRowKey, PrincipalRow,
};
use anydb_spi_kv::{CdcEvent, CdcOp, KvStore};
use anydb_spi_rel::{DecodedKey, RelKey, RelRow, RelStaticTable, decode_kv_key};
use anydb_spi_tenant::{TenantPlaneSpi, sys_table_id};
use anydb_spi_type::RowScratch;
use hio_chan::{MAsyncRx, mpmc};
use hio_ctrl::{BackoffState, ExpBackoff};
use hio_exec::{Either, select, yield_now};
use hio_sync::Notify;
use ihash::{HashMap, HashSet};
use tenant::{TENANT_CDC_RETRY_CAP, TenantCdcState};

use super::{AnyDbInstance, topology::PlatWake};
use crate::{
  Error, Result,
  cdc_feed::{
    CdcFeedSpi, CdcOpen, RuntimeCdcFeed, append_global_name_route_ranges, sys_control_cfg,
    sys_meta_cfg,
  },
  engine::{EngineCtx, RuntimeInvalidation},
  static_rel::decode_projected_row_kv_key,
};

type CatalogFeedPair<S> = (RuntimeCdcFeed<S>, Option<RuntimeCdcFeed<S>>);
/// Poll each physical keyspace once, with independent replay checkpoints.
pub(super) struct CatalogFeed<S: CdcFeedSpi> {
  pg: RuntimeCdcFeed<S>,
  sys: Option<RuntimeCdcFeed<S>>,
  pg_ts: Tso,
  sys_ts: Tso,
  sys_first: bool,
  wake: Rc<Notify>,
  tenant_cdc: TenantCdcState,
}

impl<S: CdcFeedSpi> CatalogFeed<S> {
  pub(super) fn checkpoint(&self) -> u64 {
    if self.sys.is_some() {
      self.pg_ts.min(self.sys_ts).get()
    } else {
      self.pg_ts.get()
    }
  }

  /// Whether an ordered tenant CDC failure has raised an unconsumed gap.
  pub(super) fn has_tenant_cdc_gap(&self) -> bool {
    self.tenant_cdc.queue.borrow().gap_ts.is_some()
  }

  /// Consumes and logs any unconsumed tenant CDC gap raised by a prior failure.
  pub(super) fn take_tenant_cdc_gap(&mut self) -> Option<Tso> {
    let gap_ts = self.tenant_cdc.queue.borrow_mut().gap_ts.take()?;
    log::warn!(
      "anydb: tenant CDC apply failed at ts {}, triggering feed recovery",
      gap_ts.get()
    );
    Some(gap_ts)
  }

  /// Replays any previously failed tenant CDC updates before clearing a feed gap.
  pub(super) async fn replay_failed_tenant_cdc<
    B: KvStore + Clone + 'static,
    P: TenantPlaneSpi + 'static,
  >(
    &mut self,
    engine: &Rc<EngineCtx<B, P>>,
  ) -> CoreResult<(), Tso> {
    self.tenant_cdc.replay_failed(engine).await
  }

  pub(super) async fn next(&mut self) -> anydb_cdc::Result<Option<CdcChangeBatch>> {
    if self.take_tenant_cdc_gap().is_some() {
      return Err(CdcError::Aborted);
    }
    if let Some(sys) = &mut self.sys {
      // A busy data feed must not starve access revocations.
      self.sys_first = !self.sys_first;
      let (left, right) = if self.sys_first {
        ((sys, &mut self.sys_ts), (&mut self.pg, &mut self.pg_ts))
      } else {
        ((&mut self.pg, &mut self.pg_ts), (sys, &mut self.sys_ts))
      };
      let (batch, primary_ts, other, other_ts) = match select(left.0.next(), right.0.next()).await {
        Either::Left(res) => (res?, left.1, right.0, right.1),
        Either::Right(res) => (res?, right.1, left.0, left.1),
      };
      *primary_ts = batch
        .as_ref()
        .map_or(*primary_ts, |b| (*primary_ts).max(b.resolved_ts));
      if batch.as_ref().is_some_and(CdcChangeBatch::is_empty) {
        for _ in 0..8 {
          if let Either::Left(other_res) = select(other.next(), yield_now()).await {
            let extra = other_res?;
            *other_ts = extra
              .as_ref()
              .map_or(*other_ts, |b| (*other_ts).max(b.resolved_ts));
            if extra.is_some() {
              return Ok(extra);
            }
            break;
          }
        }
      }
      Ok(batch)
    } else {
      let batch = self.pg.next().await?;
      if let Some(b) = &batch {
        self.pg_ts = self.pg_ts.max(b.resolved_ts);
      }
      Ok(batch)
    }
  }

  /// Readiness signal shared by every feed of this instance.
  pub(super) fn ready_wake(&self) -> Rc<Notify> {
    Rc::clone(&self.wake)
  }

  pub(super) fn abort(&mut self) {
    self.pg.abort();
    if let Some(sys) = &mut self.sys {
      sys.abort();
    }
    self.tenant_cdc.shutdown();
  }

  pub(super) fn open<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
    engine: &EngineCtx<B, P>,
    pg_ts: Tso,
    sys_ts: Tso,
  ) -> Result<Self>
  where
    S: CdcOpen<B>,
  {
    let wake = Rc::new(Notify::new());
    let (pg, sys) = Self::open_feeds(engine, pg_ts, sys_ts, &wake)?;
    Ok(Self {
      pg,
      sys,
      pg_ts,
      sys_ts,
      sys_first: false,
      tenant_cdc: TenantCdcState::new(Rc::clone(&wake)),
      wake,
    })
  }

  fn open_feeds<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
    engine: &EngineCtx<B, P>,
    pg_ts: Tso,
    sys_ts: Tso,
    wake: &Rc<Notify>,
  ) -> Result<CatalogFeedPair<S>>
  where
    S: CdcOpen<B>,
  {
    let mut pg_cfg = sys_meta_cfg(pg_ts);
    pg_cfg = pg_cfg
      .with_key_range(
        table_boundary(SYS_STATS),
        table_boundary(SYS_STATS.saturating_add(1)),
      )
      .with_key_range(
        table_boundary(SYS_NOTIFY_LOG),
        table_boundary(SYS_NOTIFY_LOG.saturating_add(1)),
      );
    let single_keyspace = engine.store.sys_keyspace.id() == engine.store.keyspace.id();
    if single_keyspace {
      pg_cfg = append_global_name_route_ranges(pg_cfg);
    }
    let pg = S::open_with_wake(
      &engine.backend,
      &engine.store.keyspace,
      pg_cfg,
      Rc::clone(wake),
    )?;
    let sys = if single_keyspace {
      None
    } else {
      let cfg = sys_control_cfg(sys_ts);
      Some(S::open_with_wake(
        &engine.store.sys_backend,
        &engine.store.sys_keyspace,
        cfg,
        Rc::clone(wake),
      )?)
    };
    Ok((pg, sys))
  }

  pub(super) fn restart<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
    &mut self,
    engine: &EngineCtx<B, P>,
  ) -> Result<()>
  where
    S: CdcOpen<B>,
  {
    let (pg, sys) = Self::open_feeds(engine, self.pg_ts, self.sys_ts, &self.wake)?;
    self.pg = pg;
    self.sys = sys;
    self.sys_first = false;
    Ok(())
  }
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static, S: CdcFeedSpi + CdcOpen<B>>
  AnyDbInstance<B, P, S>
{
  /// Hard cap of the tenant CDC retry buffer, in events and distinct tenants.
  pub const TENANT_CDC_RETRY_FENCE: usize = TENANT_CDC_RETRY_CAP;

  /// Readiness notification fired when the instance has a CDC batch to drain.
  #[must_use]
  pub fn infra_wake(&self) -> Rc<Notify> {
    self.cdc.ready_wake()
  }

  /// Occupancy of the tenant CDC retry buffer as `(events, distinct tenants)`.
  ///
  /// Neither value exceeds [`Self::TENANT_CDC_RETRY_FENCE`]: the buffer drops
  /// further events and falls back to checkpoint recovery.
  #[must_use]
  pub fn tenant_cdc_retry_len(&self) -> (usize, usize) {
    let st = self.cdc.tenant_cdc.queue.borrow();
    (st.retry_li.len(), st.retry_set.len())
  }

  /// Highest commit timestamp currently held in the tenant CDC retry buffer.
  #[must_use]
  pub fn tenant_cdc_retry_ts(&self) -> Tso {
    self.cdc.tenant_cdc.queue.borrow().retry_ts
  }

  /// Marks every catalog cache dirty and restarts the feed after a poll failure.
  pub(crate) fn recover_cdc(&mut self, err: anydb_cdc::Error) -> Error {
    let ts = Tso::new(self.cdc_checkpoint());
    log::warn!(
      "anydb: catalog CDC feed failed, rebuilding from checkpoint {}: {err}",
      ts.get()
    );
    // A skipped revocation is possible until the rebuilt feed resumes, so
    // fence sessions admitted before the checkpoint and report the gap open.
    self.engine.begin_cdc_gap(ts);
    self
      .engine
      .apply_invalidation(RuntimeInvalidation::from_key(InvalidationKey::All, ts));
    self.publish_key(InvalidationKey::All, ts);
    if let Err(rebuild) = self.cdc.restart(&self.engine) {
      // Checkpoint restart failed: report so the Infra loop stops cleanly.
      log::error!("anydb: catalog CDC feed rebuild failed: {rebuild}");
      return rebuild;
    }
    Error::Cdc(Box::new(err))
  }
}

/// Initial reconnect delay after a catalog CDC poll failure, in milliseconds.
pub(crate) const RETRY_BASE_MS: u64 = 100;
/// Upper bound of the exponential catalog CDC reconnect delay, in milliseconds.
pub(crate) const RETRY_MAX_MS: u64 = 2_000;

/// Builds the bounded equal-jittered reconnect backoff state for catalog CDC.
pub(crate) fn reconnect_backoff() -> BackoffState {
  ExpBackoff::from_duration(
    Duration::from_millis(RETRY_BASE_MS),
    Duration::from_millis(RETRY_MAX_MS),
  )
  .state()
}

/// Publishes one invalidation onto the worker mesh, stopping the Infra core on
/// failure because a worker could otherwise keep serving a stale descriptor.
pub(crate) fn publish_invalidation(
  watch: &mut WatchRouter<PlatWake>,
  key: InvalidationKey,
  resolved_ts: Tso,
) -> CoreResult<(), String> {
  watch
    .publish_invalidation(key, resolved_ts)
    .map(|_| ())
    .map_err(|err| format!("invalidation publish failed: {err}"))
}

/// Drains every locally submitted invalidation into the engine and the watcher
/// before every wait, so a local DDL skips the periodic RPC delay.
pub(crate) fn drain_source_invalidation<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  source: &MAsyncRx<mpmc::Ring<CatalogInvalidation>>,
  engine: &EngineCtx<B, P>,
  watch: &mut WatchRouter<PlatWake>,
) -> CoreResult<(), String> {
  while let Ok(msg) = source.try_recv() {
    let invalidation = RuntimeInvalidation::from(msg);
    engine.apply_invalidation(invalidation);
    publish_invalidation(watch, invalidation.key, invalidation.commit_ts)?;
  }
  if watch.has_pending() {
    watch
      .pump(DEFAULT_PENDING_CAP)
      .map_err(|err| format!("invalidation pump failed: {err}"))?;
  }
  Ok(())
}

/// Parses one `SYS_STATS` key into `(org_id, db_id, phys_table_id)`.
fn parse_stats_key_table(key: &[u8]) -> Option<(OrgId, DatabaseId, i64)> {
  // Layout: b't' (1) || encode_i64(SYS_STATS) (8) || b"_r" (2) || org (8) || db (8) || table (8) || col (8)
  if key.len() != 43 || table_id_of(key) != Some(SYS_STATS) || key.get(9..11) != Some(b"_r") {
    return None;
  }
  let org_raw: [u8; 8] = key.get(11..19)?.try_into().ok()?;
  let db_raw: [u8; 8] = key.get(19..27)?.try_into().ok()?;
  let table_raw: [u8; 8] = key.get(27..35)?.try_into().ok()?;
  let phys_u64 = u64::from_be_bytes(table_raw);
  let phys_table_id = i64::try_from(phys_u64).ok()?;
  Some((
    OrgId::new(u64::from_be_bytes(org_raw)),
    DatabaseId::new(u64::from_be_bytes(db_raw)),
    phys_table_id,
  ))
}

/// Whether `key` is the table-lock invalidation of one physical table.
fn is_same_table_lock(key: &InvalidationKey, org_id: u64, db_id: u64, table_id: u64) -> bool {
  matches!(
    key,
    InvalidationKey::TableLock {
      org_id: s_org,
      db_id: s_db,
      table_id: s_tbl,
      ..
    } if s_org.get() == org_id && s_db.get() == db_id && *s_tbl == table_id
  )
}

/// Extracts `SYS_STATS`, table-lock and `SYS_NODE_LEASE` invalidations from one CDC batch.
///
/// Deduplicates within the batch so bulk `ANALYZE` or lease bursts emit a single
/// compact message per table or node-lease wake.
pub(crate) fn extract_control_invalidation_li(
  change_li: &[CdcChange],
  out_li: &mut Vec<(InvalidationKey, Tso)>,
) {
  out_li.clear();
  let mut lease_ts: Option<Tso> = None;
  for change in change_li {
    if let Some((org_id, db_id, phys_table_id)) = parse_stats_key_table(&change.key) {
      let key = InvalidationKey::Stats {
        org_id,
        db_id,
        phys_table_id,
      };
      match out_li.iter_mut().find(|(seen, _)| *seen == key) {
        Some((_, ts)) => *ts = (*ts).max(change.commit_ts),
        None => out_li.push((key, change.commit_ts)),
      }
      continue;
    }
    if let Some((org_id, db_id, table_id)) = parse_table_lock_guard_key(&change.key) {
      let guard_mask = change.value().map_or(Some(0), decode_table_lock_guard_mask);
      let key = InvalidationKey::TableLock {
        org_id: OrgId::new(org_id),
        db_id: DatabaseId::new(db_id),
        table_id,
        guard_mask,
      };
      if let Some((seen, ts)) = out_li
        .iter_mut()
        .find(|(seen, _)| is_same_table_lock(seen, org_id, db_id, table_id))
      {
        *seen = key;
        *ts = (*ts).max(change.commit_ts);
      } else {
        out_li.push((key, change.commit_ts));
      }
      continue;
    }
    if let Some((org_id, db_id, table_id, ..)) = parse_table_lock_holder_key(&change.key) {
      // A holder Put without a guard row update in the same transaction
      // conservatively forces KV store verification so no lock bit can be missed.
      if change.value().is_some() {
        let holder = InvalidationKey::TableLock {
          org_id: OrgId::new(org_id),
          db_id: DatabaseId::new(db_id),
          table_id,
          guard_mask: None,
        };
        let found = out_li
          .iter_mut()
          .find(|(seen, _)| is_same_table_lock(seen, org_id, db_id, table_id));
        match found {
          Some((
            InvalidationKey::TableLock {
              guard_mask: Some(_),
              ..
            },
            ts,
          )) if *ts >= change.commit_ts => {}
          Some((seen, ts)) => {
            *seen = holder;
            *ts = (*ts).max(change.commit_ts);
          }
          None => out_li.push((holder, change.commit_ts)),
        }
      }
      continue;
    }
    if table_id_of(&change.key) == Some(SYS_NODE_LEASE) {
      lease_ts = Some(lease_ts.map_or(change.commit_ts, |cur| cur.max(change.commit_ts)));
    }
  }
  if let Some(ts) = lease_ts {
    out_li.push((InvalidationKey::NodeLease, ts));
  }
}

/// Feeds committed node-lease and admin control-plane rows to local watchers
/// and frozen caches.
pub(crate) fn apply_node_lease_change_li<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
  S: CdcFeedSpi,
>(
  engine: &Rc<EngineCtx<B, P>>,
  feed: &mut CatalogFeed<S>,
  change_li: &[CdcChange],
) -> CoreResult<(), Tso> {
  apply_admin_change_li(engine, &mut feed.tenant_cdc, change_li)?;
  let Ok(executor) = engine.ddl_executor() else {
    return Ok(());
  };
  for change in change_li {
    if let Err(err) = executor.apply_node_lease_change(change) {
      log::warn!("anydb: node lease event apply failed: {err}");
    }
  }
  Ok(())
}

enum AdminKeyLocation<'a> {
  Row {
    org_id: OrgId,
    table_id: TableId,
    handle: &'a [u8],
  },
  Index {
    org_id: OrgId,
    table_id: TableId,
  },
}

fn parse_admin_key(key: &[u8]) -> Option<AdminKeyLocation<'_>> {
  let Ok(Some(decoded)) = decode_kv_key(key) else {
    return None;
  };
  match decoded {
    DecodedKey::Row {
      table,
      shard,
      handle,
    } => {
      let tenant_raw: [u8; 8] = shard.try_into().ok()?;
      Some(AdminKeyLocation::Row {
        org_id: OrgId::new(u64::from_be_bytes(tenant_raw)),
        table_id: TableId::new(table.get()),
        handle,
      })
    }
    DecodedKey::Index { table, shard, .. } => {
      let tenant_raw: [u8; 8] = shard.try_into().ok()?;
      Some(AdminKeyLocation::Index {
        org_id: OrgId::new(u64::from_be_bytes(tenant_raw)),
        table_id: TableId::new(table.get()),
      })
    }
    DecodedKey::Fts { .. } => None,
  }
}

fn decode_admin_row<R: RelStaticTable>(
  key: &[u8],
  raw: &[u8],
  scratch: &mut RowScratch,
) -> CoreResult<R, String> {
  let decoded = decode_projected_row_kv_key(&R::SCHEMA, key, raw, &[], scratch)?;
  R::decode(&decoded).map_err(|err| err.to_string())
}

fn record_auth_inval_org(
  auth_inval_orgs: &mut HashSet<OrgId>,
  key_org: OrgId,
  row_tenant_id: u64,
) -> OrgId {
  if row_tenant_id != 0 {
    let row_org = OrgId::new(row_tenant_id);
    auth_inval_orgs.insert(row_org);
    if row_org != key_org {
      auth_inval_orgs.insert(key_org);
    }
    row_org
  } else {
    auth_inval_orgs.insert(key_org);
    key_org
  }
}

fn is_pg_auth_admin_table(table_id: TableId) -> bool {
  table_id == sys_table_id::PRINCIPAL
    || table_id == CredentialRow::TABLE
    || table_id == PrincipalPgRow::TABLE
    || table_id == PrincipalMemberRow::TABLE
    || table_id == GrantRow::TABLE
}

fn apply_auth_table_org_inval<R: RelStaticTable>(
  table_label: &str,
  change: &CdcChange,
  key_org: OrgId,
  scratch: &mut RowScratch,
  auth_inval_orgs: &mut HashSet<OrgId>,
  tenant_id_of: impl FnOnce(&R) -> u64,
) {
  match change.value() {
    Some(raw) => match decode_admin_row::<R>(&change.key, raw, scratch) {
      Ok(row) => {
        let _ = record_auth_inval_org(auth_inval_orgs, key_org, tenant_id_of(&row));
      }
      Err(err) => {
        log::warn!(
          "anydb: unreadable {table_label} CDC row in org {}, invalidating auth cache fail-closed: {err}",
          key_org.get()
        );
        auth_inval_orgs.insert(key_org);
      }
    },
    None => {
      auth_inval_orgs.insert(key_org);
    }
  }
}

type FrozenUpdates = HashMap<(OrgId, u64), Option<(String, bool)>>;

/// Applies committed control-plane principal, credential, role, grant & tenant
/// CDC rows onto this core's caches.
pub(crate) fn apply_admin_change_li<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &Rc<EngineCtx<B, P>>,
  tenant_cdc: &mut TenantCdcState,
  change_li: &[CdcChange],
) -> CoreResult<(), Tso> {
  let mut tenant_seen = HashSet::default();
  let mut tenant_events: Vec<(u64, CdcEvent)> = Vec::new();
  let mut tenant_max_ts = Tso::ZERO;
  let mut auth_inval_orgs = HashSet::default();
  let mut frozen_updates: FrozenUpdates = HashMap::default();
  let mut frozen_poisoned_orgs = HashSet::default();
  let mut scratch = RowScratch::new();
  for (seq, change) in change_li.iter().enumerate() {
    let Some(loc) = parse_admin_key(change.key.as_slice()) else {
      continue;
    };
    let (org_id, table_id, handle) = match loc {
      AdminKeyLocation::Row {
        org_id,
        table_id,
        handle,
      } => (org_id, table_id, handle),
      AdminKeyLocation::Index { org_id, table_id } => {
        if is_pg_auth_admin_table(table_id) {
          auth_inval_orgs.insert(org_id);
        }
        continue;
      }
    };
    if table_id == sys_table_id::TENANT {
      tenant_max_ts = tenant_max_ts.max(change.commit_ts);
      auth_inval_orgs.insert(org_id);
      if tenant_seen.insert(org_id.get()) {
        tenant_events.push((
          org_id.get(),
          CdcEvent {
            start_ts: tso_to_hlc(change.start_ts),
            commit_ts: tso_to_hlc(change.commit_ts),
            seq: u32::try_from(seq).unwrap_or(u32::MAX),
            txn_source: 0,
            op: match &change.change {
              OwnedMutation::Put(_) => CdcOp::Put,
              OwnedMutation::Delete => CdcOp::Delete,
            },
            key: change.key.clone(),
            val: None,
          },
        ));
      }
    } else if table_id == sys_table_id::PRINCIPAL {
      match change.value() {
        Some(raw) => match decode_admin_row::<PrincipalRow>(&change.key, raw, &mut scratch) {
          Ok(row) => {
            let target_org = record_auth_inval_org(&mut auth_inval_orgs, org_id, row.tenant_id);
            frozen_updates.insert(
              (target_org, row.principal_id),
              Some((row.name, row.frozen || row.disabled)),
            );
          }
          Err(err) => {
            log::warn!(
              "anydb: unreadable principal CDC row in org {}, fencing fail-closed: {err}",
              org_id.get()
            );
            if let Some((rev_org, user_id)) =
              RuntimeInvalidation::parse_principal_row_key(change.key.as_slice())
            {
              engine.revoke_user_sessions(rev_org, user_id);
              engine.evict_role_oid(rev_org, RoleId::new(user_id.get()));
              frozen_updates.insert((rev_org, user_id.get()), None);
            }
            engine.apply_invalidation(RuntimeInvalidation::from_key(
              InvalidationKey::Org { org_id },
              change.commit_ts,
            ));
            frozen_poisoned_orgs.insert(org_id);
          }
        },
        None => {
          if let Some((rev_org, user_id)) =
            RuntimeInvalidation::parse_principal_row_key(change.key.as_slice())
          {
            engine.revoke_user_sessions(rev_org, user_id);
            engine.evict_role_oid(rev_org, RoleId::new(user_id.get()));
            frozen_updates.insert((rev_org, user_id.get()), None);
            auth_inval_orgs.insert(rev_org);
            frozen_poisoned_orgs.insert(rev_org);
          }
          auth_inval_orgs.insert(org_id);
          frozen_poisoned_orgs.insert(org_id);
        }
      }
    } else if table_id == CredentialRow::TABLE {
      apply_auth_table_org_inval::<CredentialRow>(
        "credential",
        change,
        org_id,
        &mut scratch,
        &mut auth_inval_orgs,
        |row| row.tenant_id,
      );
    } else if table_id == PrincipalPgRow::TABLE {
      match change.value() {
        Some(raw) => match decode_admin_row::<PrincipalPgRow>(&change.key, raw, &mut scratch) {
          Ok(row) => {
            let target_org = record_auth_inval_org(&mut auth_inval_orgs, org_id, row.tenant_id);
            engine.cache_role_oid(target_org, RoleId::new(row.principal_id), row.pg_oid);
          }
          Err(err) => {
            log::warn!(
              "anydb: unreadable principal_pg CDC row in org {}, invalidating auth cache fail-closed: {err}",
              org_id.get()
            );
            if let Ok(pk) = PrincipalPgRowKey::decode(handle) {
              engine.evict_role_oid(org_id, RoleId::new(pk.principal_id));
            }
            auth_inval_orgs.insert(org_id);
          }
        },
        None => {
          if let Ok(pk) = PrincipalPgRowKey::decode(handle) {
            engine.evict_role_oid(org_id, RoleId::new(pk.principal_id));
          }
          auth_inval_orgs.insert(org_id);
        }
      }
    } else if table_id == PrincipalMemberRow::TABLE {
      apply_auth_table_org_inval::<PrincipalMemberRow>(
        "principal_member",
        change,
        org_id,
        &mut scratch,
        &mut auth_inval_orgs,
        |row| row.tenant_id,
      );
    } else if table_id == GrantRow::TABLE {
      apply_auth_table_org_inval::<GrantRow>(
        "grant",
        change,
        org_id,
        &mut scratch,
        &mut auth_inval_orgs,
        |row| row.tenant_id,
      );
    }
  }
  for org_id in auth_inval_orgs {
    engine.invalidate_org_auth_cache(org_id);
  }
  for ((org_id, _), entry) in frozen_updates {
    if !frozen_poisoned_orgs.contains(&org_id)
      && let Some((name, frozen)) = entry
    {
      engine.set_account_frozen_cached(org_id, &name, frozen);
    }
  }
  if !tenant_events.is_empty() {
    tenant_cdc.enqueue(engine, tenant_max_ts, tenant_events)?;
  }
  Ok(())
}

/// Bounded cooperative yields one infra tick spends draining a ready feed.
const CDC_READY_YIELD_CNT: u32 = 64;

/// Polls the feed without a fixed timer, yielding while a ready batch settles.
pub(super) async fn next_ready<S: CdcFeedSpi>(
  feed: &mut CatalogFeed<S>,
) -> anydb_cdc::Result<Option<CdcChangeBatch>> {
  for _ in 0..CDC_READY_YIELD_CNT {
    // `select` is left-biased, so check the feed before yielding.
    match select(feed.next(), yield_now()).await {
      Either::Left(batch) => return batch,
      Either::Right(()) => {}
    }
  }
  Ok(None)
}
