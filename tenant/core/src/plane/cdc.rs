//! Per-core CDC gate projection (`RelCdc` + raw `CdcEvent`), `O(1)` slot lookup,
//! and fail-closed `>= 50ms` staleness guard.

use std::{rc::Rc, time::Duration};

use anydb_base::now_instant;
use anydb_rel_sys::{TenantRow, TriggerRuleRecord};
use anydb_spi_kv::{CdcEvent, CdcSource, KvStore};
use anydb_spi_rel::{CdcBuf, RelCdc, RelRow};
use anydb_spi_tenant::{
  ConnLease, ConnLeaseReq, TenantErr, TenantGate, TenantResult, sys_table_id,
};
use anydb_spi_type::{DeadlineMs, EngineMask, Epoch, TenantId};
use hio_sync::AbortToken;
use ihash::{HashSet, HashSetExt};

use crate::{
  error::{Error, Result},
  gate::GateSlot,
  key::parse_colocated_row_key,
  model::TenantMeta,
  plane::{RuleCacheEntry, TenantPlane},
};

type RuleEpochEntry = (Option<u64>, Vec<TriggerRuleRecord>);

enum CdcAction {
  Upsert {
    tenant_id: TenantId,
    meta: TenantMeta,
    rules: Option<RuleEpochEntry>,
  },
  Retire {
    tenant_id: TenantId,
    slot: Option<Rc<GateSlot>>,
  },
}

#[inline]
pub(crate) fn retired_gate() -> TenantGate {
  TenantGate {
    suspended: true,
    require_tls: false,
    quota_exceeded: false,
    engine_mask: EngineMask::EMPTY,
    timeout_ceiling: Some(0),
    epoch: Epoch::new(0),
    has_local_rule_mask: EngineMask::EMPTY,
    has_subtree_sys_rule: false,
  }
}

impl<S: KvStore + Clone> TenantPlane<S> {
  /// Overrides the CDC gate staleness ceiling (defaults to 50ms).
  pub fn set_stale_limit(&self, limit: Duration) {
    self.stale_limit.set(limit);
  }

  /// Returns `true` when the local CDC watermark has lagged past the stale threshold.
  #[inline]
  pub fn gate_is_stale(&self) -> bool {
    now_instant().saturating_duration_since(self.last_cdc_sync.get()) >= self.stale_limit.get()
  }

  pub(crate) async fn ensure_gate_slot(&self, tenant_id: TenantId) -> Result<Rc<GateSlot>> {
    if let Some(slot) = self.gate_cache.borrow_mut().get(tenant_id.get()).cloned()
      && slot.is_valid()
    {
      return Ok(slot);
    }
    let Some(meta) = self.load_tenant_uncached(tenant_id).await? else {
      return Err(Error::NotFound);
    };
    self.install_gate_chain(&meta).await
  }

  pub(crate) async fn install_gate_chain(&self, meta: &TenantMeta) -> Result<Rc<GateSlot>> {
    self.install_gate_chain_with(meta, false).await
  }

  /// Rebuilds the gate chain from committed tenant metadata, reloading every ancestor
  /// so a stale descendant cache cannot mask a parent suspension.
  async fn install_gate_chain_authoritative(&self, meta: &TenantMeta) -> Result<Rc<GateSlot>> {
    self.install_gate_chain_with(meta, true).await
  }

  async fn install_gate_chain_with(
    &self,
    meta: &TenantMeta,
    authoritative: bool,
  ) -> Result<Rc<GateSlot>> {
    let path = meta.ancestor_path()?;
    let mut parent_slot: Option<Rc<GateSlot>> = None;
    for &ancestor in path.as_slice() {
      let local_gate = if ancestor.get() == meta.tenant_id {
        Some(meta.gate())
      } else if authoritative {
        Some(
          self
            .load_tenant(ancestor)
            .await?
            .ok_or(Error::InvalidRow("missing ancestor tenant"))?
            .gate(),
        )
      } else {
        self
          .meta_cache
          .borrow_mut()
          .get(ancestor.get())
          .map(TenantMeta::gate)
      };
      let existing = self.gate_cache.borrow_mut().get(ancestor.get()).cloned();
      if let Some(existing) = existing
        && existing.is_valid()
      {
        if let Some(local) = local_gate {
          existing.set_local_monotonic(local);
        }
        parent_slot = Some(existing);
        continue;
      }
      let local = match local_gate {
        Some(local) => local,
        None => self
          .load_tenant(ancestor)
          .await?
          .ok_or(Error::InvalidRow("missing ancestor tenant"))?
          .gate(),
      };
      let created = Rc::new(GateSlot::new(local, parent_slot.clone()));
      self.insert_gate_cache(ancestor.get(), Rc::clone(&created));
      parent_slot = Some(created);
    }
    parent_slot.ok_or(Error::InvalidRow("empty ancestor path"))
  }

  /// Returns the cached effective gate only when present (or explicitly retired), allowing callers
  /// such as `PgOrgAuth` to distinguish cache miss (`None`) from a retired gate (`Some(retired_gate())`).
  pub fn cached_gate_if_present(&self, tenant_id: TenantId) -> Option<TenantGate> {
    if self.is_retired_gate(tenant_id) {
      return Some(retired_gate());
    }
    let mut cache = self.gate_cache.borrow_mut();
    let slot = cache.get(tenant_id.get())?;
    slot.effective()
  }

  /// Returns the cached effective gate of `tenant_id` in `O(1)`, failing closed on miss or retirement.
  pub fn cached_gate(&self, tenant_id: TenantId) -> TenantGate {
    self
      .cached_gate_if_present(tenant_id)
      .unwrap_or_else(retired_gate)
  }

  /// Returns the effective gate if CDC is fresh and cached, or [`Error::GateBlocked`] when stale
  /// (`>= 50ms`) or absent from the gate cache.
  pub fn check_gate_fresh(&self, tenant_id: TenantId) -> Result<TenantGate> {
    if self.gate_is_stale() {
      return Err(Error::GateBlocked);
    }
    self
      .cached_gate_if_present(tenant_id)
      .ok_or(Error::GateBlocked)
  }

  /// Returns the cached effective gate, populating the slot when absent.
  pub async fn load_gate(&self, tenant_id: TenantId) -> Result<TenantGate> {
    let slot = self.ensure_gate_slot(tenant_id).await?;
    Ok(slot.effective().unwrap_or_else(retired_gate))
  }

  /// Refreshes the cached gate slot chain from freshly loaded tenant metadata.
  pub async fn refresh_gate(&self, meta: &TenantMeta) -> Result<TenantGate> {
    let slot = self.install_gate_chain_authoritative(meta).await?;
    Ok(slot.effective().unwrap_or_else(retired_gate))
  }

  fn check_lease_deadline(
    &self,
    deadline: Option<DeadlineMs>,
    abort: &AbortToken,
  ) -> TenantResult<()> {
    if abort.is_aborted() {
      return Err(TenantErr::Cancelled);
    }
    if let Some(dl) = deadline
      && self.external_deadline_now_ms() > dl.get()
    {
      return Err(TenantErr::Timeout);
    }
    Ok(())
  }

  /// Acquires a connection lease from a lightweight [`ConnLeaseReq`] without requiring
  /// a full `EngineAuthLookup` payload.
  pub async fn acquire_conn_lease_with_req<F>(
    &self,
    req: ConnLeaseReq,
    deadline: Option<DeadlineMs>,
    abort: &AbortToken,
    can_refresh: F,
  ) -> TenantResult<ConnLease>
  where
    F: Fn() -> bool,
  {
    self
      .acquire_conn_lease_inner(req, deadline, abort, can_refresh, false)
      .await
  }

  /// Acquires a connection lease after the caller verified that no CDC gap is open.
  ///
  /// Cache misses and stale first-connection reads rebuild the gate chain from committed
  /// metadata before re-checking the effective gate, so pending local CDC batches do not
  /// reject legitimate logins while frozen, disabled, or corrupt tenants stay fail-closed.
  pub async fn acquire_conn_lease_authoritative<F>(
    &self,
    req: ConnLeaseReq,
    deadline: Option<DeadlineMs>,
    abort: &AbortToken,
    can_refresh: F,
  ) -> TenantResult<ConnLease>
  where
    F: Fn() -> bool,
  {
    self
      .acquire_conn_lease_inner(req, deadline, abort, can_refresh, true)
      .await
  }

  async fn acquire_conn_lease_inner<F>(
    &self,
    req: ConnLeaseReq,
    deadline: Option<DeadlineMs>,
    abort: &AbortToken,
    can_refresh: F,
    authoritative: bool,
  ) -> TenantResult<ConnLease>
  where
    F: Fn() -> bool,
  {
    self.check_lease_deadline(deadline, abort)?;
    let tenant_id = req.tenant_id;
    let principal_id = req.principal_id;
    if self.is_retired_gate(tenant_id) {
      return Err(TenantErr::GateBlocked);
    }
    let Some(meta) = self
      .load_tenant_uncached_bounded(tenant_id, deadline, Some(abort))
      .await?
    else {
      if self.load_retire_done_token(tenant_id).await?.is_some() {
        self.mark_retired_gate(tenant_id);
        return Err(TenantErr::GateBlocked);
      }
      return Err(TenantErr::NotFound);
    };
    let slot = if authoritative {
      self.install_gate_chain_authoritative(&meta).await?
    } else {
      self.install_gate_chain(&meta).await?
    };
    self.check_lease_deadline(deadline, abort)?;
    let certify_after = can_refresh();
    if !authoritative && !certify_after && self.gate_is_stale() {
      return Err(TenantErr::GateBlocked);
    }
    let gate = slot.effective().unwrap_or_else(retired_gate);
    if gate.blocks_engine(req.engine_id) {
      return Err(TenantErr::GateBlocked);
    }
    let seq = self.lease_seq.get();
    self.lease_seq.set(seq.saturating_add(1));
    let expires_ms = self.lease_now_ms().saturating_add(self.lease_ttl_ms.get());
    self
      .leases
      .borrow_mut()
      .acquire(seq, tenant_id, principal_id, req.engine_id, expires_ms);
    Ok(ConnLease::new(tenant_id, principal_id, req.engine_id, seq))
  }

  async fn plan_cdc_actions(&self, tenant_li: Vec<TenantId>) -> Result<Vec<CdcAction>> {
    let mut staged = Vec::with_capacity(tenant_li.len());
    for tenant_id in tenant_li {
      let slot = self.gate_cache.borrow().peek(tenant_id.get()).cloned();
      let meta_cached = self.meta_cache.borrow().contains_key(tenant_id.get());
      let rule_cached = self.rule_cache.borrow().contains_key(tenant_id.get());
      if slot.is_none() && !meta_cached && !rule_cached {
        continue;
      }
      match self.fetch_tenant_uncached(tenant_id).await? {
        Some(meta) => {
          // Re-scan the rules whenever the cache is populated: the tenant row
          // read above already supplies the epoch baseline, so one projection
          // keeps a deterministic read pair (tenant row plus rules) and can
          // never retain a stale rule page.
          let rules = if rule_cached {
            Some(
              self
                .fetch_rules_from_epoch_uncached(tenant_id, Some(meta.epoch))
                .await?,
            )
          } else {
            None
          };
          staged.push(CdcAction::Upsert {
            tenant_id,
            meta,
            rules,
          });
        }
        None => {
          // Confirmed deleted in storage: stage gate blocking and cache eviction for page commit.
          staged.push(CdcAction::Retire { tenant_id, slot });
        }
      }
    }
    Ok(staged)
  }

  fn commit_cdc_actions(&self, action_li: Vec<CdcAction>) -> usize {
    let mut applied = 0usize;
    for action in action_li {
      match action {
        CdcAction::Upsert {
          tenant_id,
          meta,
          rules,
        } => {
          if !self.upsert_cached_tenant(&meta) {
            continue;
          }
          if let Some((rule_ep, rule_li)) = rules {
            self.rule_cache.borrow_mut().insert(
              tenant_id.get(),
              RuleCacheEntry {
                epoch: rule_ep,
                rules: rule_li,
              },
            );
          }
          applied = applied.saturating_add(1);
        }
        CdcAction::Retire { tenant_id, slot } => {
          if let Some(slot) = slot {
            slot.set_local(retired_gate());
            slot.invalidate();
          }
          self.retire_local_tenant(tenant_id);
          applied = applied.saturating_add(1);
        }
      }
    }
    applied
  }

  /// Applies a complete CDC batch and certifies the gate watermark on success.
  pub async fn apply_cdc(&self, event_li: &[CdcEvent]) -> Result<usize> {
    let applied = self.apply_cdc_page(event_li).await?;
    self.confirm_cdc_sync();
    Ok(applied)
  }

  /// Certifies a drained feed. Call only after all queued pages and retries have completed.
  pub fn confirm_cdc_sync(&self) {
    self.last_cdc_sync.set(now_instant());
  }

  /// Projects one page of CDC keys without certifying freshness while later events may still be queued.
  pub async fn apply_cdc_keys(&self, key_li: &[&[u8]]) -> Result<usize> {
    let mut changed_set = HashSet::new();
    let mut changed = Vec::new();
    for key in key_li {
      if let Some((tenant_id, table_id)) = parse_colocated_row_key(key)?
        && table_id == sys_table_id::TENANT
        && changed_set.insert(tenant_id)
      {
        changed.push(tenant_id);
      }
    }
    let staged = self.plan_cdc_actions(changed).await?;
    Ok(self.commit_cdc_actions(staged))
  }

  /// Projects one page of CDC events without certifying freshness while later events may still be queued.
  pub async fn apply_cdc_page(&self, event_li: &[CdcEvent]) -> Result<usize> {
    let key_li: Vec<&[u8]> = event_li.iter().map(|ev| ev.key.as_slice()).collect();
    self.apply_cdc_keys(&key_li).await
  }
}

impl<S: KvStore + Clone + CdcSource> TenantPlane<S> {
  /// Polls `RelCdc` (`CdcMode::Gate` collapsed projection on `tenant`) and refreshes local gate slots.
  pub async fn sync_gate_cdc(&self) -> Result<usize> {
    let mut buf = CdcBuf::new();
    let mut total = 0usize;
    let limit = 1024usize;
    let mut cursor = self.cdc_cursor.get();
    loop {
      buf.clear();
      let polled = RelCdc::poll_into(&self.rel, cursor, limit, &mut buf).await?;
      let next_cursor = buf.next_cursor();
      let has_more = buf.has_more();
      if polled > 0 {
        let batch = buf.as_batch();
        let mut seen_set = HashSet::new();
        let mut seen = Vec::new();
        for change in &batch.row_li {
          if change.table == TenantRow::TABLE {
            let bytes = <[u8; 8]>::try_from(change.shard)
              .map_err(|_| Error::InvalidRow("invalid tenant shard length"))?;
            let tenant_id = TenantId::new(u64::from_be_bytes(bytes))
              .ok_or(Error::InvalidRow("zero tenant id in cdc row"))?;
            if seen_set.insert(tenant_id) {
              seen.push(tenant_id);
            }
          }
        }
        if !seen.is_empty() {
          let staged = self.plan_cdc_actions(seen).await?;
          // Commit every gate slot, rule cache, invalidation, and cursor atomically after the page loads cleanly.
          total += self.commit_cdc_actions(staged);
        }
      }
      cursor = next_cursor;
      self.cdc_cursor.set(cursor);
      if !has_more {
        break;
      }
    }
    self.confirm_cdc_sync();
    Ok(total)
  }
}
