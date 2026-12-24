//! Per-core CDC gate projection (`RelCdc` + raw `CdcEvent`), `O(1)` slot lookup,
//! and fail-closed `>= 50ms` staleness guard.

use std::{
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_rel_sys::{TenantRow, TriggerRuleRecord};
use anydb_spi_kv::{CdcEvent, CdcSource, KvStore};
use anydb_spi_rel::{CdcBuf, RelCdc, RelRow};
use anydb_spi_tenant::{TenantGate, sys_table_id};
use anydb_spi_type::{EngineMask, TenantId};

use crate::{
  error::{Error, Result},
  gate::GateSlot,
  key::parse_colocated_key,
  model::TenantMeta,
  plane::TenantPlane,
};

type RuleEpochEntry = (Option<u64>, Vec<TriggerRuleRecord>);

enum CdcAction {
  Upsert {
    tenant_id: TenantId,
    slot: Option<Rc<GateSlot>>,
    meta: TenantMeta,
    rules: Option<RuleEpochEntry>,
  },
  Retire {
    tenant_id: TenantId,
    slot: Option<Rc<GateSlot>>,
  },
}

#[inline]
fn retired_gate() -> TenantGate {
  TenantGate {
    suspended: true,
    engine_mask: EngineMask::EMPTY,
    ..TenantGate::default()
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
    self.last_cdc_sync.get().elapsed() >= self.stale_limit.get()
  }

  pub(crate) async fn ensure_gate_slot(&self, tenant_id: TenantId) -> Result<Rc<GateSlot>> {
    if let Some(slot) = self.gate_cache.borrow().get(&tenant_id.get()).cloned() {
      return Ok(slot);
    }
    let Some(meta) = self.load_tenant(tenant_id).await? else {
      return Err(Error::NotFound);
    };
    self.install_gate_chain(&meta).await
  }

  pub(crate) async fn install_gate_chain(&self, meta: &TenantMeta) -> Result<Rc<GateSlot>> {
    let path = meta.ancestor_path()?;
    let mut parent_slot: Option<Rc<GateSlot>> = None;
    for &ancestor in path.as_slice() {
      if let Some(existing) = self.gate_cache.borrow().get(&ancestor.get()).cloned() {
        if ancestor.get() == meta.tenant_id {
          existing.set_local(meta.gate());
        } else if let Some(cached) = self.cached_tenant(ancestor) {
          existing.set_local(cached.gate());
        }
        parent_slot = Some(existing);
        continue;
      }
      let local = if ancestor.get() == meta.tenant_id {
        meta.gate()
      } else if let Some(cached) = self.cached_tenant(ancestor) {
        cached.gate()
      } else {
        let ancestor_meta = self
          .load_tenant(ancestor)
          .await?
          .ok_or(Error::InvalidRow("missing ancestor tenant"))?;
        ancestor_meta.gate()
      };
      let created = Rc::new(GateSlot::new(local, parent_slot.clone()));
      self
        .gate_cache
        .borrow_mut()
        .insert(ancestor.get(), Rc::clone(&created));
      parent_slot = Some(created);
    }
    parent_slot.ok_or(Error::InvalidRow("empty ancestor path"))
  }

  /// Returns the cached effective gate of `tenant_id` in `O(1)`.
  pub fn cached_gate(&self, tenant_id: TenantId) -> TenantGate {
    if self.retired_gate_set.borrow().contains(&tenant_id.get()) {
      return retired_gate();
    }
    self
      .gate_cache
      .borrow()
      .get(&tenant_id.get())
      .map(|slot| slot.effective())
      .unwrap_or_default()
  }

  /// Returns the effective gate if CDC is fresh, or [`Error::GateBlocked`] when stale (`>= 50ms`).
  pub fn check_gate_fresh(&self, tenant_id: TenantId) -> Result<TenantGate> {
    if self.gate_is_stale() {
      return Err(Error::GateBlocked);
    }
    Ok(self.cached_gate(tenant_id))
  }

  /// Returns the cached effective gate, populating the slot when absent.
  pub async fn load_gate(&self, tenant_id: TenantId) -> Result<TenantGate> {
    self.ensure_gate_slot(tenant_id).await?;
    Ok(self.cached_gate(tenant_id))
  }

  async fn plan_cdc_actions(&self, tenant_li: Vec<TenantId>) -> Result<Vec<CdcAction>> {
    let mut staged = Vec::with_capacity(tenant_li.len());
    for tenant_id in tenant_li {
      let slot = self.gate_cache.borrow().get(&tenant_id.get()).cloned();
      let meta_cached = self.meta_cache.borrow().contains_key(&tenant_id.get());
      let rule_cached = self.rule_cache.borrow().contains_key(&tenant_id.get());
      let epoch_cached = self.rule_epoch.borrow().contains_key(&tenant_id.get());
      if slot.is_none() && !meta_cached && !rule_cached && !epoch_cached {
        continue;
      }
      match self.fetch_tenant_uncached(tenant_id).await? {
        Some(meta) => {
          let rules = if rule_cached {
            Some(self.fetch_rules_with_epoch_uncached(tenant_id).await?)
          } else {
            None
          };
          staged.push(CdcAction::Upsert {
            tenant_id,
            slot,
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
    let applied = action_li.len();
    for action in action_li {
      match action {
        CdcAction::Upsert {
          tenant_id,
          slot,
          meta,
          rules,
        } => {
          self.meta_cache.borrow_mut().insert(tenant_id.get(), meta.clone());
          if let Some(slot) = slot {
            slot.set_local(meta.gate());
          }
          if let Some((rule_ep, rule_li)) = rules {
            self.rule_cache.borrow_mut().insert(tenant_id.get(), rule_li);
            if let Some(ep) = rule_ep {
              self.rule_epoch.borrow_mut().insert(tenant_id.get(), ep);
            } else {
              self.rule_epoch.borrow_mut().remove(&tenant_id.get());
            }
          }
        }
        CdcAction::Retire { tenant_id, slot } => {
          if let Some(slot) = slot {
            slot.set_local(retired_gate());
          }
          self.gate_cache.borrow_mut().remove(&tenant_id.get());
          self.meta_cache.borrow_mut().remove(&tenant_id.get());
          self.rule_cache.borrow_mut().remove(&tenant_id.get());
          self.rule_epoch.borrow_mut().remove(&tenant_id.get());
          self
            .active_leases
            .borrow_mut()
            .retain(|_, (tid, _, _, _)| *tid != tenant_id);
          self
            .grace_lease_li
            .borrow_mut()
            .retain(|(tid, _, _, _)| *tid != tenant_id);
          self.mark_retired_gate(tenant_id);
        }
      }
    }
    applied
  }

  /// Applies a raw `KvStore` CDC batch to local gate slots with at most one `Cell::set` per tenant.
  pub async fn apply_cdc(&self, event_li: &[CdcEvent]) -> Result<usize> {
    let mut changed = Vec::new();
    for ev in event_li {
      let key = ev.key.as_slice();
      if let Some((tenant_id, table_id, tag)) = parse_colocated_key(key)
        && table_id == sys_table_id::TENANT
        && tag == b'r'
        && !changed.contains(&tenant_id)
      {
        changed.push(tenant_id);
      }
    }
    let staged = self.plan_cdc_actions(changed).await?;
    let applied = self.commit_cdc_actions(staged);
    self.last_cdc_sync.set(Instant::now());
    Ok(applied)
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
      let _ = RelCdc::poll_into(&self.rel, cursor, limit, &mut buf).await?;
      let next_cursor = buf.next_cursor();
      let has_more = buf.has_more();
      let batch = buf.as_batch();
      let mut seen = Vec::new();
      for change in &batch.row_li {
        if change.table == TenantRow::TABLE
          && let Ok(bytes) = <[u8; 8]>::try_from(change.shard)
          && let Some(tenant_id) = TenantId::new(u64::from_be_bytes(bytes))
          && !seen.contains(&tenant_id)
        {
          seen.push(tenant_id);
        }
      }
      let staged = self.plan_cdc_actions(seen).await?;
      // Commit every gate slot, rule cache, invalidation, and cursor atomically after the page loads cleanly.
      total += self.commit_cdc_actions(staged);
      cursor = next_cursor;
      self.cdc_cursor.set(cursor);
      if !has_more {
        break;
      }
    }
    self.last_cdc_sync.set(Instant::now());
    Ok(total)
  }
}
