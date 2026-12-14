//! Bounded per-core cache of adaptive auto-increment windows.
//!
//! Each hot `(tenant, database, sequence)` owns one reserved ID window in
//! memory. A window doubles its step when it drains inside [`AutoIdCfg::ttl_ms`]
//! and shrinks back when the TTL expires with many rows unused, so a burst costs
//! O(log step) storage round trips while an idle table keeps its restart gap
//! below `min_step`. Concurrent allocations of the same key share one in-flight
//! store call through the shared [`anydb_base::SingleFlight`] queue. The resident
//! window count is hard bounded by the shared [`anydb_base::BoundedLru`].
//!
//! A durable reset (`rebase`, `force_rebase`, `reset`, `remove`) advances a per-key
//! generation fence. A refill that started under an older generation of its key
//! is dropped on install, so a stale reservation can never move the local cursor
//! below the authoritative watermark. Fencing one key never burns the
//! pre-allocated segments of an unrelated tenant.

mod state;

use core::cell::RefCell;
use std::{ops::RangeInclusive, rc::Rc, time::Instant};

use anydb_base::{FlightLead, SingleFlight, TimeoutBudget, TimeoutKind};
use anydb_kv::KvError;
use hio::{
  Either, ReclaimId, select, time::sleep, r#trait::ReclaimHook, try_register_reclaim,
  unregister_reclaim,
};

use self::state::{BatchTake, CacheState, InstalledWindow, Take};
use crate::{
  error::{AutoIdErr, Result, check_budget},
  model::{AutoIdCfg, AutoIdKey, AutoIdKind},
  store::{AutoIdStore, FetchReq},
};

/// One resident auto-increment window.
#[derive(Debug, Clone, Copy)]
pub struct AutoIdSlot {
  /// Sequence served by this window.
  pub key: AutoIdKey,
  /// Identifier type of the sequence.
  pub kind: AutoIdKind,
  /// Next identifier to hand out.
  pub next: i64,
  /// Last identifier reserved by the current window.
  pub end: i64,
  /// First identifier of the current window.
  pub batch_start: i64,
  /// Adaptive step applied to the next reservation.
  pub step: u64,
  /// Timestamp at which the current window was fetched.
  pub fetched_at_ms: u64,
  /// MVCC commit timestamp of the reservation that installed this window, or zero.
  pub commit_ts: u64,
  /// Whether `[next, end]` still holds identifiers.
  pub has_batch: bool,
}

/// One requested refill window.
struct RefillReq {
  step: u64,
  min_count: u64,
}

/// Reclaim hook that trims an idle cache to half its capacity and releases the
/// backing containers when it becomes empty.
struct CacheReclaim {
  state: Rc<RefCell<CacheState>>,
}

impl ReclaimHook for CacheReclaim {
  fn on_reclaim(&self, _now_ns: u64) {
    let mut state = self.state.borrow_mut();
    let target = state.cap / 2;
    let dropped = state.trim_to(target);
    state.shrink_if_empty();
    if dropped != 0 {
      log::debug!("auto-id cache reclaim dropped {dropped} slot");
    }
  }

  fn has_reclaim(&self) -> bool {
    let state = self.state.borrow();
    state.resident_len() > state.cap / 2
  }
}

/// Bounded adaptive auto-increment window cache.
pub struct BoundedAutoIdCache<S: AutoIdStore> {
  store: S,
  state: Rc<RefCell<CacheState>>,
  flight: SingleFlight<AutoIdKey>,
  reclaim: Option<ReclaimId>,
}

/// Leader guard that drops the in-flight marker before waking followers.
struct LeaderGuard<'a> {
  _lead: FlightLead<'a, AutoIdKey>,
  key: AutoIdKey,
  state: &'a RefCell<CacheState>,
}

impl Drop for LeaderGuard<'_> {
  fn drop(&mut self) {
    let mut state = self.state.borrow_mut();
    state.leader_map.remove(&self.key);
    // The single-flight lead is still held here, so no newer refill for this
    // key can be in flight; releasing the fence keeps a failed or cancelled
    // refill from leaking one generation entry forever.
    state.clear_fence(self.key);
  }
}

impl<S: AutoIdStore> BoundedAutoIdCache<S> {
  /// Creates a cache around `store`.
  pub fn new(store: S, cfg: AutoIdCfg) -> Result<Self> {
    cfg.validate()?;
    let state = Rc::new(RefCell::new(CacheState::new(cfg)?));
    let reclaim = try_register_reclaim(Rc::new(CacheReclaim {
      state: Rc::clone(&state),
    }))
    .ok();
    Ok(Self {
      store,
      state,
      flight: SingleFlight::new(),
      reclaim,
    })
  }

  /// Store backing this cache.
  #[inline]
  pub fn store(&self) -> &S {
    &self.store
  }

  /// Capacity in resident windows.
  #[inline]
  pub fn capacity(&self) -> usize {
    self.state.borrow().cap
  }

  /// Resident window count.
  #[inline]
  pub fn len(&self) -> usize {
    self.state.borrow().resident_len()
  }

  /// Whether no window is resident.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.state.borrow().resident_len() == 0
  }

  /// Resident window slots, never above the capacity.
  #[inline]
  pub fn slot_cnt(&self) -> usize {
    self.state.borrow().resident_len()
  }

  /// Copies one resident window.
  pub fn slot_of(&self, key: AutoIdKey) -> Option<AutoIdSlot> {
    self.state.borrow().slot_of(key)
  }

  /// Allocates one identifier with an empty statement budget.
  ///
  /// Compatibility shell kept for callers that `r4d2` migrates to
  /// [`Self::alloc_one_budget`]; new code must pass the statement budget so a
  /// slow store call cannot outlive the client deadline.
  pub async fn alloc_one(&self, key: AutoIdKey, kind: AutoIdKind, now_ms: u64) -> Result<i64> {
    self
      .alloc_one_budget(key, kind, now_ms, TimeoutBudget::empty())
      .await
  }

  /// Allocates one identifier under an explicit statement budget.
  pub async fn alloc_one_budget(
    &self,
    key: AutoIdKey,
    kind: AutoIdKind,
    now_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<i64> {
    check_budget(&budget)?;
    loop {
      let outcome = self.state.borrow_mut().take_one(key, kind, now_ms);
      match outcome {
        Take::Id(id) => return Ok(id),
        Take::Overflow => {
          return Err(AutoIdErr::Overflow {
            max: kind.max_val(),
          });
        }
        Take::Refill => {
          if let Some(lead) = self.flight.enter(key) {
            let _guard = LeaderGuard {
              _lead: lead,
              key,
              state: self.state.as_ref(),
            };
            self.state.borrow_mut().leader_map.insert(key, ());
            let req = match self.state.borrow().refill_req_one(key, kind) {
              Ok(req) => req,
              Err(err) => return Err(err),
            };
            self
              .refill(
                key,
                kind,
                RefillReq {
                  step: req,
                  min_count: 1,
                },
                now_ms,
                budget,
              )
              .await?;
          } else {
            self.wait_flight(key, budget).await?;
          }
        }
      }
    }
  }

  /// Allocates `count` contiguous identifiers with an empty statement budget.
  ///
  /// Compatibility shell kept for callers that `r4d2` migrates to
  /// [`Self::alloc_batch_budget`]; new code must pass the statement budget.
  pub async fn alloc_batch(
    &self,
    key: AutoIdKey,
    kind: AutoIdKind,
    count: u64,
    now_ms: u64,
  ) -> Result<RangeInclusive<i64>> {
    self
      .alloc_batch_budget(key, kind, count, now_ms, TimeoutBudget::empty())
      .await
  }

  /// Allocates `count` contiguous identifiers in one store round trip when the
  /// cached window is short.
  pub async fn alloc_batch_budget(
    &self,
    key: AutoIdKey,
    kind: AutoIdKind,
    count: u64,
    now_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<RangeInclusive<i64>> {
    check_budget(&budget)?;
    loop {
      let outcome = self
        .state
        .borrow_mut()
        .take_batch(key, kind, count, now_ms)?;
      match outcome {
        BatchTake::Range(range) => return Ok(range),
        BatchTake::Overflow => {
          return Err(AutoIdErr::Overflow {
            max: kind.max_val(),
          });
        }
        BatchTake::Refill => {
          if let Some(lead) = self.flight.enter(key) {
            let _guard = LeaderGuard {
              _lead: lead,
              key,
              state: self.state.as_ref(),
            };
            self.state.borrow_mut().leader_map.insert(key, ());
            let req = match self.state.borrow().refill_req_batch(key, kind, count) {
              Ok(req) => req,
              Err(err) => return Err(err),
            };
            self
              .refill(
                key,
                kind,
                RefillReq {
                  step: req,
                  min_count: count,
                },
                now_ms,
                budget,
              )
              .await?;
          } else {
            self.wait_flight(key, budget).await?;
          }
        }
      }
    }
  }

  /// Reclaims an unconsumed last identifier of the resident window.
  pub fn try_rollback_last(&self, key: AutoIdKey, allocated_id: i64) -> bool {
    let state = self.state.borrow_mut();
    let Some(rolled) = state.with_slot_mut(key, |slot| {
      if !slot.has_batch || allocated_id < slot.batch_start {
        return false;
      }
      if allocated_id.checked_add(1) != Some(slot.next) {
        return false;
      }
      slot.next = allocated_id;
      true
    }) else {
      return false;
    };
    rolled
  }

  /// Advances the durable watermark and the cached window past `min_next_val`.
  ///
  /// Compatibility shell kept for callers that `r4d2` migrates to
  /// [`Self::rebase_budget`]; new code must pass the statement budget.
  pub async fn rebase(
    &self,
    key: AutoIdKey,
    kind: AutoIdKind,
    min_next_val: i64,
    now_ms: u64,
  ) -> Result<i64> {
    self
      .rebase_budget(key, kind, min_next_val, now_ms, TimeoutBudget::empty())
      .await
  }

  /// Advances the durable watermark under an explicit statement budget.
  pub async fn rebase_budget(
    &self,
    key: AutoIdKey,
    kind: AutoIdKind,
    min_next_val: i64,
    now_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<i64> {
    let type_max = kind.max_val();
    if min_next_val > type_max {
      return Err(AutoIdErr::Overflow { max: type_max });
    }
    let watermark = self
      .store
      .rebase(key, min_next_val, type_max, budget)
      .await?;
    let mut state = self.state.borrow_mut();
    state.fence_in_flight(key);
    // The durable watermark is authoritative: a reset can move it backward,
    // and keeping the old `next` would spin through one refill RPC per step
    // until the local cursor caught up again.
    state.update_slot(key, |slot| {
      slot.next = watermark.saturating_add(1);
      slot.batch_start = slot.next;
      slot.end = watermark;
      slot.has_batch = false;
      slot.fetched_at_ms = now_ms;
    });
    Ok(watermark)
  }

  /// Raises the durable watermark to at least `next_val`.
  ///
  /// The resident window is dropped and the generation fence advances, so the
  /// next allocation reserves from the advanced watermark instead of serving a
  /// stale window. A caller can never lower a watermark that another core
  /// already advanced; use [`Self::reset_budget`] for `setval` and restarts.
  pub async fn force_rebase_budget(
    &self,
    key: AutoIdKey,
    kind: AutoIdKind,
    next_val: i64,
    budget: TimeoutBudget,
  ) -> Result<i64> {
    let type_max = kind.max_val();
    if next_val > type_max {
      return Err(AutoIdErr::Overflow { max: type_max });
    }
    let watermark = self
      .store
      .force_rebase(key, next_val, type_max, budget)
      .await?;
    let mut state = self.state.borrow_mut();
    state.fence_in_flight(key);
    state.evict_key(key);
    Ok(watermark)
  }

  /// Rewrites the durable watermark exactly, including a downward reset.
  ///
  /// The resident window is dropped and the generation fence advances, so the
  /// next allocation reserves from the new watermark instead of serving a stale
  /// window. `TRUNCATE ... RESTART IDENTITY`, `setval` and
  /// `ALTER SEQUENCE ... RESTART` use this path.
  pub async fn reset_budget(
    &self,
    key: AutoIdKey,
    kind: AutoIdKind,
    next_val: i64,
    budget: TimeoutBudget,
  ) -> Result<i64> {
    let type_max = kind.max_val();
    if next_val > type_max {
      return Err(AutoIdErr::Overflow { max: type_max });
    }
    let watermark = self.store.reset(key, next_val, type_max, budget).await?;
    let mut state = self.state.borrow_mut();
    state.fence_in_flight(key);
    state.evict_key(key);
    Ok(watermark)
  }

  /// Drops one durable watermark together with its resident window.
  pub async fn remove_budget(&self, key: AutoIdKey, budget: TimeoutBudget) -> Result<()> {
    self.store.remove(key, budget).await?;
    let mut state = self.state.borrow_mut();
    state.fence_in_flight(key);
    state.evict_key(key);
    Ok(())
  }

  /// Drops every column watermark of one logical table.
  pub async fn remove_table_budget(
    &self,
    tenant_id: u64,
    db_id: u64,
    table_id: u64,
    budget: TimeoutBudget,
  ) -> Result<()> {
    self
      .store
      .remove_table(tenant_id, db_id, table_id, budget)
      .await?;
    self.invalidate_table(tenant_id, db_id, table_id);
    Ok(())
  }

  /// Drops every durable watermark of one `(tenant, database)` pair.
  pub async fn remove_db_budget(
    &self,
    tenant_id: u64,
    db_id: u64,
    budget: TimeoutBudget,
  ) -> Result<()> {
    self.store.remove_db(tenant_id, db_id, budget).await?;
    let mut state = self.state.borrow_mut();
    state.fence_where(|key| key.tenant_id == tenant_id && key.db_id == db_id);
    state.evict_where(|slot| slot.key.tenant_id == tenant_id && slot.key.db_id == db_id);
    Ok(())
  }

  /// Drops every durable watermark of one tenant.
  pub async fn remove_tenant_budget(&self, tenant_id: u64, budget: TimeoutBudget) -> Result<()> {
    self.store.remove_tenant(tenant_id, budget).await?;
    let mut state = self.state.borrow_mut();
    state.fence_where(|key| key.tenant_id == tenant_id);
    state.evict_where(|slot| slot.key.tenant_id == tenant_id);
    Ok(())
  }

  /// Drops one resident window.
  pub fn invalidate(&self, key: AutoIdKey) -> bool {
    let mut state = self.state.borrow_mut();
    state.fence_in_flight(key);
    state.evict_key(key)
  }

  /// Drops one resident window only if `watermark` sits below its owned ceiling
  /// and was committed after the reservation that installed this window.
  ///
  /// A monotonic batch reservation at or above `slot.end`, or a delayed CDC
  /// echo committed at or before `slot.commit_ts`, leaves this node's disjoint
  /// `[batch_start, end]` window valid, whereas a newer downward `reset`
  /// (`setval` / `RESTART IDENTITY`) invalidates it immediately.
  pub fn invalidate_if_watermark_below_at(
    &self,
    key: AutoIdKey,
    watermark: i64,
    commit_ts: u64,
  ) -> bool {
    let mut state = self.state.borrow_mut();
    if let Some(slot) = state.slot_of(key)
      && slot.has_batch
    {
      if commit_ts != 0 && slot.commit_ts != 0 && commit_ts <= slot.commit_ts {
        return false;
      }
      if watermark >= slot.end {
        return false;
      }
    }
    state.fence_in_flight(key);
    state.evict_key(key)
  }

  /// Drops every resident window of one tenant and returns the drop count.
  pub fn invalidate_tenant(&self, tenant_id: u64) -> usize {
    let mut state = self.state.borrow_mut();
    state.fence_where(|key| key.tenant_id == tenant_id);
    state.evict_where(|slot| slot.key.tenant_id == tenant_id)
  }

  /// Drops every resident window of one `(tenant, database)` pair.
  pub fn invalidate_db(&self, tenant_id: u64, db_id: u64) -> usize {
    let mut state = self.state.borrow_mut();
    state.fence_where(|key| key.tenant_id == tenant_id && key.db_id == db_id);
    state.evict_where(|slot| slot.key.tenant_id == tenant_id && slot.key.db_id == db_id)
  }

  /// Drops every resident user-column window of one auto-id table component.
  ///
  /// `table_key` must be the component stored inside the column key, that is
  /// [`AutoIdKey::column_table_component`] of the owning table: the logical id
  /// when it fits the 31-bit field and the physical id for an embedded table.
  /// Passing a raw 56-bit logical id would silently miss those windows.
  ///
  /// A remote `ALTER TABLE ... RESTART IDENTITY` or column rewrite changes the
  /// table descriptor, so every window derived from that table must refill
  /// from the durable watermark before serving another row. The table index
  /// keeps this lookup proportional to the windows of one table instead of
  /// scanning every resident tenant.
  pub fn invalidate_table(&self, tenant_id: u64, db_id: u64, table_key: u64) -> usize {
    let mut state = self.state.borrow_mut();
    let key_li = state.table_key_li(tenant_id, db_id, table_key);
    let mut dropped = 0;
    for key in key_li {
      state.fence_in_flight(key);
      if state.evict_key(key) {
        dropped += 1;
      }
    }
    dropped
  }

  /// Drops every resident window after a full-cache invalidation.
  pub fn clear(&self) -> usize {
    let mut state = self.state.borrow_mut();
    state.fence_all();
    let dropped = state.trim_to(0);
    state.shrink_if_empty();
    dropped
  }

  /// Trims the cache to at most `target_cnt` slots and returns the drop count.
  pub fn reclaim(&self, target_cnt: usize) -> usize {
    let mut state = self.state.borrow_mut();
    let dropped = state.trim_to(target_cnt);
    state.shrink_if_empty();
    dropped
  }

  /// Drops every window idle for longer than `ttl_ms`.
  pub fn sweep_expired(&self, now_ms: u64) -> usize {
    let mut state = self.state.borrow_mut();
    let ttl_ms = state.ttl_ms;
    state.evict_where(|slot| now_ms.saturating_sub(slot.fetched_at_ms) > ttl_ms)
  }

  /// Fetches one window and installs it unless a reset fenced it off.
  async fn refill(
    &self,
    key: AutoIdKey,
    kind: AutoIdKind,
    req: RefillReq,
    now_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let generation = self.state.borrow().generation_of(key);
    let type_max = kind.max_val();
    let (start, end, commit_ts) = self
      .store
      .fetch_add(
        FetchReq::new(key, req.step, req.min_count, kind.first_val(), type_max),
        budget,
      )
      .await?;
    if start > end {
      return Err(AutoIdErr::Overflow { max: type_max });
    }
    self.state.borrow_mut().install(
      generation,
      key,
      kind,
      InstalledWindow {
        start,
        end,
        step: req.step,
        commit_ts,
      },
      now_ms,
    );
    Ok(())
  }
}

impl<S: AutoIdStore> BoundedAutoIdCache<S> {
  /// Awaits the current leader under the caller statement budget.
  ///
  /// A follower must not outlive its own deadline just because the leader is
  /// slow, so the wait is raced against the earliest budget ceiling.
  async fn wait_flight(&self, key: AutoIdKey, budget: TimeoutBudget) -> Result<()> {
    let Some(remaining) = budget.remaining_dur(Instant::now()) else {
      self.flight.wait(&key).await;
      return check_budget(&budget);
    };
    if remaining.is_zero() {
      return check_budget(&budget);
    }
    match select(self.flight.wait(&key), sleep(remaining)).await {
      Either::Left(()) => check_budget(&budget),
      Either::Right(()) => {
        let kind = budget.expired_kind_or_default(Instant::now(), TimeoutKind::Statement);
        Err(AutoIdErr::Kv(KvError::Timeout(kind)))
      }
    }
  }
}

impl<S: AutoIdStore> Drop for BoundedAutoIdCache<S> {
  fn drop(&mut self) {
    if let Some(id) = self.reclaim.take() {
      unregister_reclaim(id);
    }
  }
}
