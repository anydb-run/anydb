//! Ordered retry queue, subscription table and reusable publication scratch.

use std::collections::VecDeque;

use anydb_base::{OrgId, Tso};
use ihash::{HashMap, HashMapExt};

use super::{
  InvalidationKey, WatchId, WatchKind, WatchPayload, WatchScope, WatchSub,
  intake::{IntakeRx, IntakeTx, SharedByteBudget, bounded_intake},
};

/// Invalidations a slow core still owes, in delivery order.
///
/// A full ring defers each concrete invalidation instead of collapsing the
/// whole metadata cache into [`InvalidationKey::All`], so a recovered core only
/// evicts the entries that actually changed. The mark is bounded: once
/// [`DIRTY_META_CAP`] concrete keys are pending, a new key of one database
/// collapses that bucket into a database-level fence, and a mark that still
/// cannot fit collapses into [`InvalidationKey::All`]. A long metadata burst
/// therefore never grows one slow core's mark without bound. Revocations
/// keep their own timestamps because evicting caches cannot end a session.
#[derive(Debug, Default)]
pub(super) struct DirtyMeta {
  pub(super) entry_li: VecDeque<(InvalidationKey, Tso)>,
}

/// Upper bound of deferred invalidations one slow core may hold.
const DIRTY_META_CAP: usize = 256;

impl DirtyMeta {
  /// Folds one invalidation at `resolved_ts` into the ordered set.
  pub(super) fn merge(&mut self, key: InvalidationKey, resolved_ts: Tso) {
    // A global fence only covers cache invalidations.
    if key == InvalidationKey::All {
      self.collapse_all(resolved_ts);
      return;
    }
    let identity = key.dirty_identity();
    if let Some((pending, pending_ts)) = self
      .entry_li
      .iter_mut()
      .find(|(pending, _)| pending.dirty_identity() == identity)
    {
      // Keep the newest concrete message while coalescing by stable identity.
      if let InvalidationKey::AutoId {
        watermark: Some(_), ..
      } = key
      {
        *pending = key;
      } else if let InvalidationKey::TableLock {
        org_id,
        db_id,
        table_id,
        ..
      } = key
      {
        // A coalesced table-lock burst forces TiKV verification instead of
        // risking a dropped conflicting mode bit.
        *pending = InvalidationKey::TableLock {
          org_id,
          db_id,
          table_id,
          guard_mask: None,
        };
      }
      *pending_ts = (*pending_ts).max(resolved_ts);
      return;
    }
    if self.entry_li.len() < DIRTY_META_CAP || key.is_org_revoked() {
      self.entry_li.push_back((key, resolved_ts));
      return;
    }
    self.fold_bucket(key, resolved_ts);
  }

  /// Collapses one database bucket into a fence and appends the result.
  ///
  /// A key without a database bucket has no coarser fence below
  /// [`InvalidationKey::All`], so the whole mark collapses instead.
  fn fold_bucket(&mut self, key: InvalidationKey, resolved_ts: Tso) {
    let Some((org_id, db_id)) = key.db_bucket() else {
      self.collapse_all(resolved_ts);
      return;
    };
    let mut dropped = matches!(key, InvalidationKey::DatabaseDropped { .. });
    let mut merged_ts = resolved_ts;
    self.entry_li.retain(|(pending, pending_ts)| {
      if pending.db_bucket() != Some((org_id, db_id)) {
        return true;
      }
      merged_ts = merged_ts.max(*pending_ts);
      // A drop fence subsumes every other fence of the same database.
      dropped |= matches!(pending, InvalidationKey::DatabaseDropped { .. });
      false
    });
    let fence = if dropped {
      InvalidationKey::DatabaseDropped { org_id, db_id }
    } else {
      InvalidationKey::Database { org_id, db_id }
    };
    if self.entry_li.len() < DIRTY_META_CAP {
      self.entry_li.push_back((fence, merged_ts));
    } else {
      self.collapse_all(merged_ts);
    }
  }

  /// Fail publication before dropping a distinct organization revocation.
  pub(super) fn full_for(&self, key: InvalidationKey) -> bool {
    let identity = key.dirty_identity();
    self.entry_li.len() >= DIRTY_META_CAP
      && !self
        .entry_li
        .iter()
        .any(|(pending, _)| pending.dirty_identity() == identity)
      && self
        .entry_li
        .iter()
        .filter(|(pending, _)| pending.is_org_revoked())
        .count()
        >= DIRTY_META_CAP
  }

  /// Replaces cache invalidations with one global fence.
  fn collapse_all(&mut self, resolved_ts: Tso) {
    let mut merged_ts = resolved_ts;
    self.entry_li.retain(|(key, pending_ts)| {
      if key.is_org_revoked() {
        return true;
      }
      merged_ts = merged_ts.max(*pending_ts);
      false
    });
    self.entry_li.push_back((InvalidationKey::All, merged_ts));
  }
}

/// One event whose publication was only partially delivered.
#[derive(Debug)]
pub(super) struct PendingPublish {
  pub(super) payload: WatchPayload,
  pub(super) resolved_ts: Tso,
  /// Targets whose push has not succeeded yet.
  pub(super) target_li: Vec<(usize, WatchKind)>,
  /// Cores that received an event but whose wake has not succeeded yet.
  pub(super) wake_li: Vec<usize>,
  pub(super) matched_sub_cnt: usize,
  pub(super) report_matched: bool,
}

impl PendingPublish {
  #[inline]
  pub(super) fn is_empty(&self) -> bool {
    self.target_li.is_empty() && self.wake_li.is_empty()
  }

  #[inline]
  pub(super) fn payload_byte(&self) -> usize {
    payload_byte(&self.payload)
  }
}

/// Byte footprint counted against the router's pending byte budget.
#[inline]
pub(super) fn payload_byte(payload: &WatchPayload) -> usize {
  match payload {
    WatchPayload::Key(key) => key.len(),
    WatchPayload::Invalidation(_) => 0,
  }
}

pub(super) struct WatchState {
  /// Owned producer half of the bounded external intake ring.
  pub(super) intake_tx: IntakeTx,
  /// Exclusive consumer half drained by the origin-core pump.
  pub(super) intake_rx: IntakeRx,
  pub(super) pending_li: VecDeque<PendingPublish>,
  pub(super) pending_cap: usize,
  pub(super) pending_byte: usize,
  pub(super) budget: SharedByteBudget,
  pub(super) exact_map: HashMap<Vec<u8>, Vec<usize>>,
  pub(super) prefix_li: Vec<usize>,
  pub(super) prefix_pos: HashMap<usize, usize>,
  /// Slots of the control-plane metadata subscriptions.
  ///
  /// Invalidation publishes walk this index instead of every Valkey waiter.
  pub(super) sys_meta_li: Vec<usize>,
  pub(super) sys_meta_pos: HashMap<usize, usize>,
  pub(super) sub_slot_li: Vec<Option<WatchSub>>,
  pub(super) free_li: Vec<usize>,
  pub(super) sub_index: HashMap<WatchId, usize>,
  pub(super) next_id: u64,
  pub(super) sys_meta_dirty: Vec<Option<DirtyMeta>>,
  /// Whether metadata invalidations are filtered by per-org core interest.
  pub(super) org_routing: bool,
  /// Core interest bitmap per organization, stored as 64-core words.
  pub(super) org_interest: HashMap<OrgId, Vec<u64>>,
  pub(super) org_words: usize,
  pub(super) scratch_mask: Vec<u8>,
  pub(super) scratch_target: Vec<(usize, WatchKind)>,
  pub(super) scratch_wake_mask: Vec<u8>,
  pub(super) scratch_pushed_mask: Vec<u8>,
  pub(super) scratch_wake_li: Vec<usize>,
  pub(super) scratch_remain_target: Vec<(usize, WatchKind)>,
  pub(super) scratch_remain_wake: Vec<usize>,
}

impl WatchState {
  pub(super) fn new(
    core_cnt: usize,
    intake_cap: usize,
    pending_cap: usize,
    byte_cap: usize,
  ) -> Self {
    let (intake_tx, intake_rx) = bounded_intake(intake_cap);
    Self {
      intake_tx,
      intake_rx,
      pending_li: VecDeque::new(),
      pending_cap: pending_cap.max(1),
      pending_byte: 0,
      budget: SharedByteBudget::new(byte_cap),
      exact_map: HashMap::new(),
      prefix_li: Vec::new(),
      prefix_pos: HashMap::new(),
      sys_meta_li: Vec::new(),
      sys_meta_pos: HashMap::new(),
      sub_slot_li: Vec::new(),
      free_li: Vec::new(),
      sub_index: HashMap::new(),
      next_id: 1,
      sys_meta_dirty: (0..core_cnt).map(|_| None).collect(),
      org_routing: false,
      org_interest: HashMap::new(),
      org_words: core_cnt.div_ceil(64).max(1),
      scratch_mask: vec![0; core_cnt],
      scratch_target: Vec::new(),
      scratch_wake_mask: vec![0; core_cnt],
      scratch_pushed_mask: vec![0; core_cnt],
      scratch_wake_li: Vec::new(),
      scratch_remain_target: Vec::new(),
      scratch_remain_wake: Vec::new(),
    }
  }

  pub(super) fn subscribe(&mut self, core: usize, scope: WatchScope, kind: WatchKind) -> WatchId {
    let id = WatchId(self.next_id);
    self.next_id = self.next_id.saturating_add(1);
    let slot = self.alloc_slot(WatchSub {
      core,
      scope: scope.clone(),
      kind,
    });
    match scope {
      WatchScope::Key(key) => self.exact_map.entry(key).or_default().push(slot),
      WatchScope::Prefix(_) => {
        self.prefix_pos.insert(slot, self.prefix_li.len());
        self.prefix_li.push(slot);
      }
    }
    if kind == WatchKind::SysMeta {
      self.sys_meta_pos.insert(slot, self.sys_meta_li.len());
      self.sys_meta_li.push(slot);
    }
    self.sub_index.insert(id, slot);
    id
  }

  /// Updates one core's membership in an organization interest bitmap.
  pub(super) fn set_org_interest(&mut self, core: usize, org_id: OrgId, active: bool) {
    let word_idx = core / 64;
    let bit = 1_u64 << (core % 64);
    if active {
      let mask = self
        .org_interest
        .entry(org_id)
        .or_insert_with(|| vec![0_u64; self.org_words]);
      if let Some(word) = mask.get_mut(word_idx) {
        *word |= bit;
      }
      return;
    }
    let remove = if let Some(mask) = self.org_interest.get_mut(&org_id) {
      if let Some(word) = mask.get_mut(word_idx) {
        *word &= !bit;
      }
      mask.iter().all(|word| *word == 0)
    } else {
      false
    };
    if remove {
      self.org_interest.remove(&org_id);
    }
  }

  pub(super) fn unsubscribe(&mut self, id: WatchId) -> bool {
    let Some(slot) = self.sub_index.remove(&id) else {
      return false;
    };
    let Some(sub) = self.sub_slot_li.get_mut(slot).and_then(Option::take) else {
      return false;
    };
    if sub.kind == WatchKind::SysMeta
      && let Some(pos) = self.sys_meta_pos.remove(&slot)
    {
      let _removed = self.sys_meta_li.swap_remove(pos);
      // `swap_remove` moves the former tail into `pos`, so the index of that
      // element must be rewritten; using the removed slot here would leave the
      // moved element with a stale position.
      if let Some(&moved) = self.sys_meta_li.get(pos) {
        self.sys_meta_pos.insert(moved, pos);
      }
    }
    match sub.scope {
      WatchScope::Key(key) => {
        if let Some(slot_li) = self.exact_map.get_mut(&key) {
          slot_li.retain(|one| *one != slot);
          if slot_li.is_empty() {
            self.exact_map.remove(&key);
          }
        }
      }
      WatchScope::Prefix(_) => {
        if let Some(pos) = self.prefix_pos.remove(&slot) {
          let _removed = self.prefix_li.swap_remove(pos);
          if let Some(&moved) = self.prefix_li.get(pos) {
            self.prefix_pos.insert(moved, pos);
          }
        }
      }
    }
    self.free_li.push(slot);
    true
  }

  fn alloc_slot(&mut self, sub: WatchSub) -> usize {
    if let Some(slot) = self.free_li.pop()
      && let Some(entry) = self.sub_slot_li.get_mut(slot)
    {
      *entry = Some(sub);
      return slot;
    }
    self.sub_slot_li.push(Some(sub));
    self.sub_slot_li.len() - 1
  }
}
