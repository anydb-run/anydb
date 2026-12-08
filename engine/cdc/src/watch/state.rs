//! Ordered retry queue, subscription table and reusable publication scratch.

use std::collections::VecDeque;

use anydb_base::Tso;
use hio_mesh::MpscInbox;
use ihash::{HashMap, HashMapExt};

use super::{WatchId, WatchKind, WatchPayload, WatchScope, WatchSourceEvent, WatchSub};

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
}

pub(super) struct WatchState {
  pub(super) intake: MpscInbox<WatchSourceEvent>,
  pub(super) pending_li: VecDeque<PendingPublish>,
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
  pub(super) sys_meta_dirty: Vec<Option<Tso>>,
  pub(super) scratch_mask: Vec<u8>,
  pub(super) scratch_target: Vec<(usize, WatchKind)>,
  pub(super) scratch_wake_mask: Vec<u8>,
  pub(super) scratch_pushed_mask: Vec<u8>,
  pub(super) scratch_wake_li: Vec<usize>,
  pub(super) scratch_remain_target: Vec<(usize, WatchKind)>,
  pub(super) scratch_remain_wake: Vec<usize>,
}

impl WatchState {
  pub(super) fn new(core_cnt: usize) -> Self {
    Self {
      intake: MpscInbox::new(),
      pending_li: VecDeque::new(),
      exact_map: HashMap::new(),
      prefix_li: Vec::new(),
      prefix_pos: HashMap::new(),
      sys_meta_li: Vec::new(),
      sys_meta_pos: HashMap::new(),
      sub_slot_li: Vec::new(),
      free_li: Vec::new(),
      sub_index: HashMap::new(),
      next_id: 1,
      sys_meta_dirty: vec![None; core_cnt],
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
