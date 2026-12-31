//! Read registration, overflow flushing, and invalidation dispatch on `Inner`.

use std::rc::Rc;

use hio_sync::Notify;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use super::{
  frame::TrackingFrame,
  hub::{InvalidateOutcome, KeyScope, RecordOutcome, ResourceScope},
  queue::PushResult,
  state::{ClientEntry, Inner, ScopeTable},
};

struct DestBatch {
  order: Vec<Rc<[u8]>>,
  seen: HashSet<Rc<[u8]>>,
}

impl DestBatch {
  fn new() -> Self {
    Self {
      order: Vec::new(),
      seen: HashSet::new(),
    }
  }

  fn push(&mut self, key: &Rc<[u8]>) {
    if self.seen.insert(Rc::clone(key)) {
      self.order.push(Rc::clone(key));
    }
  }
}

struct PendingDispatch {
  by_dest: HashMap<u64, DestBatch>,
}

impl PendingDispatch {
  fn new() -> Self {
    Self {
      by_dest: HashMap::new(),
    }
  }

  fn push(&mut self, dest_id: u64, key: &Rc<[u8]>) {
    self
      .by_dest
      .entry(dest_id)
      .or_insert_with(DestBatch::new)
      .push(key);
  }
}

fn delivery_allowed(
  clients: &HashMap<u64, ClientEntry>,
  tracker_id: u64,
  dest_id: u64,
  key: &[u8],
) -> bool {
  let Some(tracker) = clients.get(&tracker_id) else {
    return false;
  };
  let Some(dest) = clients.get(&dest_id) else {
    return false;
  };
  tracker.access_read
    && dest.access_read
    && key.starts_with(&tracker.access_prefix)
    && key.starts_with(&dest.access_prefix)
}

impl Inner {
  pub(super) fn enqueue_frame(
    &self,
    dest_id: u64,
    frame: TrackingFrame,
    to_wake: &mut Vec<Rc<Notify>>,
  ) -> InvalidateOutcome {
    let Some(dest) = self.clients.get(&dest_id) else {
      return InvalidateOutcome::default();
    };
    let res = dest.queue.borrow_mut().try_push(frame);
    let mut outcome = InvalidateOutcome::default();
    match res {
      PushResult::Enqueued => {
        outcome.clients_notified = 1;
        to_wake.push(Rc::clone(&dest.signal));
      }
      PushResult::CoalescedAll => {
        outcome.clients_notified = 1;
        outcome.coalesced_all = 1;
        to_wake.push(Rc::clone(&dest.signal));
      }
      PushResult::Overflowed => {
        dest.overflowed.set(true);
        outcome.queue_overflowed = 1;
        to_wake.push(Rc::clone(&dest.signal));
      }
    }
    outcome
  }

  pub(super) fn enqueue_all_to(
    &self,
    dest_id: u64,
    to_wake: &mut Vec<Rc<Notify>>,
  ) -> InvalidateOutcome {
    self.enqueue_frame(dest_id, TrackingFrame::All, to_wake)
  }

  fn flush_scope_normal(&mut self, scope: &KeyScope, dests: &mut HashSet<u64>) {
    let Some(table) = self.scopes.remove(scope) else {
      return;
    };
    self.total_tracked_keys = self.total_tracked_keys.saturating_sub(table.keys.len());
    let mut affected = HashSet::new();
    for clients in table.keys.into_values() {
      for cid in clients {
        affected.insert(cid);
      }
    }
    for cid in affected {
      if let Some(entry) = self.clients.get_mut(&cid) {
        if let Some(removed) = entry.tracked_keys.remove(scope) {
          entry.tracked_key_count = entry.tracked_key_count.saturating_sub(removed.len());
        }
        if !entry.broken_redirect {
          dests.insert(entry.redirect_id.unwrap_or(cid));
        }
      }
    }
  }

  pub(super) fn record_read_keys(
    &mut self,
    client_id: u64,
    scope: KeyScope,
    keys: &[&[u8]],
  ) -> (RecordOutcome, Vec<Rc<Notify>>) {
    let mut to_wake = Vec::new();
    if keys.is_empty() {
      return (RecordOutcome::Skipped, to_wake);
    }
    let Self {
      limits,
      clients,
      scopes,
      total_tracked_keys,
      ..
    } = self;
    let Some(entry) = clients.get_mut(&client_id) else {
      return (RecordOutcome::Skipped, to_wake);
    };
    if !entry.enabled || entry.bcast || entry.broken_redirect || !entry.access_read {
      return (RecordOutcome::Skipped, to_wake);
    }
    let dest_id = entry.redirect_id.unwrap_or(client_id);

    let mut recorded = 0_usize;
    let mut overflow = None;
    for &raw_key in keys {
      if !raw_key.starts_with(&entry.access_prefix) {
        continue;
      }
      if entry
        .tracked_keys
        .get(&scope)
        .is_some_and(|set| set.contains(raw_key))
      {
        continue;
      }
      if entry.tracked_key_count >= limits.max_keys_per_client {
        overflow = Some(RecordOutcome::ClientOverflow);
        break;
      }

      let key_exists = scopes
        .get(&scope)
        .is_some_and(|table| table.keys.contains_key(raw_key));
      if !key_exists {
        let scope_len = scopes.get(&scope).map_or(0, |table| table.keys.len());
        if scope_len >= limits.max_tracked_keys_per_scope
          || *total_tracked_keys >= limits.max_tracked_keys_global
        {
          overflow = Some(RecordOutcome::ScopeOverflow);
          break;
        }
      }

      let key_rc: Rc<[u8]> = Rc::from(raw_key);
      let table = scopes.entry(scope).or_insert_with(ScopeTable::new);
      if let Some(set) = table.keys.get_mut(&key_rc) {
        set.insert(client_id);
      } else {
        let mut set = HashSet::new();
        set.insert(client_id);
        table.keys.insert(Rc::clone(&key_rc), set);
        *total_tracked_keys = total_tracked_keys.saturating_add(1);
      }
      if entry.tracked_keys.entry(scope).or_default().insert(key_rc) {
        entry.tracked_key_count = entry.tracked_key_count.saturating_add(1);
        recorded += 1;
      }
    }

    match overflow {
      Some(RecordOutcome::ClientOverflow) => {
        self.remove_client_tracked_keys(client_id);
        self.enqueue_all_to(dest_id, &mut to_wake);
        (RecordOutcome::ClientOverflow, to_wake)
      }
      Some(RecordOutcome::ScopeOverflow) => {
        let mut dests = HashSet::new();
        self.flush_scope_normal(&scope, &mut dests);
        dests.insert(dest_id);
        for tid in dests {
          self.enqueue_all_to(tid, &mut to_wake);
        }
        (RecordOutcome::ScopeOverflow, to_wake)
      }
      _ => (RecordOutcome::Recorded(recorded), to_wake),
    }
  }

  pub(super) fn invalidate_keys(
    &mut self,
    scope: &KeyScope,
    keys: &[&[u8]],
    origin_client_id: Option<u64>,
  ) -> (InvalidateOutcome, Vec<Rc<Notify>>) {
    let mut to_wake = Vec::new();
    let mut outcome = InvalidateOutcome::default();
    if keys.is_empty() || self.active_trackers.get() == 0 {
      return (outcome, to_wake);
    }

    let mut dispatch = PendingDispatch::new();
    type RemovedEntry = (u64, Rc<[u8]>);
    let mut removed_from_clients: Vec<RemovedEntry> = Vec::new();

    let mut remove_scope = false;
    {
      let Self {
        scopes,
        clients,
        total_tracked_keys,
        ..
      } = self;
      if let Some(table) = scopes.get_mut(scope) {
        for &raw_key in keys {
          let Some(key_clients) = table.keys.get_mut(raw_key) else {
            continue;
          };
          let key_rc: Rc<[u8]> = Rc::from(raw_key);
          let cids: Vec<u64> = key_clients.iter().copied().collect();
          for cid in cids {
            let Some(entry) = clients.get(&cid) else {
              key_clients.remove(&cid);
              continue;
            };
            if origin_client_id == Some(cid) && entry.noloop {
              continue;
            }
            key_clients.remove(&cid);
            removed_from_clients.push((cid, Rc::clone(&key_rc)));
            if entry.broken_redirect {
              continue;
            }
            let dest_id = entry.redirect_id.unwrap_or(cid);
            if delivery_allowed(clients, cid, dest_id, raw_key) {
              dispatch.push(dest_id, &key_rc);
            }
          }
          if key_clients.is_empty() {
            table.keys.remove(raw_key);
            *total_tracked_keys = total_tracked_keys.saturating_sub(1);
          }
        }
        remove_scope = table.is_empty();
      }
    }
    if remove_scope {
      self.scopes.remove(scope);
    }

    for (cid, key_rc) in removed_from_clients {
      if let Some(entry) = self.clients.get_mut(&cid) {
        let mut drop_scope = false;
        if let Some(set) = entry.tracked_keys.get_mut(scope)
          && set.remove(&key_rc)
        {
          entry.tracked_key_count = entry.tracked_key_count.saturating_sub(1);
          drop_scope = set.is_empty();
        }
        if drop_scope {
          entry.tracked_keys.remove(scope);
        }
      }
    }

    if let Some(bcast_ids) = self.bcast_by_scope.get(scope) {
      type KeySlot = Option<Rc<[u8]>>;
      let mut single_rc: [KeySlot; 1] = [None];
      let mut multi_rcs: Vec<KeySlot>;
      let key_rcs: &mut [KeySlot] = if keys.len() == 1 {
        &mut single_rc
      } else {
        multi_rcs = vec![None; keys.len()];
        &mut multi_rcs
      };
      for &cid in bcast_ids {
        let Some(entry) = self.clients.get(&cid) else {
          continue;
        };
        if !entry.access_read
          || entry.broken_redirect
          || (origin_client_id == Some(cid) && entry.noloop)
        {
          continue;
        }
        let dest_id = entry.redirect_id.unwrap_or(cid);
        let dest = if dest_id == cid {
          entry
        } else if let Some(dest) = self.clients.get(&dest_id) {
          dest
        } else {
          continue;
        };
        if !dest.access_read {
          continue;
        }
        for (idx, &raw_key) in keys.iter().enumerate() {
          if entry.matches_bcast_prefix(raw_key)
            && raw_key.starts_with(&entry.access_prefix)
            && raw_key.starts_with(&dest.access_prefix)
          {
            let key_rc = key_rcs[idx].get_or_insert_with(|| Rc::from(raw_key));
            dispatch.push(dest_id, key_rc);
          }
        }
      }
    }

    for (dest_id, batch) in dispatch.by_dest {
      if batch.order.is_empty() {
        continue;
      }
      let frame = TrackingFrame::Keys(batch.order);
      let part = self.enqueue_frame(dest_id, frame, &mut to_wake);
      outcome.merge(part);
    }

    (outcome, to_wake)
  }

  pub(super) fn invalidate_scope(
    &mut self,
    scope: &KeyScope,
  ) -> (InvalidateOutcome, Vec<Rc<Notify>>) {
    let mut to_wake = Vec::new();
    let mut outcome = InvalidateOutcome::default();
    if self.active_trackers.get() == 0 {
      return (outcome, to_wake);
    }
    let mut dests = HashSet::new();
    self.flush_scope_normal(scope, &mut dests);
    if let Some(bcast_ids) = self.bcast_by_scope.get(scope) {
      for &cid in bcast_ids {
        if let Some(entry) = self.clients.get(&cid)
          && !entry.broken_redirect
        {
          dests.insert(entry.redirect_id.unwrap_or(cid));
        }
      }
    }
    for dest_id in dests {
      outcome.merge(self.enqueue_all_to(dest_id, &mut to_wake));
    }
    (outcome, to_wake)
  }

  pub(super) fn invalidate_resource(
    &mut self,
    resource: &ResourceScope,
  ) -> (InvalidateOutcome, Vec<Rc<Notify>>) {
    let mut to_wake = Vec::new();
    let mut outcome = InvalidateOutcome::default();
    if self.active_trackers.get() == 0 {
      return (outcome, to_wake);
    }
    let cids: Vec<u64> = self
      .resources
      .get(resource)
      .map(|table| table.clients.iter().copied().collect())
      .unwrap_or_default();
    let mut dests = HashSet::new();
    for cid in cids {
      let (enabled, broken, dest_id) = match self.clients.get(&cid) {
        Some(entry) => (
          entry.enabled,
          entry.broken_redirect,
          entry.redirect_id.unwrap_or(cid),
        ),
        None => continue,
      };
      if !enabled {
        continue;
      }
      self.remove_client_tracked_keys(cid);
      if !broken {
        dests.insert(dest_id);
      }
    }
    for dest_id in dests {
      outcome.merge(self.enqueue_all_to(dest_id, &mut to_wake));
    }
    (outcome, to_wake)
  }
}
