//! Bounded dual-lane peer outbox queue with O(1) amortized control coalescing and catch-up dedup.

use std::{collections::VecDeque, task::Waker};

use ihash::{HashMap, HashMapExt};
use quepaxa_io::{Envelope, Msg, Slot};

const MAX_CTRL_BURST: u8 = 8;

pub(super) struct OutItem {
  pub(super) idem_key: u64,
  pub(super) approx_bytes: usize,
  pub(super) env: Envelope,
}

#[derive(Clone, Copy)]
enum SlotCtrlMeta {
  Decided {
    id: u64,
  },
  RecordReq {
    id: u64,
    bytes: usize,
    order: (u64, u64, u32),
  },
}

struct CtrlSlotEntry {
  id: u64,
  item: OutItem,
}

pub(super) struct PeerOutbox {
  ctrl_queue: VecDeque<CtrlSlotEntry>,
  catchup_queue: VecDeque<OutItem>,
  ctrl_bytes: usize,
  catchup_bytes: usize,
  pub(super) queued_bytes: usize,
  ctrl_burst: u8,
  pub(super) waker: Option<Waker>,
  next_ctrl_id: u64,
  live_ctrl_cnt: usize,
  live_hb: Option<(u64, usize)>,
  live_catchup: Option<(u64, Slot, usize)>,
  max_catchup_snap: Option<Slot>,
  catchup_cover: Option<(Slot, Slot)>,
  slot_meta: HashMap<Slot, SlotCtrlMeta>,
}

pub(super) enum PushOutcome {
  Skipped(usize),
  Pushed {
    dropped: usize,
    prev_bytes: usize,
    cur_bytes: usize,
  },
}

impl PeerOutbox {
  pub(super) fn new() -> Self {
    Self {
      ctrl_queue: VecDeque::new(),
      catchup_queue: VecDeque::new(),
      ctrl_bytes: 0,
      catchup_bytes: 0,
      queued_bytes: 0,
      ctrl_burst: 0,
      waker: None,
      next_ctrl_id: 1,
      live_ctrl_cnt: 0,
      live_hb: None,
      live_catchup: None,
      max_catchup_snap: None,
      catchup_cover: None,
      slot_meta: HashMap::new(),
    }
  }

  pub(super) fn clear(&mut self) -> (usize, usize) {
    let prev = self.queued_bytes;
    let dropped = self.live_ctrl_cnt.saturating_add(self.catchup_queue.len());
    self.ctrl_queue.clear();
    self.catchup_queue.clear();
    self.ctrl_bytes = 0;
    self.catchup_bytes = 0;
    self.queued_bytes = 0;
    self.ctrl_burst = 0;
    self.live_ctrl_cnt = 0;
    self.live_hb = None;
    self.live_catchup = None;
    self.max_catchup_snap = None;
    self.catchup_cover = None;
    self.slot_meta.clear();
    (prev, dropped)
  }

  fn alloc_ctrl_id(&mut self) -> u64 {
    let id = self.next_ctrl_id;
    self.next_ctrl_id = self.next_ctrl_id.wrapping_add(1).max(1);
    id
  }

  fn is_ctrl_live(&self, id: u64, msg: &Msg) -> bool {
    match msg {
      Msg::Heartbeat { .. } => self.live_hb.is_some_and(|(cur, _)| cur == id),
      Msg::CatchUpReq { .. } => self.live_catchup.is_some_and(|(cur, ..)| cur == id),
      Msg::RecordReq { slot, .. } => matches!(
        self.slot_meta.get(slot),
        Some(SlotCtrlMeta::RecordReq { id: cur, .. }) if *cur == id
      ),
      Msg::Decided { slot, .. } => matches!(
        self.slot_meta.get(slot),
        Some(SlotCtrlMeta::Decided { id: cur }) if *cur == id
      ),
      _ => true,
    }
  }

  fn retire_popped_ctrl(&mut self, id: u64, item: &OutItem) {
    self.ctrl_bytes = self.ctrl_bytes.saturating_sub(item.approx_bytes);
    self.live_ctrl_cnt = self.live_ctrl_cnt.saturating_sub(1);
    match &item.env.msg {
      Msg::Heartbeat { .. } => {
        if self.live_hb.is_some_and(|(cur, _)| cur == id) {
          self.live_hb = None;
        }
      }
      Msg::CatchUpReq { .. } => {
        if self.live_catchup.is_some_and(|(cur, ..)| cur == id) {
          self.live_catchup = None;
        }
      }
      Msg::RecordReq { slot, .. } => {
        if matches!(
          self.slot_meta.get(slot),
          Some(SlotCtrlMeta::RecordReq { id: cur, .. }) if *cur == id
        ) {
          self.slot_meta.remove(slot);
        }
      }
      Msg::Decided { slot, .. } => {
        if matches!(
          self.slot_meta.get(slot),
          Some(SlotCtrlMeta::Decided { id: cur }) if *cur == id
        ) {
          self.slot_meta.remove(slot);
        }
      }
      _ => {}
    }
  }

  fn pop_live_ctrl(&mut self) -> Option<OutItem> {
    while let Some(entry) = self.ctrl_queue.pop_front() {
      if self.is_ctrl_live(entry.id, &entry.item.env.msg) {
        self.retire_popped_ctrl(entry.id, &entry.item);
        return Some(entry.item);
      }
    }
    None
  }

  fn has_live_ctrl(&self) -> bool {
    self.live_ctrl_cnt > 0
  }

  fn compact_dead_ctrl(&mut self) {
    if self.ctrl_queue.len() <= (self.live_ctrl_cnt + 16).saturating_mul(2) {
      return;
    }
    let live_hb = self.live_hb;
    let live_catchup = self.live_catchup;
    let slot_meta = &self.slot_meta;
    self.ctrl_queue.retain(|entry| match &entry.item.env.msg {
      Msg::Heartbeat { .. } => live_hb.is_some_and(|(cur, _)| cur == entry.id),
      Msg::CatchUpReq { .. } => live_catchup.is_some_and(|(cur, ..)| cur == entry.id),
      Msg::RecordReq { slot, .. } => matches!(
        slot_meta.get(slot),
        Some(SlotCtrlMeta::RecordReq { id: cur, .. }) if *cur == entry.id
      ),
      Msg::Decided { slot, .. } => matches!(
        slot_meta.get(slot),
        Some(SlotCtrlMeta::Decided { id: cur }) if *cur == entry.id
      ),
      _ => true,
    });
  }

  pub(super) fn push(&mut self, item: OutItem, max_bytes: usize) -> PushOutcome {
    let prev_bytes = self.queued_bytes;
    let mut dropped = 0_usize;
    if matches!(item.env.msg, Msg::CatchUpReply { .. }) {
      if has_covered_catchup(self, &item) {
        return PushOutcome::Skipped(0);
      }
      // Preserve queued catch-up slices at the head and always allow a single
      // oversized CatchUpReply into an empty catch-up lane.
      if !self.catchup_queue.is_empty()
        && self.catchup_bytes.saturating_add(item.approx_bytes) > max_bytes
      {
        return PushOutcome::Skipped(1);
      }
      self.record_catchup_cover(&item);
      self.catchup_bytes = self.catchup_bytes.saturating_add(item.approx_bytes);
      self.catchup_queue.push_back(item);
    } else {
      let id = self.alloc_ctrl_id();
      if !self.coalesce_ctrl(id, &item) {
        return PushOutcome::Skipped(0);
      }
      let max_b = max_bytes.max(item.approx_bytes);
      while self.has_live_ctrl() && self.ctrl_bytes.saturating_add(item.approx_bytes) > max_b {
        if self.pop_live_ctrl().is_some() {
          dropped += 1;
        } else {
          break;
        }
      }
      self.ctrl_bytes = self.ctrl_bytes.saturating_add(item.approx_bytes);
      self.live_ctrl_cnt = self.live_ctrl_cnt.saturating_add(1);
      self.ctrl_queue.push_back(CtrlSlotEntry { id, item });
      self.compact_dead_ctrl();
    }
    self.queued_bytes = self.ctrl_bytes.saturating_add(self.catchup_bytes);
    PushOutcome::Pushed {
      dropped,
      prev_bytes,
      cur_bytes: self.queued_bytes,
    }
  }

  fn coalesce_ctrl(&mut self, new_id: u64, item: &OutItem) -> bool {
    match &item.env.msg {
      Msg::Heartbeat { .. } => {
        if let Some((_, old_bytes)) = self.live_hb.replace((new_id, item.approx_bytes)) {
          self.ctrl_bytes = self.ctrl_bytes.saturating_sub(old_bytes);
          self.live_ctrl_cnt = self.live_ctrl_cnt.saturating_sub(1);
        }
        true
      }
      Msg::CatchUpReq { from_slot } => {
        if let Some((_, prev_slot, prev_bytes)) = self.live_catchup {
          if *from_slot >= prev_slot {
            return false;
          }
          self.ctrl_bytes = self.ctrl_bytes.saturating_sub(prev_bytes);
          self.live_ctrl_cnt = self.live_ctrl_cnt.saturating_sub(1);
        }
        self.live_catchup = Some((new_id, *from_slot, item.approx_bytes));
        true
      }
      Msg::RecordReq {
        slot,
        step,
        cfg_epoch,
        req_incarnation,
        ..
      } => {
        let order = (*cfg_epoch, *req_incarnation, *step);
        match self.slot_meta.get_mut(slot) {
          Some(SlotCtrlMeta::Decided { .. }) => false,
          Some(SlotCtrlMeta::RecordReq {
            id,
            bytes,
            order: prev_order,
          }) => {
            if *prev_order >= order {
              return false;
            }
            self.ctrl_bytes = self.ctrl_bytes.saturating_sub(*bytes);
            self.live_ctrl_cnt = self.live_ctrl_cnt.saturating_sub(1);
            *id = new_id;
            *bytes = item.approx_bytes;
            *prev_order = order;
            true
          }
          None => {
            self.slot_meta.insert(
              *slot,
              SlotCtrlMeta::RecordReq {
                id: new_id,
                bytes: item.approx_bytes,
                order,
              },
            );
            true
          }
        }
      }
      Msg::Decided { slot, .. } => match self.slot_meta.get_mut(slot) {
        Some(SlotCtrlMeta::Decided { .. }) => false,
        Some(meta @ SlotCtrlMeta::RecordReq { .. }) => {
          if let SlotCtrlMeta::RecordReq { bytes, .. } = *meta {
            self.ctrl_bytes = self.ctrl_bytes.saturating_sub(bytes);
            self.live_ctrl_cnt = self.live_ctrl_cnt.saturating_sub(1);
          }
          *meta = SlotCtrlMeta::Decided { id: new_id };
          true
        }
        None => {
          self
            .slot_meta
            .insert(*slot, SlotCtrlMeta::Decided { id: new_id });
          true
        }
      },
      _ => true,
    }
  }

  fn record_catchup_cover(&mut self, item: &OutItem) {
    match &item.env.msg {
      Msg::CatchUpReply {
        entry_li,
        snap_slot: None,
      } if !entry_li.is_empty() => {
        let first_s = entry_li[0].0;
        let last_s = entry_li[entry_li.len() - 1].0;
        self.catchup_cover = Some(match self.catchup_cover {
          Some((c0, c1))
            if first_s.0 <= c1.0.saturating_add(1) && last_s.0.saturating_add(1) >= c0.0 =>
          {
            (c0.min(first_s), c1.max(last_s))
          }
          Some((c0, c1)) if last_s.0.saturating_sub(first_s.0) > c1.0.saturating_sub(c0.0) => {
            (first_s, last_s)
          }
          Some(existing) => existing,
          None => (first_s, last_s),
        });
      }
      Msg::CatchUpReply {
        snap_slot: Some(s), ..
      } => {
        self.max_catchup_snap = Some(self.max_catchup_snap.map_or(*s, |cur| cur.max(*s)));
      }
      _ => {}
    }
  }

  fn retire_popped_catchup(&mut self, item: &OutItem) {
    if self.catchup_queue.is_empty() {
      self.max_catchup_snap = None;
      self.catchup_cover = None;
      return;
    }
    match &item.env.msg {
      Msg::CatchUpReply {
        snap_slot: Some(s), ..
      } if self.max_catchup_snap == Some(*s) => {
        self.max_catchup_snap = self
          .catchup_queue
          .iter()
          .filter_map(|e| match e.env.msg {
            Msg::CatchUpReply {
              snap_slot: Some(qs),
              ..
            } => Some(qs),
            _ => None,
          })
          .max();
      }
      Msg::CatchUpReply {
        entry_li,
        snap_slot: None,
      } if !entry_li.is_empty() => {
        let p0 = entry_li[0].0;
        let p1 = entry_li[entry_li.len() - 1].0;
        if let Some((c0, c1)) = self.catchup_cover {
          if p0 <= c0 && p1 >= c1 {
            self.catchup_cover = None;
          } else if p0 <= c0 && p1 >= c0 {
            self.catchup_cover = (p1.0 < c1.0).then_some((Slot(p1.0 + 1), c1));
          } else if p0 <= c1 && p1 >= c1 {
            self.catchup_cover = (c0.0 < p0.0).then_some((c0, Slot(p0.0 - 1)));
          } else if p0 > c0 && p1 < c1 {
            self.catchup_cover = None;
          }
        }
      }
      _ => {}
    }
  }

  pub(super) fn pop(&mut self) -> Option<(OutItem, usize, usize)> {
    let prev = self.queued_bytes;
    let take_catchup = !self.catchup_queue.is_empty()
      && (!self.has_live_ctrl() || self.ctrl_burst >= MAX_CTRL_BURST);
    let item = if take_catchup {
      self.ctrl_burst = 0;
      let item = self.catchup_queue.pop_front()?;
      self.catchup_bytes = self.catchup_bytes.saturating_sub(item.approx_bytes);
      self.retire_popped_catchup(&item);
      item
    } else {
      let item = self.pop_live_ctrl()?;
      self.ctrl_burst = self.ctrl_burst.saturating_add(1);
      item
    };
    self.queued_bytes = self.ctrl_bytes.saturating_add(self.catchup_bytes);
    Some((item, prev, self.queued_bytes))
  }

  pub(super) fn set_waker(&mut self, waker: &Waker) {
    match &mut self.waker {
      Some(existing) if existing.will_wake(waker) => {}
      Some(existing) => existing.clone_from(waker),
      None => self.waker = Some(waker.clone()),
    }
  }
}

fn has_covered_catchup(box_mut: &PeerOutbox, item: &OutItem) -> bool {
  match &item.env.msg {
    Msg::CatchUpReply {
      entry_li,
      snap_slot: None,
    } if !entry_li.is_empty() => {
      let first_s = entry_li[0].0;
      let last_s = entry_li[entry_li.len() - 1].0;
      box_mut
        .catchup_cover
        .is_some_and(|(c0, c1)| c0 <= first_s && c1 >= last_s)
    }
    Msg::CatchUpReply {
      snap_slot: Some(s), ..
    } => box_mut.max_catchup_snap.is_some_and(|cur| cur >= *s),
    _ => false,
  }
}
