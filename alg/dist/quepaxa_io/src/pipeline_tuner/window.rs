//! Fixed-stack sample windows and follower commit-lag tracking for [`super::PipelineTuner`].

use memento_hash::NodeId;

use crate::{proposal::Slot, replica::MAX_WITNESS_MEMBER};

const DECIDED_RING: usize = 64;
const PEER_SAMPLES: usize = 16;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct TailWindow<const N: usize> {
  sample_li: [u64; N],
  len: usize,
  stride: u32,
  seen: u32,
}

impl<const N: usize> TailWindow<N> {
  pub(super) const fn new() -> Self {
    Self {
      sample_li: [0; N],
      len: 0,
      stride: 1,
      seen: 0,
    }
  }

  pub(super) fn reset(&mut self) {
    self.len = 0;
    self.stride = 1;
    self.seen = 0;
  }

  pub(super) fn push(&mut self, val: u64) {
    self.seen = self.seen.saturating_add(1);
    if !self.seen.is_multiple_of(self.stride) {
      return;
    }
    if self.len == N {
      for i in 0..(N / 2) {
        self.sample_li[i] = self.sample_li[i * 2];
      }
      self.len = N / 2;
      self.stride = self.stride.saturating_mul(2);
    }
    self.sample_li[self.len] = val;
    self.len += 1;
  }

  pub(super) const fn is_empty(&self) -> bool {
    self.len == 0
  }

  pub(super) fn p90(&mut self) -> u64 {
    if self.len == 0 {
      return 0;
    }
    let slice = &mut self.sample_li[..self.len];
    slice.sort_unstable();
    slice[((self.len - 1) * 9) / 10]
  }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct PeerLag {
  peer: NodeId,
  last_heard: u64,
  last_committed: u64,
  lag: TailWindow<PEER_SAMPLES>,
  max_stall_ticks: u64,
  high_streak: u8,
}

impl PeerLag {
  const fn empty() -> Self {
    Self {
      peer: NodeId(0),
      last_heard: 0,
      last_committed: 0,
      lag: TailWindow::new(),
      max_stall_ticks: 0,
      high_streak: 0,
    }
  }

  const fn new(peer: NodeId, now: u64, committed: u64) -> Self {
    Self {
      peer,
      last_heard: now,
      last_committed: committed,
      lag: TailWindow::new(),
      max_stall_ticks: 0,
      high_streak: 0,
    }
  }
}

pub(super) struct PeerReport {
  pub(super) peer: NodeId,
  pub(super) committed: u64,
  pub(super) local_committed: u64,
  pub(super) now: u64,
  pub(super) silence_limit: u64,
}

#[derive(Clone, Copy, Debug)]
pub(super) struct PeerTracker {
  decided_ring: [(u64, u64); DECIDED_RING],
  decided_valid: u64,
  first_recorded: Option<u64>,
  peer_li: [PeerLag; MAX_WITNESS_MEMBER],
  peer_len: usize,
}

impl PeerTracker {
  pub(super) const fn new() -> Self {
    Self {
      decided_ring: [(0, 0); DECIDED_RING],
      decided_valid: 0,
      first_recorded: None,
      peer_li: [PeerLag::empty(); MAX_WITNESS_MEMBER],
      peer_len: 0,
    }
  }

  pub(super) fn clear_peers(&mut self) {
    self.peer_len = 0;
  }

  pub(super) fn note_decided(&mut self, slot: Slot, now: u64) {
    let idx = (slot.0 as usize) & (DECIDED_RING - 1);
    self.decided_ring[idx] = (slot.0, now);
    self.decided_valid = self
      .decided_valid
      .saturating_add(1)
      .min(DECIDED_RING as u64);
    if self.first_recorded.is_none() {
      self.first_recorded = Some(slot.0);
    }
  }

  fn peer_index(&self, peer: NodeId) -> Option<usize> {
    self.peer_li[..self.peer_len]
      .iter()
      .position(|p| p.peer == peer)
  }

  fn upsert_peer(&mut self, peer: NodeId, now: u64, committed: u64) -> Option<usize> {
    if let Some(idx) = self.peer_index(peer) {
      return Some(idx);
    }
    if self.peer_len >= MAX_WITNESS_MEMBER {
      return None;
    }
    self.peer_li[self.peer_len] = PeerLag::new(peer, now, committed);
    let idx = self.peer_len;
    self.peer_len += 1;
    Some(idx)
  }

  pub(super) fn observe(&mut self, report: PeerReport, abort_limit: Option<u64>) -> Option<u8> {
    let PeerReport {
      peer,
      committed: peer_committed,
      local_committed,
      now,
      silence_limit,
    } = report;
    let Some(first) = self.first_recorded else {
      if let Some(idx) = self.peer_index(peer) {
        let p = &mut self.peer_li[idx];
        p.last_heard = now;
        p.last_committed = p.last_committed.max(peer_committed);
      } else {
        let _ = self.upsert_peer(peer, now, peer_committed);
      }
      return None;
    };
    let (idx, continuous, advanced) = match self.peer_index(peer) {
      Some(idx) => {
        let p = &mut self.peer_li[idx];
        let gap = now.saturating_sub(p.last_heard);
        if gap > silence_limit {
          p.last_heard = now;
          p.last_committed = peer_committed;
          p.max_stall_ticks = 0;
          p.high_streak = 0;
          (idx, false, false)
        } else if peer_committed < p.last_committed {
          return None;
        } else {
          p.last_heard = now;
          if peer_committed > p.last_committed {
            p.last_committed = peer_committed;
            (idx, true, true)
          } else {
            (idx, true, false)
          }
        }
      }
      None => {
        let _ = self.upsert_peer(peer, now, peer_committed);
        return None;
      }
    };
    if !continuous {
      return None;
    }
    let lag_ticks = if advanced {
      let slot = peer_committed.saturating_sub(1);
      let sample = self.lookup_slot_age(slot, local_committed, first, now)?;
      let p = &mut self.peer_li[idx];
      p.lag.push(sample);
      p.max_stall_ticks = 0;
      sample
    } else if peer_committed < local_committed {
      let stall = self.lookup_slot_age(peer_committed, local_committed, first, now)?;
      let p = &mut self.peer_li[idx];
      p.max_stall_ticks = p.max_stall_ticks.max(stall);
      stall
    } else {
      return None;
    };
    let limit = abort_limit?;
    let p = &mut self.peer_li[idx];
    if lag_ticks > limit {
      p.high_streak = p.high_streak.saturating_add(1);
    } else {
      p.high_streak = 0;
    }
    Some(p.high_streak)
  }

  pub(super) fn max_lag_ticks(&mut self) -> u64 {
    let mut worst = 0u64;
    for p in &mut self.peer_li[..self.peer_len] {
      if !p.lag.is_empty() || p.max_stall_ticks > 0 {
        worst = worst.max(p.lag.p90().max(p.max_stall_ticks));
      }
    }
    worst
  }

  pub(super) fn prune(&mut self, now: u64, prune_age: u64) {
    let mut write = 0_usize;
    for read in 0..self.peer_len {
      if now.saturating_sub(self.peer_li[read].last_heard) <= prune_age {
        self.peer_li[write] = self.peer_li[read];
        write += 1;
      }
    }
    self.peer_len = write;
  }

  pub(super) fn reset_window(&mut self) {
    for p in &mut self.peer_li[..self.peer_len] {
      p.lag.reset();
      p.max_stall_ticks = 0;
      p.high_streak = 0;
    }
  }

  fn lookup_slot_age(
    &self,
    target_slot: u64,
    local_committed: u64,
    first_recorded: u64,
    now: u64,
  ) -> Option<u64> {
    if target_slot >= local_committed {
      return Some(0);
    }
    if target_slot < first_recorded {
      return None;
    }
    let behind = local_committed - target_slot;
    if behind <= DECIDED_RING as u64 {
      let (slot, ts) = self.decided_ring[(target_slot as usize) & (DECIDED_RING - 1)];
      if slot == target_slot {
        return Some(now.saturating_sub(ts));
      }
    }
    if self.decided_valid == DECIDED_RING as u64 {
      let oldest_slot = local_committed.saturating_sub(DECIDED_RING as u64);
      let (slot, ts) = self.decided_ring[(oldest_slot as usize) & (DECIDED_RING - 1)];
      if slot == oldest_slot {
        return Some(now.saturating_sub(ts));
      }
    }
    None
  }
}

pub(super) const fn smooth_u64(prev: u64, sample: u64) -> u64 {
  if prev == 0 {
    sample
  } else {
    prev - prev / 4 + sample / 4
  }
}

pub(super) const fn smooth_u128(prev: u128, sample: u128) -> u128 {
  if prev == 0 {
    sample
  } else {
    prev - prev / 4 + sample / 4
  }
}
