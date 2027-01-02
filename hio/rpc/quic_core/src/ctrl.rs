//! O(1) priority-bucketed, deduplicated control-frame queue.

use std::collections::VecDeque;

use ihash::HashSet;

use crate::{
  frame::{Dir, Frame},
  packet::SPACE_DATA,
};

/// Updates a deduplicated `MAX_STREAM_DATA` slot; returns `true` when newly queued.
#[inline]
pub fn update_pending_max_stream_data(slot: &mut Option<u64>, max: u64) -> bool {
  match *slot {
    Some(old) if old >= max => false,
    Some(_) => {
      *slot = Some(max);
      false
    }
    None => {
      *slot = Some(max);
      true
    }
  }
}

/// Marks a deduplicated reset-queued flag; returns `true` when newly set.
#[inline]
pub fn mark_flag_queued(queued: &mut bool) -> bool {
  if *queued {
    return false;
  }
  *queued = true;
  true
}

/// Outcome of attempting to pack one control frame into the current datagram.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CtrlPackStep {
  /// Frame was packed and additional frames may still fit.
  Packed,
  /// Frame was packed and exhausted remaining packet capacity; pop and stop.
  PackedFull,
  /// Frame did not fit; keep it queued and stop packing.
  Deferred,
}

/// Stream-table operations required by [`CtrlQueue`] to enqueue and drain
/// deduplicated per-stream control updates.
pub trait CtrlStreamAccess {
  /// Pending `MAX_STREAM_DATA` allowance if receive side is active (`!stop_sent && reset.is_none()`).
  fn pending_max_stream_data(&self, id: u64) -> Option<u64>;
  /// Updates pending `MAX_STREAM_DATA` for `id`; returns `true` when newly queued.
  fn set_pending_max_stream_data(&mut self, id: u64, max: u64) -> bool;
  /// Clears pending `MAX_STREAM_DATA` for `id`.
  fn clear_pending_max_stream_data(&mut self, id: u64);
  /// Pending `STREAM_DATA_BLOCKED` limit if send side is not reset.
  fn pending_stream_blocked(&self, id: u64) -> Option<u64>;
  /// Records pending `STREAM_DATA_BLOCKED` for `id`; returns `true` when newly queued.
  fn set_pending_stream_blocked(&mut self, id: u64, limit: u64) -> bool;
  /// Clears pending `STREAM_DATA_BLOCKED` for `id`.
  fn clear_pending_stream_blocked(&mut self, id: u64);
  /// Returns `true` if `RESET_STREAM` for `id` has already been acked or stream is gone.
  fn reset_done_or_missing(&self, id: u64) -> bool;
  /// Marks `ctrl_reset_queued` on `id`; returns `true` when newly set.
  fn mark_reset_queued(&mut self, id: u64) -> bool;
  /// Clears `ctrl_reset_queued` on `id`.
  fn clear_reset_queued(&mut self, id: u64);
}

/// Read-only connection snapshot used by [`CtrlQueue::is_frame_fresh`] to drop
/// stale retransmissions before requeuing.
pub trait CtrlFreshView {
  /// Whether a lost `STREAM` segment `(id, offset, len, fin)` is still needed.
  fn is_stream_fresh(&self, id: u64, offset: u64, len: u64, fin: bool) -> bool;
  /// Whether `RESET_STREAM` on `id` is still unacked.
  fn is_reset_fresh(&self, id: u64) -> bool;
  /// Whether `STOP_SENDING` on `id` is still awaiting termination.
  fn is_stop_sending_fresh(&self, id: u64) -> bool;
  /// Active connection-level `DATA_BLOCKED` limit, if blocked.
  fn send_blocked_at(&self) -> Option<u64>;
  /// Active per-stream `STREAM_DATA_BLOCKED` limit, if blocked and not reset.
  fn stream_blocked_at(&self, id: u64) -> Option<u64>;
  /// Whether `STREAMS_BLOCKED` for `(dir, limit)` still reflects current state.
  fn is_streams_blocked_fresh(&self, dir: Dir, limit: u64) -> bool;
  /// Current `MAX_DATA` floor (`max >= floor`).
  fn recv_max_data(&self) -> u64;
  /// Current `MAX_STREAM_DATA` floor when receive side is active.
  fn recv_max_stream_data(&self, id: u64) -> Option<u64>;
  /// Current `MAX_STREAMS` floor for `dir`, if tracked.
  fn max_streams_floor(&self, dir: Dir) -> Option<u64>;
  /// Whether `HANDSHAKE_DONE` is still valid to retransmit.
  fn handshake_done_fresh(&self) -> bool;
}

/// Priority-bucketed, deduplicated control-frame queue with O(1) enqueue/update.
///
/// Connection-level and stream-level flow-control updates (`HandshakeDone`,
/// `MaxData`, `MaxStreams`, `MaxStreamData`) stay isolated from lower-priority
/// reset/stop/blocked traffic and always emit first without linear scanning.
#[derive(Default)]
pub struct CtrlQueue {
  /// Whether a `HANDSHAKE_DONE` frame is pending.
  pub handshake_done: bool,
  /// Latest connection-level `MAX_DATA` value.
  pub max_data: Option<u64>,
  /// Latest bidirectional `MAX_STREAMS` value.
  pub max_streams_bidi: Option<u64>,
  /// Latest unidirectional `MAX_STREAMS` value.
  pub max_streams_uni: Option<u64>,
  /// Streams waiting for a `MAX_STREAM_DATA` update.
  pub max_stream_data_q: VecDeque<u64>,
  /// Pending `RESET_STREAM` tuples `(id, code, final_size)`.
  pub reset_stream_q: VecDeque<(u64, u64, u64)>,
  /// Pending `STOP_SENDING` tuples `(id, code)`.
  pub stop_sending_q: VecDeque<(u64, u64)>,
  /// Streams already queued for `STOP_SENDING`.
  pub stop_sending_set: HashSet<u64>,
  /// Latest connection-level `DATA_BLOCKED` limit.
  pub data_blocked: Option<u64>,
  /// Latest bidirectional `STREAMS_BLOCKED` limit.
  pub streams_blocked_bidi: Option<u64>,
  /// Latest unidirectional `STREAMS_BLOCKED` limit.
  pub streams_blocked_uni: Option<u64>,
  /// Streams waiting for a `STREAM_DATA_BLOCKED` update.
  pub stream_data_blocked_q: VecDeque<u64>,
  /// Remaining low-priority control frames in insertion order.
  pub misc_q: VecDeque<Frame>,
}

impl CtrlQueue {
  /// Returns `true` when no control frames are waiting for transmission.
  #[inline]
  #[must_use]
  pub fn is_empty(&self) -> bool {
    !self.handshake_done
      && self.max_data.is_none()
      && self.max_streams_bidi.is_none()
      && self.max_streams_uni.is_none()
      && self.max_stream_data_q.is_empty()
      && self.reset_stream_q.is_empty()
      && self.stop_sending_q.is_empty()
      && self.data_blocked.is_none()
      && self.streams_blocked_bidi.is_none()
      && self.streams_blocked_uni.is_none()
      && self.stream_data_blocked_q.is_empty()
      && self.misc_q.is_empty()
  }

  /// Returns the number of queued control entries in O(1).
  #[inline]
  #[must_use]
  pub fn len(&self) -> usize {
    usize::from(self.handshake_done)
      + usize::from(self.max_data.is_some())
      + usize::from(self.max_streams_bidi.is_some())
      + usize::from(self.max_streams_uni.is_some())
      + self.max_stream_data_q.len()
      + self.reset_stream_q.len()
      + self.stop_sending_q.len()
      + usize::from(self.data_blocked.is_some())
      + usize::from(self.streams_blocked_bidi.is_some())
      + usize::from(self.streams_blocked_uni.is_some())
      + self.stream_data_blocked_q.len()
      + self.misc_q.len()
  }

  /// Drops all queued control frames.
  pub fn clear(&mut self) {
    self.handshake_done = false;
    self.max_data = None;
    self.max_streams_bidi = None;
    self.max_streams_uni = None;
    self.max_stream_data_q.clear();
    self.reset_stream_q.clear();
    self.stop_sending_q.clear();
    self.stop_sending_set.clear();
    self.data_blocked = None;
    self.streams_blocked_bidi = None;
    self.streams_blocked_uni = None;
    self.stream_data_blocked_q.clear();
    self.misc_q.clear();
  }

  /// Returns whether `frame` still reflects live connection state in `view`.
  pub fn is_frame_fresh(frame: &Frame, view: &impl CtrlFreshView) -> bool {
    match frame {
      Frame::StreamRef {
        id,
        offset,
        len,
        fin,
      } => view.is_stream_fresh(*id, *offset, *len, *fin),
      Frame::ResetStream { id, .. } => view.is_reset_fresh(*id),
      Frame::StopSending { id, .. } => view.is_stop_sending_fresh(*id),
      Frame::DataBlocked(limit) => view.send_blocked_at() == Some(*limit),
      Frame::StreamDataBlocked { id, limit } => view.stream_blocked_at(*id) == Some(*limit),
      Frame::StreamsBlocked { dir, limit } => view.is_streams_blocked_fresh(*dir, *limit),
      Frame::MaxData(max) => *max >= view.recv_max_data(),
      Frame::MaxStreamData { id, max } => view
        .recv_max_stream_data(*id)
        .is_some_and(|cur| *max >= cur),
      Frame::MaxStreams { dir, max } => view
        .max_streams_floor(*dir)
        .is_some_and(|floor| *max >= floor),
      Frame::HandshakeDone => view.handshake_done_fresh(),
      _ => true,
    }
  }

  /// Enqueues `frame` in O(1), keeping only the latest state per bucket so
  /// repeated updates or packet losses cannot bloat the queue.
  pub fn push_dedup(&mut self, frame: Frame, streams: &mut impl CtrlStreamAccess) {
    match frame {
      Frame::MaxData(max) => {
        if self.max_data.is_none_or(|old| max > old) {
          self.max_data = Some(max);
        }
      }
      Frame::MaxStreamData { id, max } => {
        if streams.set_pending_max_stream_data(id, max) {
          self.max_stream_data_q.push_back(id);
        }
      }
      Frame::MaxStreams { dir, max } => {
        let slot = match dir {
          Dir::Bidi => &mut self.max_streams_bidi,
          Dir::Uni => &mut self.max_streams_uni,
        };
        if slot.is_none_or(|old| max > old) {
          *slot = Some(max);
        }
      }
      Frame::HandshakeDone => {
        self.handshake_done = true;
      }
      Frame::DataBlocked(limit) => {
        self.data_blocked = Some(limit);
      }
      Frame::StreamDataBlocked { id, limit } => {
        if streams.set_pending_stream_blocked(id, limit) {
          self.stream_data_blocked_q.push_back(id);
        }
      }
      Frame::StreamsBlocked { dir, limit } => match dir {
        Dir::Bidi => self.streams_blocked_bidi = Some(limit),
        Dir::Uni => self.streams_blocked_uni = Some(limit),
      },
      Frame::ResetStream {
        id,
        code,
        final_size,
      } => {
        if streams.mark_reset_queued(id) {
          self.reset_stream_q.push_back((id, code, final_size));
        }
      }
      Frame::StopSending { id, code } => {
        if self.stop_sending_set.insert(id) {
          self.stop_sending_q.push_back((id, code));
        }
      }
      other => self.misc_q.push_back(other),
    }
  }

  /// Routes a lost 1-RTT control frame into this queue if applicable, returning
  /// any non-control or non-1-RTT frame to the caller's space retry list.
  pub fn try_push_lost(
    &mut self,
    space: usize,
    frame: Frame,
    streams: &mut impl CtrlStreamAccess,
  ) -> Option<Frame> {
    if space == SPACE_DATA
      && matches!(
        frame,
        Frame::ResetStream { .. }
          | Frame::StopSending { .. }
          | Frame::DataBlocked(_)
          | Frame::StreamDataBlocked { .. }
          | Frame::StreamsBlocked { .. }
          | Frame::MaxData(_)
          | Frame::MaxStreamData { .. }
          | Frame::MaxStreams { .. }
          | Frame::HandshakeDone
          | Frame::NewConnectionId { .. }
          | Frame::RetireConnectionId(_)
      )
    {
      self.push_dedup(frame, streams);
      return None;
    }
    Some(frame)
  }

  /// Packs priority-ordered control frames by invoking `emit` for each
  /// candidate frame until the queue empties or `emit` stops.
  pub fn pack(
    &mut self,
    streams: &mut impl CtrlStreamAccess,
    mut emit: impl FnMut(&Frame) -> CtrlPackStep,
  ) {
    if !self.pack_head_slots(&mut emit) {
      return;
    }
    if !self.pack_stream_slots(streams, &mut emit) {
      return;
    }
    if !self.pack_blocked_slots(streams, &mut emit) {
      return;
    }
    while let Some(frame) = self.misc_q.front() {
      match emit(frame) {
        CtrlPackStep::Packed => {
          self.misc_q.pop_front();
        }
        CtrlPackStep::PackedFull => {
          self.misc_q.pop_front();
          return;
        }
        CtrlPackStep::Deferred => return,
      }
    }
  }

  fn pack_head_slots(&mut self, emit: &mut impl FnMut(&Frame) -> CtrlPackStep) -> bool {
    if self.handshake_done {
      match emit(&Frame::HandshakeDone) {
        CtrlPackStep::Packed => self.handshake_done = false,
        CtrlPackStep::PackedFull => {
          self.handshake_done = false;
          return false;
        }
        CtrlPackStep::Deferred => return false,
      }
    }
    if let Some(max) = self.max_data {
      match emit(&Frame::MaxData(max)) {
        CtrlPackStep::Packed => self.max_data = None,
        CtrlPackStep::PackedFull => {
          self.max_data = None;
          return false;
        }
        CtrlPackStep::Deferred => return false,
      }
    }
    for (slot, dir) in [
      (&mut self.max_streams_bidi, Dir::Bidi),
      (&mut self.max_streams_uni, Dir::Uni),
    ] {
      if let Some(max) = *slot {
        match emit(&Frame::MaxStreams { dir, max }) {
          CtrlPackStep::Packed => *slot = None,
          CtrlPackStep::PackedFull => {
            *slot = None;
            return false;
          }
          CtrlPackStep::Deferred => return false,
        }
      }
    }
    true
  }

  fn pack_stream_slots(
    &mut self,
    streams: &mut impl CtrlStreamAccess,
    emit: &mut impl FnMut(&Frame) -> CtrlPackStep,
  ) -> bool {
    while let Some(id) = self.max_stream_data_q.front().copied() {
      let Some(max) = streams.pending_max_stream_data(id) else {
        self.max_stream_data_q.pop_front();
        streams.clear_pending_max_stream_data(id);
        continue;
      };
      match emit(&Frame::MaxStreamData { id, max }) {
        CtrlPackStep::Packed => {
          self.max_stream_data_q.pop_front();
          streams.clear_pending_max_stream_data(id);
        }
        CtrlPackStep::PackedFull => {
          self.max_stream_data_q.pop_front();
          streams.clear_pending_max_stream_data(id);
          return false;
        }
        CtrlPackStep::Deferred => return false,
      }
    }
    while let Some((id, code, final_size)) = self.reset_stream_q.front().copied() {
      if streams.reset_done_or_missing(id) {
        self.reset_stream_q.pop_front();
        streams.clear_reset_queued(id);
        continue;
      }
      match emit(&Frame::ResetStream {
        id,
        code,
        final_size,
      }) {
        CtrlPackStep::Packed => {
          self.reset_stream_q.pop_front();
          streams.clear_reset_queued(id);
        }
        CtrlPackStep::PackedFull => {
          self.reset_stream_q.pop_front();
          streams.clear_reset_queued(id);
          return false;
        }
        CtrlPackStep::Deferred => return false,
      }
    }
    while let Some((id, code)) = self.stop_sending_q.front().copied() {
      match emit(&Frame::StopSending { id, code }) {
        CtrlPackStep::Packed => {
          self.stop_sending_q.pop_front();
          self.stop_sending_set.remove(&id);
        }
        CtrlPackStep::PackedFull => {
          self.stop_sending_q.pop_front();
          self.stop_sending_set.remove(&id);
          return false;
        }
        CtrlPackStep::Deferred => return false,
      }
    }
    true
  }

  fn pack_blocked_slots(
    &mut self,
    streams: &mut impl CtrlStreamAccess,
    emit: &mut impl FnMut(&Frame) -> CtrlPackStep,
  ) -> bool {
    if let Some(limit) = self.data_blocked {
      match emit(&Frame::DataBlocked(limit)) {
        CtrlPackStep::Packed => self.data_blocked = None,
        CtrlPackStep::PackedFull => {
          self.data_blocked = None;
          return false;
        }
        CtrlPackStep::Deferred => return false,
      }
    }
    for (slot, dir) in [
      (&mut self.streams_blocked_bidi, Dir::Bidi),
      (&mut self.streams_blocked_uni, Dir::Uni),
    ] {
      if let Some(limit) = *slot {
        match emit(&Frame::StreamsBlocked { dir, limit }) {
          CtrlPackStep::Packed => *slot = None,
          CtrlPackStep::PackedFull => {
            *slot = None;
            return false;
          }
          CtrlPackStep::Deferred => return false,
        }
      }
    }
    while let Some(id) = self.stream_data_blocked_q.front().copied() {
      let Some(limit) = streams.pending_stream_blocked(id) else {
        self.stream_data_blocked_q.pop_front();
        streams.clear_pending_stream_blocked(id);
        continue;
      };
      match emit(&Frame::StreamDataBlocked { id, limit }) {
        CtrlPackStep::Packed => {
          self.stream_data_blocked_q.pop_front();
          streams.clear_pending_stream_blocked(id);
        }
        CtrlPackStep::PackedFull => {
          self.stream_data_blocked_q.pop_front();
          streams.clear_pending_stream_blocked(id);
          return false;
        }
        CtrlPackStep::Deferred => return false,
      }
    }
    true
  }
}
