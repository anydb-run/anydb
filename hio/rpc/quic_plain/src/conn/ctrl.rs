//! O(1) deduplicating control-frame queue for `ConnState`.

pub(crate) use hio_quic_core::ctrl::CtrlQueue;
use hio_quic_core::{
  ctrl::{CtrlFreshView, CtrlPackStep, CtrlStreamAccess},
  frame::{Dir, Frame},
};
use ihash::HashMap;

use super::{ConnState, StreamEntry, TxScratch};

/// Adapter forwarding [`CtrlStreamAccess`] operations onto `ConnState::stream_map`.
pub(super) struct PlainStreams<'a>(pub(super) &'a mut HashMap<u64, StreamEntry>);

impl CtrlStreamAccess for PlainStreams<'_> {
  #[inline]
  fn pending_max_stream_data(&self, id: u64) -> Option<u64> {
    self
      .0
      .get(&id)
      .filter(|st| !st.recv.stop_sent && st.recv.reset.is_none())
      .and_then(|st| st.pending_max_stream_data)
  }

  #[inline]
  fn set_pending_max_stream_data(&mut self, id: u64, max: u64) -> bool {
    let Some(st) = self.0.get_mut(&id) else {
      return false;
    };
    match st.pending_max_stream_data {
      Some(old) if old >= max => false,
      Some(_) => {
        st.pending_max_stream_data = Some(max);
        false
      }
      None => {
        st.pending_max_stream_data = Some(max);
        true
      }
    }
  }

  #[inline]
  fn clear_pending_max_stream_data(&mut self, id: u64) {
    if let Some(st) = self.0.get_mut(&id) {
      st.pending_max_stream_data = None;
    }
  }

  #[inline]
  fn pending_stream_blocked(&self, id: u64) -> Option<u64> {
    self
      .0
      .get(&id)
      .filter(|st| st.send.reset.is_none())
      .and_then(|st| st.pending_stream_blocked)
  }

  #[inline]
  fn set_pending_stream_blocked(&mut self, id: u64, limit: u64) -> bool {
    self
      .0
      .get_mut(&id)
      .is_some_and(|st| st.pending_stream_blocked.replace(limit).is_none())
  }

  #[inline]
  fn clear_pending_stream_blocked(&mut self, id: u64) {
    if let Some(st) = self.0.get_mut(&id) {
      st.pending_stream_blocked = None;
    }
  }

  #[inline]
  fn reset_done_or_missing(&self, id: u64) -> bool {
    self.0.get(&id).is_none_or(|st| st.send.reset_acked)
  }

  #[inline]
  fn mark_reset_queued(&mut self, id: u64) -> bool {
    let Some(st) = self.0.get_mut(&id) else {
      return false;
    };
    if st.ctrl_reset_queued {
      return false;
    }
    st.ctrl_reset_queued = true;
    true
  }

  #[inline]
  fn clear_reset_queued(&mut self, id: u64) {
    if let Some(st) = self.0.get_mut(&id) {
      st.ctrl_reset_queued = false;
    }
  }
}

impl CtrlFreshView for ConnState {
  #[inline]
  fn is_stream_fresh(&self, id: u64, offset: u64, len: u64, fin: bool) -> bool {
    self.stream_map.get(&id).is_some_and(|st| {
      if st.send.reset.is_some() {
        return false;
      }
      let end = offset.saturating_add(len);
      end > st.send.acked_off || (fin && !st.send.fin_acked)
    })
  }

  #[inline]
  fn is_reset_fresh(&self, id: u64) -> bool {
    self
      .stream_map
      .get(&id)
      .is_some_and(|st| st.send.reset.is_some() && !st.send.reset_acked)
  }

  #[inline]
  fn is_stop_sending_fresh(&self, id: u64) -> bool {
    self.drain_stop_pending.contains(&id)
      || self.stream_map.get(&id).is_some_and(|st| {
        st.recv.stop_sent && st.recv.asm.final_size.is_none() && st.recv.reset.is_none()
      })
  }

  #[inline]
  fn send_blocked_at(&self) -> Option<u64> {
    self.conn_blocked_at
  }

  #[inline]
  fn stream_blocked_at(&self, id: u64) -> Option<u64> {
    self
      .stream_map
      .get(&id)
      .filter(|st| st.send.reset.is_none())
      .and_then(|st| st.send.blocked_at)
  }

  #[inline]
  fn is_streams_blocked_fresh(&self, dir: Dir, limit: u64) -> bool {
    dir == Dir::Bidi && self.streams_blocked_at == Some(limit)
  }

  #[inline]
  fn recv_max_data(&self) -> u64 {
    self.conn_recv_max
  }

  #[inline]
  fn recv_max_stream_data(&self, id: u64) -> Option<u64> {
    self
      .stream_map
      .get(&id)
      .filter(|st| !st.recv.stop_sent && st.recv.reset.is_none())
      .map(|st| st.recv.max_data)
  }

  #[inline]
  fn max_streams_floor(&self, dir: Dir) -> Option<u64> {
    (dir == Dir::Bidi).then_some(self.local_max_streams_bidi)
  }

  #[inline]
  fn handshake_done_fresh(&self) -> bool {
    true
  }
}

impl ConnState {
  /// Enqueues a control frame in O(1), keeping only the latest state per key.
  #[inline]
  pub(crate) fn push_ctrl_dedup(&mut self, frame: Frame) {
    self
      .ctrl
      .push_dedup(frame, &mut PlainStreams(&mut self.stream_map));
  }

  /// Packs priority-ordered control frames directly from [`CtrlQueue`] in O(1) per frame.
  #[inline]
  pub(crate) fn pack_ctrl_frames(
    &mut self,
    cap: usize,
    scratch: &mut TxScratch,
    ack_eliciting: &mut bool,
  ) {
    self
      .ctrl
      .pack(&mut PlainStreams(&mut self.stream_map), |frame| {
        try_pack_ctrl_frame(frame, cap, scratch, ack_eliciting)
      });
  }
}

fn try_pack_ctrl_frame(
  frame: &Frame,
  cap: usize,
  scratch: &mut TxScratch,
  ack_eliciting: &mut bool,
) -> CtrlPackStep {
  let room = cap.saturating_sub(scratch.payload.len());
  if room == 0 {
    return CtrlPackStep::Deferred;
  }
  scratch.ctrl_tmp.clear();
  frame.encode(&mut scratch.ctrl_tmp);
  let full = if scratch.ctrl_tmp.len() > room {
    if !scratch.payload.is_empty() {
      return CtrlPackStep::Deferred;
    }
    true
  } else {
    false
  };
  scratch.payload.extend_from_slice(&scratch.ctrl_tmp);
  if frame.ack_eliciting() {
    *ack_eliciting = true;
  }
  if frame.retransmittable() {
    scratch.record.push(frame.clone());
  }
  if full {
    CtrlPackStep::PackedFull
  } else {
    CtrlPackStep::Packed
  }
}
