//! O(1) deduplicating control-frame queue for `ConnState`.

pub(crate) use hio_quic_core::ctrl::CtrlQueue;
use hio_quic_core::frame::{Dir, Frame};

use super::{ConnState, TxScratch};

impl ConnState {
  /// Enqueues a control frame in O(1), keeping only the latest state per key.
  pub(crate) fn push_ctrl_dedup(&mut self, frame: Frame) {
    match frame {
      Frame::MaxData(max) => {
        if self.ctrl.max_data.is_none_or(|old| max > old) {
          self.ctrl.max_data = Some(max);
        }
      }
      Frame::MaxStreamData { id, max } => {
        if let Some(st) = self.stream_map.get_mut(&id) {
          match st.pending_max_stream_data {
            Some(old) if old >= max => {}
            Some(_) => st.pending_max_stream_data = Some(max),
            None => {
              st.pending_max_stream_data = Some(max);
              self.ctrl.max_stream_data_q.push_back(id);
            }
          }
        }
      }
      Frame::MaxStreams { dir, max } => {
        let slot = match dir {
          Dir::Bidi => &mut self.ctrl.max_streams_bidi,
          Dir::Uni => &mut self.ctrl.max_streams_uni,
        };
        if slot.is_none_or(|old| max > old) {
          *slot = Some(max);
        }
      }
      Frame::HandshakeDone => {
        self.ctrl.handshake_done = true;
      }
      Frame::DataBlocked(limit) => {
        self.ctrl.data_blocked = Some(limit);
      }
      Frame::StreamDataBlocked { id, limit } => {
        if let Some(st) = self.stream_map.get_mut(&id)
          && st.pending_stream_blocked.replace(limit).is_none()
        {
          self.ctrl.stream_data_blocked_q.push_back(id);
        }
      }
      Frame::StreamsBlocked { dir, limit } => match dir {
        Dir::Bidi => self.ctrl.streams_blocked_bidi = Some(limit),
        Dir::Uni => self.ctrl.streams_blocked_uni = Some(limit),
      },
      Frame::ResetStream {
        id,
        code,
        final_size,
      } => {
        if let Some(st) = self.stream_map.get_mut(&id)
          && !st.ctrl_reset_queued
        {
          st.ctrl_reset_queued = true;
          self.ctrl.reset_stream_q.push_back((id, code, final_size));
        }
      }
      Frame::StopSending { id, code } => {
        if self.ctrl.stop_sending_set.insert(id) {
          self.ctrl.stop_sending_q.push_back((id, code));
        }
      }
      other => self.ctrl.misc_q.push_back(other),
    }
  }

  /// Packs priority-ordered control frames directly from [`CtrlQueue`] in O(1) per frame.
  pub(crate) fn pack_ctrl_frames(
    &mut self,
    cap: usize,
    scratch: &mut TxScratch,
    ack_eliciting: &mut bool,
  ) {
    if self.ctrl.handshake_done {
      match try_pack_ctrl_frame(&Frame::HandshakeDone, cap, scratch, ack_eliciting) {
        PackStep::Packed => self.ctrl.handshake_done = false,
        PackStep::PackedFull => {
          self.ctrl.handshake_done = false;
          return;
        }
        PackStep::Deferred => return,
      }
    }
    if let Some(max) = self.ctrl.max_data {
      match try_pack_ctrl_frame(&Frame::MaxData(max), cap, scratch, ack_eliciting) {
        PackStep::Packed => self.ctrl.max_data = None,
        PackStep::PackedFull => {
          self.ctrl.max_data = None;
          return;
        }
        PackStep::Deferred => return,
      }
    }
    if let Some(max) = self.ctrl.max_streams_bidi {
      match try_pack_ctrl_frame(
        &Frame::MaxStreams {
          dir: Dir::Bidi,
          max,
        },
        cap,
        scratch,
        ack_eliciting,
      ) {
        PackStep::Packed => self.ctrl.max_streams_bidi = None,
        PackStep::PackedFull => {
          self.ctrl.max_streams_bidi = None;
          return;
        }
        PackStep::Deferred => return,
      }
    }
    if let Some(max) = self.ctrl.max_streams_uni {
      match try_pack_ctrl_frame(
        &Frame::MaxStreams { dir: Dir::Uni, max },
        cap,
        scratch,
        ack_eliciting,
      ) {
        PackStep::Packed => self.ctrl.max_streams_uni = None,
        PackStep::PackedFull => {
          self.ctrl.max_streams_uni = None;
          return;
        }
        PackStep::Deferred => return,
      }
    }
    while let Some(id) = self.ctrl.max_stream_data_q.front().copied() {
      let max = self
        .stream_map
        .get(&id)
        .filter(|st| !st.recv.stop_sent && st.recv.reset.is_none())
        .and_then(|st| st.pending_max_stream_data);
      let Some(max) = max else {
        self.ctrl.max_stream_data_q.pop_front();
        if let Some(st) = self.stream_map.get_mut(&id) {
          st.pending_max_stream_data = None;
        }
        continue;
      };
      match try_pack_ctrl_frame(
        &Frame::MaxStreamData { id, max },
        cap,
        scratch,
        ack_eliciting,
      ) {
        PackStep::Packed => {
          self.ctrl.max_stream_data_q.pop_front();
          if let Some(st) = self.stream_map.get_mut(&id) {
            st.pending_max_stream_data = None;
          }
        }
        PackStep::PackedFull => {
          self.ctrl.max_stream_data_q.pop_front();
          if let Some(st) = self.stream_map.get_mut(&id) {
            st.pending_max_stream_data = None;
          }
          return;
        }
        PackStep::Deferred => return,
      }
    }
    while let Some((id, code, final_size)) = self.ctrl.reset_stream_q.front().copied() {
      if self
        .stream_map
        .get(&id)
        .is_none_or(|st| st.send.reset_acked)
      {
        self.ctrl.reset_stream_q.pop_front();
        if let Some(st) = self.stream_map.get_mut(&id) {
          st.ctrl_reset_queued = false;
        }
        continue;
      }
      match try_pack_ctrl_frame(
        &Frame::ResetStream {
          id,
          code,
          final_size,
        },
        cap,
        scratch,
        ack_eliciting,
      ) {
        PackStep::Packed => {
          self.ctrl.reset_stream_q.pop_front();
          if let Some(st) = self.stream_map.get_mut(&id) {
            st.ctrl_reset_queued = false;
          }
        }
        PackStep::PackedFull => {
          self.ctrl.reset_stream_q.pop_front();
          if let Some(st) = self.stream_map.get_mut(&id) {
            st.ctrl_reset_queued = false;
          }
          return;
        }
        PackStep::Deferred => return,
      }
    }
    while let Some((id, code)) = self.ctrl.stop_sending_q.front().copied() {
      match try_pack_ctrl_frame(
        &Frame::StopSending { id, code },
        cap,
        scratch,
        ack_eliciting,
      ) {
        PackStep::Packed => {
          self.ctrl.stop_sending_q.pop_front();
          self.ctrl.stop_sending_set.remove(&id);
        }
        PackStep::PackedFull => {
          self.ctrl.stop_sending_q.pop_front();
          self.ctrl.stop_sending_set.remove(&id);
          return;
        }
        PackStep::Deferred => return,
      }
    }
    if let Some(limit) = self.ctrl.data_blocked {
      match try_pack_ctrl_frame(&Frame::DataBlocked(limit), cap, scratch, ack_eliciting) {
        PackStep::Packed => self.ctrl.data_blocked = None,
        PackStep::PackedFull => {
          self.ctrl.data_blocked = None;
          return;
        }
        PackStep::Deferred => return,
      }
    }
    if let Some(limit) = self.ctrl.streams_blocked_bidi {
      match try_pack_ctrl_frame(
        &Frame::StreamsBlocked {
          dir: Dir::Bidi,
          limit,
        },
        cap,
        scratch,
        ack_eliciting,
      ) {
        PackStep::Packed => self.ctrl.streams_blocked_bidi = None,
        PackStep::PackedFull => {
          self.ctrl.streams_blocked_bidi = None;
          return;
        }
        PackStep::Deferred => return,
      }
    }
    if let Some(limit) = self.ctrl.streams_blocked_uni {
      match try_pack_ctrl_frame(
        &Frame::StreamsBlocked {
          dir: Dir::Uni,
          limit,
        },
        cap,
        scratch,
        ack_eliciting,
      ) {
        PackStep::Packed => self.ctrl.streams_blocked_uni = None,
        PackStep::PackedFull => {
          self.ctrl.streams_blocked_uni = None;
          return;
        }
        PackStep::Deferred => return,
      }
    }
    while let Some(id) = self.ctrl.stream_data_blocked_q.front().copied() {
      let limit = self
        .stream_map
        .get(&id)
        .filter(|st| st.send.reset.is_none())
        .and_then(|st| st.pending_stream_blocked);
      let Some(limit) = limit else {
        self.ctrl.stream_data_blocked_q.pop_front();
        if let Some(st) = self.stream_map.get_mut(&id) {
          st.pending_stream_blocked = None;
        }
        continue;
      };
      match try_pack_ctrl_frame(
        &Frame::StreamDataBlocked { id, limit },
        cap,
        scratch,
        ack_eliciting,
      ) {
        PackStep::Packed => {
          self.ctrl.stream_data_blocked_q.pop_front();
          if let Some(st) = self.stream_map.get_mut(&id) {
            st.pending_stream_blocked = None;
          }
        }
        PackStep::PackedFull => {
          self.ctrl.stream_data_blocked_q.pop_front();
          if let Some(st) = self.stream_map.get_mut(&id) {
            st.pending_stream_blocked = None;
          }
          return;
        }
        PackStep::Deferred => return,
      }
    }
    while let Some(frame) = self.ctrl.misc_q.front() {
      match try_pack_ctrl_frame(frame, cap, scratch, ack_eliciting) {
        PackStep::Packed => {
          self.ctrl.misc_q.pop_front();
        }
        PackStep::PackedFull => {
          self.ctrl.misc_q.pop_front();
          return;
        }
        PackStep::Deferred => return,
      }
    }
  }
}

#[derive(Clone, Copy)]
enum PackStep {
  Packed,
  PackedFull,
  Deferred,
}

fn try_pack_ctrl_frame(
  frame: &Frame,
  cap: usize,
  scratch: &mut TxScratch,
  ack_eliciting: &mut bool,
) -> PackStep {
  let room = cap.saturating_sub(scratch.payload.len());
  if room == 0 {
    return PackStep::Deferred;
  }
  scratch.ctrl_tmp.clear();
  frame.encode(&mut scratch.ctrl_tmp);
  let full = if scratch.ctrl_tmp.len() > room {
    if !scratch.payload.is_empty() {
      return PackStep::Deferred;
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
    PackStep::PackedFull
  } else {
    PackStep::Packed
  }
}
