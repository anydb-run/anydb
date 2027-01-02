//! Control, stream, and recovery payload packing helpers for [`Conn`].

use std::{collections::VecDeque, time::Instant};

use hio_quic_core::{
  batch::take_buf as take_pooled_buf,
  ctrl::{CtrlPackStep, CtrlStreamAccess},
};
use ihash::HashMap;

use super::{Conn, Stream, send::SentMeta};
use crate::{
  frame::{self, Frame},
  packet::{MIN_INITIAL_DATAGRAM, PacketKind, SPACE_HANDSHAKE, SPACE_INITIAL},
  recovery::SentPacket,
  varint,
};

/// Worst-case wire length of a STREAM_DATA_BLOCKED frame.
const STREAM_DATA_BLOCKED_LEN: usize = 1 + 8 + 8;

/// Worst-case wire length of a DATA_BLOCKED frame.
const DATA_BLOCKED_LEN: usize = 1 + 8;

/// Adapter forwarding [`CtrlStreamAccess`] operations onto `Conn::stream`.
pub(super) struct QuicStreams<'a>(pub(super) &'a mut HashMap<u64, Stream>);

impl CtrlStreamAccess for QuicStreams<'_> {
  #[inline]
  fn pending_max_stream_data(&self, id: u64) -> Option<u64> {
    self
      .0
      .get(&id)
      .filter(|st| {
        st.recv
          .as_ref()
          .is_some_and(|recv| !recv.stop_sent && recv.reset.is_none())
      })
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
      .filter(|st| st.send.as_ref().is_some_and(|send| send.reset.is_none()))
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
    self
      .0
      .get(&id)
      .and_then(|st| st.send.as_ref())
      .is_none_or(|send| send.reset_acked)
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

impl Conn {
  /// Packs priority-ordered control frames from the control queue in O(1) per
  /// frame, stopping at the first frame that does not fit.
  pub(super) fn pack_ctrl_frames(
    &mut self,
    cap: usize,
    record: &mut Vec<Frame>,
    ack_eliciting: &mut bool,
  ) {
    self.ctrl.pack(&mut QuicStreams(&mut self.stream), |frame| {
      let start = self.frame_scratch.len();
      frame.encode(&mut self.frame_scratch);
      if self.frame_scratch.len() > cap {
        self.frame_scratch.truncate(start);
        return CtrlPackStep::Deferred;
      }
      *ack_eliciting |= frame.ack_eliciting();
      if frame.retransmittable() {
        record.push(frame.clone());
      }
      CtrlPackStep::Packed
    });
  }

  /// Fills the remaining payload with new stream bytes.
  ///
  /// Streams come from the connection's send-ready queue, so the cost tracks
  /// the streams that actually have work rather than the whole stream table.
  /// Bytes are encoded straight from each send buffer and only a
  /// [`Frame::StreamRef`] is recorded for loss recovery.
  pub fn pack_stream(&mut self, cap: usize, record: &mut Vec<Frame>, ack_eliciting: &mut bool) {
    let conn_max = self.send_max_data;
    let mut conn_avail = conn_max.saturating_sub(self.send_data);
    // One frame per stream per datagram keeps a single large stream from
    // monopolizing the payload when others are also ready.
    let rounds = self.send_ready.len();
    for _ in 0..rounds {
      let Some(id) = self.send_ready.pop_front() else {
        break;
      };
      let Some(stream) = self.stream.get_mut(&id) else {
        continue;
      };
      let Some(send) = stream.send.as_mut() else {
        continue;
      };
      send.queued = false;
      if send.stop_sending.is_some() || send.reset.is_some() || !send.has_new() {
        continue;
      }
      let start = send.sent_off;
      let stream_avail = send.max_data.saturating_sub(start);
      let avail = stream_avail.min(conn_avail);
      // A FIN carries no data and therefore needs no flow-control credit.
      let fin_only =
        avail == 0 && send.pending() == 0 && send.fin_off == Some(start) && !send.fin_sent;
      let room = cap.saturating_sub(self.frame_scratch.len());
      if avail == 0 && !fin_only {
        if send.pending() > 0 {
          if stream_avail == 0 && room >= STREAM_DATA_BLOCKED_LEN {
            let limit = send.max_data;
            if send.blocked_at != Some(limit) {
              send.blocked_at = Some(limit);
              Frame::StreamDataBlocked { id, limit }.encode(&mut self.frame_scratch);
              *ack_eliciting = true;
            }
          }
          if conn_avail == 0
            && self.send_blocked_at != Some(conn_max)
            && cap.saturating_sub(self.frame_scratch.len()) >= DATA_BLOCKED_LEN
          {
            self.send_blocked_at = Some(conn_max);
            Frame::DataBlocked(conn_max).encode(&mut self.frame_scratch);
            *ack_eliciting = true;
          }
        }
        continue;
      }
      // STREAM type, stream id, optional offset and a length that never needs
      // more than eight bytes.
      let header = 1 + varint::len(stream.id) + varint::len(start) + 8;
      if room <= header {
        // The datagram is full; keep the stream queued for the next one.
        send.queued = true;
        self.send_ready.push_back(id);
        break;
      }
      let max_len = (room - header).min(avail as usize);
      let Some((offset, len, fin)) = send.take(max_len) else {
        continue;
      };
      let skip = (offset - send.base) as usize;
      frame::encode_stream(
        &mut self.frame_scratch,
        stream.id,
        offset,
        fin,
        &send.buf[skip..skip + len],
      );
      conn_avail -= len as u64;
      self.send_data += len as u64;
      *ack_eliciting = true;
      record.push(Frame::StreamRef {
        id: stream.id,
        offset,
        len: len as u64,
        fin,
      });
      if send.has_new() {
        send.queued = true;
        self.send_ready.push_back(id);
      }
    }
  }

  /// Records the sent packet for loss detection and congestion accounting.
  pub(super) fn record_sent(&mut self, now: Instant, meta: SentMeta, frame_li: Vec<Frame>) {
    // A packet that neither elicits an acknowledgement nor carries replayable
    // frames (an acknowledgement-only or off-path packet) needs no loss
    // bookkeeping and must not linger in the flight table.
    if !meta.ack_eliciting && frame_li.is_empty() {
      return;
    }
    self.recovery.on_sent(
      now,
      meta.space,
      SentPacket {
        pn: meta.pn,
        time: now,
        size: meta.size,
        ack_eliciting: meta.ack_eliciting,
        in_flight: meta.ack_eliciting,
        frame_li,
      },
    );
  }
}

/// Takes a cleared buffer of at least `cap` bytes from the datagram pool.
pub fn take_buf(pool: &mut Vec<Vec<u8>>, cap: usize) -> Vec<u8> {
  take_pooled_buf(pool, cap)
}

/// Padding a path-validation datagram must carry (RFC 9000 §8.2.1).
pub fn path_pad(frame: &Frame) -> usize {
  if matches!(frame, Frame::PathChallenge(_) | Frame::PathResponse(_)) {
    MIN_INITIAL_DATAGRAM
  } else {
    0
  }
}

/// Moves queued control or replay frames into the payload, stopping at the
/// first that does not fit.
pub(super) fn pack_control(
  queued: &mut VecDeque<Frame>,
  cap: usize,
  scratch: &mut Vec<u8>,
  record: &mut Vec<Frame>,
  ack_eliciting: &mut bool,
) {
  while let Some(frame) = queued.pop_front() {
    let start = scratch.len();
    frame.encode(scratch);
    if scratch.len() > cap {
      scratch.truncate(start);
      queued.push_front(frame);
      break;
    }
    *ack_eliciting |= frame.ack_eliciting();
    if frame.retransmittable() {
      record.push(frame);
    }
  }
}

/// Packet kind used to reach `space`.
pub(super) fn kind_of(space: usize) -> PacketKind {
  match space {
    SPACE_INITIAL => PacketKind::Initial,
    SPACE_HANDSHAKE => PacketKind::Handshake,
    _ => PacketKind::Short,
  }
}
