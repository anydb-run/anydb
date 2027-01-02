//! Transmit path: chooses the next packet space, packs acknowledgements,
//! handshake bytes, control frames and stream data into datagrams, and records
//! what may need replay under loss.

use std::{net::SocketAddr, time::Instant};

use hio_quic_core::ctrl::CtrlFreshView;

pub(super) use super::send_pack::QuicStreams;
pub use super::send_pack::{path_pad, take_buf};
use super::{
  Conn, PATH_REPLY_BURST_CAP, State,
  send_pack::{kind_of, pack_control},
};
use crate::{
  endpoint::recycle_buf,
  error::Error,
  frame::{self, Dir, Frame},
  packet::{self, EncodeCfg, PacketKind, SPACE_DATA, SPACE_HANDSHAKE, SPACE_INITIAL},
};

/// Worst-case CRYPTO frame header before the payload.
const CRYPTO_HEADER_MAX: usize = 24;

/// Largest CRYPTO payload one frame carries.
const CRYPTO_CHUNK_MAX: usize = 1000;

/// Datagrams one connection may emit per poll.
pub const BURST: usize = 8;

/// A frame smaller than this always fits the reservation arithmetic.
const MIN_ROOM: usize = 32;

/// Metadata of one encoded datagram passed to [`Conn::record_sent`].
pub(super) struct SentMeta {
  /// Packet number space.
  pub(super) space: usize,
  /// Packet number.
  pub(super) pn: u64,
  /// Wire size in bytes.
  pub(super) size: u64,
  /// Whether any encoded frame requires an acknowledgement.
  pub(super) ack_eliciting: bool,
}

impl CtrlFreshView for Conn {
  #[inline]
  fn is_stream_fresh(&self, _id: u64, _offset: u64, _len: u64, _fin: bool) -> bool {
    true
  }

  #[inline]
  fn is_reset_fresh(&self, id: u64) -> bool {
    self
      .stream
      .get(&id)
      .and_then(|s| s.send.as_ref())
      .is_some_and(|send| send.reset.is_some() && !send.reset_acked)
  }

  #[inline]
  fn is_stop_sending_fresh(&self, id: u64) -> bool {
    self
      .stream
      .get(&id)
      .and_then(|s| s.recv.as_ref())
      .is_some_and(|recv| recv.stop_sent && recv.asm.final_size.is_none() && recv.reset.is_none())
  }

  #[inline]
  fn send_blocked_at(&self) -> Option<u64> {
    self.send_blocked_at
  }

  #[inline]
  fn stream_blocked_at(&self, id: u64) -> Option<u64> {
    self
      .stream
      .get(&id)
      .and_then(|s| s.send.as_ref())
      .filter(|send| send.reset.is_none())
      .and_then(|send| send.blocked_at)
  }

  #[inline]
  fn is_streams_blocked_fresh(&self, _dir: Dir, _limit: u64) -> bool {
    true
  }

  #[inline]
  fn recv_max_data(&self) -> u64 {
    self.recv_max_data
  }

  #[inline]
  fn recv_max_stream_data(&self, id: u64) -> Option<u64> {
    self
      .stream
      .get(&id)
      .and_then(|s| s.recv.as_ref())
      .filter(|recv| !recv.stop_sent && recv.reset.is_none())
      .map(|recv| recv.max_data)
  }

  #[inline]
  fn max_streams_floor(&self, dir: Dir) -> Option<u64> {
    Some(match dir {
      Dir::Bidi => self.granted_bidi,
      Dir::Uni => self.granted_uni,
    })
  }

  #[inline]
  fn handshake_done_fresh(&self) -> bool {
    self.key_li[SPACE_DATA].is_some()
  }
}

impl Conn {
  /// Emits every datagram this connection can send right now.
  ///
  /// Returns whether the [`BURST`] cap stopped the connection with more work
  /// still queued; the endpoint re-arms it immediately instead of waiting for a
  /// timer, since no deadline describes "stream data left to send".
  pub fn poll_transmit(
    &mut self,
    now: Instant,
    out: &mut Vec<(SocketAddr, Vec<u8>)>,
    pool: &mut Vec<Vec<u8>>,
  ) -> Result<bool, Error> {
    if matches!(self.state, State::Closed | State::Draining) {
      return Ok(false);
    }
    let mut more = false;
    let mut ctrl_over_cwnd_left = 1_usize;
    let mut path_sent = 0_usize;
    let mut path_checked = 0_usize;
    let path_q_len = self.path_reply.len();
    for _ in 0..BURST {
      more = false;
      let space = self.choose_space(now);
      let path_cap = if space.is_some() {
        PATH_REPLY_BURST_CAP
      } else {
        BURST
      };
      if path_sent < path_cap && path_checked < path_q_len {
        while path_checked < path_q_len {
          path_checked += 1;
          let Some((addr, frame)) = self.path_reply.pop_front() else {
            break;
          };
          if self.emit_path(now, addr, &frame, out, pool)? {
            path_sent += 1;
            more = true;
            break;
          }
          self.path_reply.push_back((addr, frame));
        }
        if more {
          continue;
        }
      }
      let Some(space) = space else {
        break;
      };
      if !self.emit(now, space, out, pool, &mut ctrl_over_cwnd_left)? {
        break;
      }
      more = true;
    }
    Ok(more)
  }

  /// Picks the highest-priority space that has something to send.
  fn choose_space(&self, now: Instant) -> Option<usize> {
    if self.close.is_some() {
      // RFC 9000 §10.2: a close uses the highest encryption level this endpoint
      // has negotiated, so the peer can always read it.
      return [SPACE_DATA, SPACE_HANDSHAKE, SPACE_INITIAL]
        .into_iter()
        .find(|space| self.key_li[*space].is_some());
    }
    for space in [SPACE_INITIAL, SPACE_HANDSHAKE] {
      if self.key_li[space].is_some()
        && (self.ack_pending[space] || self.has_space_work(now, space))
      {
        return Some(space);
      }
    }
    let ack_due =
      self.ack_pending[SPACE_DATA] && self.ack_deadline.is_some_and(|deadline| deadline <= now);
    if self.key_li[SPACE_DATA].is_some() && (ack_due || self.has_space_work(now, SPACE_DATA)) {
      return Some(SPACE_DATA);
    }
    None
  }

  /// Anti-amplification send budget for `addr` (main path vs unvalidated candidate path).
  #[inline]
  fn path_budget(&self, addr: SocketAddr) -> u64 {
    if addr == self.peer_addr {
      self.anti.budget()
    } else {
      self.path.budget_for(addr)
    }
  }

  /// Whether at least one queued path-validation frame can fit its target path's budget.
  pub(super) fn has_affordable_path_reply(&self) -> bool {
    let Some(key_set) = self.key_li[SPACE_DATA].as_ref() else {
      return false;
    };
    let min_floor = key_set.tag_len() + 32;
    self.path_reply.iter().any(|(addr, frame)| {
      let pad_to = path_pad(frame);
      let floor = if pad_to > 0 { pad_to } else { min_floor };
      self.path_budget(*addr) >= floor as u64
    })
  }

  /// Sends one path-validation frame to `addr` in its own datagram.
  ///
  /// A datagram carrying PATH_CHALLENGE or PATH_RESPONSE is padded to the
  /// minimum Initial size, as RFC 9000 §8.2.1 requires, unless the
  /// anti-amplification budget cannot afford it; in that case the frame stays
  /// queued.
  fn emit_path(
    &mut self,
    now: Instant,
    addr: SocketAddr,
    frame: &Frame,
    out: &mut Vec<(SocketAddr, Vec<u8>)>,
    pool: &mut Vec<Vec<u8>>,
  ) -> Result<bool, Error> {
    let Some(key_set) = self.key_li[SPACE_DATA].as_ref() else {
      return Ok(false);
    };
    let pn = self.next_pn[SPACE_DATA];
    let pn_len = packet::pn_len(pn, self.recovery.space[SPACE_DATA].largest_acked);
    let pad_to = path_pad(frame);
    let budget = self.path_budget(addr);
    let cfg = EncodeCfg {
      kind: PacketKind::Short,
      dcid: &self.peer_cid,
      scid: &[],
      token: &[],
      pn,
      pn_len,
      pad_to,
    };
    let floor = if pad_to > 0 {
      pad_to
    } else {
      packet::header_len(&cfg) + key_set.tag_len() + 1
    };
    if budget < floor as u64 {
      return Ok(false);
    }
    let mut payload = take_buf(pool, 16);
    frame.encode(&mut payload);
    let mut datagram = take_buf(pool, floor.max(64));
    let encoded = packet::encode(key_set, &cfg, &payload, &mut datagram);
    recycle_buf(pool, payload);
    encoded?;
    debug_assert!(datagram.len() as u64 <= budget);
    self.next_pn[SPACE_DATA] += 1;
    let record = if frame.retransmittable() {
      vec![frame.clone()]
    } else {
      Vec::new()
    };
    // Path validation packets sent to an unvalidated peer address must not
    // pollute main-path recovery or congestion state (RFC 9000 §9.4).
    self.record_sent(
      now,
      SentMeta {
        space: SPACE_DATA,
        pn,
        size: datagram.len() as u64,
        ack_eliciting: addr == self.peer_addr && frame.ack_eliciting(),
      },
      record,
    );
    self.stat.sent_byte += datagram.len() as u64;
    self.stat.datagram_sent += 1;
    if addr == self.peer_addr {
      self.anti.sent += datagram.len() as u64;
    } else {
      self.path.record_sent(addr, datagram.len() as u64);
    }
    out.push((addr, datagram));
    Ok(true)
  }

  /// Builds and records one datagram in `space`.
  fn emit(
    &mut self,
    now: Instant,
    space: usize,
    out: &mut Vec<(SocketAddr, Vec<u8>)>,
    pool: &mut Vec<Vec<u8>>,
    ctrl_over_cwnd_left: &mut usize,
  ) -> Result<bool, Error> {
    let closing = self.close.is_some();
    let max_dgram = self.max_dgram as u64;
    let cwnd_ok = self.recovery.send_allowed(now, max_dgram);
    let allow_ctrl = cwnd_ok || *ctrl_over_cwnd_left > 0;
    // Acknowledgements, window updates and probes are never blocked by the
    // congestion window; only new stream bytes are.
    let budget = self.anti.budget();
    let max_size = if budget == u64::MAX {
      self.max_dgram
    } else {
      (budget as usize).min(self.max_dgram)
    };
    if space == SPACE_INITIAL && max_size < packet::MIN_INITIAL_DATAGRAM {
      return Ok(false);
    }
    let pn = self.next_pn[space];
    let pn_len = packet::pn_len(pn, self.recovery.space[space].largest_acked);
    let kind = kind_of(space);
    let pad_to = if space == SPACE_INITIAL {
      if budget == u64::MAX {
        packet::MIN_INITIAL_DATAGRAM
      } else {
        max_size
      }
    } else {
      0
    };
    let Some(tag_len) = self.key_li[space].as_ref().map(|key_set| key_set.tag_len()) else {
      return Ok(false);
    };
    // Reserving the exact header and tag keeps `packet::encode` from ever
    // dropping a frame it has already consumed from a queue. The borrows end in
    // this block so the packing helpers can mutate the connection.
    let header = {
      let token = if space == SPACE_INITIAL {
        self.initial_token.as_slice()
      } else {
        &[]
      };
      let cfg = EncodeCfg {
        kind,
        dcid: &self.peer_cid,
        scid: &self.local_cid,
        token,
        pn,
        pn_len,
        pad_to,
      };
      packet::header_len(&cfg)
    };
    let cap = max_size.saturating_sub(header + tag_len);
    if cap < MIN_ROOM {
      return Ok(false);
    }
    self.frame_scratch.clear();
    let mut record = Vec::new();
    let mut ack_eliciting = false;
    // Acknowledgements first, then replays and new data. A Data-space ACK waits
    // for its delay unless another frame already wakes the connection.
    if !closing && self.ack_pending[space] {
      let due = space != SPACE_DATA || self.ack_deadline.is_some_and(|deadline| deadline <= now);
      if (due || self.has_send_work(now, space))
        && let Some(ack) = self.build_ack(now, space)
      {
        ack.encode(&mut self.frame_scratch);
      }
    }
    if closing {
      self.pack_close(cap, &mut record);
    } else {
      pack_control(
        &mut self.probe_li[space],
        cap,
        &mut self.frame_scratch,
        &mut record,
        &mut ack_eliciting,
      );
      if cwnd_ok {
        // Lost frames are ordinary congestion-controlled traffic; only a PTO
        // probe may exceed the window.
        pack_control(
          &mut self.retry_li[space],
          cap,
          &mut self.frame_scratch,
          &mut record,
          &mut ack_eliciting,
        );
      }
      self.pack_crypto(space, cap, &mut record, &mut ack_eliciting);
      if space == SPACE_DATA {
        if allow_ctrl && !self.ctrl.is_empty() {
          let has_data = !self.retry_li[SPACE_DATA].is_empty() || !self.send_ready.is_empty();
          let ctrl_cap = if cwnd_ok && has_data {
            cap.min(self.frame_scratch.len().saturating_add((cap / 2).max(128)))
          } else {
            cap
          };
          let before_ctrl = self.frame_scratch.len();
          self.pack_ctrl_frames(ctrl_cap, &mut record, &mut ack_eliciting);
          if !cwnd_ok && self.frame_scratch.len() > before_ctrl {
            *ctrl_over_cwnd_left -= 1;
          }
        }
        if cwnd_ok {
          self.pack_stream(cap, &mut record, &mut ack_eliciting);
        }
      }
    }
    if self.frame_scratch.is_empty() {
      return Ok(false);
    }
    let token = if space == SPACE_INITIAL {
      self.initial_token.as_slice()
    } else {
      &[]
    };
    let cfg = EncodeCfg {
      kind,
      dcid: &self.peer_cid,
      scid: &self.local_cid,
      token,
      pn,
      pn_len,
      pad_to,
    };
    let Some(key_set) = self.key_li[space].as_ref() else {
      return Ok(false);
    };
    let mut datagram = take_buf(pool, max_size.max(64));
    packet::encode(key_set, &cfg, &self.frame_scratch, &mut datagram)?;
    debug_assert!(datagram.len() <= max_size);
    self.next_pn[space] += 1;
    let size = datagram.len() as u64;
    let sent_space = space;
    self.record_sent(
      now,
      SentMeta {
        space: sent_space,
        pn,
        size,
        ack_eliciting,
      },
      record,
    );
    self.stat.sent_byte += size;
    self.stat.datagram_sent += 1;
    self.anti.sent += size;
    out.push((self.peer_addr, datagram));
    if sent_space == SPACE_HANDSHAKE {
      // The peer can finish the handshake without the Initial keys now.
      self.maybe_discard_space();
    }
    Ok(true)
  }

  /// Moves fresh handshake bytes of `space` into the payload.
  ///
  /// 1-RTT crypto is legal after the handshake and carries post-handshake
  /// TLS messages such as `NewSessionTicket` (RFC 9000 §12.4).
  pub fn pack_crypto(
    &mut self,
    space: usize,
    cap: usize,
    record: &mut Vec<Frame>,
    ack_eliciting: &mut bool,
  ) {
    if space == SPACE_DATA && !self.established {
      return;
    }
    let sent = self.crypto_sent[space];
    let total = self.crypto_send[space].len() as u64;
    if sent >= total {
      return;
    }
    let avail = (total - sent) as usize;
    // CRYPTO frame header: type, offset and length.
    let room = cap.saturating_sub(self.frame_scratch.len());
    let take = avail
      .min(room.saturating_sub(CRYPTO_HEADER_MAX))
      .min(CRYPTO_CHUNK_MAX);
    if take == 0 {
      return;
    }
    let start = self.frame_scratch.len();
    let data = &self.crypto_send[space][sent as usize..sent as usize + take];
    frame::encode_crypto(&mut self.frame_scratch, sent, data);
    if self.frame_scratch.len() > cap {
      self.frame_scratch.truncate(start);
      return;
    }
    self.crypto_sent[space] += take as u64;
    *ack_eliciting = true;
    record.push(Frame::CryptoRef {
      offset: sent,
      len: take as u64,
    });
  }

  /// Moves one queued CONNECTION_CLOSE into the packet.
  fn pack_close(&mut self, cap: usize, record: &mut Vec<Frame>) {
    let Some(idx) = self
      .ctrl
      .misc_q
      .iter()
      .position(|frame| matches!(frame, Frame::ConnectionClose { .. }))
    else {
      return;
    };
    let Some(frame) = self.ctrl.misc_q.remove(idx) else {
      return;
    };
    let start = self.frame_scratch.len();
    frame.encode(&mut self.frame_scratch);
    if self.frame_scratch.len() > cap {
      self.frame_scratch.truncate(start);
      self.ctrl.misc_q.insert(idx, frame);
      return;
    }
    if frame.retransmittable() {
      record.push(frame);
    }
  }
}
