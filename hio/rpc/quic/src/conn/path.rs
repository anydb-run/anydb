//! Path validation and its diagnostics.

use super::*;
use crate::dcid::fill_random;

impl PathValidationState {
  /// Returns `true` while an unexpired challenge is active for another address.
  #[inline]
  pub(super) fn has_active_other(&self, addr: SocketAddr, now: Instant) -> bool {
    self
      .challenge
      .as_ref()
      .is_some_and(|(pending, _, sent_at)| {
        *pending != addr && now.saturating_duration_since(*sent_at) < PATH_CHALLENGE_TIMEOUT
      })
  }

  /// Returns `true` if `addr` may initiate or continue path validation at `now`.
  #[inline]
  pub(super) fn accepts(&self, addr: SocketAddr, now: Instant) -> bool {
    !self.has_active_other(addr, now)
  }

  /// Records bytes received from unvalidated candidate `addr` for 3x anti-amplification.
  pub fn record_recv(&mut self, addr: SocketAddr, bytes: u64, now: Instant) {
    if let Some((cand_addr, anti)) = &mut self.candidate
      && *cand_addr == addr
    {
      anti.recv = anti.recv.saturating_add(bytes);
      return;
    }
    if self.has_active_other(addr, now) {
      return;
    }
    self.candidate = Some((
      addr,
      AntiAmp {
        recv: bytes,
        sent: 0,
        validated: false,
      },
    ));
  }

  /// Remaining anti-amplification send budget for unvalidated candidate `addr`.
  #[inline]
  pub(super) fn budget_for(&self, addr: SocketAddr) -> u64 {
    match self.candidate {
      Some((cand_addr, anti)) if cand_addr == addr => anti.budget(),
      _ => 0,
    }
  }

  /// Records bytes sent to unvalidated candidate `addr`.
  #[inline]
  pub(super) fn record_sent(&mut self, addr: SocketAddr, bytes: u64) {
    if let Some((cand_addr, anti)) = &mut self.candidate
      && *cand_addr == addr
    {
      anti.sent = anti.sent.saturating_add(bytes);
    }
  }
}

impl Conn {
  /// Resets recovery for a new path and replays its in-flight frames.
  ///
  /// Probes clone frames from the packets the reset just discarded; replaying
  /// the originals through [`Conn::requeue_lost`] covers them without duplicates
  /// while keeping the `AR112_02` stale filter and the control-frame bypass.
  fn reset_recovery(&mut self, now: Instant) {
    let frame_li = self.recovery.reset_path(now);
    for queue in &mut self.probe_li {
      queue.clear();
    }
    for (space, frame) in frame_li {
      if let Some(frame) = self.materialize(space, frame) {
        self.requeue_lost(space, frame);
      }
    }
  }

  /// Marks the peer address validated and resets the path's congestion state.
  pub fn validate_path(&mut self, addr: SocketAddr, now: Instant) {
    self.peer_addr = addr;
    self.anti.validated = true;
    self.stat.validated = true;
    self.path.challenge = None;
    self.path.candidate = None;
    self.stat.path_validated += 1;
    // RFC 9000 §9.4: a validated new path starts with fresh congestion and RTT
    // state, because the old path's measurements say nothing about it. Frames
    // of the abandoned path are replayed on the new one instead of vanishing.
    self.reset_recovery(now);
  }

  /// Halves the datagram size after the socket rejected one as too large.
  ///
  /// Returns `false` once the size would fall below [`MIN_MAX_UDP`], so the
  /// caller closes the connection instead of retrying a size no path can carry.
  /// The congestion window is resized for the new MTU before the path reset,
  /// because the reset preserves the value it finds.
  pub fn shrink_path(&mut self, now: Instant) -> bool {
    let floor = MIN_MAX_UDP as usize;
    if self.max_dgram <= floor {
      return false;
    }
    let next = (self.max_dgram / 2).max(floor);
    self.max_dgram = next;
    self.recovery.set_max_datagram(next as u64);
    self.reset_recovery(now);
    true
  }

  /// Queues a path-validation frame unless the reply queue already holds
  /// [`PATH_REPLY_MAX`] entries or an identical response/challenge is pending.
  ///
  /// Dropping the newest frame under overload keeps the queue bounded: a lost
  /// PATH_RESPONSE only makes the peer retry with a fresh token, and a dropped
  /// local challenge leaves that address unvalidated until the peer challenges
  /// again.
  pub(super) fn queue_path(&mut self, addr: SocketAddr, frame: Frame) -> bool {
    let dup =
      self
        .path_reply
        .iter()
        .any(|(queued_addr, queued_frame)| match (&frame, queued_frame) {
          (Frame::PathResponse(a), Frame::PathResponse(b)) => *queued_addr == addr && a == b,
          (Frame::PathChallenge(_), Frame::PathChallenge(_)) => *queued_addr == addr,
          _ => false,
        });
    if dup {
      return true;
    }
    if self.path_reply.len() >= PATH_REPLY_MAX {
      return false;
    }
    self.path_reply.push_back((addr, frame));
    true
  }

  /// Starts validating a new peer address.
  pub(super) fn start_path_challenge(&mut self, addr: SocketAddr, now: Instant) -> Result<()> {
    if addr == self.peer_addr {
      return Ok(());
    }
    if let Some((pending, _, sent_at)) = &self.path.challenge {
      if *pending == addr {
        return Ok(());
      }
      if now.saturating_duration_since(*sent_at) < PATH_CHALLENGE_TIMEOUT {
        // Keep the active challenge slot intact until its timeout expires so
        // interleaved packets from other unvalidated addresses cannot thrash it.
        return Ok(());
      }
    }
    let mut token = [0_u8; 8];
    fill_random(&mut token)?;
    // Queue before recording the challenge so the pending state and the queued
    // frame always agree; a full queue leaves no address awaiting a frame that
    // was never sent.
    if !self.queue_path(addr, Frame::PathChallenge(token)) {
      return Ok(());
    }
    self.path.challenge = Some((addr, token, now));
    Ok(())
  }

  /// Completes path validation when a challenge is echoed back.
  pub(super) fn on_path_response(&mut self, from: SocketAddr, data: &[u8; 8], now: Instant) {
    let Some((addr, token, _)) = &self.path.challenge else {
      return;
    };
    if *addr == from && token == data {
      self.validate_path(from, now);
    }
  }
}
