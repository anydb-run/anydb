//! Datagram offload state shared by the readiness and `io_uring` backends.
//!
//! Linux negotiates segmentation and coalescing per socket, so every backend
//! probes the same two `SOL_UDP` options and caches the answer on the handle.
//! The probe, its reset and the sticky segment size live here once instead of
//! drifting between the readiness engine and `io_uring`.

use std::{cell::Cell, os::fd::RawFd};

use hio_trait::{Domain, IoResult, max_gso_payload_for_domain};
use libc::{ENOPROTOOPT, EOPNOTSUPP, SOL_UDP, c_int};

use crate::{
  net::set_sock_opt_int,
  net_ext::{GSO_OFF, GSO_OK, GSO_PROBE_SEG, GSO_STUCK, GSO_UNKNOWN, UDP_GRO, UDP_SEGMENT},
};

/// Enables or disables receive-side datagram coalescing on `fd`.
///
/// A kernel that does not implement `UDP_GRO` keeps its current behaviour, which
/// is what a caller that always asks expects.
pub fn set_gro(fd: RawFd, enabled: bool) -> IoResult<()> {
  match set_sock_opt_int(fd, SOL_UDP, UDP_GRO, c_int::from(enabled)) {
    Err(err) if matches!(err.raw_os_error(), Some(ENOPROTOOPT | EOPNOTSUPP)) => Ok(()),
    other => other,
  }
}

/// Cached segmentation-offload state of one datagram socket.
///
/// A readiness handle and an `io_uring` handle both ask whether their datagram
/// socket can coalesce sends and both cache the answer on the socket. This value
/// owns that cache, so the probe runs once per socket and the sticky size after
/// a failed reset is reported identically by every backend.
#[derive(Debug, Default)]
pub struct UdpAux {
  /// One of [`GSO_UNKNOWN`], [`GSO_OK`], [`GSO_OFF`] or [`GSO_STUCK`].
  gso_state: Cell<u8>,
}

impl UdpAux {
  /// Unprobed state.
  #[inline]
  pub const fn new() -> Self {
    Self {
      gso_state: Cell::new(GSO_UNKNOWN),
    }
  }

  /// Cached probe result, one of the `GSO_*` values.
  #[inline]
  pub fn gso_state(&self) -> u8 {
    self.gso_state.get()
  }

  /// Whether offload was rejected, disabled or left stuck for this socket.
  ///
  /// A stuck socket still segments at [`GSO_PROBE_SEG`], which is no better
  /// than a plain send, so it counts as disabled.
  #[inline]
  pub fn gso_disabled(&self) -> bool {
    matches!(self.gso_state.get(), GSO_OFF | GSO_STUCK)
  }

  /// Records that the kernel accepted segmentation offload.
  #[inline]
  pub fn enable_gso(&self) {
    self.gso_state.set(GSO_OK);
  }

  /// Records that segmentation offload no longer applies.
  #[inline]
  pub fn disable_gso(&self) {
    self.gso_state.set(GSO_OFF);
  }

  /// Largest segment a coalesced send may use on `fd`.
  ///
  /// The first call probes the option with one segment-sized write and then
  /// restores the neutral value. The two writes are deliberately separate: a
  /// rejected probe marks the socket [`GSO_OFF`] and reports one byte, while a
  /// rejected reset leaves the kernel segmenting at [`GSO_PROBE_SEG`] and marks
  /// it [`GSO_STUCK`]. The stuck state is sticky: every later call reports
  /// exactly that size instead of a domain maximum, because a plain send larger
  /// than one probe segment would still be split by the kernel.
  pub fn gso_max_seg(&self, fd: RawFd, domain: Domain) -> u16 {
    match self.gso_state.get() {
      GSO_OFF => return 1,
      // The reset never landed, so the probe segment is the permanent limit.
      GSO_STUCK => return GSO_PROBE_SEG as u16,
      GSO_OK => {}
      _ => {
        if set_sock_opt_int(fd, SOL_UDP, UDP_SEGMENT, GSO_PROBE_SEG).is_err() {
          self.disable_gso();
          return 1;
        }
        if set_sock_opt_int(fd, SOL_UDP, UDP_SEGMENT, 0).is_err() {
          self.gso_state.set(GSO_STUCK);
          return GSO_PROBE_SEG as u16;
        }
        self.enable_gso();
      }
    }
    max_gso_payload_for_domain(domain) as u16
  }
}
