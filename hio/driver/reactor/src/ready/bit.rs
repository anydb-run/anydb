//! Cached readiness bits and the report shape every backend decodes into.

#[cfg(feature = "tcp")]
use hio_buf::SizeClass;

/// Cached readable bit: the kernel reported the socket readable.
pub const RD_READY: u8 = 1 << 0;
/// Cached writable bit: the kernel reported the socket writable.
pub const WR_READY: u8 = 1 << 1;
/// Peer half-close bit.
pub const RD_EOF: u8 = 1 << 2;
/// Error bit, including a rejected change report.
pub const RD_ERR: u8 = 1 << 3;
/// Optimistic readable bit set when a socket is adopted.
///
/// A fresh socket carries it so a plain read may reach the kernel before the
/// first readable report arrives. The managed receive never trusts it, because
/// that path rents its block from the byte hint the kernel delivered.
pub const RD_ASSUMED: u8 = 1 << 4;

/// Readiness a plain read accepts: a kernel report or the optimistic bit.
pub const READ_MASK: u8 = RD_READY | RD_ASSUMED | RD_EOF | RD_ERR;
/// Cached read bits a completed short read consumes.
///
/// `RD_ASSUMED` belongs here as well: it only lets the first receive skip a
/// wait, so keeping it after a drained read would make every later receive
/// probe the kernel again.
pub const READ_SPEC: u8 = RD_READY | RD_ASSUMED;
/// Readiness the managed receive accepts: kernel-delivered bits only.
pub const READ_KERNEL_MASK: u8 = RD_READY | RD_EOF | RD_ERR;

/// Bit of a pending interest error still owed to the readable side.
pub(super) const ERR_SIDE_RD: u8 = 1 << 0;
/// Bit of a pending interest error still owed to the writable side.
pub(super) const ERR_SIDE_WR: u8 = 1 << 1;

/// Low bits of [`SockReady::rd_class`] that hold the size-class tier.
#[cfg(feature = "tcp")]
pub(super) const CLASS_TIER_MASK: u8 = 0b111;
/// One unit of the consecutive-short-read counter in [`SockReady::rd_class`].
#[cfg(feature = "tcp")]
pub(super) const SHORT_READ_STEP: u8 = 1 << 3;
/// Consecutive short reads that step the size class down once.
#[cfg(feature = "tcp")]
pub(super) const SHORT_READ_MIN: u8 = 3;
/// Tier a fresh socket starts from: 4 KiB.
#[cfg(feature = "tcp")]
pub(super) const CLASS_TIER_DEFAULT: u8 = SizeClass::K4 as u8;

/// Readiness report of one kernel event.
///
/// Each backend decodes its native event into this shape, so the cache and the
/// waker policy stay identical across loops.
#[derive(Clone, Copy)]
pub struct ReadyEvent {
  /// The kernel reported the read side ready.
  pub readable: bool,
  /// The kernel reported the write side ready.
  pub writable: bool,
  /// The peer half-closed or the stream ended.
  pub eof: bool,
  /// The kernel reported a pending error.
  pub err: bool,
  /// Readable byte count the event carried or announced.
  pub hint: Option<u32>,
}

impl ReadyEvent {
  /// Report that names no side at all.
  pub const EMPTY: Self = Self {
    readable: false,
    writable: false,
    eof: false,
    err: false,
    hint: None,
  };
}
