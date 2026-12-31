//! Socket helpers shared by the POSIX and Windows network stacks.

use core::net::SocketAddr;

use crate::{IoError, IoResult, TXT_BATCH_CAP, net::Domain};

/// Largest segment count one coalesced send call accepts.
///
/// The table is bounded once here so the udp wrapper, the readiness backends,
/// the Windows backend and the mock backend all reject the same shape. A wider
/// table is refused instead of truncated, because the caller would otherwise
/// never learn that its tail stayed behind.
pub const GSO_SEG_CAP: usize = 64;

/// Rejects a coalesced segment table wider than [`GSO_SEG_CAP`].
#[inline]
pub fn check_gso_seg_cnt(seg_cnt: usize) -> IoResult<()> {
  if seg_cnt > GSO_SEG_CAP {
    return Err(IoError::invalid_input(TXT_BATCH_CAP));
  }
  Ok(())
}

/// Largest UDP payload one coalesced IPv4 packet can carry (65_535 - 20 - 8).
pub const GSO_MAX_PAYLOAD_V4: u16 = 65_507;

/// Largest UDP payload one coalesced IPv6 packet can carry with a standard
/// header (65_535 - 40 - 8).
pub const GSO_MAX_PAYLOAD_V6: u16 = 65_487;

/// Largest payload one coalesced `sendmsg` may carry towards `addr`.
///
/// The IPv4 cap also covers an IPv4-mapped IPv6 peer, which travels as an IPv4
/// packet on the wire.
#[inline]
pub fn max_gso_payload(addr: SocketAddr) -> usize {
  match addr {
    SocketAddr::V4(_) => max_gso_payload_for_domain(Domain::V4),
    SocketAddr::V6(v6) if v6.ip().to_ipv4_mapped().is_some() => usize::from(GSO_MAX_PAYLOAD_V4),
    SocketAddr::V6(_) => max_gso_payload_for_domain(Domain::V6),
  }
}

/// Payload budget of an address family, ignoring a concrete peer address.
#[inline]
pub fn max_gso_payload_for_domain(domain: Domain) -> usize {
  match domain {
    Domain::V4 => usize::from(GSO_MAX_PAYLOAD_V4),
    Domain::V6 => usize::from(GSO_MAX_PAYLOAD_V6),
  }
}

/// Number of segments one coalesced call may carry.
///
/// A segment larger than the payload budget degrades to one segment instead of
/// being split, and a zero `seg` or `seg_cap` yields zero.
#[inline]
pub fn gso_seg_cnt(seg: usize, max_payload: usize, seg_cap: usize) -> usize {
  if seg == 0 || seg_cap == 0 {
    return 0;
  }
  (max_payload / seg).clamp(1, seg_cap)
}

/// Payload bytes one coalesced send window may carry.
///
/// The window is a whole number of `seg`-byte segments, bounded below by one
/// segment and above by `seg_cap`, the most segments one system call accepts.
/// A segment larger than the IP/UDP payload budget therefore degrades to one
/// plain datagram instead of being split.
///
/// A zero `seg` or `seg_cap` yields zero instead of dividing by zero or
/// panicking inside `clamp`.
#[inline]
pub fn gso_window(seg: usize, max_payload: usize, seg_cap: usize) -> usize {
  seg.saturating_mul(gso_seg_cnt(seg, max_payload, seg_cap))
}

/// Number of leading segments that fit one coalesced packet of `max_payload`.
///
/// The first entry of a non-empty table is always accepted, so a segment larger
/// than the payload budget still travels alone through the plain datagram path.
/// `seg_li` must already be capped to one batch.
#[inline]
pub fn gso_fit_cnt(seg_li: &[&[u8]], max_payload: usize) -> usize {
  let mut cnt = 0usize;
  let mut byte_cnt = 0usize;
  for seg in seg_li {
    let Some(next) = byte_cnt.checked_add(seg.len()) else {
      break;
    };
    if next > max_payload && cnt > 0 {
      break;
    }
    byte_cnt = next;
    cnt += 1;
  }
  cnt
}

/// Sums the payload lengths of the first `cnt` segments of a coalesced send.
#[inline]
pub fn batch_byte_cnt(seg_li: &[&[u8]], cnt: usize) -> usize {
  seg_li.iter().take(cnt).map(|seg| seg.len()).sum()
}
