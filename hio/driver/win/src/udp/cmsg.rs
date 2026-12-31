//! Ancillary-data encoding and decoding for the Windows datagram paths.

use std::mem::{align_of, size_of};

use windows_sys::Win32::Networking::WinSock::{
  CMSGHDR, IP_TOS, IPPROTO_IP, IPPROTO_IPV6, IPPROTO_UDP, IPV6_TCLASS, UDP_COALESCED_INFO, WSAMSG,
};

/// 64-bit words reserved for the ancillary data of one message.
pub(super) const CTRL_WORD_CNT: usize = 8;

/// Bytes reserved for the ancillary data of one message.
pub(super) const CTRL_BYTE_CNT: usize = CTRL_WORD_CNT * size_of::<u64>();

/// Alignment Windows keeps between ancillary messages.
///
/// `WSA_CMSGDATA_ALIGN` rounds to `MAX_NATURAL_ALIGNMENT`, which is eight bytes
/// on every Windows target, including the 32-bit ones whose `CMSGHDR` is only
/// four-byte aligned.
const CTRL_ALIGN: usize = size_of::<u64>();

/// Bytes from the start of one control message to its payload.
///
/// `WSA_CMSG_DATA` adds the data-aligned header size to the header address, and
/// that aligned size is sixteen on both pointer widths.
pub(super) const CTRL_DATA_OFF: usize = ctrl_align(size_of::<CMSGHDR>());

/// Bits of the traffic-class byte that carry the ECN code point.
const ECN_MASK: u8 = 0x03;

// The kernel aligns the payload of one control message to the natural
// alignment, and a message header never needs more than that.
const _: () = assert!(align_of::<CMSGHDR>() <= CTRL_ALIGN);
const _: () = assert!(CTRL_DATA_OFF >= size_of::<CMSGHDR>());
const _: () = assert!(CTRL_DATA_OFF == 2 * size_of::<u64>());
const _: () = assert!(CTRL_BYTE_CNT >= cmsg_space(size_of::<u32>()));
const _: () = assert!(align_of::<[u64; CTRL_WORD_CNT]>() >= align_of::<CMSGHDR>());

/// Rounds `len` up to the alignment Windows steps by between messages.
///
/// This is `WSA_CMSGHDR_ALIGN`, which follows the header's own alignment: four
/// bytes on a 32-bit target and eight on a 64-bit one.
pub(super) const fn cmsg_align(len: usize) -> usize {
  (len + align_of::<CMSGHDR>() - 1) & !(align_of::<CMSGHDR>() - 1)
}

/// Rounds `len` up to the alignment of the payload area.
///
/// This is `WSA_CMSGDATA_ALIGN`, which always follows the natural eight-byte
/// alignment even when the header itself is only four-byte aligned.
const fn ctrl_align(len: usize) -> usize {
  (len + CTRL_ALIGN - 1) & !(CTRL_ALIGN - 1)
}

/// Byte length `WSA_CMSG_LEN` reports for a payload of `payload` bytes.
pub(super) const fn cmsg_len(payload: usize) -> usize {
  CTRL_DATA_OFF + payload
}

/// Bytes one whole control message occupies, header and payload included.
///
/// The value is the message length rounded to [`CTRL_ALIGN`]. Windows' own
/// `WSA_CMSG_SPACE` rounds the header and payload together before aligning,
/// which under-reports a four-byte payload on a 32-bit target, so a buffer
/// sized from the message length is used instead.
pub(super) const fn cmsg_space(payload: usize) -> usize {
  ctrl_align(cmsg_len(payload))
}

/// Writes one `u32` ancillary message at the start of `ctrl`.
///
/// Returns the number of control bytes the kernel must be told about, which is
/// the value `WSA_CMSG_SPACE` reports for a four-byte payload.
///
/// The fixed [`CTRL_WORD_CNT`]-word array makes the capacity a compile-time
/// guarantee: `CTRL_BYTE_CNT >= cmsg_space(size_of::<u32>())`.
pub(super) fn put_u32_cmsg(
  ctrl: &mut [u64; CTRL_WORD_CNT],
  level: i32,
  kind: i32,
  val: u32,
) -> usize {
  let hdr = ctrl.as_mut_ptr().cast::<CMSGHDR>();
  // SAFETY: `ctrl` is word aligned and at least `cmsg_space(size_of::<u32>())`
  // bytes long, so one header plus its unaligned payload fits inside it.
  unsafe {
    hdr.write(CMSGHDR {
      cmsg_len: cmsg_len(size_of::<u32>()),
      cmsg_level: level,
      cmsg_type: kind,
    });
    hdr
      .cast::<u8>()
      .add(CTRL_DATA_OFF)
      .cast::<u32>()
      .write_unaligned(val);
  }
  cmsg_space(size_of::<u32>())
}

/// Reads the coalescing segment size of one ancillary payload.
fn read_gso(data: *const u8, payload: usize) -> u16 {
  if payload >= size_of::<u32>() {
    // SAFETY: the payload holds at least one `u32`, and ancillary data is only
    // byte aligned, so the read must be unaligned.
    let val = unsafe { data.cast::<u32>().read_unaligned() };
    return val.min(u32::from(u16::MAX)) as u16;
  }
  if payload >= size_of::<u16>() {
    // SAFETY: the payload holds at least one `u16`, read unaligned.
    return unsafe { data.cast::<u16>().read_unaligned() };
  }
  0
}

/// Reads the ECN bits of one traffic-class ancillary payload.
fn read_ecn(data: *const u8, payload: usize) -> u8 {
  if payload >= size_of::<i32>() {
    // SAFETY: the payload holds at least one `i32`, read unaligned.
    return (unsafe { data.cast::<i32>().read_unaligned() } as u8) & ECN_MASK;
  }
  if payload >= 1 {
    // SAFETY: the payload holds at least one byte.
    return unsafe { *data } & ECN_MASK;
  }
  0
}

/// Reads the coalescing segment size and the ECN bits of one received message.
///
/// Absent ancillary messages report zero, and a truncated or corrupt message
/// ends the walk instead of reading outside the control buffer.
pub(super) fn decode_ctrl(msg: &WSAMSG) -> (u16, u8) {
  let mut gso_seg = 0u16;
  let mut ecn = 0u8;
  // The kernel reports how much of the offered capacity it used, and clamping
  // that report to the capacity keeps a bogus length from reaching outside the
  // buffer this crate handed out.
  let total = (msg.Control.len as usize).min(CTRL_BYTE_CNT);
  let base = msg.Control.buf.cast_const();
  if base.is_null() {
    return (gso_seg, ecn);
  }
  let mut off = 0usize;
  while off.saturating_add(CTRL_DATA_OFF) <= total {
    // SAFETY: the bound above proves a whole header lies inside the control
    // buffer, and ancillary data is only byte aligned.
    let hdr = unsafe { base.add(off).cast::<CMSGHDR>().read_unaligned() };
    let len = hdr.cmsg_len;
    // A truncated or malformed message must never hand out a payload range that
    // reaches past the bytes the kernel filled.
    if len < CTRL_DATA_OFF || off.saturating_add(len) > total {
      break;
    }
    // SAFETY: the bound above proves the whole message, header included, lies
    // inside the control buffer, so its payload is readable.
    let data = unsafe { base.add(off + CTRL_DATA_OFF) };
    let payload = len - CTRL_DATA_OFF;
    match (hdr.cmsg_level, hdr.cmsg_type) {
      (IPPROTO_UDP, kind) if kind == UDP_COALESCED_INFO as i32 => {
        gso_seg = read_gso(data, payload);
      }
      (IPPROTO_IP, IP_TOS) | (IPPROTO_IPV6, IPV6_TCLASS) => {
        ecn = read_ecn(data, payload);
      }
      _ => {}
    }
    off = off.saturating_add(cmsg_align(len));
  }
  (gso_seg, ecn)
}
