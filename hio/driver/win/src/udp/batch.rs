//! Non-blocking batch receive and send primitives.

use std::{
  io,
  mem::size_of,
  net::{Ipv4Addr, SocketAddr, SocketAddrV4},
  ptr,
};

use hio_trait::{
  IoResult, IoSliceMutRaw, IoSliceRaw, UdpPktMeta, batch_send_cnt, gso_seg_cnt, max_gso_payload,
};
use windows_sys::Win32::Networking::WinSock::{
  IPPROTO_UDP, SOCKADDR_STORAGE, SOCKET, UDP_SEND_MSG_SIZE, WSABUF, WSAEWOULDBLOCK, WSARecv,
  WSARecvFrom, sendto,
};

use super::{
  cmsg::{CTRL_BYTE_CNT, CTRL_WORD_CNT, decode_ctrl, put_u32_cmsg},
  offload::is_gso_err,
  ov::wsamsg,
};
use crate::net::{SockAddrBuf, WinSock, WsaRecvMsgFn, WsaSendMsgFn, recv_outcome, wsa_last_error};

/// Datagrams moved by one batched system call.
pub(super) const BATCH_MAX: usize = 64;

/// Largest number of segments one coalesced send may carry.
///
/// Windows accepts at most 512 segments in one `WSASendMsg`, so this bounds a
/// send window rather than the payload size of one segment.
pub(super) const GSO_MAX_SEG_CNT: usize = 512;

/// Metadata of a batch slot the kernel did not fill.
pub(super) const META_ZERO: UdpPktMeta = UdpPktMeta {
  addr: SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0)),
  len: 0,
  gso_seg: 0,
  ecn: 0,
  truncated: false,
};

/// Runs one non-blocking Winsock call until it answers or reports `WouldBlock`.
///
/// `None` comes back strictly when the kernel has nothing to do; every other
/// outcome, including a real error, is reported as `Some`.
pub(super) fn try_call<T>(mut call: impl FnMut() -> IoResult<T>) -> Option<IoResult<T>> {
  loop {
    match call() {
      Ok(val) => return Some(Ok(val)),
      Err(err) if err.raw_os_error() == Some(WSAEWOULDBLOCK) => return None,
      Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
      Err(err) => return Some(Err(err)),
    }
  }
}

/// Receives one datagram without waiting.
///
/// `ptr` must name `cap` writable bytes owned by the caller. `None` is returned
/// strictly when the socket is empty.
pub(super) fn recv_from_raw(
  raw: SOCKET,
  ptr: *mut u8,
  cap: usize,
) -> Option<IoResult<(usize, SocketAddr)>> {
  recv_plain_raw(raw, ptr, cap).map(|res| res.map(|(len, meta)| (len, meta.addr)))
}

/// Receives one datagram on a connected socket without waiting.
///
/// The plain `WSARecv` form omits the source address, which a connected socket
/// already filters by peer. `ptr` must name `cap` writable bytes owned by the
/// caller. `None` is returned strictly when the socket is empty.
pub(super) fn recv_connected_raw(raw: SOCKET, ptr: *mut u8, cap: usize) -> Option<IoResult<usize>> {
  try_call(|| {
    let iov = WSABUF {
      len: cap.min(u32::MAX as usize) as u32,
      buf: ptr,
    };
    let mut got = 0u32;
    let mut flags = 0u32;
    // SAFETY: `iov` names `cap` writable bytes owned by the caller, both
    // out-parameters are writable, and a null overlapped pointer asks for the
    // synchronous form.
    let res = unsafe {
      WSARecv(
        raw,
        &raw const iov,
        1,
        &raw mut got,
        &raw mut flags,
        ptr::null_mut(),
        None,
      )
    };
    recv_outcome(res, got, cap, flags).map(|(len, _)| len)
  })
}

/// Issues one non-blocking `WSARecvFrom` and reports the datagram layout.
///
/// The plain form is the fallback for a provider that does not implement
/// `WSARecvMsg`: it reports neither ECN bits nor a segment size. The call
/// finishes inside this turn, so its flags report a datagram the buffer could
/// not hold.
fn recv_plain_raw(raw: SOCKET, ptr: *mut u8, cap: usize) -> Option<IoResult<(usize, UdpPktMeta)>> {
  try_call(|| {
    let mut name = SockAddrBuf::empty();
    let iov = WSABUF {
      len: cap.min(u32::MAX as usize) as u32,
      buf: ptr,
    };
    let mut got = 0u32;
    let mut flags = 0u32;
    // SAFETY: `iov` names `cap` writable bytes owned by the caller, `name` owns
    // one address buffer that reports its capacity, both out-parameters are
    // writable, and a null overlapped pointer asks for the synchronous form.
    let res = unsafe {
      WSARecvFrom(
        raw,
        &raw const iov,
        1,
        &raw mut got,
        &raw mut flags,
        name.as_mut_ptr(),
        name.len_mut(),
        ptr::null_mut(),
        None,
      )
    };
    let (len, truncated) = recv_outcome(res, got, cap, flags)?;
    Ok((
      len,
      UdpPktMeta {
        addr: name.to_addr()?,
        len,
        gso_seg: 0,
        ecn: 0,
        truncated,
      },
    ))
  })
}

/// Issues one non-blocking `WSARecvMsg` and decodes its metadata.
fn recv_msg_once(
  fun: WsaRecvMsgFn,
  raw: SOCKET,
  ptr: *mut u8,
  cap: usize,
) -> IoResult<(usize, UdpPktMeta)> {
  let mut name = SockAddrBuf::empty();
  let mut iov = WSABUF {
    len: cap.min(u32::MAX as usize) as u32,
    buf: ptr,
  };
  let mut ctrl = [0u64; CTRL_WORD_CNT];
  let mut msg = wsamsg(
    &raw mut iov,
    1,
    name.as_mut_ptr(),
    size_of::<SOCKADDR_STORAGE>() as i32,
    ctrl.as_mut_ptr().cast(),
    CTRL_BYTE_CNT as u32,
  );
  let mut got = 0u32;
  // SAFETY: every pointer inside `msg` names one live local of this frame, and
  // a null overlapped pointer asks for the synchronous form of the call.
  let res = unsafe { fun(raw, &raw mut msg, &raw mut got, ptr::null_mut(), None) };
  let (len, truncated) = recv_outcome(res, got, cap, msg.dwFlags)?;
  let addr = SockAddrBuf::decode_raw(name.as_ptr(), msg.namelen)?;
  let (gso_seg, ecn) = decode_ctrl(&msg);
  Ok((
    len,
    UdpPktMeta {
      addr,
      len,
      gso_seg,
      ecn,
      truncated,
    },
  ))
}

/// Receives one batch slot through the message form when it is available.
pub(super) fn recv_slot_raw(
  fun: Option<WsaRecvMsgFn>,
  raw: SOCKET,
  ptr: *mut u8,
  cap: usize,
) -> Option<IoResult<(usize, UdpPktMeta)>> {
  match fun {
    Some(fun) => try_call(|| recv_msg_once(fun, raw, ptr, cap)),
    None => recv_plain_raw(raw, ptr, cap),
  }
}

/// Receives up to [`BATCH_MAX`] datagrams without waiting.
///
/// `meta_li` offers at least `slice_li.len()` slots; both tables are the same
/// truncated batch, so the shorter length never bounds the call. The drain
/// stops at the first empty slot or real error; datagrams already received
/// before that stay counted, mirroring one `recvmmsg` call. `fun` selects the
/// message form, which carries the ECN bits and the coalescing segment size;
/// `None` is the fallback for a provider that does not implement the extension,
/// and its datagrams report zero metadata.
pub(super) fn recv_batch_raw(
  raw: SOCKET,
  fun: Option<WsaRecvMsgFn>,
  slice_li: &[IoSliceMutRaw],
  meta_li: &mut [UdpPktMeta],
) -> Option<IoResult<usize>> {
  let cnt = slice_li.len();
  let mut got = 0usize;
  while got < cnt {
    let slot = slice_li[got];
    match recv_slot_raw(fun, raw, slot.ptr, slot.len) {
      Some(Ok((_, meta))) => {
        meta_li[got] = meta;
        got += 1;
      }
      Some(Err(err)) => {
        return if got == 0 {
          Some(Err(err))
        } else {
          Some(Ok(got))
        };
      }
      None => return if got == 0 { None } else { Some(Ok(got)) },
    }
  }
  Some(Ok(got))
}

/// Sends one datagram without waiting.
///
/// `ptr` must name `len` readable bytes owned by the caller. `None` is returned
/// strictly when the send buffer is full.
pub(super) fn send_to_raw(
  raw: SOCKET,
  ptr: *const u8,
  len: usize,
  sa: &SockAddrBuf,
) -> Option<IoResult<usize>> {
  let len = len.min(i32::MAX as usize) as i32;
  try_call(|| {
    // SAFETY: `ptr` names `len` readable bytes owned by the caller, and `sa`
    // owns the destination bytes together with their exact length.
    let res = unsafe { sendto(raw, ptr, len, 0, sa.as_ptr(), sa.len()) };
    if res < 0 {
      Err(wsa_last_error())
    } else {
      Ok(res as usize)
    }
  })
}

/// Sends equal-length datagrams to one destination through one USO message.
///
/// The kernel divides the whole payload into `seg`-byte datagrams, so the call
/// replaces one system call per datagram with a single one. `None` reports that
/// the provider does not implement the offload; the caller then keeps its plain
/// loop. A full send buffer also yields `None`, exactly like a plain send would.
fn send_uso_raw(
  sock: &WinSock,
  fun: WsaSendMsgFn,
  raw: SOCKET,
  pkt_li: &[IoSliceRaw],
  sa: &SockAddrBuf,
  seg: usize,
) -> Option<IoResult<usize>> {
  let mut iov_li = [WSABUF::default(); BATCH_MAX];
  for (iov, pkt) in iov_li.iter_mut().zip(pkt_li) {
    iov.len = pkt.len.min(u32::MAX as usize) as u32;
    iov.buf = pkt.ptr.cast_mut();
  }
  send_msg_once(
    sock,
    fun,
    raw,
    MsgReq {
      iov: iov_li.as_mut_ptr(),
      cnt: pkt_li.len() as u32,
      sa,
      seg: seg.min(u32::MAX as usize) as u32,
    },
  )
}

/// One built `WSABUF` table and the segmentation size it carries.
pub(super) struct MsgReq<'a> {
  /// Table of buffers the kernel reads for the call.
  pub(super) iov: *mut WSABUF,
  /// Number of entries in `iov`.
  pub(super) cnt: u32,
  /// Destination address.
  pub(super) sa: &'a SockAddrBuf,
  /// Payload bytes of one segment.
  pub(super) seg: u32,
}

/// Sends one built `WSABUF` table with a `UDP_SEND_MSG_SIZE` control message.
///
/// The caller owns `iov` for the call and keeps `sock` alive. A provider that
/// refuses the offload is cached as unsupported and reported as `Some(Ok(0))`
/// so the caller can fall back to one plain datagram per segment.
pub(super) fn send_msg_once(
  sock: &WinSock,
  fun: WsaSendMsgFn,
  raw: SOCKET,
  req: MsgReq<'_>,
) -> Option<IoResult<usize>> {
  let mut ctrl = [0u64; CTRL_WORD_CNT];
  let ctrl_len = put_u32_cmsg(&mut ctrl, IPPROTO_UDP, UDP_SEND_MSG_SIZE, req.seg);
  let msg = wsamsg(
    req.iov,
    req.cnt,
    req.sa.as_ptr().cast_mut(),
    req.sa.len(),
    ctrl.as_mut_ptr().cast(),
    ctrl_len as u32,
  );
  let outcome = try_call(|| {
    let mut sent = 0u32;
    // SAFETY: the header names `cnt` buffers in the caller's table, one live
    // control buffer and one live destination for the call, and a null
    // overlapped pointer asks for the synchronous form.
    let res = unsafe { fun(raw, &raw const msg, 0, &raw mut sent, ptr::null_mut(), None) };
    if res == 0 {
      Ok(sent as usize)
    } else {
      Err(wsa_last_error())
    }
  });
  match outcome {
    // The provider advertises the offload but refuses this message, so nothing
    // was sent: reporting zero inside this call lets the caller fall back to one
    // plain datagram per packet, where a `None` would leave the batch unsent and
    // look like a full send buffer it would wait on.
    Some(Err(err)) if is_gso_err(&err) => {
      // Cache the unsupported offload on `sock` so later batches skip building
      // control headers and calling `WSASendMsg`.
      sock.set_cached_uso(false);
      Some(Ok(0))
    }
    other => other,
  }
}

/// Sends up to [`BATCH_MAX`] datagrams without waiting.
///
/// A single destination address broadcasts every packet to it; otherwise the
/// addresses pair one to one with the packets. Equal-length packets that all
/// share one destination travel as a single coalesced message when the provider
/// implements segmentation offload, and every other shape keeps one system call
/// per datagram. The count reports accepted datagrams, not bytes.
pub(super) fn send_batch_raw(
  sock: &WinSock,
  raw: SOCKET,
  uso: Option<WsaSendMsgFn>,
  pkt_li: &[IoSliceRaw],
  addr_li: &[SocketAddr],
) -> Option<IoResult<usize>> {
  let broadcast = addr_li.len() == 1;
  let cnt = match batch_send_cnt(pkt_li.len(), addr_li.len(), BATCH_MAX) {
    Ok(cnt) => cnt,
    Err(err) => return Some(Err(err)),
  };
  if cnt == 0 {
    return Some(Ok(0));
  }
  let first = SockAddrBuf::from_addr(addr_li[0]);
  let mut sent = 0usize;
  if let Some(fun) = uso
    && cnt > 1
  {
    let seg = pkt_li[0].len;
    let same_addr = broadcast || addr_li[..cnt].iter().all(|addr| *addr == addr_li[0]);
    // One coalesced message may not carry more segments the IP/UDP payload
    // budget allows, so the whole batch is only coalesced when it fits.
    let seg_cap = gso_seg_cnt(seg, max_gso_payload(addr_li[0]), GSO_MAX_SEG_CNT);
    if seg != 0 && same_addr && cnt <= seg_cap && pkt_li[1..cnt].iter().all(|pkt| pkt.len == seg) {
      match send_uso_raw(sock, fun, raw, &pkt_li[..cnt], &first, seg) {
        // Segmentation offload accepts whole datagrams, so the byte count is a
        // multiple of the segment size.
        Some(Ok(byte_cnt)) => sent = (byte_cnt / seg).min(cnt),
        Some(Err(err)) => return Some(Err(err)),
        // A provider that rejects the offload and a full send buffer both mean
        // nothing was sent, so the plain loop below reports the outcome exactly
        // like one plain send and `None` stays reserved for a would-block.
        None => {}
      }
    }
  }
  if sent == cnt {
    return Some(Ok(cnt));
  }
  for (slot, pkt) in pkt_li.iter().enumerate().take(cnt).skip(sent) {
    let owned;
    let sa = if broadcast {
      &first
    } else {
      owned = SockAddrBuf::from_addr(addr_li[slot]);
      &owned
    };
    match send_to_raw(raw, pkt.ptr, pkt.len, sa) {
      Some(Ok(_)) => sent += 1,
      Some(Err(err)) => {
        return if sent == 0 {
          Some(Err(err))
        } else {
          Some(Ok(sent))
        };
      }
      None => return if sent == 0 { None } else { Some(Ok(sent)) },
    }
  }
  Some(Ok(sent))
}
