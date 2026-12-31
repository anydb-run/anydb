//! Send-side segmentation offload and its per-datagram fallback.

use std::{future::Future, io, net::SocketAddr};

use hio_trait::{
  BufResult, IoBuf, IoError, IoResult, TXT_SEG_ZERO, batch_byte_cnt, check_gso_seg_cnt,
  gso_fit_cnt, gso_window, max_gso_payload,
};
use windows_sys::Win32::Networking::WinSock::WSABUF;

/// Message returned when a datagram send accepts no byte at all.
const TXT_ZERO_PROGRESS: &str = "the kernel accepted no datagram";

use super::super::{
  batch::{BATCH_MAX, GSO_MAX_SEG_CNT, MsgReq, send_msg_once},
  offload::is_gso_err,
  ov::{WindowRange, send_msg_window, send_window},
};
use crate::{
  iocp::WinDriver,
  net::{SockAddrBuf, WinSock, sock_target},
};

impl WinDriver {
  /// Sends `seg_li` as separate datagrams after segmentation offload failed.
  ///
  /// The kernel's accepted datagram count is converted back to the payload byte
  /// count the caller of [`hio_trait::UdpDriver::try_send_gso`] expects.
  pub(super) fn gso_batch_fallback(
    &self,
    sock: &WinSock,
    seg_li: &[&[u8]],
    addr: SocketAddr,
  ) -> Option<IoResult<usize>> {
    match self.try_send_dgram_batch(sock, seg_li, &[addr]) {
      Some(Ok(cnt)) => Some(Ok(batch_byte_cnt(seg_li, cnt))),
      other => other,
    }
  }

  pub(super) fn send_dgram_gso<'a, B: IoBuf>(
    &'a self,
    sock: &'a WinSock,
    buf: B,
    addr: SocketAddr,
    seg_size: u16,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let target = sock_target(self, sock);
    async move {
      let raw = match target {
        Ok(raw) => raw,
        Err(err) => return (Err(err), buf),
      };
      if seg_size == 0 {
        return (Err(IoError::invalid_input(TXT_SEG_ZERO)), buf);
      }
      let total_len = buf.buf_len();
      let seg = usize::from(seg_size);
      if total_len <= seg {
        // A single segment travels as one plain datagram, offload or not.
        return send_window(
          self,
          sock,
          raw,
          buf,
          WindowRange {
            addr,
            off: 0,
            len: total_len,
            seg: None,
          },
        )
        .await;
      }
      let fun = match self.send_msg_fn(sock, raw) {
        Ok(fun) => fun,
        Err(err) => return (Err(err), buf),
      };
      let mut gso_on = fun.is_some();
      let max_payload = max_gso_payload(addr);
      let mut cur = buf;
      let mut off = 0usize;
      let mut total = 0usize;
      while off < total_len {
        let window = if gso_on {
          // One coalesced packet cannot exceed the IP/UDP payload budget.
          gso_window(seg, max_payload, GSO_MAX_SEG_CNT)
        } else {
          seg
        };
        let chunk = (total_len - off).min(window);
        let coalesced = if gso_on && chunk > seg { fun } else { None };
        let range = WindowRange {
          addr,
          off,
          len: chunk,
          seg: coalesced.map(|_| seg_size),
        };
        let (res, back) = match coalesced {
          Some(fun) => send_msg_window(self, sock, raw, fun, cur, range).await,
          None => send_window(self, sock, raw, cur, range).await,
        };
        cur = back;
        match res {
          Ok(0) => {
            return (
              Err(IoError::from(io::Error::new(
                io::ErrorKind::WriteZero,
                TXT_ZERO_PROGRESS,
              ))),
              cur,
            );
          }
          Ok(n) => {
            // Resume from the accepted prefix so a short send never skips the
            // unsent suffix of its window.
            let n = n.min(chunk);
            total += n;
            off += n;
          }
          // The provider rejected the offload, so the whole socket stops
          // trying it and the rest of the buffer is retried as one datagram
          // per segment.
          Err(err) if gso_on && is_gso_err(&err) => {
            sock.set_cached_uso(false);
            gso_on = false;
          }
          Err(err) => return (Err(err), cur),
        }
      }
      (Ok(total), cur)
    }
  }

  pub(super) fn try_send_dgram_gso(
    &self,
    sock: &WinSock,
    seg_li: &[&[u8]],
    addr: SocketAddr,
    seg_size: u16,
  ) -> Option<IoResult<usize>> {
    let raw = match sock_target(self, sock) {
      Ok(raw) => raw,
      Err(err) => return Some(Err(err)),
    };
    if seg_li.is_empty() {
      return Some(Ok(0));
    }
    if seg_size == 0 {
      return Some(Err(IoError::invalid_input(TXT_SEG_ZERO)));
    }
    // A table wider than one syscall cannot be split transparently: the caller
    // would never learn that the tail stayed behind, so the shape is rejected.
    if let Err(err) = check_gso_seg_cnt(seg_li.len()) {
      return Some(Err(err));
    }
    let fun = match self.send_msg_fn(sock, raw) {
      Ok(fun) => fun,
      Err(err) => return Some(Err(err)),
    };
    let Some(fun) = fun else {
      return self.gso_batch_fallback(sock, seg_li, addr);
    };
    // One `WSASendMsg` may not exceed the IP/UDP payload budget, so only the
    // longest fitting prefix of the batch is coalesced; a single oversized
    // segment still travels alone through the plain datagram path.
    let max_payload = max_gso_payload(addr);
    let cnt = gso_fit_cnt(seg_li, max_payload);
    if cnt == 1 {
      return self.try_send_dgram_to(sock, seg_li[0], addr);
    }
    let mut iov_li = [WSABUF::default(); BATCH_MAX];
    for (iov, seg) in iov_li.iter_mut().zip(seg_li).take(cnt) {
      iov.len = seg.len().min(u32::MAX as usize) as u32;
      iov.buf = seg.as_ptr().cast_mut();
    }
    let sa = SockAddrBuf::from_addr(addr);
    match send_msg_once(
      sock,
      fun,
      raw,
      MsgReq {
        iov: iov_li.as_mut_ptr(),
        cnt: cnt as u32,
        sa: &sa,
        seg: u32::from(seg_size),
      },
    ) {
      Some(Ok(0)) => self.gso_batch_fallback(sock, seg_li, addr),
      other => other,
    }
  }
}
