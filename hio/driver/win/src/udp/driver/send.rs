//! Asynchronous and non-blocking datagram send paths.

use std::{future::Future, net::SocketAddr};

use hio_trait::{BatchRawGuard, BufResult, IoBuf, IoResult, IoSliceRaw, UdpBatch};

use super::super::{
  batch::{BATCH_MAX, META_ZERO, send_batch_raw, send_to_raw},
  ov::{SendWindow, send_connected_overlapped, send_connected_raw, send_overlapped},
};
use crate::{
  iocp::WinDriver,
  net::{SockAddrBuf, WinSock, sock_target},
  raw_guard::{IoBufOwner, guard_new, guard_restore},
};

impl WinDriver {
  pub(super) fn send_dgram_to<'a, B: IoBuf>(
    &'a self,
    sock: &'a WinSock,
    buf: B,
    addr: SocketAddr,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let target = sock_target(self, sock);
    async move {
      let raw = match target {
        Ok(raw) => raw,
        Err(err) => return (Err(err), buf),
      };
      let len = buf.buf_len().min(u32::MAX as usize) as u32;
      let (raw_buf, ptr, _len) = buf.into_raw();
      let guard = guard_new::<IoBufOwner<B>>(raw_buf);
      let sa = SockAddrBuf::from_addr(addr);
      if let Some(res) = send_to_raw(raw, ptr, len as usize, &sa) {
        return (res, guard_restore::<IoBufOwner<B>>(guard));
      }
      // A zero-length buffer still sends one empty datagram, which UDP allows,
      // so an empty payload is never skipped here.
      let win = SendWindow {
        addr,
        ptr,
        len,
        seg: None,
      };
      let (res, owner) = send_overlapped(self, sock, raw, win, guard).await;
      (res, guard_restore::<IoBufOwner<B>>(owner))
    }
  }

  pub(super) fn send_dgram_connected<'a, B: IoBuf>(
    &'a self,
    sock: &'a WinSock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let target = sock_target(self, sock);
    async move {
      let raw = match target {
        Ok(raw) => raw,
        Err(err) => return (Err(err), buf),
      };
      let len = buf.buf_len().min(u32::MAX as usize) as u32;
      let (raw_buf, ptr, _len) = buf.into_raw();
      let guard = guard_new::<IoBufOwner<B>>(raw_buf);
      if let Some(res) = send_connected_raw(raw, ptr, len as usize) {
        return (res, guard_restore::<IoBufOwner<B>>(guard));
      }
      let (res, owner) = send_connected_overlapped(self, sock, raw, ptr, len, guard).await;
      (res, guard_restore::<IoBufOwner<B>>(owner))
    }
  }

  pub(super) fn try_send_dgram_connected(
    &self,
    sock: &WinSock,
    buf: &[u8],
  ) -> Option<IoResult<usize>> {
    let raw = match sock_target(self, sock) {
      Ok(raw) => raw,
      Err(err) => return Some(Err(err)),
    };
    send_connected_raw(raw, buf.as_ptr(), buf.len())
  }

  pub(super) fn send_dgram_batch<'a, B: UdpBatch>(
    &'a self,
    sock: &'a WinSock,
    batch: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let target = sock_target(self, sock);
    async move {
      let raw = match target {
        Ok(raw) => raw,
        Err(err) => return (Err(err), batch),
      };
      let want = batch.batch_len().min(BATCH_MAX);
      if want == 0 {
        return (Ok(0), batch);
      }
      let mut slice_li = [IoSliceRaw::EMPTY; BATCH_MAX];
      let mut addr_li = [META_ZERO.addr; BATCH_MAX];
      let (raw_token, cnt) = batch.into_raw_batch(&mut slice_li[..want], &mut addr_li[..want]);
      // SAFETY: `raw_token` is the token of the matching `into_raw_batch` call and is un-restored.
      let guard = unsafe { BatchRawGuard::<B>::new(raw_token) };
      if cnt == 0 {
        // SAFETY: `guard` owns the only token produced by the decomposition.
        return (Ok(0), unsafe { guard.into_batch() });
      }
      let uso = match self.send_msg_fn(sock, raw) {
        Ok(uso) => uso,
        // SAFETY: `guard` owns the only token produced by the decomposition.
        Err(err) => return (Err(err), unsafe { guard.into_batch() }),
      };
      if let Some(res) = send_batch_raw(sock, raw, uso, &slice_li[..cnt], &addr_li[..cnt]) {
        // SAFETY: `guard` owns the only token produced by the decomposition.
        let batch = unsafe { guard.into_batch() };
        return (res, batch);
      }
      let win = SendWindow {
        addr: addr_li[0],
        ptr: slice_li[0].ptr,
        len: slice_li[0].len.min(u32::MAX as usize) as u32,
        seg: None,
      };
      let (res, owner) = send_overlapped(self, sock, raw, win, guard).await;
      match res {
        Ok(_) => {
          let mut total = 1usize;
          if cnt > 1 {
            // A would-block here only ends the opportunistic drain; the first
            // datagram already counted as accepted. The drain runs before the
            // batch reclaims unique ownership, so no raw packet pointer is read
            // once `from_raw_batch` rebuilt the payloads.
            let uso_drain = if sock.cached_uso() == Some(false) {
              None
            } else {
              uso
            };
            if let Some(Ok(extra)) =
              send_batch_raw(sock, raw, uso_drain, &slice_li[1..cnt], &addr_li[1..cnt])
            {
              total += extra;
            }
          }
          // SAFETY: `owner` owns the only token produced by the decomposition,
          // and it has not been restored yet.
          let batch = unsafe { owner.into_batch() };
          (Ok(total), batch)
        }
        Err(err) => {
          // SAFETY: `owner` owns the only token produced by the decomposition.
          let batch = unsafe { owner.into_batch() };
          (Err(err), batch)
        }
      }
    }
  }

  pub(super) fn try_send_dgram_to(
    &self,
    sock: &WinSock,
    buf: &[u8],
    addr: SocketAddr,
  ) -> Option<IoResult<usize>> {
    let raw = match sock_target(self, sock) {
      Ok(raw) => raw,
      Err(err) => return Some(Err(err)),
    };
    let sa = SockAddrBuf::from_addr(addr);
    send_to_raw(raw, buf.as_ptr(), buf.len(), &sa)
  }

  pub(super) fn try_send_dgram_batch(
    &self,
    sock: &WinSock,
    pkt_li: &[&[u8]],
    addr_li: &[SocketAddr],
  ) -> Option<IoResult<usize>> {
    let raw = match sock_target(self, sock) {
      Ok(raw) => raw,
      Err(err) => return Some(Err(err)),
    };
    if pkt_li.is_empty() {
      return Some(Ok(0));
    }
    let cnt = pkt_li.len().min(BATCH_MAX);
    let mut slice_li = [IoSliceRaw::EMPTY; BATCH_MAX];
    for (slot, pkt) in slice_li.iter_mut().zip(pkt_li).take(cnt) {
      *slot = IoSliceRaw {
        ptr: pkt.as_ptr(),
        len: pkt.len(),
      };
    }
    let uso = match self.send_msg_fn(sock, raw) {
      Ok(uso) => uso,
      Err(err) => return Some(Err(err)),
    };
    send_batch_raw(sock, raw, uso, &slice_li[..cnt], addr_li)
  }
}
