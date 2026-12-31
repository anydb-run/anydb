//! Asynchronous and non-blocking datagram receive paths.

use std::{future::Future, net::SocketAddr};

use hio_trait::{
  BatchMutRawGuard, BufResult, IoBufMut, IoResult, IoSliceMutRaw, UdpBatchMut, UdpPktMeta,
  batch_recv_cnt, check_udp_batch_cap, check_udp_cap, udp_empty_cap_err,
};
use windows_sys::Win32::Networking::WinSock::SOCKET;

use super::super::{
  batch::{BATCH_MAX, META_ZERO, recv_batch_raw, recv_connected_raw, recv_from_raw, recv_slot_raw},
  ov::{recv_connected_overlapped, recv_from_overlapped, recv_overlapped},
};
use crate::{
  iocp::WinDriver,
  net::{WinSock, sock_target},
  raw_guard::{IoBufOwner, RawGuard, guard_new, guard_restore},
};

/// Length a completed datagram receive reports to its caller.
trait RecvPayload {
  /// Payload length, used once to publish the initialized prefix.
  fn payload_len(&self) -> usize;
}

impl RecvPayload for usize {
  #[inline]
  fn payload_len(&self) -> usize {
    *self
  }
}

impl RecvPayload for (usize, SocketAddr) {
  #[inline]
  fn payload_len(&self) -> usize {
    self.0
  }
}

impl RecvPayload for UdpPktMeta {
  #[inline]
  fn payload_len(&self) -> usize {
    self.len
  }
}

/// One guarded receive: target check, capacity check, buffer lend, fast path,
/// overlapped path and the single `set_len` publication.
async fn recv_dgram_guarded<B: IoBufMut, T: RecvPayload>(
  target: IoResult<SOCKET>,
  buf: B,
  fast: impl FnOnce(SOCKET, *mut u8, usize) -> Option<IoResult<T>>,
  slow: impl AsyncFnOnce(SOCKET, (*mut u8, usize), RawGuard<B::Raw>) -> (IoResult<T>, RawGuard<B::Raw>),
) -> BufResult<T, B> {
  let raw = match target {
    Ok(raw) => raw,
    Err(err) => return (Err(err), buf),
  };
  // A zero-length receive would consume a datagram the caller never reads.
  if buf.buf_cap() == 0 {
    return (Err(udp_empty_cap_err()), buf);
  }
  let cap = buf.buf_cap();
  let (raw_buf, ptr, _cap) = buf.into_raw_mut();
  let guard = guard_new::<IoBufOwner<B>>(raw_buf);
  // A queued datagram is the common case, so one non-blocking call avoids the
  // completion port entirely.
  let (res, owner) = match fast(raw, ptr, cap) {
    Some(res) => (res, guard),
    None => slow(raw, (ptr, cap), guard).await,
  };
  let mut buf = guard_restore::<IoBufOwner<B>>(owner);
  match res {
    Ok(res) => {
      // SAFETY: the receive wrote `res.payload_len() <= cap` bytes into `buf`.
      unsafe { buf.set_len(res.payload_len()) };
      (Ok(res), buf)
    }
    Err(err) => (Err(err), buf),
  }
}

/// One non-blocking guarded receive.
fn try_recv_dgram_guarded<T>(
  target: IoResult<SOCKET>,
  buf: &mut [u8],
  raw_fn: impl FnOnce(SOCKET, *mut u8, usize) -> Option<IoResult<T>>,
) -> Option<IoResult<T>> {
  let raw = match target {
    Ok(raw) => raw,
    Err(err) => return Some(Err(err)),
  };
  // A zero-length receive would consume a datagram the caller never reads.
  if let Err(err) = check_udp_cap(buf.len()) {
    return Some(Err(err));
  }
  raw_fn(raw, buf.as_mut_ptr(), buf.len())
}

impl WinDriver {
  pub(super) fn recv_dgram_from<'a, B: IoBufMut>(
    &'a self,
    sock: &'a WinSock,
    buf: B,
  ) -> impl Future<Output = BufResult<(usize, SocketAddr), B>> + use<'a, B> {
    let target = sock_target(self, sock);
    recv_dgram_guarded(target, buf, recv_from_raw, async move |raw, dst, owner| {
      recv_from_overlapped(self, sock, raw, dst, owner).await
    })
  }

  pub(super) fn recv_dgram_connected<'a, B: IoBufMut>(
    &'a self,
    sock: &'a WinSock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let target = sock_target(self, sock);
    recv_dgram_guarded(
      target,
      buf,
      recv_connected_raw,
      async move |raw, dst, owner| recv_connected_overlapped(self, sock, raw, dst, owner).await,
    )
  }

  pub(super) fn recv_dgram_meta<'a, B: IoBufMut>(
    &'a self,
    sock: &'a WinSock,
    buf: B,
  ) -> impl Future<Output = BufResult<UdpPktMeta, B>> + use<'a, B> {
    let target = sock_target(self, sock);
    recv_dgram_guarded(
      target,
      buf,
      // A queued datagram yields its full metadata from one non-blocking call.
      |raw, ptr, cap| match self.recv_msg_fn(sock, raw) {
        Ok(fun) => recv_slot_raw(fun, raw, ptr, cap).map(|res| res.map(|(_len, meta)| meta)),
        Err(err) => Some(Err(err)),
      },
      async move |raw, dst, owner| {
        let fun = match self.recv_msg_fn(sock, raw) {
          Ok(fun) => fun,
          Err(err) => return (Err(err), owner),
        };
        let (res, owner) = recv_overlapped(self, sock, raw, dst, fun, owner).await;
        (res.map(|(_len, meta)| meta), owner)
      },
    )
  }

  pub(super) fn recv_dgram_batch<'a, B: UdpBatchMut>(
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
      let mut slice_li = [IoSliceMutRaw::EMPTY; BATCH_MAX];
      let mut meta_li = [META_ZERO; BATCH_MAX];
      let (raw_token, cnt) = batch.into_raw_mut_batch(&mut slice_li[..want]);
      // SAFETY: `raw_token` is the token of the matching `into_raw_mut_batch` call and is un-restored.
      let guard = unsafe { BatchMutRawGuard::<B>::new(raw_token) };
      if cnt == 0 {
        // SAFETY: `guard` owns the only token produced by the decomposition.
        return (Ok(0), unsafe { guard.into_batch() });
      }
      // One empty slot would consume a datagram without delivering it, so the
      // whole batch is refused before the first system call.
      if let Err(err) = check_udp_batch_cap(slice_li[..cnt].iter().map(|slot| slot.len)) {
        // SAFETY: `guard` owns the only token produced by the decomposition.
        return (Err(err), unsafe { guard.into_batch() });
      }
      let fun = match self.recv_msg_fn(sock, raw) {
        Ok(fun) => fun,
        // SAFETY: `guard` owns the only token produced by the decomposition.
        Err(err) => return (Err(err), unsafe { guard.into_batch() }),
      };
      // The burst is often already queued, so one non-blocking pass avoids a
      // trip through the completion port entirely.
      if let Some(res) = recv_batch_raw(raw, fun, &slice_li[..cnt], &mut meta_li[..cnt]) {
        // SAFETY: `guard` owns the only token produced by the decomposition.
        let mut batch = unsafe { guard.into_batch() };
        return match res {
          Ok(n) => {
            // SAFETY: `n` datagrams were written into the first `n` slots, and
            // their reported lengths cannot exceed the capacities offered.
            unsafe { batch.set_batch_len(&meta_li[..n]) };
            (Ok(n), batch)
          }
          Err(err) => (Err(err), batch),
        };
      }
      let (res, owner) = recv_overlapped(
        self,
        sock,
        raw,
        (slice_li[0].ptr, slice_li[0].len),
        fun,
        guard,
      )
      .await;
      match res {
        Ok((_len, meta)) => {
          meta_li[0] = meta;
          let mut total = 1usize;
          if cnt > 1 {
            // A would-block here only ends the opportunistic drain; the first
            // datagram already counted. The drain runs before the batch
            // reclaims unique ownership, so no raw slot pointer is written once
            // `from_raw_mut_batch` rebuilt the slots.
            if let Some(Ok(extra)) =
              recv_batch_raw(raw, fun, &slice_li[1..cnt], &mut meta_li[1..cnt])
            {
              total += extra;
            }
          }
          // SAFETY: `owner` owns the only token produced by the decomposition,
          // and it has not been restored yet.
          let mut batch = unsafe { owner.into_batch() };
          // SAFETY: the first slot holds the datagram the completion reported
          // and the drain filled `total - 1` more with their own lengths.
          unsafe { batch.set_batch_len(&meta_li[..total]) };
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

  pub(super) fn try_recv_dgram_from(
    &self,
    sock: &WinSock,
    buf: &mut [u8],
  ) -> Option<IoResult<(usize, SocketAddr)>> {
    try_recv_dgram_guarded(sock_target(self, sock), buf, recv_from_raw)
  }

  pub(super) fn try_recv_dgram_connected(
    &self,
    sock: &WinSock,
    buf: &mut [u8],
  ) -> Option<IoResult<usize>> {
    try_recv_dgram_guarded(sock_target(self, sock), buf, recv_connected_raw)
  }

  pub(super) fn try_recv_dgram_batch(
    &self,
    sock: &WinSock,
    buf_li: &mut [&mut [u8]],
    meta_li: &mut [UdpPktMeta],
  ) -> Option<IoResult<usize>> {
    let raw = match sock_target(self, sock) {
      Ok(raw) => raw,
      Err(err) => return Some(Err(err)),
    };
    let cnt = batch_recv_cnt(buf_li.len(), meta_li.len(), BATCH_MAX);
    if cnt == 0 {
      return Some(Ok(0));
    }
    // One empty slot would consume a datagram without delivering it, so the
    // whole batch is refused before the first system call.
    if let Err(err) = check_udp_batch_cap(buf_li.iter().take(cnt).map(|buf| buf.len())) {
      return Some(Err(err));
    }
    let fun = match self.recv_msg_fn(sock, raw) {
      Ok(fun) => fun,
      Err(err) => return Some(Err(err)),
    };
    let mut slice_li = [IoSliceMutRaw::EMPTY; BATCH_MAX];
    for (slot, buf) in slice_li.iter_mut().zip(buf_li.iter_mut()).take(cnt) {
      *slot = IoSliceMutRaw {
        ptr: buf.as_mut_ptr(),
        len: buf.len(),
      };
    }
    recv_batch_raw(raw, fun, &slice_li[..cnt], &mut meta_li[..cnt])
  }
}
