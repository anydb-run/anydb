//! Asynchronous UDP driver surface on top of the `io_uring` loop.
//!
//! Binding, connecting and option changes run as direct socket calls, while a
//! datagram send falls back to one entry per segment when segmentation offload
//! is rejected. The socket handle keeps the descriptor and fixed-table index
//! that every call resolves through.

use std::{
  future::Future, marker::PhantomData, mem::MaybeUninit, net::SocketAddr, os::fd::AsRawFd,
};

use hio_posix::{
  MAX_RW_LEN,
  err::{last_os_err, retry_eintr_size, would_block},
  net::{SockAddrBuf, is_dont_frag, set_sock_tos, set_sock_ttl, sock_name},
  net_ext::BATCH_MAX,
  udp::set_gro as posix_set_gro,
};
use hio_trait::{
  BatchMutRawGuard, BatchRawGuard, BufResult, IoBuf, IoBufMut, IoResult, IoSliceMutRaw, IoSliceRaw,
  NetDriver, UdpBatch, UdpBatchMut, UdpDriver, UdpPktMeta, batch_recv_cnt, batch_send_cnt,
  check_udp_batch_cap, check_udp_cap, udp_empty_cap_err,
};

use super::{
  batch::{RecvBatchFirstOp, SendBatchFirstOp, recv_batch_raw, send_batch_raw},
  guard::{BatchRecvTable, BatchSendTable},
  op::{Meta, Plain, RecvMsgOp, SendMsgOp},
  *,
};
use crate::{
  cancel::OpFuture,
  net::{RecvOp, SendOp, UringBufPool, UringManagedBuf, UringSock},
  uring::UringDriver,
};

mod gso;

impl UdpDriver for UringDriver {
  fn udp_bind(&self, sock: &UringSock, addr: SocketAddr) -> IoResult<()> {
    let (fd, _) = self.sock_target(sock)?;
    let sa = SockAddrBuf::from_addr_for(addr, sock.is_dual_stack_v6());
    // SAFETY: `sa` owns the address bytes and reports their exact length, and
    // `fd` is a live socket descriptor this loop owns.
    let res = unsafe { libc::bind(fd, sa.as_ptr(), sa.addr_len()) };
    if res < 0 { Err(last_os_err()) } else { Ok(()) }
  }

  fn udp_connect(&self, sock: &UringSock, addr: SocketAddr) -> IoResult<()> {
    let (fd, _) = self.sock_target(sock)?;
    let sa = SockAddrBuf::from_addr_for(addr, sock.is_dual_stack_v6());
    // SAFETY: `sa` owns the address bytes and reports their exact length, and
    // `fd` is a live socket descriptor this loop owns.
    let res = unsafe { libc::connect(fd, sa.as_ptr(), sa.addr_len()) };
    if res < 0 { Err(last_os_err()) } else { Ok(()) }
  }

  fn udp_local_addr(&self, sock: &UringSock) -> IoResult<SocketAddr> {
    let (fd, _) = self.sock_target(sock)?;
    sock_name(fd, libc::getsockname)
  }

  fn set_gro(&self, sock: &UringSock, enabled: bool) -> IoResult<()> {
    let (fd, _) = self.sock_target(sock)?;
    posix_set_gro(fd, enabled)
  }

  /// Delegates the probe and its sticky states to the shared datagram helper.
  ///
  /// Both backends answer from the same cache, so a socket whose probe landed
  /// but whose reset was refused reports the probe segment instead of a domain
  /// maximum that would split every later plain send.
  fn gso_max_seg(&self, sock: &UringSock) -> u16 {
    let Ok((fd, _)) = self.sock_target(sock) else {
      return 1;
    };
    sock.gso_aux().gso_max_seg(fd, sock.domain())
  }

  fn set_tos_ecn(&self, sock: &UringSock, tos: u8) -> IoResult<()> {
    let (fd, _) = self.sock_target(sock)?;
    set_sock_tos(fd, sock.domain(), tos)
  }

  fn set_ttl(&self, sock: &UringSock, ttl: u32) -> IoResult<()> {
    let (fd, _) = self.sock_target(sock)?;
    set_sock_ttl(fd, sock.domain(), ttl)
  }

  fn dont_frag_ok(&self, sock: &UringSock) -> bool {
    self
      .sock_target(sock)
      .is_ok_and(|(fd, _)| is_dont_frag(fd, sock.domain()))
  }

  fn udp_recv_from<'a, B: IoBufMut>(
    &'a self,
    sock: &'a UringSock,
    buf: B,
  ) -> impl Future<Output = BufResult<(usize, SocketAddr), B>> + use<'a, B> {
    let target = self.sock_target_slot(sock);
    async move {
      let (fd_slot, raw_fd, fixed_idx) = match target {
        Ok(target) => target,
        Err(err) => return (Err(err), buf),
      };
      // A zero-length receive would consume a datagram the caller never reads.
      if buf.buf_cap() == 0 {
        return (Err(udp_empty_cap_err()), buf);
      }
      OpFuture::new(
        &self.inner,
        RecvMsgOp::<_, Plain> {
          fd_slot,
          raw_fd,
          fixed_idx,
          buf,
          mode: PhantomData,
        },
      )
      .await
    }
  }

  fn udp_recv_connected<'a, B: IoBufMut>(
    &'a self,
    sock: &'a UringSock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let target = self.sock_target_slot(sock);
    async move {
      let (fd_slot, raw_fd, fixed_idx) = match target {
        Ok(target) => target,
        Err(err) => return (Err(err), buf),
      };
      // A zero-length receive would consume a datagram the caller never reads.
      if buf.buf_cap() == 0 {
        return (Err(udp_empty_cap_err()), buf);
      }
      // A connected datagram socket has already filtered every sender that is
      // not the peer, so `IORING_OP_RECV` skips the `msghdr` and its address.
      OpFuture::new(
        &self.inner,
        RecvOp {
          fd_slot,
          raw_fd,
          fixed_idx,
          buf,
        },
      )
      .await
    }
  }

  fn udp_recv_meta_from<'a, B: IoBufMut>(
    &'a self,
    sock: &'a UringSock,
    buf: B,
  ) -> impl Future<Output = BufResult<UdpPktMeta, B>> + use<'a, B> {
    let target = self.sock_target_slot(sock);
    async move {
      let (fd_slot, raw_fd, fixed_idx) = match target {
        Ok(target) => target,
        Err(err) => return (Err(err), buf),
      };
      // A zero-length receive would consume a datagram the caller never reads.
      if buf.buf_cap() == 0 {
        return (Err(udp_empty_cap_err()), buf);
      }
      OpFuture::new(
        &self.inner,
        RecvMsgOp::<_, Meta> {
          fd_slot,
          raw_fd,
          fixed_idx,
          buf,
          mode: PhantomData,
        },
      )
      .await
    }
  }

  async fn udp_recv_managed_from<'a>(
    &'a self,
    sock: &'a UringSock,
    pool: &'a UringBufPool,
  ) -> IoResult<(UdpPktMeta, UringManagedBuf)> {
    // The multishot entry needs the provided buffer ring that the managed pool
    // owns; a pool without one, or a kernel that rejected it, keeps the
    // single-shot managed receive.
    #[cfg(feature = "tcp")]
    {
      if let Some(res) = udp_recvmsg_managed(self, sock, pool).await {
        return res;
      }
    }
    let buf = self.buf_acquire(pool)?;
    let (res, buf) = self.udp_recv_meta_from(sock, buf).await;
    res.map(|meta| (meta, buf))
  }

  fn udp_send_to<'a, B: IoBuf>(
    &'a self,
    sock: &'a UringSock,
    buf: B,
    addr: SocketAddr,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let target = self.sock_target_slot(sock);
    let mapped = SockAddrBuf::map_addr_for(addr, sock.is_dual_stack_v6());
    async move {
      let (fd_slot, raw_fd, fixed_idx) = match target {
        Ok(target) => target,
        Err(err) => return (Err(err), buf),
      };
      let len = buf.buf_len().min(MAX_RW_LEN);
      OpFuture::new(
        &self.inner,
        SendMsgOp {
          fd_slot,
          raw_fd,
          fixed_idx,
          buf,
          addr: Some(mapped),
          off: 0,
          len,
          seg: None,
        },
      )
      .await
    }
  }

  fn udp_send_connected<'a, B: IoBuf>(
    &'a self,
    sock: &'a UringSock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let target = self.sock_target_slot(sock);
    async move {
      let (fd_slot, raw_fd, fixed_idx) = match target {
        Ok(target) => target,
        Err(err) => return (Err(err), buf),
      };
      // Use direct `IORING_OP_SEND` so connected datagrams skip `MsgSlotGuard` TLS borrow and `msghdr` setup.
      OpFuture::new(
        &self.inner,
        SendOp {
          fd_slot,
          raw_fd,
          fixed_idx,
          buf,
        },
      )
      .await
    }
  }

  fn try_send_connected(&self, sock: &UringSock, buf: &[u8]) -> Option<IoResult<usize>> {
    let (fd, _) = match self.sock_target(sock) {
      Ok(target) => target,
      Err(err) => return Some(Err(err)),
    };
    match retry_eintr_size(|| {
      // SAFETY: `buf` owns its readable range and the socket is already fixed
      // to a peer, so no address buffer is needed.
      unsafe {
        libc::send(
          fd,
          buf.as_ptr().cast(),
          buf.len(),
          libc::MSG_DONTWAIT | libc::MSG_NOSIGNAL,
        )
      }
    }) {
      Ok(n) => Some(Ok(n)),
      Err(err) if would_block(&err) => None,
      Err(err) => Some(Err(err)),
    }
  }

  fn udp_recv_batch<'a, B: UdpBatchMut>(
    &'a self,
    sock: &'a UringSock,
    batch: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let target = self.sock_target_rc(sock);
    async move {
      let (fd, fixed_idx) = match target {
        Ok(target) => target,
        Err(err) => return (Err(err), batch),
      };
      let want = batch.batch_len().min(BATCH_MAX);
      if want == 0 {
        return (Ok(0), batch);
      }
      // The table comes from the core's pool, so a steady-state batch pays no
      // allocation; the guard returns them once the call is done.
      let mut table = BatchRecvTable::new(want);
      let (raw, cnt) = batch.into_raw_mut_batch(&mut table.slice_li);
      // SAFETY: `raw` is the token of the matching `into_raw_mut_batch` call and is un-restored.
      let guard = unsafe { BatchMutRawGuard::new(raw) };
      if cnt == 0 {
        // SAFETY: `guard` owns the only token produced by the decomposition.
        let batch = unsafe { guard.into_batch() };
        return (Ok(0), batch);
      }
      // One empty slot would consume a datagram without delivering it, so the
      // whole batch is refused before the first system call.
      if let Err(err) = check_udp_batch_cap(table.slice_li[..cnt].iter().map(|slot| slot.len)) {
        // SAFETY: `guard` owns the only token produced by the decomposition.
        let batch = unsafe { guard.into_batch() };
        return (Err(err), batch);
      }
      // The burst is often already queued, so one non-blocking call avoids a
      // trip through the ring entirely.
      match recv_batch_raw(
        fd.as_raw_fd(),
        &mut table.slice_li[..cnt],
        &mut table.meta_li[..cnt],
      ) {
        Some(Ok(n)) => {
          // SAFETY: `guard` owns the only token produced by the decomposition.
          let mut batch = unsafe { guard.into_batch() };
          // SAFETY: `n` datagrams were written into the first `n` slots, and
          // their reported lengths cannot exceed the capacities offered.
          unsafe { batch.set_batch_len(&table.meta_li[..n]) };
          return (Ok(n), batch);
        }
        Some(Err(err)) => {
          // SAFETY: `guard` owns the only token produced by the decomposition.
          let batch = unsafe { guard.into_batch() };
          return (Err(err), batch);
        }
        None => {}
      }
      let first = RecvBatchFirstOp {
        fd: fd.clone(),
        fixed_idx,
        guard,
        ptr: table.slice_li[0].ptr,
        len: table.slice_li[0].len,
      };
      let (res, guard) = OpFuture::new(&self.inner, first).await;
      match res {
        Ok((_, meta)) => {
          table.meta_li[0] = meta;
          let mut total = 1;
          if cnt > 1 {
            // The burst is drained opportunistically; a would-block here only
            // ends the drain and leaves the first datagram counted. The drain
            // runs before the batch reclaims unique ownership, so no raw slot
            // pointer is written once `from_raw_mut_batch` rebuilt the slots.
            if let Some(Ok(extra)) = recv_batch_raw(
              fd.as_raw_fd(),
              &mut table.slice_li[1..cnt],
              &mut table.meta_li[1..cnt],
            ) {
              total += extra;
            }
          }
          // SAFETY: `guard` owns the only token produced by the decomposition,
          // and it has not been restored yet.
          let mut batch = unsafe { guard.into_batch() };
          // SAFETY: the first slot holds the datagram the completion reported
          // and the drain filled `total - 1` more with their own lengths.
          unsafe { batch.set_batch_len(&table.meta_li[..total]) };
          (Ok(total), batch)
        }
        Err(err) => {
          // SAFETY: `guard` owns the only token produced by the decomposition.
          let batch = unsafe { guard.into_batch() };
          (Err(err), batch)
        }
      }
    }
  }

  fn udp_send_batch<'a, B: UdpBatch>(
    &'a self,
    sock: &'a UringSock,
    batch: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let target = self.sock_target_rc(sock);
    let dual_stack_v6 = sock.is_dual_stack_v6();
    async move {
      let (fd, fixed_idx) = match target {
        Ok(target) => target,
        Err(err) => return (Err(err), batch),
      };
      let want = batch.batch_len().min(BATCH_MAX);
      if want == 0 {
        return (Ok(0), batch);
      }
      // The table comes from the core's pool, so a steady-state batch pays no
      // allocation; the guard returns them once the call is done.
      let mut table = BatchSendTable::new(want);
      let (raw, cnt) = batch.into_raw_batch(&mut table.slice_li, &mut table.addr_li);
      // SAFETY: `raw` is the token of the matching `into_raw_batch` call and is un-restored.
      let guard = unsafe { BatchRawGuard::new(raw) };
      if cnt == 0 {
        // SAFETY: `guard` owns the only token produced by the decomposition.
        let batch = unsafe { guard.into_batch() };
        return (Ok(0), batch);
      }
      if let Some(res) = send_batch_raw(
        fd.as_raw_fd(),
        &table.slice_li[..cnt],
        &table.addr_li[..cnt],
        dual_stack_v6,
      ) {
        // SAFETY: `guard` owns the only token produced by the decomposition.
        let batch = unsafe { guard.into_batch() };
        return (res, batch);
      }
      let first = SendBatchFirstOp {
        fd: fd.clone(),
        fixed_idx,
        guard,
        pkt: table.slice_li[0],
        addr: SockAddrBuf::map_addr_for(table.addr_li[0], dual_stack_v6),
      };
      let (res, guard) = OpFuture::new(&self.inner, first).await;
      match res {
        Ok(_) => {
          let mut total = 1;
          if cnt > 1 {
            // A would-block here only ends the opportunistic drain; the first
            // datagram already counted as accepted. The drain runs before the
            // batch reclaims unique ownership, so no raw packet pointer is read
            // once `from_raw_batch` rebuilt the payloads.
            if let Some(Ok(extra)) = send_batch_raw(
              fd.as_raw_fd(),
              &table.slice_li[1..cnt],
              &table.addr_li[1..cnt],
              dual_stack_v6,
            ) {
              total += extra;
            }
          }
          // SAFETY: `guard` owns the only token produced by the decomposition,
          // and it has not been restored yet.
          let batch = unsafe { guard.into_batch() };
          (Ok(total), batch)
        }
        Err(err) => {
          // SAFETY: `guard` owns the only token produced by the decomposition.
          let batch = unsafe { guard.into_batch() };
          (Err(err), batch)
        }
      }
    }
  }

  fn udp_send_gso<'a, B: IoBuf>(
    &'a self,
    sock: &'a UringSock,
    buf: B,
    addr: SocketAddr,
    seg_size: u16,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    self.send_gso(sock, buf, addr, seg_size)
  }

  fn try_recv_from(
    &self,
    sock: &UringSock,
    buf: &mut [u8],
  ) -> Option<IoResult<(usize, SocketAddr)>> {
    let (fd, _) = match self.sock_target(sock) {
      Ok(target) => target,
      Err(err) => return Some(Err(err)),
    };
    // A zero-length receive would consume a datagram the caller never reads.
    if let Err(err) = check_udp_cap(buf.len()) {
      return Some(Err(err));
    }
    let mut sa = SockAddrBuf::uninit();
    match retry_eintr_size(|| {
      // SAFETY: `buf` owns its writable range and `sa` owns one address buffer
      // that reports its capacity, so the kernel writes at most that much.
      unsafe {
        libc::recvfrom(
          fd,
          buf.as_mut_ptr().cast(),
          buf.len(),
          libc::MSG_DONTWAIT,
          sa.as_mut_ptr(),
          sa.len_mut(),
        )
      }
    }) {
      Ok(n) => Some(sa.to_addr().map(|addr| (n, addr))),
      Err(err) if would_block(&err) => None,
      Err(err) => Some(Err(err)),
    }
  }

  fn try_recv_connected(&self, sock: &UringSock, buf: &mut [u8]) -> Option<IoResult<usize>> {
    let (fd, _) = match self.sock_target(sock) {
      Ok(target) => target,
      Err(err) => return Some(Err(err)),
    };
    // A zero-length receive would consume a datagram the caller never reads.
    if let Err(err) = check_udp_cap(buf.len()) {
      return Some(Err(err));
    }
    match retry_eintr_size(|| {
      // SAFETY: `buf` owns its writable range and the socket is already fixed
      // to a peer, so no address buffer is needed.
      unsafe { libc::recv(fd, buf.as_mut_ptr().cast(), buf.len(), libc::MSG_DONTWAIT) }
    }) {
      Ok(n) => Some(Ok(n)),
      Err(err) if would_block(&err) => None,
      Err(err) => Some(Err(err)),
    }
  }

  fn try_send_to(&self, sock: &UringSock, buf: &[u8], addr: SocketAddr) -> Option<IoResult<usize>> {
    let (fd, _) = match self.sock_target(sock) {
      Ok(target) => target,
      Err(err) => return Some(Err(err)),
    };
    let sa = SockAddrBuf::from_addr_for(addr, sock.is_dual_stack_v6());
    match retry_eintr_size(|| {
      // SAFETY: `buf` owns its readable range and `sa` owns the destination
      // bytes with their exact length.
      unsafe {
        libc::sendto(
          fd,
          buf.as_ptr().cast(),
          buf.len(),
          libc::MSG_DONTWAIT | libc::MSG_NOSIGNAL,
          sa.as_ptr(),
          sa.addr_len(),
        )
      }
    }) {
      Ok(n) => Some(Ok(n)),
      Err(err) if would_block(&err) => None,
      Err(err) => Some(Err(err)),
    }
  }

  fn try_recv_batch(
    &self,
    sock: &UringSock,
    buf_li: &mut [&mut [u8]],
    meta_li: &mut [UdpPktMeta],
  ) -> Option<IoResult<usize>> {
    let (fd, _) = match self.sock_target(sock) {
      Ok(target) => target,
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
    // Only the used prefix of the stack table is initialized.
    let mut slice_buf = [const { MaybeUninit::<IoSliceMutRaw>::uninit() }; BATCH_MAX];
    for (slot, buf) in slice_buf[..cnt].iter_mut().zip(buf_li.iter_mut()) {
      slot.write(IoSliceMutRaw {
        ptr: buf.as_mut_ptr(),
        len: buf.len(),
      });
    }
    // SAFETY: the first `cnt` slots were just initialized.
    let slice_li = unsafe { init_prefix(&mut slice_buf, cnt) };
    recv_batch_raw(fd.as_raw_fd(), slice_li, &mut meta_li[..cnt])
  }

  fn try_send_batch(
    &self,
    sock: &UringSock,
    pkt_li: &[&[u8]],
    addr_li: &[SocketAddr],
  ) -> Option<IoResult<usize>> {
    let (fd, _) = match self.sock_target(sock) {
      Ok(target) => target,
      Err(err) => return Some(Err(err)),
    };
    // Packets without any destination would silently disappear, so the queue
    // shape is rejected instead of reporting a bogus zero-send.
    let cnt = match batch_send_cnt(pkt_li.len(), addr_li.len(), BATCH_MAX) {
      Ok(cnt) => cnt,
      Err(err) => return Some(Err(err)),
    };
    // Only the used prefix of the stack table is initialized.
    let mut slice_buf = [const { MaybeUninit::<IoSliceRaw>::uninit() }; BATCH_MAX];
    for (slot, pkt) in slice_buf[..cnt].iter_mut().zip(pkt_li) {
      slot.write(IoSliceRaw {
        ptr: pkt.as_ptr(),
        len: pkt.len(),
      });
    }
    // SAFETY: the first `cnt` slots were just initialized.
    let slice_li = unsafe { init_prefix(&mut slice_buf, cnt) };
    send_batch_raw(fd, slice_li, addr_li, sock.is_dual_stack_v6())
  }

  fn try_send_gso(
    &self,
    sock: &UringSock,
    seg_li: &[&[u8]],
    addr: SocketAddr,
    seg_size: u16,
  ) -> Option<IoResult<usize>> {
    self.try_gso_send(sock, seg_li, addr, seg_size)
  }
}
