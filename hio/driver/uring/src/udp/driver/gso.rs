//! Segmentation-offload sends and their per-datagram fallback.

use std::{
  future::Future,
  io,
  mem::{MaybeUninit, zeroed},
  net::SocketAddr,
};

use hio_posix::{
  MAX_RW_LEN,
  err::{retry_eintr_size, would_block},
  net::SockAddrBuf,
  net_ext::{BATCH_MAX, CTRL_WORD_CNT, is_gso_err, put_seg_cmsg, same_sock_addr, sock_peer},
};
use hio_trait::{
  BufResult, IoBuf, IoError, IoResult, TXT_SEG_ZERO, UdpDriver, batch_byte_cnt, check_gso_seg_cnt,
  gso_fit_cnt, gso_window, max_gso_payload,
};

use crate::{
  cancel::OpFuture,
  net::UringSock,
  udp::{GSO_MAX_SEG_CNT, op::SendMsgOp},
  uring::UringDriver,
};

/// Message returned when a datagram send accepts no byte at all.
const TXT_ZERO_PROGRESS: &str = "the kernel accepted no datagram";

impl UringDriver {
  /// Sends `seg_li` as separate datagrams after segmentation offload failed.
  ///
  /// The kernel's accepted packet count is converted back to the payload byte
  /// count the caller of [`UdpDriver::try_send_gso`] expects.
  fn gso_fallback(
    &self,
    sock: &UringSock,
    seg_li: &[&[u8]],
    addr: SocketAddr,
  ) -> Option<IoResult<usize>> {
    match self.try_send_batch(sock, seg_li, &[addr]) {
      Some(Ok(cnt)) => Some(Ok(batch_byte_cnt(seg_li, cnt))),
      Some(Err(err)) => Some(Err(err)),
      None => None,
    }
  }

  /// Sends `buf` in coalesced segments, resuming from every short transfer.
  pub(super) fn send_gso<'a, B: IoBuf>(
    &'a self,
    sock: &'a UringSock,
    buf: B,
    addr: SocketAddr,
    seg_size: u16,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let target = self.sock_target_slot(sock);
    let mapped = SockAddrBuf::map_addr_for(addr, sock.is_dual_stack_v6());
    async move {
      let (fd_slot, raw_fd, fixed_idx) = match target {
        Ok(target) => target,
        Err(err) => return (Err(err), buf),
      };
      if seg_size == 0 {
        return (Err(IoError::invalid_input(TXT_SEG_ZERO)), buf);
      }
      let total_len = buf.buf_len();
      let seg = usize::from(seg_size);
      if total_len <= seg {
        // A single segment travels as one plain datagram, offload or not.
        let len = total_len.min(MAX_RW_LEN);
        return OpFuture::new(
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
        .await;
      }
      let max_payload = max_gso_payload(mapped);
      let mut cur = buf;
      let mut off = 0usize;
      let mut total = 0usize;
      while off < total_len {
        let gso_on = !sock.gso_disabled();
        let window = if gso_on {
          // One coalesced packet cannot exceed the IP/UDP payload budget.
          gso_window(seg, max_payload, GSO_MAX_SEG_CNT)
        } else {
          seg
        };
        let chunk = (total_len - off).min(window).min(MAX_RW_LEN);
        let seg_opt = (gso_on && chunk > seg).then_some(seg_size);
        let op = SendMsgOp {
          fd_slot,
          raw_fd,
          fixed_idx,
          buf: cur,
          addr: Some(mapped),
          off,
          len: chunk,
          seg: seg_opt,
        };
        let (res, back) = OpFuture::new(&self.inner, op).await;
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
            // A short send resumes from the last accepted byte instead of
            // skipping the remainder of the current window.
            let n = n.min(chunk);
            total += n;
            off += n;
          }
          // The kernel rejected the offload, so the rest of the buffer is
          // retried as one datagram per segment on the same window.
          Err(err) if seg_opt.is_some() && is_gso_err(&err) => sock.disable_gso(),
          Err(err) => return (Err(err), cur),
        }
      }
      (Ok(total), cur)
    }
  }

  /// Non-blocking coalesced send that falls back after an offload rejection.
  pub(super) fn try_gso_send(
    &self,
    sock: &UringSock,
    seg_li: &[&[u8]],
    addr: SocketAddr,
    seg_size: u16,
  ) -> Option<IoResult<usize>> {
    let (fd, _) = match self.sock_target(sock) {
      Ok(target) => target,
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
    let max_cnt = seg_li.len();
    if sock.gso_disabled() {
      return self.gso_fallback(sock, &seg_li[..max_cnt], addr);
    }
    // One `sendmsg` may not exceed the IP/UDP payload budget, so only the
    // longest fitting prefix of the batch is coalesced; a single oversized
    // segment still travels alone through the plain datagram path.
    let max_payload = max_gso_payload(addr);
    let cnt = gso_fit_cnt(&seg_li[..max_cnt], max_payload);
    if cnt == 1 {
      return self.try_send_to(sock, seg_li[0], addr);
    }
    match sock_peer(fd) {
      Ok(Some(peer)) if !same_sock_addr(peer, addr) => {
        return Some(Err(IoError::from(io::Error::from_raw_os_error(
          libc::EISCONN,
        ))));
      }
      Ok(_) => {}
      Err(err) => return Some(Err(err)),
    }
    let sa = SockAddrBuf::from_addr_for(addr, sock.is_dual_stack_v6());
    let mut iov_li = [const { MaybeUninit::<libc::iovec>::uninit() }; BATCH_MAX];
    for (slot, seg) in iov_li.iter_mut().zip(seg_li).take(cnt) {
      slot.write(libc::iovec {
        iov_base: seg.as_ptr().cast_mut().cast(),
        iov_len: seg.len(),
      });
    }
    let mut ctrl = [0u64; CTRL_WORD_CNT];
    let control = put_seg_cmsg(&mut ctrl, seg_size);
    // SAFETY: `msghdr` is a plain C structure that is valid when zeroed; every
    // field the kernel reads is assigned below.
    let mut msg: libc::msghdr = unsafe { zeroed() };
    msg.msg_name = sa.as_ptr().cast_mut().cast();
    msg.msg_namelen = sa.addr_len();
    msg.msg_iov = iov_li.as_mut_ptr().cast();
    msg.msg_iovlen = cnt as _;
    msg.msg_control = ctrl.as_mut_ptr().cast();
    msg.msg_controllen = control as _;
    match retry_eintr_size(|| {
      // SAFETY: the header names `cnt` live segments and one live control
      // buffer for the duration of this call.
      unsafe { libc::sendmsg(fd, &raw const msg, libc::MSG_DONTWAIT | libc::MSG_NOSIGNAL) }
    }) {
      Ok(n) => Some(Ok(n)),
      Err(err) if would_block(&err) => None,
      Err(err) if is_gso_err(&err) => {
        sock.disable_gso();
        self.gso_fallback(sock, &seg_li[..max_cnt], addr)
      }
      Err(err) => Some(Err(err)),
    }
  }
}
