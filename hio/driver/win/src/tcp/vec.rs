//! Scatter/gather vector send and receive.

use std::future::Future;

use hio_trait::{BufResult, IoSliceMutRaw, IoSliceRaw, IoVecBuf, IoVecBufMut};
use windows_sys::Win32::Networking::WinSock::{WSARecv, WSASend};

use super::*;
use crate::{
  net::{WinSock, await_sock_call, recv_flag_ptr, sock_outcome, sock_target},
  raw_guard::{IoVecBufMutOwner, IoVecBufOwner, guard_new, guard_restore},
  slice_table::{INLINE_IOV_CNT, SegTable, iov_dst, recv_seg, send_seg},
};

impl WinDriver {
  /// Receives into a scatter/gather vector.
  pub(super) fn recv_vec<'a, B: IoVecBufMut>(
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
      let seg_cnt = buf.vec_len();
      // Winsock treats a scatter receive with zero total capacity as a
      // zero-byte readiness wait that parks the overlapped operation, instead
      // of completing with zero bytes like `tcp_recv` and POSIX `readv`.
      if seg_cnt == 0 || buf.total_cap() == 0 {
        return (Ok(0), buf);
      }
      let mut stack = [IoSliceMutRaw::EMPTY; INLINE_IOV_CNT];
      let mut heap_li = None;
      let dst = iov_dst(seg_cnt, &mut stack, &mut heap_li);
      let (raw_buf, written) = buf.into_raw_mut_vec(&mut *dst);
      let guard = guard_new::<IoVecBufMutOwner<B>>(raw_buf);
      // The WSABUF table is the one structure the kernel keeps reading until it
      // reports the completion, so it travels with the payload instead of the
      // pinned stack frame.
      let mut seg_li = SegTable::build(&dst[..written], recv_seg);
      let (key, ov) = self.alloc_slot();
      // The entry table owns the byte count at an address that survives the
      // future, so a cancelled call never writes into its frame.
      let table = seg_li.as_ptr();
      let got = seg_li.got_ptr();
      // SAFETY: `table` names `written` writable segments kept alive by
      // `guard`, `got` reports into the pooled table, and `ov` is the inline
      // overlay of the slot the reported flags land in.
      let res = unsafe { WSARecv(raw, table, written as u32, got, recv_flag_ptr(ov), ov, None) };
      let got = seg_li.got();
      let (res, (guard, seg_li)) =
        await_sock_call(self, sock, key, sock_outcome(res, got), (guard, seg_li)).await;
      drop(seg_li);
      let mut buf = guard_restore::<IoVecBufMutOwner<B>>(guard);
      match res {
        Ok(n) => {
          // SAFETY: the kernel initialized `n` bytes across the offered
          // segments, which cannot exceed the vector capacity.
          unsafe { buf.set_vec_len(n) };
          (Ok(n), buf)
        }
        Err(err) => (Err(err), buf),
      }
    }
  }

  /// Sends a scatter/gather vector.
  pub(super) fn send_vec<'a, B: IoVecBuf>(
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
      let seg_cnt = buf.vec_len();
      // Consistent with `tcp_send`: avoid allocating a slot or touching the
      // kernel when no byte is offered.
      if seg_cnt == 0 || buf.total_len() == 0 {
        return (Ok(0), buf);
      }
      let mut stack = [IoSliceRaw::EMPTY; INLINE_IOV_CNT];
      let mut heap_li = None;
      let dst = iov_dst(seg_cnt, &mut stack, &mut heap_li);
      let (raw_buf, written) = buf.into_raw_vec(&mut *dst);
      let guard = guard_new::<IoVecBufOwner<B>>(raw_buf);
      // A zero-length vector table is never submitted, so the buffer of at
      // least one entry is always what the kernel reads until the completion.
      let mut seg_li = SegTable::build(&dst[..written], send_seg);
      let (key, ov) = self.alloc_slot();
      // The entry table owns the byte count at an address that survives the
      // future, so a cancelled call never writes into its frame.
      let table = seg_li.as_ptr();
      let sent = seg_li.got_ptr();
      // SAFETY: `table` names `written` readable segments kept alive by
      // `guard`, `sent` reports into the pooled table, and `ov` is the inline
      // overlay of the slot.
      let res = unsafe { WSASend(raw, table, written as u32, sent, 0, ov, None) };
      let sent = seg_li.got();
      let (res, (guard, seg_li)) =
        await_sock_call(self, sock, key, sock_outcome(res, sent), (guard, seg_li)).await;
      drop(seg_li);
      (res, guard_restore::<IoVecBufOwner<B>>(guard))
    }
  }
}
