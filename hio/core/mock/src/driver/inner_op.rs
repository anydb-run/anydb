//! Operation readiness checks and execution of the mock driver.

use std::{io, slice, task::Waker};

use hio_slab::{CompleteAction, SlotState};
use hio_trait::{IoResult, IoSliceMutRaw, IoSliceRaw};

use super::{MockInner, OpData, OpDone, PendingNotif, PendingOp, interrupted};
use crate::{clock::NS_PER_MS, error::err};

/// Rebuilds writable views over a raw scatter list.
///
/// # Safety
///
/// Every entry addresses one vector element kept alive by its op until
/// completion, and entries never overlap.
unsafe fn view_mut_li<'a>(slice_li: &[IoSliceMutRaw]) -> Vec<&'a mut [u8]> {
  slice_li
    .iter()
    .map(|entry| {
      if entry.len == 0 {
        return &mut [] as &mut [u8];
      }
      // SAFETY: upheld by this function's contract.
      unsafe { slice::from_raw_parts_mut(entry.ptr, entry.len) }
    })
    .collect()
}

/// Rebuilds read-only views over a raw gather list.
///
/// # Safety
///
/// Every entry addresses one gather element kept alive by its op until
/// completion, and entries never overlap.
unsafe fn view_li(slice_li: &[IoSliceRaw]) -> Vec<&[u8]> {
  slice_li
    .iter()
    .map(|entry| {
      if entry.len == 0 {
        return &[] as &[u8];
      }
      // SAFETY: upheld by this function's contract.
      unsafe { slice::from_raw_parts(entry.ptr, entry.len) }
    })
    .collect()
}

impl MockInner {
  /// Whether an operation can make progress, or must keep waiting.
  pub(super) fn is_op_ready(&self, op: &PendingOp) -> bool {
    if op.canceled {
      return true;
    }
    match &op.data {
      OpData::Accept { ep_id } => !self.accept_err_li.is_empty() || self.net.accept_ready(*ep_id),
      OpData::Recv { ep_id } | OpData::RecvVec { ep_id, .. } | OpData::RecvPeek { ep_id } => {
        self.net.read_ready(*ep_id)
      }
      OpData::UdsRecvHandle { ep_id } => self.net.pass_ready(*ep_id),
      OpData::UdpRecv { ep_id }
      | OpData::UdpRecvBatch { ep_id, .. }
      | OpData::UdpRecvVec { ep_id, .. } => self.net.udp_recv_ready(*ep_id),
      OpData::UdpRecvConnected { ep_id } => self.net.udp_recv_connected_ready(*ep_id),
      _ => true,
    }
  }

  /// Executes one operation and applies its completion to the slot.
  ///
  /// Returns `true` when the operation really completed, and `false` when a
  /// full stream pipe deferred it to a later tick.
  pub(super) fn complete_op(&mut self, op: PendingOp, waker_li: &mut Vec<Waker>) -> bool {
    // A zero-copy send holds its buffer until the kernel posts `NOTIF`, whether
    // or not the userspace future was dropped in the meantime.
    let zero_copy = matches!(op.data, OpData::SendZc { .. });
    let delay = if zero_copy {
      self.chaos.notif_delay()
    } else {
      0
    };
    let now = self.clock.now_ns();
    let want = if op.canceled || !op.data.is_transfer() {
      op.len
    } else {
      self.transfer_len(&op)
    };
    let outcome = if op.canceled {
      Err(interrupted())
    } else {
      self.exec_op(&op, want)
    };
    // A full stream pipe parks the write the way a real backend parks on
    // socket buffer pressure: the op is retried one virtual tick later and the
    // `WouldBlock` never reaches the caller.
    if !op.canceled
      && op.data.is_stream_write()
      && matches!(&outcome, Err(e) if e.kind() == io::ErrorKind::WouldBlock)
    {
      let mut retry = op;
      retry.due_ns = now.saturating_add(NS_PER_MS);
      let idx = self.in_flight_li.len();
      self.op_pos_map.insert(retry.key, idx);
      self.in_flight_li.push(retry);
      return false;
    }
    self.chaos.stat.complete_cnt += 1;
    let res = match &outcome {
      // The descriptor result field is 32 bit, so a transfer longer than
      // `i32::MAX` saturates instead of silently wrapping to a negative count.
      Ok(OpDone::Len(len)) => i32::try_from(*len).unwrap_or(i32::MAX),
      Ok(_) => 0,
      Err(_) => -1,
    };
    // One lookup decides everything: the completion and the side result only
    // land while the slot is still live.
    let Some(slot) = self.slab.get_checked_mut(op.key) else {
      return true;
    };
    self.side_res_map.insert(op.key, outcome);
    let armed = zero_copy
      && matches!(
        slot.state(),
        SlotState::Submitted | SlotState::Waiting | SlotState::Orphan
      );
    let action = slot.complete(res, 0, zero_copy);
    if armed {
      // The first completion of a zero-copy send never wakes the future; the
      // notification is delivered at least one tick later so the buffer stays
      // borrowed across a loop turn.
      self.chaos.stat.zc_more_cnt += 1;
      let notif_delay = delay;
      let due_ns = now.saturating_add(u64::from(notif_delay).saturating_mul(NS_PER_MS));
      self.notif_li.push(PendingNotif {
        key: op.key,
        ptr: op.ptr.cast_const(),
        len: want,
        due_ns,
      });
    }
    match action {
      CompleteAction::Wake(waker) => waker_li.push(waker),
      CompleteAction::ReleaseSlot => {
        self.side_res_map.remove(&op.key);
        if self.slab.free(op.key) {
          self.maybe_stale(op.key);
        }
        self.chaos.stat.orphan_drop_cnt += 1;
      }
      CompleteAction::None => {}
    }
    true
  }

  /// Applies the short-transfer fault to a read or write request.
  pub(super) fn transfer_len(&mut self, op: &PendingOp) -> usize {
    if op.len == 0 {
      return op.len;
    }
    let pct = self.chaos.cfg.short_io_pct;
    if !self.chaos.roll_pct(pct) {
      return op.len;
    }
    let max_len = self.chaos.cfg.short_max_len;
    let short = self.chaos.short_len(max_len).min(op.len);
    if short < op.len {
      self.chaos.stat.short_io_cnt += 1;
    }
    short
  }

  /// Runs the requested file-system or network operation.
  pub(super) fn exec_op(&mut self, op: &PendingOp, want: usize) -> IoResult<OpDone> {
    match &op.data {
      OpData::Open { path, opt } => self.fs.file_open(path, *opt).map(OpDone::File),
      OpData::Read { file_id, off } => {
        let data = self.fs.read_range(*file_id, *off, want as u64)?;
        if !data.is_empty() {
          // SAFETY: `op.ptr` came from `IoBufMut::into_raw_mut` on a buffer whose
          // owner is alive in the future or in the slot context until this
          // completion, and `data.len() <= want <= capacity`.
          unsafe { op.ptr.copy_from_nonoverlapping(data.as_ptr(), data.len()) };
        }
        Ok(OpDone::Len(data.len()))
      }
      OpData::Write { file_id, off } => {
        // SAFETY: `op.ptr` came from `IoBuf::into_raw` on a buffer whose owner
        // stays alive until this completion, and `want <= len`.
        let data = unsafe { slice::from_raw_parts(op.ptr.cast_const(), want) };
        self.fs.file_write_at(*file_id, *off, data).map(OpDone::Len)
      }
      OpData::Sync { file_id } => self.fs.file_sync(*file_id).map(|()| OpDone::Unit),
      OpData::SetLen { file_id, len } => {
        self.fs.file_set_len(*file_id, *len).map(|()| OpDone::Unit)
      }
      OpData::Alloc { file_id, off, len } => self
        .fs
        .file_alloc(*file_id, *off, *len)
        .map(|()| OpDone::Unit),
      OpData::Advise {
        file_id,
        off,
        len,
        mode,
      } => self
        .fs
        .file_advise(*file_id, *off, *len, *mode)
        .map(|()| OpDone::Unit),
      OpData::StatFile { file_id } => self.fs.file_stat(*file_id).map(OpDone::Stat),
      OpData::StatPath { path } => self.fs.fs_stat(path).map(OpDone::Stat),
      OpData::Mkdir { path } => self.fs.fs_mkdir(path).map(|()| OpDone::Unit),
      OpData::MkdirAll { path } => self.fs.fs_mkdir_all(path).map(|()| OpDone::Unit),
      OpData::Unlink { path } => self.fs.fs_unlink(path).map(|()| OpDone::Unit),
      OpData::Rmdir { path } => self.fs.fs_rmdir(path).map(|()| OpDone::Unit),
      OpData::Rename { src, dst } => self.fs.fs_rename(src, dst).map(|()| OpDone::Unit),
      OpData::SyncDir { path } => self.fs.fs_sync_dir(path).map(|()| OpDone::Unit),
      OpData::ReadDir { path } => self.fs.fs_read_dir(path).map(OpDone::Entry),
      OpData::Accept { ep_id } => {
        if let Some(err) = self.accept_err_li.pop_front() {
          return Err(err);
        }
        let (ep_id, addr) = self.net.accept(*ep_id)?;
        Ok(OpDone::Accept(ep_id, addr))
      }
      OpData::ConnectTcp { ep_id, addr } => {
        self.net.connect_tcp(*ep_id, *addr).map(|()| OpDone::Unit)
      }
      OpData::ConnectUds { ep_id, path } => {
        self.net.connect_uds(*ep_id, path).map(|()| OpDone::Unit)
      }
      OpData::Recv { ep_id } => {
        let dst: &mut [u8] = if want == 0 {
          // A zero-length receive never dereferences the raw pointer.
          &mut []
        } else {
          // SAFETY: `op.ptr` addresses the whole capacity of a writable buffer
          // kept alive until this completion, and `want` never exceeds it.
          unsafe { slice::from_raw_parts_mut(op.ptr, want) }
        };
        self.net.read_stream(*ep_id, dst).map(OpDone::Len)
      }
      OpData::RecvVec { ep_id, slice_li } => {
        // SAFETY: the op keeps every vector element alive and non-overlapping
        // until this completion.
        let mut view_li = unsafe { view_mut_li(slice_li) };
        self
          .net
          .read_stream_vec(*ep_id, &mut view_li, want)
          .map(OpDone::Len)
      }
      OpData::Send { ep_id } | OpData::SendZc { ep_id } => {
        let data: &[u8] = if want == 0 {
          // A zero-length send never dereferences the raw pointer.
          &[]
        } else {
          // SAFETY: `op.ptr` came from `IoBuf::into_raw` on a buffer kept alive
          // until this completion, and `want` never exceeds its length.
          unsafe { slice::from_raw_parts(op.ptr.cast_const(), want) }
        };
        self.net.write_stream(*ep_id, data).map(OpDone::Len)
      }
      OpData::SendVec { ep_id, slice_li } => {
        // SAFETY: the op keeps every vector element alive and non-overlapping
        // until this completion.
        let src_li = unsafe { view_li(slice_li) };
        self
          .net
          .write_stream_vec(*ep_id, &src_li, want)
          .map(OpDone::Len)
      }
      OpData::Shutdown { ep_id, how } => {
        let reclaimed = self.net.shutdown(*ep_id, *how)?;
        if reclaimed > 0 {
          self.ext_stat.active_pass_handle_cnt = self
            .ext_stat
            .active_pass_handle_cnt
            .saturating_sub(reclaimed);
        }
        Ok(OpDone::Unit)
      }
      OpData::UdpRecvConnected { ep_id } => {
        let dst: &mut [u8] = if want == 0 {
          // A zero-length receive never dereferences the raw pointer.
          &mut []
        } else {
          // SAFETY: `op.ptr` addresses the whole capacity of a writable buffer
          // kept alive until this completion, and `want` never exceeds it.
          unsafe { slice::from_raw_parts_mut(op.ptr, want) }
        };
        let meta = self.net.udp_recv_connected(*ep_id, dst)?;
        Ok(OpDone::RecvFrom(meta))
      }
      OpData::UdpRecv { ep_id } => {
        let dst: &mut [u8] = if want == 0 {
          // A zero-length receive never dereferences the raw pointer.
          &mut []
        } else {
          // SAFETY: `op.ptr` addresses the whole capacity of a writable buffer
          // kept alive until this completion, and `want` never exceeds it.
          unsafe { slice::from_raw_parts_mut(op.ptr, want) }
        };
        let meta = self.net.udp_recv(*ep_id, dst)?;
        Ok(OpDone::RecvFrom(meta))
      }
      OpData::UdpRecvBatch { ep_id, slice_li } => {
        // SAFETY: the op keeps every datagram slot alive and non-overlapping
        // until this completion.
        let mut view_li = unsafe { view_mut_li(slice_li) };
        let meta_li = self.net.udp_recv_batch(*ep_id, &mut view_li)?;
        Ok(OpDone::Batch(meta_li))
      }
      OpData::UdpSend { ep_id, addr } => {
        let data: &[u8] = if want == 0 {
          // A zero-length send never dereferences the raw pointer.
          &[]
        } else {
          // SAFETY: `op.ptr` came from `IoBuf::into_raw` on a buffer kept alive
          // until this completion, and `want` never exceeds its length.
          unsafe { slice::from_raw_parts(op.ptr.cast_const(), want) }
        };
        self.net.udp_send(*ep_id, data, *addr, 0).map(OpDone::Len)
      }
      OpData::UdpSendBatch {
        ep_id,
        slice_li,
        addr_li,
      } => {
        // SAFETY: the op keeps every datagram payload alive and non-overlapping
        // until this completion.
        let src_li = unsafe { view_li(slice_li) };
        self
          .net
          .udp_send_batch(*ep_id, &src_li, addr_li)
          .map(OpDone::Len)
      }
      OpData::UdpSendGso {
        ep_id,
        addr,
        seg_size,
      } => {
        // SAFETY: `op.ptr` came from `IoBuf::into_raw` on a buffer kept alive
        // until this completion, and `want` never exceeds its length.
        let data = unsafe { slice::from_raw_parts(op.ptr.cast_const(), want) };
        self
          .net
          .udp_send_gso(*ep_id, data, *addr, *seg_size)
          .map(OpDone::Len)
      }
      OpData::SendFile {
        file_id,
        ep_id,
        off,
      } => {
        let data = self.fs.read_range(*file_id, *off, want as u64)?;
        // An empty range is a finished transfer, never a full pipe: it has no
        // byte to retry and must report zero so the caller stops advancing.
        if data.is_empty() {
          return Ok(OpDone::Len(0));
        }
        let n = self.net.write_stream(*ep_id, data)?;
        Ok(OpDone::Len(n))
      }
      OpData::FileReadVec {
        file_id,
        off,
        slice_li,
      } => {
        let data = self.fs.read_range(*file_id, *off, want as u64)?;
        let mut copied = 0usize;
        for entry in slice_li {
          if copied >= data.len() {
            break;
          }
          if entry.len == 0 {
            continue;
          }
          let take = entry.len.min(data.len() - copied);
          // SAFETY: `entry` owns a writable scatter slice kept alive until completion,
          // slices do not overlap, and `take <= entry.len`.
          let dst = unsafe { slice::from_raw_parts_mut(entry.ptr, entry.len) };
          dst[..take].copy_from_slice(&data[copied..copied + take]);
          copied += take;
        }
        Ok(OpDone::Len(copied))
      }
      OpData::FileWriteVec {
        file_id,
        off,
        slice_li,
      } => {
        // SAFETY: the op keeps every gather slice alive and non-overlapping
        // until this completion. Empty entries are harmless: `file_write_vec`
        // copies zero bytes and leaves the position untouched.
        let src_li = unsafe { view_li(slice_li) };
        self
          .fs
          .file_write_vec(*file_id, *off, &src_li, want)
          .map(OpDone::Len)
      }
      OpData::FileTryLock {
        file_id,
        off,
        len,
        exclusive,
      } => {
        let lock_pct = self.ext_cfg.lock_conflict_pct;
        let force_conflict = self.chaos.roll_pct(lock_pct);
        let locked =
          self
            .fs
            .file_try_lock_range(*file_id, *off, *len, *exclusive, force_conflict)?;
        if !locked {
          self.ext_stat.lock_conflict_cnt += 1;
        }
        Ok(OpDone::Bool(locked))
      }
      OpData::FileUnlock { file_id, off, len } => self
        .fs
        .file_unlock_range(*file_id, *off, *len)
        .map(|()| OpDone::Unit),
      OpData::ReadLink { path } => self.fs.fs_read_link(path).map(OpDone::Link),
      OpData::Symlink { src, dst } => self.fs.fs_symlink(src, dst).map(|()| OpDone::Unit),
      OpData::HardLink { src, dst } => self.fs.fs_hard_link(src, dst).map(|()| OpDone::Unit),
      OpData::SetTime {
        path,
        atime_ns,
        mtime_ns,
      } => self
        .fs
        .fs_set_time(path, *atime_ns, *mtime_ns)
        .map(|()| OpDone::Unit),
      OpData::ReadDirBulk { path } => self.fs.fs_read_dir_bulk(path).map(OpDone::BulkEntry),
      OpData::VolumeInfo { path } => {
        let _ = self.fs.fs_stat(path)?;
        Ok(OpDone::VolInfo(self.fs.volume_info()))
      }
      OpData::RecvPeek { ep_id } => {
        let dst: &mut [u8] = if want == 0 {
          &mut []
        } else {
          // SAFETY: `op.ptr` addresses writable buffer capacity kept alive until completion.
          unsafe { slice::from_raw_parts_mut(op.ptr, want) }
        };
        self.net.peek_stream(*ep_id, dst).map(OpDone::Len)
      }
      OpData::UdpRecvVec { ep_id, slice_li } => {
        // SAFETY: the op keeps every scatter slice alive and non-overlapping
        // until this completion.
        let mut view_li = unsafe { view_mut_li(slice_li) };
        let meta = self.net.udp_recv_vec(*ep_id, &mut view_li)?;
        Ok(OpDone::RecvFrom(meta))
      }
      OpData::UdpSendVec {
        ep_id,
        addr,
        slice_li,
      } => {
        let total = slice_li.iter().map(|entry| entry.len).sum();
        let mut merged = Vec::with_capacity(total);
        for entry in slice_li {
          if entry.len == 0 {
            continue;
          }
          // SAFETY: every gather slice stays alive until completion.
          let src = unsafe { slice::from_raw_parts(entry.ptr, entry.len) };
          merged.extend_from_slice(src);
        }
        self
          .net
          .udp_send(*ep_id, &merged, *addr, 0)
          .map(OpDone::Len)
      }
      OpData::UdsSendHandle { ep_id, handle_li } => {
        if self
          .ext_stat
          .active_pass_handle_cnt
          .saturating_add(handle_li.len())
          > self.ext_cfg.handle_quota_cap
        {
          return Err(err(
            io::ErrorKind::OutOfMemory,
            "mock pass handle quota exhausted",
          ));
        }
        let data: &[u8] = if want == 0 {
          &[]
        } else {
          // SAFETY: `op.ptr` addresses `want` readable bytes kept alive until completion.
          unsafe { slice::from_raw_parts(op.ptr.cast_const(), want) }
        };
        let n = self.net.pass_send(*ep_id, data, handle_li)?;
        self.ext_stat.active_pass_handle_cnt += handle_li.len();
        Ok(OpDone::Len(n))
      }
      OpData::UdsRecvHandle { ep_id } => {
        let Some(pkt) = self.net.pass_pop(*ep_id)? else {
          return Ok(OpDone::Pass(0, Vec::new()));
        };
        self.ext_stat.active_pass_handle_cnt = self
          .ext_stat
          .active_pass_handle_cnt
          .saturating_sub(pkt.handle_li.len());
        let trunc_pct = self.ext_cfg.cmsg_trunc_pct;
        if !pkt.handle_li.is_empty() && self.chaos.roll_pct(trunc_pct) {
          self.ext_stat.cmsg_trunc_cnt += 1;
          return Err(err(
            io::ErrorKind::InvalidData,
            "simulated MSG_CTRUNC control message truncation",
          ));
        }
        let n = want.min(pkt.payload.len());
        if n > 0 {
          // SAFETY: `op.ptr` addresses writable capacity `>= n`.
          unsafe { op.ptr.copy_from_nonoverlapping(pkt.payload.as_ptr(), n) };
        }
        Ok(OpDone::Pass(n, pkt.handle_li))
      }
    }
  }
}
