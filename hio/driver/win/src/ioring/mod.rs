#![cfg(all(target_os = "windows", feature = "fs"))]

//! Zero-thread bridge from a Windows 11 `IoRing` into the private IOCP.
//!
//! An `IoRing` reports completion through a kernel event instead of the
//! completion port a [`WinDriver`] owns. Polling that event on a helper thread
//! would add a scheduler to a thread-per-core runtime, so this module binds the
//! event to a wait completion packet: [`NtAssociateWaitCompletionPacket`] turns
//! one signalling of the event into one completion record on the loop's own
//! port, tagged with [`IORING_KEY`]. The loop then pops every ready disk
//! completion, resets the event and re-arms the packet, all on its own thread.
//!
//! The whole API is loaded lazily, because `IoRing` only exists from Windows 11
//! and a Windows 10 process must keep running on the completion port. The
//! exported layouts come straight from the `windows-sys`
//! `Win32::Storage::FileSystem` bindings, so every ring structure has exactly
//! one definition and cannot drift from the generated headers. The entry points
//! themselves stay resolved through `GetProcAddress`, because linking them
//! would make a Windows 10 process fail to load.

use core::ptr;
use std::{
  io,
  os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle},
  sync::OnceLock,
};

use hio_buf::io_align;
use hio_slab::SlotKey;
use hio_trait::{IoError, IoResult};
use windows_sys::{
  Win32::{
    Foundation::{
      ERROR_GEN_FAILURE, GENERIC_READ, GENERIC_WRITE, HANDLE, HMODULE, NTSTATUS, STATUS_SUCCESS,
    },
    Storage::FileSystem as fs,
    System::{
      LibraryLoader::{GetModuleHandleW, LoadLibraryW},
      Threading::{CreateEventW, ResetEvent},
    },
  },
  core::HRESULT,
  s, w,
};

mod api;
mod bridge;
mod build;

pub use api::IoRingSummary;
use api::*;
pub(crate) use api::{BufRef, FileRef, IORING_CANCEL_USER_DATA, hresult_to_win32, queue_limit};
pub(crate) use bridge::IoRingBridge;

use crate::{
  error::{sym, unsupported},
  iocp::{CancelTarget, OvState, OverlappedFuture, WinDriver, ntstatus_to_win32},
  key::IORING_KEY,
  wait_packet::{NtWaitApi, nt_wait_api},
};

/// Reports whether `op` is supported by `ring`.
fn op_supported(api: &IoRingApi, ring: IoRingHandle, op: i32) -> bool {
  // SAFETY: the ring is live and `op` is one of the documented operation codes.
  (unsafe { (api.is_op_supported)(ring, op) }) != 0
}

/// Builder flag value of a ring operation.
///
/// Defined here rather than in `fs` so the builders never depend upward on the
/// layer that calls them.
pub(crate) const RING_FLAG_NONE: u32 = 0;

/// Submission flag of one builder bit set.
#[inline]
const fn sqe_flag(flag: u32) -> i32 {
  if flag & BUILD_FLAG_DRAIN != 0 {
    fs::IOSQE_FLAGS_DRAIN_PRECEDING_OPS
  } else {
    fs::IOSQE_FLAGS_NONE
  }
}

/// Write flag of one builder bit set.
#[inline]
const fn write_flag(flag: u32) -> i32 {
  if flag & BUILD_FLAG_WRITE_THROUGH != 0 {
    fs::FILE_WRITE_FLAGS_WRITE_THROUGH
  } else {
    fs::FILE_WRITE_FLAGS_NONE
  }
}

/// One fixed registration a caller asks the ring to perform.
///
/// The record array is copied into the registration before the ring is given
/// its address, and the copy travels with the registration future. A
/// cancellation therefore hands the heap array to the orphan table instead of
/// leaving the kernel with a pointer into a caller slice that may already be
/// gone, and the box keeps that address valid until the completion arrives.
enum FixedReg {
  /// File handles to pin in the registered table.
  File(Box<[HANDLE]>),
  /// Buffers to pin in the registered table.
  Buf(Box<[IoRingBufferInfo]>),
}

/// One read or write offered to the ring.
///
/// Both directions carry the same references, length, offset and slot key, so
/// the builder and every caller name them once instead of repeating the
/// positional argument list.
pub(crate) struct IoRingRwReq {
  /// File side of the operation.
  pub(crate) file: FileRef,
  /// Buffer side of the operation.
  pub(crate) buf: BufRef,
  /// Byte count requested.
  pub(crate) len: u32,
  /// Absolute file offset.
  pub(crate) off: u64,
  /// Slot key the completion reports as ring user data.
  pub(crate) key: SlotKey,
  /// Whether the operation reads rather than writes.
  pub(crate) is_read: bool,
}

impl IoRingRwReq {
  /// Builds a read request.
  #[inline]
  pub(crate) fn read(file: FileRef, buf: BufRef, len: u32, off: u64, key: SlotKey) -> Self {
    Self {
      file,
      buf,
      len,
      off,
      key,
      is_read: true,
    }
  }

  /// Builds a write request.
  #[inline]
  pub(crate) fn write(file: FileRef, buf: BufRef, len: u32, off: u64, key: SlotKey) -> Self {
    Self {
      file,
      buf,
      len,
      off,
      key,
      is_read: false,
    }
  }
}

impl WinDriver {
  /// Probes the ring once and keeps the outcome for the life of the loop.
  pub(crate) fn ensure_ioring(&self) {
    if self.inner().borrow().ioring_probed {
      return;
    }
    let cfg = self.cfg();
    let sq_hint = cfg.sq_cap.max(1);
    let cq_hint = sq_hint.saturating_mul(cfg.cq_mult.max(1));
    let bridge = IoRingBridge::try_new(self.iocp_raw(), sq_hint, cq_hint);
    let mut inner = self.inner().borrow_mut();
    inner.ioring_probed = true;
    match bridge {
      // The kernel has no ring; the overlapped path stays authoritative.
      Ok(None) => {}
      Ok(Some(bridge)) => inner.ioring = Some(bridge),
      // A real failure is kept for the next submission instead of being read as
      // "no ring", so a broken bridge is observable rather than silently routed
      // to the overlapped fallback.
      Err(err) => inner.ioring_err = Some(err),
    }
  }

  /// Capabilities of the ring, or `None` on kernels without one.
  pub fn ioring_info(&self) -> Option<IoRingSummary> {
    self.ensure_ioring();
    self
      .inner()
      .borrow()
      .ioring
      .as_ref()
      .map(IoRingBridge::summary)
  }

  /// Sentinel records the ring delivered to this loop.
  #[cfg(feature = "test-support")]
  pub fn ioring_sentinel_cnt(&self) -> u64 {
    self
      .inner()
      .borrow()
      .ioring
      .as_ref()
      .map_or(0, |bridge| bridge.sentinel_cnt)
  }

  /// Completions the loop popped from the ring.
  #[cfg(feature = "test-support")]
  pub fn ioring_cqe_cnt(&self) -> u64 {
    self
      .inner()
      .borrow()
      .ioring
      .as_ref()
      .map_or(0, |bridge| bridge.cqe_cnt)
  }

  /// Registers `handle_li` as fixed file handles on this loop's ring.
  ///
  /// The result is the base index of the registered range, which is always zero
  /// because a registration replaces the whole table: a fixed reference names
  /// an entry with that base plus the position inside `handle_li`. `Ok(None)`
  /// means the running kernel has no register-capable ring, so a caller keeps
  /// raw handles instead of treating an old Windows as a failure.
  ///
  /// # Safety
  ///
  /// Every handle in `handle_li` must name an open file object that stays open
  /// until the returned future completes: the ring pins those handles for the
  /// whole registration. The record array itself is copied, so the slice may be
  /// dropped once this call returns. A handle bound to an I/O completion port
  /// cannot be used: ring transfers behave like `ReadFileEx`, which the kernel
  /// rejects for such a handle.
  pub async unsafe fn ioring_register_file_li(
    &self,
    handle_li: &[HANDLE],
  ) -> IoResult<Option<u32>> {
    self.register_fixed(FixedReg::File(handle_li.into())).await
  }

  /// Registers `buf_li` as fixed buffers on this loop's ring.
  ///
  /// The result is the base index of the registered range, which is always zero
  /// because a registration replaces the whole table. `Ok(None)` means the
  /// running kernel has no register-capable ring.
  ///
  /// Every address must also satisfy `hio_buf::io_align()`, because the ring
  /// pins page-aligned memory for direct reads.
  ///
  /// # Safety
  ///
  /// Every address in `buf_li` must stay readable and untouched by the caller
  /// until the returned future completes, and as long as a fixed reference
  /// names it: the kernel reads those buffers directly. The record array itself
  /// is copied, so the slice may be dropped once this call returns.
  pub async unsafe fn ioring_register_buf_li(
    &self,
    buf_li: &[IoRingBufferInfo],
  ) -> IoResult<Option<u32>> {
    self.register_fixed(FixedReg::Buf(buf_li.into())).await
  }

  /// Builds one registration and waits for its completion.
  ///
  /// The owned records travel with the future. When the future is dropped
  /// before the completion, the orphan table keeps them at the address the ring
  /// was given, so the kernel never reads a freed record array.
  async fn register_fixed(&self, reg: FixedReg) -> IoResult<Option<u32>> {
    self.ensure_ioring();
    let (key, _ov) = self.alloc_slot();
    let built = {
      let mut inner = self.inner().borrow_mut();
      match inner.ioring.as_mut() {
        Some(ring) => match &reg {
          FixedReg::File(handle_li) if ring.can_register_file => {
            Some(ring.register_file_li(handle_li, key))
          }
          FixedReg::Buf(buf_li) if ring.can_register_buf => Some(ring.register_buf_li(buf_li, key)),
          _ => None,
        },
        None => None,
      }
    };
    match built {
      // Without a register-capable ring the slot is returned untouched, so the
      // caller sees a plain capability miss rather than a half-built ring.
      None => {
        self.free_slot(key);
        Ok(None)
      }
      Some(Err(err)) => {
        self.free_slot(key);
        Err(err)
      }
      Some(Ok(())) => {
        let (res, _reg) =
          OverlappedFuture::new(self, CancelTarget::None, OvState::Pending(key), reg).await;
        // The completion reports the entry count, and the registration already
        // replaced the whole table, so the range always starts at index zero.
        res.map(|_| Some(0))
      }
    }
  }
}
