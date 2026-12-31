//! `IoRing` bridge bound to one completion port.

use super::{api::*, *};

/// Ring handle that closes itself, keeping the API table it belongs to.
pub(super) struct OwnedIoRing {
  /// Raw kernel handle.
  pub(super) handle: IoRingHandle,
  /// Entry points that can close it.
  pub(super) api: &'static IoRingApi,
}

impl OwnedIoRing {
  /// Raw handle of the ring.
  #[inline]
  pub(super) fn raw(&self) -> IoRingHandle {
    self.handle
  }
}

impl Drop for OwnedIoRing {
  fn drop(&mut self) {
    // SAFETY: this owner created the handle, never closed it, and the API table
    // outlives the process.
    unsafe { (self.api.close)(self.handle) };
  }
}

/// A ring bound to one loop's completion port.
pub(crate) struct IoRingBridge {
  /// Ring handle; closes first after the wait packet is cancelled.
  pub(super) ring: OwnedIoRing,
  /// Wait completion packet that turns the event into a port record.
  pub(super) wait_pkt: OwnedHandle,
  /// Auto-reset event the ring signals on every completion.
  pub(super) event: OwnedHandle,
  /// Completion port the sentinel is delivered to.
  pub(super) iocp: HANDLE,
  /// Ring entry points.
  pub(super) api: &'static IoRingApi,
  /// `ntdll` entry points.
  pub(super) nt: &'static NtWaitApi,
  /// Ring version in use.
  pub(super) version: i32,
  /// Submission queue depth.
  pub(super) sq_size: u32,
  /// Completion queue depth.
  pub(super) cq_size: u32,
  /// The ring can read files.
  pub(super) can_read: bool,
  /// The ring can write files.
  pub(super) can_write: bool,
  /// The ring can flush files.
  pub(super) can_flush: bool,
  /// The ring can cancel operations.
  pub(super) can_cancel: bool,
  /// The ring can register fixed file handles.
  pub(super) can_register_file: bool,
  /// The ring can register fixed buffers.
  pub(super) can_register_buf: bool,
  /// Built entries the kernel has not taken yet.
  pub(super) pending_sqe: u32,
  /// Sentinel records this bridge delivered to the loop.
  #[cfg(feature = "test-support")]
  pub(super) sentinel_cnt: u64,
  /// Completions popped from the ring.
  #[cfg(feature = "test-support")]
  pub(super) cqe_cnt: u64,
  /// The wait completion packet is associated with the port.
  pub(super) armed: bool,
}

impl IoRingBridge {
  /// Creates a ring and binds its completion event into `iocp`.
  ///
  /// Returns `Ok(None)` when the kernel has no usable ring, so the caller keeps
  /// using the completion port without treating an old Windows as a failure.
  pub(crate) fn try_new(iocp: HANDLE, sq_hint: u32, cq_hint: u32) -> IoResult<Option<Self>> {
    // A ring completion carries a packed `SlotKey` in `usize`; a 32-bit target
    // is rejected at compile time by the `compile_error!` gate in `lib.rs`.
    let Some(api) = ioring_api() else {
      return Ok(None);
    };
    let Some(nt) = nt_wait_api() else {
      return Ok(None);
    };

    let mut cap = IoRingCap::default();
    // SAFETY: `cap` is a writable out-parameter of the documented layout, and
    // the loader proved the symbol exists.
    let hr = unsafe { (api.query_cap)(&raw mut cap) };
    if hr < 0 {
      return Ok(None);
    }
    // A kernel that reports no queue cannot back a ring; clamping a hint
    // against zero would otherwise create a queue it never promised.
    if cap.MaxSubmissionQueueSize == 0 || cap.MaxCompletionQueueSize == 0 {
      return Ok(None);
    }
    // Without a bindable completion event the ring cannot feed this loop.
    if cap.FeatureFlags & fs::IORING_FEATURE_SET_COMPLETION_EVENT == 0 {
      return Ok(None);
    }

    let sq_size = sq_hint.max(1).min(cap.MaxSubmissionQueueSize);
    let cq_size = cq_hint.max(1).min(cap.MaxCompletionQueueSize);

    let mut raw: IoRingHandle = ptr::null_mut();
    let mut version = fs::IORING_VERSION_INVALID;
    for candidate in [
      fs::IORING_VERSION_3,
      fs::IORING_VERSION_2,
      fs::IORING_VERSION_1,
    ] {
      if candidate > cap.MaxVersion {
        continue;
      }
      // SAFETY: `raw` is a writable out-parameter, the sizes were clamped to
      // the reported limits, and the flags are the documented zero value.
      let hr = unsafe {
        (api.create)(
          candidate,
          IoRingCreateFlag::default(),
          sq_size,
          cq_size,
          &raw mut raw,
        )
      };
      if hr >= 0 {
        version = candidate;
        break;
      }
      if hr != IORING_E_VERSION_NOT_SUPPORTED {
        return Err(hresult_to_io_error(hr));
      }
      raw = ptr::null_mut();
    }
    if version == fs::IORING_VERSION_INVALID {
      return Ok(None);
    }
    // SAFETY: `CreateIoRing` just returned this fresh handle, which this bridge
    // now owns until its drop closes it.
    let ring = OwnedIoRing { handle: raw, api };

    let can_read = op_supported(api, ring.raw(), fs::IORING_OP_READ);
    if !can_read {
      return Ok(None);
    }
    let can_write = op_supported(api, ring.raw(), fs::IORING_OP_WRITE) && api.build_write.is_some();
    let can_flush = op_supported(api, ring.raw(), fs::IORING_OP_FLUSH) && api.build_flush.is_some();
    let can_cancel = op_supported(api, ring.raw(), fs::IORING_OP_CANCEL);
    // Both registration exports and the matching operation must exist; a
    // kernel that offers only one of them keeps the raw reference path instead
    // of failing the whole ring.
    let can_register_file = api.build_register_file.is_some()
      && op_supported(api, ring.raw(), fs::IORING_OP_REGISTER_FILES);
    let can_register_buf = api.build_register_buf.is_some()
      && op_supported(api, ring.raw(), fs::IORING_OP_REGISTER_BUFFERS);

    // SAFETY: a null attribute pointer and null name request a private,
    // initially non-signalled auto-reset event.
    let event_raw = unsafe { CreateEventW(ptr::null(), 0, 0, ptr::null()) };
    if event_raw.is_null() {
      return Err(IoError::from(io::Error::last_os_error()));
    }
    // SAFETY: the event handle is fresh and owned by this function.
    let event = unsafe { OwnedHandle::from_raw_handle(event_raw) };
    // SAFETY: the ring is live and the event handle stays open for the whole
    // life of the bridge.
    let hr = unsafe { (api.set_event)(ring.raw(), event.as_raw_handle()) };
    if hr < 0 {
      return Err(hresult_to_io_error(hr));
    }

    let mut wait_raw: HANDLE = ptr::null_mut();
    // SAFETY: the packet is a fresh kernel object requested with the documented
    // access rights and no object attributes.
    let status = unsafe {
      (nt.create)(
        &raw mut wait_raw,
        GENERIC_READ | GENERIC_WRITE,
        ptr::null_mut(),
      )
    };
    if status < 0 {
      return Err(ntstatus_to_io(status));
    }
    if wait_raw.is_null() {
      return Err(IoError::from(io::Error::from_raw_os_error(
        ERROR_GEN_FAILURE as i32,
      )));
    }
    // SAFETY: the packet handle is fresh and owned by this function.
    let wait_pkt = unsafe { OwnedHandle::from_raw_handle(wait_raw) };
    let mut signaled = 0u8;
    // SAFETY: every handle is live, the key context is an integer-shaped
    // sentinel with no provenance, and `signaled` is a writable `BOOLEAN`.
    let status = unsafe {
      (nt.associate)(
        wait_pkt.as_raw_handle(),
        iocp,
        event.as_raw_handle(),
        ptr::without_provenance_mut(IORING_KEY),
        ptr::null_mut(),
        STATUS_SUCCESS,
        0,
        &raw mut signaled,
      )
    };
    if status < 0 {
      return Err(ntstatus_to_io(status));
    }

    Ok(Some(Self {
      ring,
      wait_pkt,
      event,
      iocp,
      api,
      nt,
      version,
      sq_size,
      cq_size,
      can_read,
      can_write,
      can_flush,
      can_cancel,
      can_register_file,
      can_register_buf,
      pending_sqe: 0,
      #[cfg(feature = "test-support")]
      sentinel_cnt: 0,
      #[cfg(feature = "test-support")]
      cqe_cnt: 0,
      armed: true,
    }))
  }

  /// Capabilities of this ring.
  #[inline]
  pub(super) fn summary(&self) -> IoRingSummary {
    IoRingSummary {
      version: self.version,
      sq_size: self.sq_size,
      cq_size: self.cq_size,
      can_read: self.can_read,
      can_write: self.can_write,
      can_flush: self.can_flush,
      can_cancel: self.can_cancel,
      can_register_file: self.can_register_file,
      can_register_buf: self.can_register_buf,
    }
  }

  /// Pops every ready completion and re-arms the wait packet.
  ///
  /// The event is reset *before* the queue is drained. A completion that lands
  /// during the drain then leaves the event signalled and re-arms the packet
  /// itself, while resetting after the drain could swallow the only wake-up
  /// between an empty pop and the reset.
  pub(crate) fn drain_and_rearm(&mut self, mut on_cqe: impl FnMut(IoRingCqe)) -> IoResult<usize> {
    #[cfg(feature = "test-support")]
    {
      self.sentinel_cnt += 1;
    }
    self.armed = false;
    // SAFETY: the event handle is live and an auto-reset event accepts a reset
    // at any time.
    if unsafe { ResetEvent(self.event.as_raw_handle()) } == 0 {
      let err = IoError::from(io::Error::last_os_error());
      // The ring must never stay unarmed: a failed reset leaves the event in an
      // unknown state, so the association is restored and a later signal simply
      // delivers another sentinel.
      let _ = self.rearm();
      return Err(err);
    }

    let mut popped = 0usize;
    let mut pop_err = None;
    loop {
      let mut cqe = IoRingCqe::default();
      // SAFETY: `cqe` is a writable out-parameter of the documented layout.
      let hr = unsafe { (self.api.pop)(self.ring.raw(), &raw mut cqe) };
      if hr == S_OK {
        #[cfg(feature = "test-support")]
        {
          self.cqe_cnt += 1;
        }
        popped += 1;
        on_cqe(cqe);
        continue;
      }
      if hr == S_FALSE {
        break;
      }
      pop_err = Some(hresult_to_io_error(hr));
      break;
    }

    // A failed re-arm must reach the caller instead of leaving the ring deaf,
    // but it never hides a pop error that already explains the batch.
    let rearm_res = self.rearm();
    match pop_err {
      Some(err) => Err(err),
      None => rearm_res.map(|()| popped),
    }
  }

  /// Re-arms the wait packet when a previous drain could not do so.
  ///
  /// A re-arm failure leaves the ring unarmed, so this runs before every
  /// submission and retries until the association is restored.
  pub(crate) fn ensure_armed(&mut self) -> IoResult<()> {
    if self.armed {
      return Ok(());
    }
    self.rearm()
  }

  /// Re-associates the one-shot wait packet with the loop's port.
  fn rearm(&mut self) -> IoResult<()> {
    let mut signaled = 0u8;
    // SAFETY: the packet, port and event handles are live, the key context is
    // an integer-shaped sentinel, and `signaled` is a writable `BOOLEAN`.
    let status = unsafe {
      (self.nt.associate)(
        self.wait_pkt.as_raw_handle(),
        self.iocp_raw(),
        self.event.as_raw_handle(),
        ptr::without_provenance_mut(IORING_KEY),
        ptr::null_mut(),
        STATUS_SUCCESS,
        0,
        &raw mut signaled,
      )
    };
    if status < 0 {
      return Err(ntstatus_to_io(status));
    }
    self.armed = true;
    Ok(())
  }

  /// Completion port this bridge delivers its sentinel to.
  #[inline]
  fn iocp_raw(&self) -> HANDLE {
    self.iocp
  }

  /// Submits every built entry to the kernel without waiting.
  ///
  /// The port wait of [`WinDriver`] is the only place that sleeps: ring
  /// completions arrive there through the wait completion packet, so a
  /// submission never waits on a completion of its own and a slow file I/O
  /// cannot hold up a turn that a network completion, a wake or the caller's
  /// timeout has already finished.
  pub(crate) fn flush_submit(&mut self) -> IoResult<u32> {
    // A drain whose re-arm failed leaves the ring deaf; retrying here keeps its
    // completions flowing and surfaces a persistent failure to the loop.
    self.ensure_armed()?;
    if self.pending_sqe == 0 {
      return Ok(0);
    }
    let mut submitted = 0u32;
    // SAFETY: the ring is live and `submitted` is a writable out-parameter; a
    // zero wait count and budget submit without waiting.
    let hr = unsafe { (self.api.submit)(self.ring.raw(), 0, 0, &raw mut submitted) };
    if hr < 0 {
      return Err(hresult_to_io_error(hr));
    }
    let submitted = submitted.min(self.pending_sqe);
    self.pending_sqe -= submitted;
    Ok(submitted)
  }
}

impl Drop for IoRingBridge {
  fn drop(&mut self) {
    // SAFETY: the wait packet is live until this value is gone, and removing a
    // signalled packet keeps the association from delivering into a port that
    // this bridge no longer owns.
    unsafe { (self.nt.cancel)(self.wait_pkt.as_raw_handle(), 1) };
    // Fields then drop in declaration order: ring, wait packet, event.
  }
}
