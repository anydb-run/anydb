//! `IoRing` submission builders.

use super::{api::*, bridge::IoRingBridge, *};

impl IoRingBridge {
  /// Builds one read or write request.
  #[inline]
  pub(crate) fn build_rw(&mut self, req: IoRingRwReq) -> IoResult<()> {
    if req.is_read {
      self.build_read(req, RING_FLAG_NONE)
    } else {
      self.build_write(req, RING_FLAG_NONE)
    }
  }

  /// Builds one read request.
  pub(crate) fn build_read(&mut self, req: IoRingRwReq, flag: u32) -> IoResult<()> {
    let file_ref = req.file.to_ref();
    let buf_ref = req.buf.to_ref();
    let user_data = req.key.encode() as usize;
    let sqe_flag = sqe_flag(flag);
    self.build_sqe(|api, ring| {
      // SAFETY: both references name live kernel objects and caller buffers for
      // the whole operation, and `user_data` is the slot key.
      unsafe {
        (api.build_read)(
          ring, file_ref, buf_ref, req.len, req.off, user_data, sqe_flag,
        )
      }
    })
  }

  /// Builds one write request.
  pub(crate) fn build_write(&mut self, req: IoRingRwReq, flag: u32) -> IoResult<()> {
    let Some(build) = self.api.build_write else {
      return Err(unsupported("this IoRing has no write support"));
    };
    let file_ref = req.file.to_ref();
    let buf_ref = req.buf.to_ref();
    let user_data = req.key.encode() as usize;
    let write_flag = write_flag(flag);
    let sqe_flag = sqe_flag(flag);
    self.build_sqe(|_api, ring| {
      // SAFETY: both references name live kernel objects and caller buffers for
      // the whole operation; `user_data` is the slot key and `build` is the
      // resolved ring export.
      unsafe {
        build(
          ring, file_ref, buf_ref, req.len, req.off, write_flag, user_data, sqe_flag,
        )
      }
    })
  }

  /// Builds one flush of `file`.
  ///
  /// `flag` is zero or more `BUILD_FLAG_*` bits.
  pub(crate) fn build_flush(
    &mut self,
    file: FileRef,
    key: SlotKey,
    flush_mode: i32,
    flag: u32,
  ) -> IoResult<()> {
    let Some(build) = self.api.build_flush else {
      return Err(unsupported("this IoRing has no flush support"));
    };
    if !FLUSH_MODE_LI.contains(&flush_mode) {
      return Err(invalid_cfg("unknown IoRing flush mode"));
    }
    let file_ref = file.to_ref();
    let user_data = key.encode() as usize;
    let sqe_flag = sqe_flag(flag);
    self.build_sqe(|_api, ring| {
      // SAFETY: the reference names a live file handle and `user_data` is the
      // slot key; `build` is the resolved ring export.
      unsafe { build(ring, file_ref, flush_mode, user_data, sqe_flag) }
    })
  }

  /// Registers `handle_li` as fixed file handles.
  ///
  /// The completion reports the number of registered entries in its
  /// information field; the table is replaced as a whole, so the base index is
  /// always zero. The slot named by `key` must be awaited by the caller.
  /// `handle_li` stays borrowed by the kernel until that completion.
  pub(crate) fn register_file_li(&mut self, handle_li: &[HANDLE], key: SlotKey) -> IoResult<()> {
    let Some(build) = self.api.build_register_file else {
      return Err(unsupported("this IoRing cannot register file handles"));
    };
    if !self.can_register_file {
      return Err(unsupported("this IoRing cannot register file handles"));
    }
    let count = u32::try_from(handle_li.len())
      .map_err(|_| invalid_cfg("too many file handles for one registration"))?;
    if count == 0 {
      return Err(invalid_cfg("a registration needs one file handle"));
    }
    let user_data = key.encode() as usize;
    self.build_sqe(|_api, ring| {
      // SAFETY: `handle_li` names `count` readable handles that stay alive until
      // the completion, `ring` is live, and `user_data` is the slot key.
      unsafe { build(ring, count, handle_li.as_ptr(), user_data) }
    })
  }

  /// Registers `buf_li` as fixed buffers.
  ///
  /// The completion reports the number of registered entries in its
  /// information field; the table is replaced as a whole, so the base index is
  /// always zero. The slot named by `key` must be awaited by the caller. Every
  /// address in `buf_li` stays readable by the kernel until that completion.
  pub(crate) fn register_buf_li(
    &mut self,
    buf_li: &[IoRingBufferInfo],
    key: SlotKey,
  ) -> IoResult<()> {
    let Some(build) = self.api.build_register_buf else {
      return Err(unsupported("this IoRing cannot register buffers"));
    };
    if !self.can_register_buf {
      return Err(unsupported("this IoRing cannot register buffers"));
    }
    // Registration pins memory the kernel reads directly, so every address must
    // satisfy the same alignment a direct transfer needs.
    let align = io_align();
    if buf_li.iter().any(|info| info.Address.addr() % align != 0) {
      return Err(invalid_cfg("registered buffers must satisfy io_align"));
    }
    let count = u32::try_from(buf_li.len())
      .map_err(|_| invalid_cfg("too many buffers for one registration"))?;
    if count == 0 {
      return Err(invalid_cfg("a registration needs one buffer"));
    }
    let user_data = key.encode() as usize;
    self.build_sqe(|_api, ring| {
      // SAFETY: `buf_li` names `count` readable buffer records that stay alive
      // until the completion, `ring` is live, and `user_data` is the slot key.
      unsafe { build(ring, count, buf_li.as_ptr(), user_data) }
    })
  }

  /// Cancels the operation `key` still has pending on `file`.
  pub(crate) fn cancel_op(&mut self, file: HANDLE, key: SlotKey) -> IoResult<()> {
    if !self.can_cancel {
      return Ok(());
    }
    let file_ref = raw_file_ref(file);
    let op_to_cancel = key.encode() as usize;
    self.build_sqe(|api, ring| {
      // SAFETY: the reference names a live file handle and the cancelled key is
      // the ring user data of a previously built operation.
      unsafe { (api.build_cancel)(ring, file_ref, op_to_cancel, IORING_CANCEL_USER_DATA) }
    })?;
    self.flush_submit().map(|_| ())
  }

  /// Builds one entry, flushing and retrying once when the queue is full.
  fn build_sqe(&mut self, build: impl Fn(&IoRingApi, IoRingHandle) -> HRESULT) -> IoResult<()> {
    let mut hr = build(self.api, self.ring.raw());
    if hr == IORING_E_SUBMISSION_QUEUE_FULL {
      self.flush_submit()?;
      hr = build(self.api, self.ring.raw());
    }
    if hr < 0 {
      return Err(hresult_to_io_error(hr));
    }
    self.pending_sqe += 1;
    Ok(())
  }
}
