use std::{
  io,
  pin::pin,
  ptr,
  task::{Context, Waker},
};

use hio_linux::LinuxBackend;
use hio_trait::{FsDriver, IoSliceRaw};

use super::{TempDir, block_on, fd_lock, open_rw, pump_until_idle};
use crate::support::try_driver;

/// Bytes in the single fixed buffer every case registers.
const FIXED_LEN: usize = 4096;

/// Fills `buf` with a position-dependent pattern.
fn fill(buf: &mut [u8]) {
  for (idx, byte) in buf.iter_mut().enumerate() {
    *byte = (idx % 251) as u8;
  }
}

/// Registers one buffer, transfers through it, cancels a read, then drops the
/// registration both explicitly and through driver teardown.
#[test]
fn fixed_buffer_roundtrip_cancel_and_unregister() {
  let _lock = fd_lock();
  let Some(driver) = try_driver(LinuxBackend::IoUring) else {
    return;
  };
  assert_eq!(driver.backend(), LinuxBackend::IoUring);
  let dir = TempDir::new("fixedbuf");
  let path = dir.path().join("fixed.bin");
  let file = open_rw(&driver, &path);

  // The boxed allocation keeps its address for the whole registration.
  let mut buf = vec![0u8; FIXED_LEN].into_boxed_slice();

  // An empty list, a null address and a zero length are rejected before the
  // kernel pins anything.
  // SAFETY: an empty list pins nothing, so no buffer outlives this call.
  let err = unsafe { driver.register_buf_li(&[]) }.expect_err("an empty list was accepted");
  assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
  let null_iov = [IoSliceRaw {
    ptr: ptr::null(),
    len: FIXED_LEN,
  }];
  // SAFETY: a null entry is rejected before the kernel pins anything.
  let err = unsafe { driver.register_buf_li(&null_iov) }.expect_err("a null buffer was accepted");
  assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
  let empty_iov = [IoSliceRaw {
    ptr: buf.as_ptr(),
    len: 0,
  }];
  // SAFETY: a zero-length entry is rejected before the kernel pins anything.
  let err = unsafe { driver.register_buf_li(&empty_iov) }.expect_err("a zero length was accepted");
  assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

  fill(&mut buf);
  let pattern = buf.to_vec();
  let iov = [IoSliceRaw {
    ptr: buf.as_ptr(),
    len: FIXED_LEN,
  }];
  // SAFETY: `buf` is a boxed 4 KiB allocation whose address stays fixed until
  // every registration below is dropped.
  unsafe { driver.register_buf_li(&iov) }.expect("fixed buffer registration failed");

  // SAFETY: the same live buffer is offered again, which the driver rejects.
  let err =
    unsafe { driver.register_buf_li(&iov) }.expect_err("a duplicate registration was accepted");
  assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

  // SAFETY: the address and length lie inside registered slot 0.
  let written = unsafe {
    block_on(
      &driver,
      driver.file_write_fixed_at(&file, 0, buf.as_ptr(), FIXED_LEN, 0),
    )
  }
  .expect("fixed write failed");
  assert_eq!(written, FIXED_LEN, "the fixed write stopped early");

  buf.fill(0);
  // SAFETY: the address and length lie inside registered slot 0.
  let got = unsafe {
    block_on(
      &driver,
      driver.file_read_fixed_at(&file, 0, buf.as_mut_ptr(), FIXED_LEN, 0),
    )
  }
  .expect("fixed read failed");
  assert_eq!(got, FIXED_LEN, "the fixed read stopped early");
  assert_eq!(&buf[..], &pattern[..], "fixed I/O returned other bytes");

  // A fixed read dropped before its completion is cancelled, and the slot is
  // reaped before the next transfer reuses the registration.
  {
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    // SAFETY: the address and length lie inside registered slot 0, and the
    // future owns the only borrow until it is dropped here.
    let read = unsafe { driver.file_read_fixed_at(&file, 0, buf.as_mut_ptr(), FIXED_LEN, 0) };
    let mut fut = pin!(read);
    let _ = fut.as_mut().poll(&mut cx);
  }
  pump_until_idle(&driver);
  buf.fill(0);
  // SAFETY: the cancelled entry is reaped, so slot 0 is idle again.
  let got = unsafe {
    block_on(
      &driver,
      driver.file_read_fixed_at(&file, 0, buf.as_mut_ptr(), FIXED_LEN, 0),
    )
  }
  .expect("fixed read after cancellation failed");
  assert_eq!(got, FIXED_LEN);
  assert_eq!(&buf[..], &pattern[..], "the cancel damaged the transfer");

  driver.unregister_buf_li().expect("unregister failed");
  driver
    .unregister_buf_li()
    .expect("a repeated unregister failed");

  // SAFETY: slot 0 no longer exists, so the kernel must reject the transfer
  // instead of touching the unpinned address.
  let err = unsafe {
    block_on(
      &driver,
      driver.file_read_fixed_at(&file, 0, buf.as_mut_ptr(), FIXED_LEN, 0),
    )
  }
  .expect_err("a fixed read after unregister succeeded");
  assert!(
    err.raw_os_error().is_some(),
    "the kernel did not reject the transfer"
  );

  // SAFETY: the buffer is live again for this second registration.
  unsafe { driver.register_buf_li(&iov) }.expect("re-registration failed");
  block_on(&driver, driver.file_close(file)).expect("close failed");
  // The driver still holds a registration here, so teardown must drop it
  // before the ring closes; `buf` outlives the driver.
  drop(driver);
}

/// The readiness loop keeps no fixed-buffer table and reports the capability.
#[cfg(feature = "poll")]
#[test]
fn fixed_buffer_unsupported_on_epoll() {
  let _lock = fd_lock();
  let Some(driver) = try_driver(LinuxBackend::Epoll) else {
    return;
  };
  let buf = vec![0u8; FIXED_LEN].into_boxed_slice();
  let iov = [IoSliceRaw {
    ptr: buf.as_ptr(),
    len: FIXED_LEN,
  }];
  // SAFETY: the readiness loop rejects the request without pinning `buf`.
  let err =
    unsafe { driver.register_buf_li(&iov) }.expect_err("the readiness loop accepted fixed buffers");
  assert_eq!(err.kind(), io::ErrorKind::Unsupported);
  driver
    .unregister_buf_li()
    .expect("a no-op unregister failed");
}
