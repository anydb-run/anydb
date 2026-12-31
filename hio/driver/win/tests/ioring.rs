#![cfg(all(target_os = "windows", feature = "fs"))]

//! Integration tests of the Windows 11 `IoRing` bridge.
//!
//! A kernel without `IoRing` must leave the driver fully usable, so every test
//! returns early when the probe reports no ring. On a machine with one, the
//! probe is stable, exposes a usable geometry, and does not disturb the
//! ordinary overlapped completion path.

use std::{
  env::temp_dir,
  fs::remove_file,
  future::Future,
  os::windows::{
    ffi::OsStrExt,
    io::{AsRawHandle, FromRawHandle, OwnedHandle},
  },
  path::PathBuf,
  pin::pin,
  process::id,
  ptr,
  task::{Context, Poll, Waker},
  time::{Duration, Instant},
};

use hio_buf::{ALIGN_4K, AlignedBuf};
use hio_trait::{DriverCfg, ErrorKind, IoDriver};
use hio_win::{FixedIoRef, WinDriver};
use windows_sys::Win32::{
  Foundation::{GENERIC_READ, GENERIC_WRITE, HANDLE, INVALID_HANDLE_VALUE},
  Storage::FileSystem::{
    CREATE_ALWAYS, CreateFileW, FILE_ATTRIBUTE_NORMAL, FILE_FLAG_OVERLAPPED, FILE_SHARE_READ,
    FILE_SHARE_WRITE, IORING_BUFFER_INFO,
  },
};

/// First ring generation the API defines.
const IORING_VERSION_1: i32 = 1;

/// Wall-clock bound of one asynchronous test step.
const TEST_TIMEOUT: Duration = Duration::from_secs(5);

/// One wait of a polling turn.
const POLL_WAIT: Duration = Duration::from_millis(20);

/// Drives `fut` to completion on the calling thread.
///
/// Every `Pending` turn parks the loop in the driver, which is also where the
/// staged ring entries reach the kernel.
fn block_on<F: Future>(driver: &WinDriver, fut: F) -> F::Output {
  let mut cx = Context::from_waker(Waker::noop());
  let mut fut = pin!(fut);
  let deadline = Instant::now() + TEST_TIMEOUT;
  loop {
    match fut.as_mut().poll(&mut cx) {
      Poll::Ready(out) => return out,
      Poll::Pending => {
        assert!(
          Instant::now() < deadline,
          "the ring operation must complete"
        );
        driver
          .submit_wait(Some(POLL_WAIT))
          .expect("harvest the ring");
      }
    }
  }
}

/// Temporary file opened for asynchronous ring access.
struct TempFile {
  /// Open handle; taken before the file is removed.
  handle: Option<OwnedHandle>,
  /// Path removed when the test ends.
  path: PathBuf,
}

impl TempFile {
  /// Creates and truncates a uniquely named file under the temp directory.
  fn create(tag: &str) -> Self {
    let mut path = temp_dir();
    path.push(format!("hio_ioring_{}_{tag}.tmp", id()));
    let wide: Vec<u16> = path.as_os_str().encode_wide().chain(Some(0)).collect();
    // SAFETY: `wide` is a NUL-terminated UTF-16 path, the security attribute
    // is null, and the returned handle is a fresh object owned by this value.
    let handle = unsafe {
      CreateFileW(
        wide.as_ptr(),
        GENERIC_READ | GENERIC_WRITE,
        FILE_SHARE_READ | FILE_SHARE_WRITE,
        ptr::null(),
        CREATE_ALWAYS,
        FILE_ATTRIBUTE_NORMAL | FILE_FLAG_OVERLAPPED,
        ptr::null_mut(),
      )
    };
    assert_ne!(handle, INVALID_HANDLE_VALUE, "create the temporary file");
    // SAFETY: the handle is fresh and owned by this value.
    let handle = unsafe { OwnedHandle::from_raw_handle(handle) };
    Self {
      handle: Some(handle),
      path,
    }
  }

  /// Raw handle handed to the ring.
  fn raw(&self) -> HANDLE {
    self
      .handle
      .as_ref()
      .expect("the temporary file is open")
      .as_raw_handle()
  }
}

impl Drop for TempFile {
  fn drop(&mut self) {
    drop(self.handle.take());
    let _ = remove_file(&self.path);
  }
}

#[test]
fn ring_probe_is_cached_and_sane() {
  let (driver, _wake) = WinDriver::new(&DriverCfg::new()).expect("create the Windows driver");
  let first = driver.ioring_info();
  let second = driver.ioring_info();
  assert_eq!(first, second, "the probe must run once per driver");
  assert_eq!(
    driver.ioring_sentinel_cnt(),
    0,
    "a fresh bridge delivered nothing"
  );
  assert_eq!(driver.ioring_cqe_cnt(), 0, "a fresh ring completed nothing");

  let Some(info) = first else {
    return;
  };
  assert!(info.can_read, "a ring without read support is rejected");
  assert!(
    info.version >= IORING_VERSION_1,
    "the ring must report a real version"
  );
  assert!(info.sq_size >= 1, "the submission queue must hold an entry");
  assert!(info.cq_size >= 1, "the completion queue must hold an entry");
}

#[test]
fn idle_ring_and_overlapped_loop_coexist() {
  let (driver, _wake) = WinDriver::new(&DriverCfg::new()).expect("create the Windows driver");
  if driver.ioring_info().is_none() {
    return;
  }

  // An armed bridge must stay silent while no disk operation is in flight. A
  // helper thread that polls the ring would have to consume or signal the
  // event, which the counters below would expose.
  for _ in 0..8 {
    driver
      .submit_wait(Some(Duration::ZERO))
      .expect("run an idle non-blocking turn");
  }
  assert_eq!(
    driver.ioring_sentinel_cnt(),
    0,
    "an idle ring must not wake the loop"
  );
  assert_eq!(
    driver.ioring_cqe_cnt(),
    0,
    "an idle ring must not complete work"
  );

  // The ordinary overlapped path still completes with the bridge armed.
  let mut cx = Context::from_waker(Waker::noop());
  let mut fut = pin!(driver.nop());
  let deadline = Instant::now() + TEST_TIMEOUT;
  loop {
    match fut.as_mut().poll(&mut cx) {
      Poll::Ready(res) => {
        res.expect("a posted no-op completes");
        break;
      }
      Poll::Pending => {
        assert!(Instant::now() < deadline, "the no-op must complete");
        driver
          .submit_wait(Some(POLL_WAIT))
          .expect("harvest the no-op");
      }
    }
  }
  assert_eq!(driver.live_slot_cnt(), 0, "the no-op must release its slot");
  assert_eq!(driver.ioring_cqe_cnt(), 0, "a no-op never enters the ring");
}

#[test]
fn fixed_file_registration_reports_a_base_index() {
  let (driver, _wake) = WinDriver::new(&DriverCfg::new()).expect("create the Windows driver");
  let Some(info) = driver.ioring_info() else {
    return;
  };
  if !info.can_register_file {
    return;
  }
  let a = TempFile::create("reg_a");
  let b = TempFile::create("reg_b");
  let handle_li = [a.raw(), b.raw()];
  // SAFETY: both temporary files stay open until the registration completed.
  let idx = unsafe { block_on(&driver, driver.ioring_register_file_li(&handle_li)) }
    .expect("register the file handles")
    .expect("a register-capable ring accepts file handles");
  // A registration replaces the whole table, so the base is always zero; the
  // completion information field carries the entry count, not an index.
  assert_eq!(idx, 0, "a registration base index must be zero");
  assert_eq!(
    driver.orphan_cnt(),
    0,
    "a finished registration leaves no orphan behind"
  );
  assert_eq!(
    driver.live_slot_cnt(),
    0,
    "a finished registration releases its slot"
  );
}

#[test]
fn fixed_buffer_registration_reports_a_base_index() {
  let (driver, _wake) = WinDriver::new(&DriverCfg::new()).expect("create the Windows driver");
  let Some(info) = driver.ioring_info() else {
    return;
  };
  if !info.can_register_buf {
    return;
  }
  // Registration pins page-aligned memory, so the buffer comes from the
  // aligned allocation instead of a plain vector.
  let mut buf = AlignedBuf::with_zeroed(ALIGN_4K);
  let buf_li = [IORING_BUFFER_INFO {
    Address: buf.as_mut_ptr().cast(),
    Length: buf.cap().min(u32::MAX as usize) as u32,
  }];
  // SAFETY: the aligned buffer outlives the registration and is not touched
  // while the ring pins it.
  let idx = unsafe { block_on(&driver, driver.ioring_register_buf_li(&buf_li)) }
    .expect("register the buffer")
    .expect("a register-capable ring accepts buffers");
  assert_eq!(idx, 0, "a registration base index must be zero");
  assert_eq!(
    driver.live_slot_cnt(),
    0,
    "a finished registration releases its slot"
  );
}

#[test]
fn fixed_write_and_read_roundtrip() {
  let (driver, _wake) = WinDriver::new(&DriverCfg::new()).expect("create the Windows driver");
  let Some(info) = driver.ioring_info() else {
    return;
  };
  if !info.can_write || !info.can_register_file || !info.can_register_buf {
    return;
  }
  let file = TempFile::create("fixed_rw");
  let payload = vec![0x5a_u8; ALIGN_4K];
  let mut write_buf = AlignedBuf::from_slice(&payload);
  let mut read_buf = AlignedBuf::with_zeroed(ALIGN_4K);

  let handle_li = [file.raw()];
  // SAFETY: the temporary file stays open for both transfers below.
  let file_idx = unsafe { block_on(&driver, driver.ioring_register_file_li(&handle_li)) }
    .expect("register the file handle")
    .expect("a register-capable ring accepts the file handle");
  let buf_li = [
    IORING_BUFFER_INFO {
      Address: write_buf.as_mut_ptr().cast(),
      Length: ALIGN_4K as u32,
    },
    IORING_BUFFER_INFO {
      Address: read_buf.as_mut_ptr().cast(),
      Length: ALIGN_4K as u32,
    },
  ];
  // SAFETY: both aligned buffers outlive every transfer below.
  let buf_idx = unsafe { block_on(&driver, driver.ioring_register_buf_li(&buf_li)) }
    .expect("register the buffers")
    .expect("a register-capable ring accepts the buffers");

  let write_ref = FixedIoRef {
    file_idx,
    buf_idx,
    buf_off: 0,
  };
  // SAFETY: the registered range covers `ALIGN_4K` bytes and the source buffer
  // stays alive and unchanged until the write completes.
  let got = unsafe { block_on(&driver, driver.ioring_write_fixed(write_ref, ALIGN_4K, 0)) }
    .expect("write through the fixed ring entry");
  assert_eq!(got, ALIGN_4K, "the fixed write must move every byte");

  let read_ref = FixedIoRef {
    file_idx,
    buf_idx: buf_idx + 1,
    buf_off: 0,
  };
  // SAFETY: the registered range covers `ALIGN_4K` bytes and the destination
  // buffer stays alive until the read completes.
  let got = unsafe { block_on(&driver, driver.ioring_read_fixed(read_ref, ALIGN_4K, 0)) }
    .expect("read through the fixed ring entry");
  assert_eq!(got, ALIGN_4K, "the fixed read must move every byte");
  assert_eq!(
    read_buf.as_slice(),
    payload.as_slice(),
    "the fixed ring entry must round-trip the payload"
  );
}

#[test]
fn fixed_buffer_registration_rejects_unaligned_address() {
  let (driver, _wake) = WinDriver::new(&DriverCfg::new()).expect("create the Windows driver");
  let Some(info) = driver.ioring_info() else {
    return;
  };
  if !info.can_register_buf {
    return;
  }
  let mut buf = AlignedBuf::with_zeroed(ALIGN_4K * 2);
  let buf_li = [IORING_BUFFER_INFO {
    Address: buf.as_mut_ptr().wrapping_add(1).cast(),
    Length: ALIGN_4K as u32,
  }];
  // SAFETY: the buffer outlives the attempted registration and is not touched
  // while the call runs.
  let err = unsafe { block_on(&driver, driver.ioring_register_buf_li(&buf_li)) }
    .expect_err("an unaligned registration must be rejected");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);
  assert_eq!(
    driver.live_slot_cnt(),
    0,
    "a rejected registration returns its slot"
  );
}

#[test]
fn fixed_registration_is_a_capability_miss_without_a_ring() {
  let (driver, _wake) = WinDriver::new(&DriverCfg::new()).expect("create the Windows driver");
  if driver
    .ioring_info()
    .is_some_and(|info| info.can_register_file)
  {
    return;
  }
  let file = TempFile::create("reg_miss");
  let handle_li = [file.raw()];
  // SAFETY: the temporary file outlives the attempted registration.
  let res = unsafe { block_on(&driver, driver.ioring_register_file_li(&handle_li)) }
    .expect("a missing registration capability is not an error");
  assert!(res.is_none(), "the caller must fall back to raw handles");
  assert_eq!(
    driver.live_slot_cnt(),
    0,
    "a capability miss returns the reserved slot"
  );
}
