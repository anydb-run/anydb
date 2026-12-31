#![cfg(all(target_os = "linux", feature = "fs"))]
#![cfg(not(miri))]

//! Block-device capabilities of the Linux `epoll` file-system layer.
//!
//! The default `FsDriver` implementations report `Unsupported` for a range
//! discard and a hard-coded 4096-byte sector, so these cases pin that
//! `EpollDriver` overrides all three device queries and routes them through
//! the disk pool instead of the event-loop thread.

use std::{
  fs::File,
  os::fd::{AsRawFd, FromRawFd, OwnedFd},
  rc::Rc,
};

use hio_epoll::EpollPlatform;
use hio_exec::Executor;
use hio_linux_sys::block::{block_size_byte_blk_fd, default_sector_byte, fstat_raw};
use hio_test_support::tmp_path;
use hio_trait::{DriverCfg, ErrorKind, FsDriver, OpenOpt, PathView, Platform};

/// Payload written by the hole-punch case, large enough for two pages.
const PAYLOAD_LEN: usize = 32 * 1024;

/// First byte of the punched range.
const HOLE_OFF: u64 = 8 * 1024;

/// Byte count of the punched range.
const HOLE_LEN: u64 = 16 * 1024;

/// Byte the payload fills every written position with.
const PAYLOAD_BYTE: u8 = 0xA5;

/// Block-device nodes probed for the geometry case.
const BLOCK_CANDIDATES: [&str; 8] = [
  "/dev/loop0",
  "/dev/loop1",
  "/dev/loop2",
  "/dev/loop3",
  "/dev/loop4",
  "/dev/sda",
  "/dev/vda",
  "/dev/nvme0n1",
];

#[test]
fn regular_file_reports_geometry_and_punches_a_hole() {
  let (driver, _wake) = EpollPlatform::new_driver(&DriverCfg::new()).expect("create the driver");
  let exec = Executor::new(Rc::clone(&driver));
  let dir = tmp_path("fs_block");
  let path = dir.join("block.bin");
  exec.block_on(async {
    driver
      .fs_mkdir_all(PathView::from(dir.as_path()))
      .await
      .expect("create the directory");
    let opt = OpenOpt::new()
      .with_read(true)
      .with_write(true)
      .with_create(true)
      .with_truncate(true);
    let file = driver
      .file_open(PathView::from(path.as_path()), opt)
      .await
      .expect("open the file");
    let (res, _buf) = driver
      .file_write_at(&file, vec![PAYLOAD_BYTE; PAYLOAD_LEN], 0)
      .await;
    assert_eq!(res.expect("write the payload"), PAYLOAD_LEN);

    let size = driver
      .file_block_size_byte(&file)
      .await
      .expect("query the capacity");
    assert_eq!(size, PAYLOAD_LEN as u64, "a regular file reports st_size");

    let sector = driver
      .file_logical_sector_byte(&file)
      .await
      .expect("query the logical sector");
    assert_eq!(
      sector,
      default_sector_byte(),
      "a regular file reports the base page size, not a hard-coded sector"
    );
    assert!(sector >= 4096 && sector.is_power_of_two());

    // Zero-length discard and an overflowing range are rejected before the
    // worker is asked to touch the file.
    driver
      .file_discard_range(&file, 0, 0)
      .await
      .expect("a zero-length discard is a no-op");
    assert_eq!(
      driver
        .file_discard_range(&file, u64::MAX, 1)
        .await
        .expect_err("an overflowing discard must fail")
        .kind(),
      ErrorKind::InvalidInput
    );

    // The override must really punch the hole instead of degrading to
    // `Unsupported`: the size is preserved and the range reads back as zeros.
    driver
      .file_discard_range(&file, HOLE_OFF, HOLE_LEN)
      .await
      .expect("punch the hole through the driver");
    let size = driver
      .file_block_size_byte(&file)
      .await
      .expect("query the capacity after the hole");
    assert_eq!(
      size, PAYLOAD_LEN as u64,
      "punching a hole keeps the file length"
    );
    let (res, buf) = driver.file_read_at(&file, vec![1u8; PAYLOAD_LEN], 0).await;
    assert_eq!(res.expect("read the payload back"), PAYLOAD_LEN);
    let hole_end = (HOLE_OFF + HOLE_LEN) as usize;
    assert!(
      buf[..HOLE_OFF as usize].iter().all(|&b| b == PAYLOAD_BYTE),
      "the prefix stays untouched"
    );
    assert!(
      buf[HOLE_OFF as usize..hole_end].iter().all(|&b| b == 0),
      "the punched range reads back as zeros"
    );
    assert!(
      buf[hole_end..].iter().all(|&b| b == PAYLOAD_BYTE),
      "the suffix stays untouched"
    );

    driver.file_close(file).await.expect("close the file");
    driver
      .fs_unlink(PathView::from(path.as_path()))
      .await
      .expect("remove the file");
    driver
      .fs_rmdir(PathView::from(dir.as_path()))
      .await
      .expect("remove the directory");
  });
}

#[test]
fn discard_on_a_pipe_reports_unsupported() {
  let (driver, _wake) = EpollPlatform::new_driver(&DriverCfg::new()).expect("create the driver");
  let exec = Executor::new(Rc::clone(&driver));
  let mut fds = [0; 2];
  // SAFETY: `fds` is a writable two-element array that `pipe2` fills with two
  // freshly opened descriptors.
  let rc = unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC) };
  assert_eq!(rc, 0, "create the pipe");
  // SAFETY: `pipe2` returned two fresh descriptors whose ownership moves here.
  let (read_end, write_end) =
    unsafe { (OwnedFd::from_raw_fd(fds[0]), OwnedFd::from_raw_fd(fds[1])) };
  let file = driver
    .file_from_owned_fd(read_end)
    .expect("adopt the pipe reader");
  exec.block_on(async {
    let err = driver
      .file_discard_range(&file, 0, 4096)
      .await
      .expect_err("a pipe has no discard primitive");
    assert_eq!(err.kind(), ErrorKind::Unsupported);
    assert_eq!(
      driver
        .file_block_size_byte(&file)
        .await
        .expect("query the pipe capacity"),
      0,
      "a pipe reports its empty st_size"
    );
    driver
      .file_close(file)
      .await
      .expect("close the pipe reader");
  });
  drop(write_end);
}

#[test]
fn block_device_geometry_uses_the_device_ioctl() {
  let Some(dev) = BLOCK_CANDIDATES.iter().find_map(|path| {
    let file = File::open(path).ok()?;
    let fd = file.as_raw_fd();
    let st = fstat_raw(fd).ok()?;
    if (st.st_mode & libc::S_IFMT) != libc::S_IFBLK {
      return None;
    }
    // Skip unbound loop devices or zero-capacity nodes so we only exercise the
    // ioctl geometry assertions on a backed block device.
    let size = block_size_byte_blk_fd(fd).ok()?;
    (size > 0).then_some(file)
  }) else {
    // The host exposes only unbound 0-byte loop devices or unreadable block
    // nodes, so the ioctl branch cannot be reached here; the regular-file case
    // above still pins the override.
    return;
  };
  let (driver, _wake) = EpollPlatform::new_driver(&DriverCfg::new()).expect("create the driver");
  let exec = Executor::new(Rc::clone(&driver));
  let owned: OwnedFd = dev.into();
  let file = driver
    .file_from_owned_fd(owned)
    .expect("adopt the block device");
  exec.block_on(async {
    let st = driver
      .file_stat(&file)
      .await
      .expect("stat the block device");
    assert_eq!(
      st.mode & libc::S_IFMT,
      libc::S_IFBLK,
      "the candidate must still be a block device"
    );
    // A block device reports `st_size == 0`, so a non-zero capacity proves
    // that the `BLKGETSIZE64` branch ran instead of the `st_size` fallback.
    let size = driver
      .file_block_size_byte(&file)
      .await
      .expect("query the device capacity");
    assert!(size > 0, "BLKGETSIZE64 must report the device capacity");
    let sector = driver
      .file_logical_sector_byte(&file)
      .await
      .expect("query the device sector");
    assert!(
      sector >= 512 && sector.is_power_of_two(),
      "BLKSSZGET must report a power-of-two sector"
    );
    driver
      .file_close(file)
      .await
      .expect("close the block device");
  });
}

#[test]
fn slow_open_samples_keep_inline_open_closed() {
  let (driver, _wake) = EpollPlatform::new_driver(&DriverCfg::new()).expect("create the driver");
  let pool = driver.fs_pool().expect("start the disk pool");
  pool.note_open_time(0);
  assert!(
    pool.open_inline_now(),
    "a fast open sample arms core-thread inline opens"
  );
  // The pool retires inline opens after three consecutive slow samples.
  for _ in 0..3 {
    pool.note_open_time(u64::MAX);
  }
  assert!(
    !pool.open_inline_now(),
    "slow open samples retire core-thread inline opens"
  );
  pool.note_open_time(0);
  assert!(
    !pool.open_inline_now(),
    "a retired inline open path must stay closed for this pool"
  );
}
