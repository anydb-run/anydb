#![cfg(all(target_os = "linux", feature = "fs"))]
#![cfg(not(miri))]

//! Truncation and device-capability cases of the `io_uring` file layer.
//!
//! `file_set_len` uses `IORING_OP_FTRUNCATE` when the kernel advertises it and
//! hands the blocking fallback to the disk worker otherwise, so both paths must
//! resize the file. The device queries run on that same worker for a block
//! device instead of on the event-loop thread.

use std::{
  fs::File,
  future::Future,
  os::fd::{AsRawFd, IntoRawFd},
  path::Path,
  time::{Duration, Instant},
};

use hio_linux_sys::block::{block_size_byte_blk_fd, fstat_raw};
use hio_test_support::{block_on_steps, tmp_path};
use hio_trait::{DriverCfg, FsDriver, FsExtDriver, IoDriver, OpenOpt, PathOwned, PathView};
use hio_uring::{UringDriver, UringFile, op_code};

/// Wall-clock bound of one asynchronous operation.
const OP_TIMEOUT: Duration = Duration::from_secs(5);

/// Sleep slice used between completion polls.
const WAIT_SLICE: Duration = Duration::from_millis(5);

/// Runs `fut` between polls while `driver` waits for completions.
fn block_on<F: Future>(driver: &UringDriver, fut: F) -> F::Output {
  let deadline = Instant::now() + OP_TIMEOUT;
  block_on_steps(fut, || {
    assert!(Instant::now() < deadline, "operation did not complete");
    driver.submit_wait(Some(WAIT_SLICE)).expect("wait failed");
  })
}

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

/// Opens one file for reading and writing, creating it when missing.
fn open_rw(driver: &UringDriver, path: &Path) -> UringFile {
  let owned = PathOwned::from(path);
  let opt = OpenOpt::new()
    .with_read(true)
    .with_write(true)
    .with_create(true);
  block_on(driver, driver.file_open(owned.as_view(), opt)).expect("open the temporary file")
}

#[test]
fn file_set_len_resizes_through_the_available_path() {
  let (driver, _wake) = UringDriver::new(&DriverCfg::new()).expect("io_uring driver");
  let dir = tmp_path("fs_set_len");
  block_on(&driver, driver.fs_mkdir_all(PathView::from(dir.as_path())))
    .expect("create the directory");
  let path = dir.join("data.bin");
  let file = open_rw(&driver, &path);
  let (res, _buf) = block_on(
    &driver,
    driver.file_write_at(&file, vec![PAYLOAD_BYTE; PAYLOAD_LEN], 0),
  );
  assert_eq!(res.expect("write the payload"), PAYLOAD_LEN);

  // The probe selects `IORING_OP_FTRUNCATE` or the disk-worker fallback; both
  // must shrink and grow the file without parking the event-loop thread.
  let ring_path = driver.supports_op(op_code::OP_FTRUNCATE);
  block_on(&driver, driver.file_set_len(&file, 1024)).expect("shrink the file");
  let st = block_on(&driver, driver.file_stat(&file)).expect("stat the shrunken file");
  assert_eq!(st.size, 1024, "the truncate path must shrink the file");
  block_on(&driver, driver.file_set_len(&file, 4096)).expect("grow the file");
  let st = block_on(&driver, driver.file_stat(&file)).expect("stat the grown file");
  assert_eq!(st.size, 4096, "the truncate path must extend the file");
  assert_eq!(
    driver.supports_op(op_code::OP_FTRUNCATE),
    ring_path,
    "the probe table must stay stable"
  );

  block_on(&driver, driver.file_close(file)).expect("close the file");
  block_on(&driver, driver.fs_unlink(PathView::from(path.as_path()))).expect("remove the file");
  block_on(&driver, driver.fs_rmdir(PathView::from(dir.as_path()))).expect("remove the directory");
}

#[test]
fn regular_file_reports_geometry_and_punches_a_hole() {
  let (driver, _wake) = UringDriver::new(&DriverCfg::new()).expect("io_uring driver");
  let dir = tmp_path("fs_block");
  block_on(&driver, driver.fs_mkdir_all(PathView::from(dir.as_path())))
    .expect("create the directory");
  let path = dir.join("block.bin");
  let file = open_rw(&driver, &path);
  let (res, _buf) = block_on(
    &driver,
    driver.file_write_at(&file, vec![PAYLOAD_BYTE; PAYLOAD_LEN], 0),
  );
  assert_eq!(res.expect("write the payload"), PAYLOAD_LEN);

  let size = block_on(&driver, driver.file_block_size_byte(&file)).expect("query the capacity");
  assert_eq!(size, PAYLOAD_LEN as u64, "a regular file reports st_size");
  let sector =
    block_on(&driver, driver.file_logical_sector_byte(&file)).expect("query the logical sector");
  assert!(sector >= 4096 && sector.is_power_of_two());

  block_on(&driver, driver.file_discard_range(&file, 0, 0))
    .expect("a zero-length discard is a no-op");
  block_on(
    &driver,
    driver.file_discard_range(&file, HOLE_OFF, HOLE_LEN),
  )
  .expect("punch the hole through the driver");
  let size =
    block_on(&driver, driver.file_block_size_byte(&file)).expect("query the capacity again");
  assert_eq!(
    size, PAYLOAD_LEN as u64,
    "punching a hole keeps the file length"
  );
  let (res, buf) = block_on(
    &driver,
    driver.file_read_at(&file, vec![1u8; PAYLOAD_LEN], 0),
  );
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

  block_on(&driver, driver.file_close(file)).expect("close the file");
  block_on(&driver, driver.fs_unlink(PathView::from(path.as_path()))).expect("remove the file");
  block_on(&driver, driver.fs_rmdir(PathView::from(dir.as_path()))).expect("remove the directory");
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
    // above still pins the queries.
    return;
  };
  let (driver, _wake) = UringDriver::new(&DriverCfg::new()).expect("io_uring driver");
  let raw = dev.into_raw_fd();
  // SAFETY: `raw` is open and its exclusive ownership moves into the adoption.
  let file = unsafe { driver.file_from_raw(raw) }.expect("adopt the block device");
  let st = block_on(&driver, driver.file_stat(&file)).expect("stat the block device");
  assert_eq!(
    st.mode & libc::S_IFMT,
    libc::S_IFBLK,
    "the candidate must still be a block device"
  );
  // A block device reports `st_size == 0`, so a non-zero capacity proves that
  // the `BLKGETSIZE64` branch ran instead of the `st_size` fallback.
  let size = block_on(&driver, driver.file_block_size_byte(&file)).expect("query the capacity");
  assert!(size > 0, "BLKGETSIZE64 must report the device capacity");
  let sector =
    block_on(&driver, driver.file_logical_sector_byte(&file)).expect("query the device sector");
  assert!(
    sector >= 512 && sector.is_power_of_two(),
    "BLKSSZGET must report a power-of-two sector"
  );
  block_on(&driver, driver.file_close(file)).expect("close the block device");
}
