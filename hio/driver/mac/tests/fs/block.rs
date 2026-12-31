//! Block-device capabilities of the macOS file-system layer.
//!
//! The default `FsDriver` reports `Unsupported` for a range discard and a
//! hard-coded 4096-byte sector, so these cases pin that `MacDriver` overrides
//! all three device queries and runs them on the disk worker.

use std::{fs::File, os::fd::IntoRawFd};

use hio_buf::io_align;
use hio_mac::MacDriver;
use hio_trait::{DriverCfg, ErrorKind, FsDriver, FsExtDriver, OpenOpt};

use super::{
  FILE_LEN, TempDir, block_on, open_fd_cnt, open_rw, payload, process_guard, read_at, vp, write_at,
};

/// First byte of the punched range.
const HOLE_OFF: usize = 8 * 1024;

/// Byte count of the punched range.
const HOLE_LEN: usize = 16 * 1024;

/// Block-device nodes probed for the geometry case.
const BLOCK_CANDIDATES: [&str; 3] = ["/dev/disk0", "/dev/disk1", "/dev/rdisk0"];

/// Logical sector size a regular file reports on this host.
fn host_sector_byte() -> u32 {
  u32::try_from(io_align()).unwrap_or(4096).max(4096)
}

#[test]
fn regular_file_reports_geometry_and_punches_a_hole() {
  let _guard = process_guard();
  let base_cnt = open_fd_cnt();
  let dir = TempDir::new("block_geom");
  let path = dir.path().join("block.bin");
  {
    let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("create the macOS driver");
    let file = open_rw(&driver, &path);
    let data = payload(FILE_LEN);
    write_at(&driver, &file, 0, &data);

    let size = block_on(&driver, driver.file_block_size_byte(&file)).expect("query the capacity");
    assert_eq!(size, FILE_LEN as u64, "a regular file reports st_size");
    let sector =
      block_on(&driver, driver.file_logical_sector_byte(&file)).expect("query the logical sector");
    assert_eq!(
      sector,
      host_sector_byte(),
      "a regular file reports the host page size, not a hard-coded sector"
    );
    assert!(sector >= 4096 && sector.is_power_of_two());

    block_on(&driver, driver.file_discard_range(&file, 0, 0))
      .expect("a zero-length discard is a no-op");
    assert_eq!(
      block_on(&driver, driver.file_discard_range(&file, u64::MAX, 1))
        .expect_err("an overflowing discard must fail")
        .kind(),
      ErrorKind::InvalidInput
    );

    // The override must really punch the hole instead of degrading to
    // `Unsupported`: the length stays and the range reads back as zeros.
    block_on(
      &driver,
      driver.file_discard_range(&file, HOLE_OFF as u64, HOLE_LEN as u64),
    )
    .expect("punch the hole through the driver");
    let size =
      block_on(&driver, driver.file_block_size_byte(&file)).expect("query the capacity again");
    assert_eq!(
      size, FILE_LEN as u64,
      "punching a hole keeps the file length"
    );
    let buf = read_at(&driver, &file, 0, FILE_LEN);
    let hole_end = HOLE_OFF + HOLE_LEN;
    assert_eq!(
      &buf[..HOLE_OFF],
      &data[..HOLE_OFF],
      "the prefix is untouched"
    );
    assert!(
      buf[HOLE_OFF..hole_end].iter().all(|&b| b == 0),
      "the punched range reads back as zeros"
    );
    assert_eq!(
      &buf[hole_end..],
      &data[hole_end..],
      "the suffix is untouched"
    );
    block_on(&driver, driver.file_close(file)).expect("close the file");
  }
  drop(dir);
  assert_eq!(
    open_fd_cnt(),
    base_cnt,
    "the block geometry path leaked a descriptor"
  );
}

#[test]
fn discard_on_a_character_device_reports_unsupported() {
  let _guard = process_guard();
  let base_cnt = open_fd_cnt();
  {
    let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("create the macOS driver");
    let file = block_on(
      &driver,
      driver.file_open(vp("/dev/null"), OpenOpt::new().with_read(true)),
    )
    .expect("open the character device");
    let err = block_on(&driver, driver.file_discard_range(&file, 0, 4096))
      .expect_err("a character device has no discard primitive");
    assert_eq!(err.kind(), ErrorKind::Unsupported);
    block_on(&driver, driver.file_close(file)).expect("close the character device");
  }
  assert_eq!(
    open_fd_cnt(),
    base_cnt,
    "the character-device discard path leaked a descriptor"
  );
}

#[test]
fn block_device_geometry_uses_the_device_ioctl() {
  let _guard = process_guard();
  let base_cnt = open_fd_cnt();
  let Some(dev) = BLOCK_CANDIDATES
    .iter()
    .find_map(|path| File::open(path).ok())
  else {
    // The host exposes no readable block device, so the ioctl branch cannot
    // be reached here; the regular-file case above still pins the override.
    return;
  };
  {
    let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("create the macOS driver");
    let raw = dev.into_raw_fd();
    // SAFETY: `raw` is open and its exclusive ownership moves into the adoption.
    let file = unsafe { driver.file_from_raw(raw) }.expect("adopt the block device");
    let st = block_on(&driver, driver.file_stat(&file)).expect("stat the block device");
    assert_eq!(
      st.mode & (libc::S_IFMT as u32),
      libc::S_IFBLK as u32,
      "the candidate must still be a block device"
    );
    // A block device reports `st_size == 0`, so a non-zero capacity proves that
    // the `DKIOCGETBLOCKCOUNT` branch ran instead of the `st_size` fallback.
    let size = block_on(&driver, driver.file_block_size_byte(&file)).expect("query the capacity");
    assert!(size > 0, "DKIOCGETBLOCKCOUNT must report the capacity");
    let sector =
      block_on(&driver, driver.file_logical_sector_byte(&file)).expect("query the sector");
    assert!(
      sector >= 512 && sector.is_power_of_two(),
      "DKIOCGETBLOCKSIZE must report a power-of-two sector"
    );
    block_on(&driver, driver.file_close(file)).expect("close the block device");
  }
  assert_eq!(
    open_fd_cnt(),
    base_cnt,
    "the block-device geometry path leaked a descriptor"
  );
}
