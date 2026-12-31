#![cfg(all(target_os = "windows", feature = "shm"))]

//! Integration tests for [`ShmDriver`] on Windows.
//!
//! A page-file section created by `shm_create` is duplicated with
//! `DuplicateHandle`, adopted by `shm_from_raw`, and both views must observe the
//! same bytes, while bogus handles and oversized maps are rejected.

use std::{
  os::windows::io::RawHandle,
  ptr,
  rc::Rc,
  slice::{from_raw_parts, from_raw_parts_mut},
};

use hio_trait::{DriverCfg, ErrorKind, IoError, ShmDriver, ShmRegion};
use hio_win::{WinDriver, WinShm};
use windows_sys::Win32::{
  Foundation::{DUPLICATE_SAME_ACCESS, DuplicateHandle, INVALID_HANDLE_VALUE},
  System::Threading::GetCurrentProcess,
};

/// Byte length of every test region.
const REGION_BYTE_LEN: usize = 4096;

/// Prefix written through the adopted view and read back from the creator.
const MARK: &[u8; 8] = b"HIO_WINX";

#[test]
fn shm_driver_contract() {
  let driver = new_driver();
  reject_invalid_handle(&driver);
  reject_zero_length(&driver);
  adopt_dup_coherent_mapping(&driver);
  reject_oversized_map(&driver);
}

/// Creates one driver whose completion port only this test harvests.
fn new_driver() -> Rc<WinDriver> {
  WinDriver::new(&DriverCfg::new())
    .expect("create the Windows driver")
    .0
}

/// Adopts `raw` expecting a rejection, and returns the reported failure.
fn adopt_err(driver: &WinDriver, raw: RawHandle, len: usize) -> IoError {
  // SAFETY: every handle passed here is invalid, so no ownership is taken.
  match unsafe { driver.shm_from_raw(raw, len) } {
    Ok(_) => panic!("adopting handle {raw:p} unexpectedly succeeded"),
    Err(err) => err,
  }
}

/// Duplicates the live section handle behind `shm` into a new owned handle.
fn dup_handle(driver: &WinDriver, shm: &WinShm) -> RawHandle {
  let raw = driver.shm_raw_handle(shm);
  let mut dup: RawHandle = ptr::null_mut();
  // SAFETY: `raw` is a live section handle, both process pseudo handles are the
  // current process, and `dup` receives one new owned handle.
  let ok = unsafe {
    DuplicateHandle(
      GetCurrentProcess(),
      raw,
      GetCurrentProcess(),
      &raw mut dup,
      0,
      0,
      DUPLICATE_SAME_ACCESS,
    )
  };
  assert_ne!(ok, 0, "DuplicateHandle failed");
  dup
}

/// Rejects the null and sentinel handles without closing anything.
fn reject_invalid_handle(driver: &WinDriver) {
  for raw in [ptr::null_mut(), INVALID_HANDLE_VALUE] {
    let err = adopt_err(driver, raw, REGION_BYTE_LEN);
    assert_eq!(
      err.kind(),
      ErrorKind::InvalidInput,
      "invalid handle must be rejected as InvalidInput"
    );
  }
}

/// Rejects an empty region length before touching the kernel.
fn reject_zero_length(driver: &WinDriver) {
  let err = match driver.shm_create(0) {
    Ok(_) => panic!("creating a zero-length region unexpectedly succeeded"),
    Err(err) => err,
  };
  assert_eq!(err.kind(), ErrorKind::InvalidInput);
}

/// Adopts a duplicated section handle and checks both views stay coherent.
fn adopt_dup_coherent_mapping(driver: &WinDriver) {
  let created = driver.shm_create(REGION_BYTE_LEN).expect("shm_create");
  assert_eq!(created.len(), REGION_BYTE_LEN);
  let dup = dup_handle(driver, &created);
  // SAFETY: `dup` is freshly opened and its ownership moves into `shm_from_raw`.
  let adopted = unsafe { driver.shm_from_raw(dup, REGION_BYTE_LEN) }.expect("shm_from_raw");
  // SAFETY: both views map the same backing section and only `adopted` is written.
  unsafe {
    from_raw_parts_mut(adopted.as_mut_ptr(), MARK.len()).copy_from_slice(MARK);
  }
  // SAFETY: `created` maps the same section and is not mutated concurrently.
  let src = unsafe { from_raw_parts(created.as_ptr(), MARK.len()) };
  assert_eq!(src, MARK);
}

/// A view longer than the section must fail and release the adopted handle.
fn reject_oversized_map(driver: &WinDriver) {
  let created = driver.shm_create(REGION_BYTE_LEN).expect("shm_create");
  let dup = dup_handle(driver, &created);
  // SAFETY: `dup` is freshly opened and its ownership moves into `shm_from_raw`,
  // which closes it even when the oversized map fails.
  let result = unsafe { driver.shm_from_raw(dup, REGION_BYTE_LEN * 2) };
  assert!(
    result.is_err(),
    "mapping beyond the section unexpectedly succeeded"
  );
}
