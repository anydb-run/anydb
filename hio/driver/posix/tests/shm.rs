#![cfg(all(unix, feature = "shm"))]
#![cfg(not(miri))]

//! Shared-memory mapping and adoption boundaries.

use std::{
  fs::{self, File, OpenOptions},
  io::{self, Read, Write},
  os::fd::OwnedFd,
  slice,
};

use hio_posix::shm::{PosixShm, check_shm_len, shm_from_raw_fd};
use hio_test_support::tmp_path;
use hio_trait::ShmRegion;

#[test]
fn rejects_an_empty_region() {
  assert!(check_shm_len(0).is_err(), "a zero-length region is invalid");
  assert!(check_shm_len(4096).is_ok());
}

#[test]
fn maps_a_backing_file_shared() {
  const LEN: usize = 4096;
  let path = tmp_path("map");
  let file = OpenOptions::new()
    .create(true)
    .read(true)
    .write(true)
    .truncate(true)
    .open(&path)
    .expect("the temporary file is creatable");
  file.set_len(LEN as u64).expect("the file is resizable");
  let fd: OwnedFd = file.into();
  let shm = PosixShm::from_owned_fd(fd, LEN).expect("the file maps");
  assert_eq!(shm.len(), LEN);
  assert!(
    !shm.raw_fd().is_negative(),
    "the mapping keeps its descriptor"
  );
  // SAFETY: the mapping covers `LEN` writable bytes and the first byte lies in
  // that range.
  unsafe { shm.as_mut_ptr().write(b'z') };
  drop(shm);

  let mut got = Vec::new();
  File::open(&path)
    .expect("the temporary file is readable")
    .read_to_end(&mut got)
    .expect("the temporary file is readable");
  assert_eq!(got.len(), LEN);
  assert_eq!(
    got[0], b'z',
    "a `MAP_SHARED` store must reach the backing object"
  );
  let _ = fs::remove_file(&path);
}

#[test]
fn rejects_a_short_backing_object() {
  let path = tmp_path("short");
  let file = OpenOptions::new()
    .create(true)
    .read(true)
    .write(true)
    .truncate(true)
    .open(&path)
    .expect("the temporary file is creatable");
  file.set_len(64).expect("the file is resizable");
  let fd: OwnedFd = file.into();
  match PosixShm::from_owned_fd(fd, 4096) {
    Ok(_) => panic!("a short backing object must be rejected"),
    Err(err) => assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof),
  }
  let _ = fs::remove_file(&path);
}

#[test]
fn rejects_a_negative_raw_descriptor() {
  // SAFETY: `-1` is not an open descriptor and the adoption rejects it before
  // taking ownership, so no descriptor is closed.
  match unsafe { shm_from_raw_fd(-1, 4096) } {
    Ok(_) => panic!("a negative descriptor must be rejected"),
    Err(err) => assert_eq!(err.raw_os_error(), Some(libc::EBADF)),
  }
}

#[test]
fn writes_through_the_public_write_half() {
  let path = tmp_path("write");
  let mut file = OpenOptions::new()
    .create(true)
    .read(true)
    .write(true)
    .truncate(true)
    .open(&path)
    .expect("the temporary file is creatable");
  file.write_all(&[0u8; 128]).expect("the file is writable");
  let fd: OwnedFd = file.into();
  let shm = PosixShm::from_owned_fd(fd, 128).expect("the file maps");
  // SAFETY: the mapping covers 128 writable bytes.
  unsafe {
    shm
      .as_mut_ptr()
      .copy_from_nonoverlapping(b"hio".as_ptr(), 3)
  };
  assert_eq!(
    // SAFETY: the mapping covers 128 readable bytes.
    unsafe { slice::from_raw_parts(shm.as_ptr(), 3) },
    b"hio"
  );
  let _ = fs::remove_file(&path);
}
