#![cfg(all(target_os = "linux", feature = "fs"))]

//! Integration tests for Linux block and file descriptor primitives.

use std::{
  env::temp_dir,
  fs::{OpenOptions, remove_file},
  io::{Read, Seek, SeekFrom, Write},
  os::fd::{AsRawFd, FromRawFd, OwnedFd},
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use hio_linux_sys::block::{
  block_size_byte_fd, default_sector_byte, discard_range_fd, dup_cloexec, fstat_raw,
  logical_sector_byte_fd,
};
use hio_trait::ErrorKind;

fn temp_file(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map(|d| d.as_nanos())
    .unwrap_or_default();
  temp_dir().join(format!(
    "hio-linux-sys-block-{tag}-{}-{nanos}.bin",
    process::id()
  ))
}

struct Clean(PathBuf);

impl Drop for Clean {
  fn drop(&mut self) {
    let _ = remove_file(&self.0);
  }
}

#[test]
fn regular_file_size_sector_punch_hole_and_dup() {
  let path = temp_file("reg");
  let _clean = Clean(path.clone());
  let mut file = OpenOptions::new()
    .read(true)
    .write(true)
    .create(true)
    .truncate(true)
    .open(&path)
    .expect("open temp file");
  let payload = vec![0xA5u8; 32 * 1024];
  file.write_all(&payload).expect("write payload");
  file.flush().expect("flush payload");

  let fd = file.as_raw_fd();
  let st = fstat_raw(fd).expect("fstat_raw");
  assert_eq!(st.st_size as usize, payload.len());
  assert_eq!(
    block_size_byte_fd(fd).expect("block_size_byte_fd"),
    32 * 1024
  );
  let sector = logical_sector_byte_fd(fd).expect("logical_sector_byte_fd");
  assert_eq!(sector, default_sector_byte());
  assert!(sector >= 4096 && sector.is_power_of_two());

  // Zero-length discard is a no-op.
  discard_range_fd(fd, 0, 0).expect("zero discard");
  // Overflowing range fails with InvalidInput.
  assert_eq!(
    discard_range_fd(fd, u64::MAX, 1).unwrap_err().kind(),
    ErrorKind::InvalidInput
  );

  // Punch hole over the middle 16 KiB while preserving file size.
  discard_range_fd(fd, 8192, 16 * 1024).expect("punch hole");
  assert_eq!(block_size_byte_fd(fd).expect("size after punch"), 32 * 1024);
  file.seek(SeekFrom::Start(8192)).expect("seek punched hole");
  let mut hole = vec![1u8; 4096];
  file.read_exact(&mut hole).expect("read punched hole");
  assert!(hole.iter().all(|&b| b == 0));

  // Duplicated descriptor stays usable independently.
  let dup = dup_cloexec(fd).expect("dup_cloexec");
  assert_ne!(dup.as_raw_fd(), fd);
  assert_eq!(
    block_size_byte_fd(dup.as_raw_fd()).expect("size via dup"),
    32 * 1024
  );
  drop(dup);
}

#[test]
fn invalid_fd_and_pipe_fd_reject_block_primitives() {
  assert_eq!(fstat_raw(-1).unwrap_err().kind(), ErrorKind::InvalidInput);
  assert_eq!(dup_cloexec(-1).unwrap_err().kind(), ErrorKind::InvalidInput);
  assert_eq!(
    discard_range_fd(-1, 0, 4096).unwrap_err().kind(),
    ErrorKind::InvalidInput
  );

  let mut pipe_fd = [0; 2];
  // SAFETY: `pipe_fd` is a writable two-element `c_int` array.
  let rc = unsafe { libc::pipe2(pipe_fd.as_mut_ptr(), libc::O_CLOEXEC) };
  assert_eq!(rc, 0);
  // SAFETY: `pipe2` returned two freshly opened descriptors.
  let (r, w) = unsafe {
    (
      OwnedFd::from_raw_fd(pipe_fd[0]),
      OwnedFd::from_raw_fd(pipe_fd[1]),
    )
  };
  assert_eq!(
    discard_range_fd(r.as_raw_fd(), 0, 4096).unwrap_err().kind(),
    ErrorKind::Unsupported
  );
  drop((r, w));
}
