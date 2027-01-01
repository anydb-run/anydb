//! Adoption of a pre-opened descriptor by the blocking file engine.
#![cfg(unix)]

use std::{
  fs::{self, File},
  os::fd::{AsRawFd, IntoRawFd},
  rc::Rc,
};

use hio_fsblock::{FsBlockHost, FsPool, op::file_from_raw};
use hio_test_support::tmp_path;
use hio_trait::IoResult;

/// Loop state the generic file operations reach through [`FsBlockHost`].
struct TestHost {
  /// Owner shared with the adopted file handles.
  owner: Rc<()>,
}

impl FsBlockHost for TestHost {
  type Owner = ();

  fn owner(&self) -> &Rc<Self::Owner> {
    &self.owner
  }

  fn fs_pool_started(&self) -> bool {
    false
  }

  fn fs_pool(&self) -> IoResult<&Rc<FsPool>> {
    unreachable!("adoption never starts the disk pool")
  }
}

#[test]
fn file_from_raw_marks_the_adopted_descriptor_close_on_exec() {
  let host = TestHost { owner: Rc::new(()) };
  let path = tmp_path("cloexec");
  let raw = File::create(&path).expect("create temp file").into_raw_fd();
  // Clear the flag first so the assertion below proves adoption set it rather
  // than inheriting it from the descriptor `File::create` returned.
  assert_eq!(
    // SAFETY: `raw` is open and owned by this test until adoption below.
    unsafe { libc::fcntl(raw, libc::F_SETFD, 0) },
    0,
    "clear FD_CLOEXEC"
  );
  // SAFETY: exclusive ownership moves from `into_raw_fd` into the adoption call.
  let file = unsafe { file_from_raw(&host, raw) }.expect("adopt raw fd");
  // SAFETY: the handle still owns an open descriptor, and `F_GETFD` only reads
  // its descriptor flags.
  let flags = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_GETFD) };
  assert!(flags >= 0, "read back descriptor flags");
  assert_ne!(
    flags & libc::FD_CLOEXEC,
    0,
    "adopted descriptor must stay close-on-exec"
  );
  drop(file);
  let _ = fs::remove_file(&path);
}
