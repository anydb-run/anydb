#![cfg(all(unix, feature = "proc"))]
#![cfg(not(miri))]

//! Child environment encoding and signal delivery.

use std::{
  os::fd::{AsRawFd, FromRawFd, OwnedFd},
  process,
};

use hio_posix::proc::{build_envp, encode_env_pair, lift_fd, proc_kill};
use hio_trait::{PathView, ProcSignal};
use libc::{F_GETFD, FD_CLOEXEC, fcntl, pipe};

#[test]
fn encodes_one_environment_pair() {
  let pair = encode_env_pair(b"HIO_KEY", b"value").expect("a plain pair encodes");
  assert_eq!(pair.to_bytes(), b"HIO_KEY=value");
  assert!(
    encode_env_pair(b"HIO_KEY", b"a\0b").is_err(),
    "an interior NUL byte is rejected"
  );
}

#[test]
fn override_replaces_the_host_entry_once() {
  let env_li = [(PathView::new(b"HIO_TEST_OVERRIDE"), PathView::new(b"1"))];
  let merged = build_envp(&env_li).expect("the environment merges");
  let hits = merged
    .iter()
    .filter(|entry| entry.to_bytes().starts_with(b"HIO_TEST_OVERRIDE="))
    .count();
  assert_eq!(hits, 1, "the host entry is replaced, not duplicated");
  assert!(
    merged
      .iter()
      .any(|entry| entry.to_bytes() == b"HIO_TEST_OVERRIDE=1"),
    "the caller value wins over the host value"
  );
}

#[test]
fn duplicate_override_key_keeps_only_the_last_value() {
  let env_li = [
    (PathView::new(b"HIO_DUP"), PathView::new(b"first")),
    (PathView::new(b"HIO_DUP"), PathView::new(b"second")),
  ];
  let merged = build_envp(&env_li).expect("the environment merges");
  let hit_li: Vec<&[u8]> = merged
    .iter()
    .map(|entry| entry.to_bytes())
    .filter(|entry| entry.starts_with(b"HIO_DUP="))
    .collect();
  assert_eq!(hit_li.len(), 1, "the key must appear exactly once");
  assert_eq!(
    hit_li[0], b"HIO_DUP=second",
    "the later value must win over the earlier one"
  );
}

#[test]
fn rejects_an_environment_key_with_an_equals_sign() {
  let env_li = [(PathView::new(b"A=B"), PathView::new(b"1"))];
  assert!(build_envp(&env_li).is_err());
  let empty = [(PathView::new(b""), PathView::new(b"1"))];
  assert!(build_envp(&empty).is_err());
}

#[test]
fn delivers_a_signal_to_this_process() {
  // Resuming an already running process is a no-op, so this proves delivery
  // without changing the test process state.
  proc_kill(process::id(), ProcSignal::Resume).expect("the own pid is signalable");
  assert!(
    proc_kill(0, ProcSignal::Resume).is_err(),
    "a zero pid is rejected before the kernel call"
  );
}

#[test]
fn lift_fd_raises_low_descriptor_with_cloexec_and_keeps_high() {
  let mut fds = [0; 2];
  // SAFETY: `fds` points to two writable descriptor slots.
  assert_eq!(unsafe { pipe(fds.as_mut_ptr()) }, 0);
  // SAFETY: freshly created pipe ends.
  let rd = unsafe { OwnedFd::from_raw_fd(fds[0]) };
  // SAFETY: freshly created pipe ends.
  let wr = unsafe { OwnedFd::from_raw_fd(fds[1]) };

  let min_fd = wr.as_raw_fd().max(32) + 8;
  let lifted = lift_fd(rd, min_fd).expect("lift descriptor above min_fd");
  assert!(lifted.as_raw_fd() >= min_fd);
  // SAFETY: probing valid owned descriptor flags.
  let flags = unsafe { fcntl(lifted.as_raw_fd(), F_GETFD) };
  assert!(flags >= 0 && (flags & FD_CLOEXEC) != 0);

  let raw_before = lifted.as_raw_fd();
  let kept = lift_fd(lifted, min_fd).expect("already-high descriptor stays untouched");
  assert_eq!(kept.as_raw_fd(), raw_before);
  drop(wr);
}
