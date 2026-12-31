#![cfg(all(unix, feature = "fs"))]

//! Flag synthesis for opens and durability flushes.

use std::{
  env,
  fs::{self, File},
  io::{ErrorKind, Write},
  os::fd::AsRawFd,
  process,
};

use hio_posix::fs::{open_flag, sync_fd};
use hio_trait::{OpenOpt, SyncMode};

#[test]
fn rejects_a_read_only_truncate_open() {
  let opt = OpenOpt {
    read: true,
    truncate: true,
    ..OpenOpt::default()
  };
  let err = open_flag(&opt).expect_err("a read-only truncate open is rejected");
  assert_eq!(
    err.kind(),
    ErrorKind::InvalidInput,
    "the rejection is an invalid-input error"
  );
}

#[test]
fn rejects_an_open_without_access() {
  let err = open_flag(&OpenOpt::new()).expect_err("a no-access open is rejected");
  assert_eq!(
    err.kind(),
    ErrorKind::InvalidInput,
    "the rejection is an invalid-input error"
  );
}

#[test]
fn every_sync_mode_flushes_a_written_file() {
  let path = env::temp_dir().join(format!("hio_posix_sync_{}", process::id()));
  let mut file = File::create(&path).expect("temp file");
  file.write_all(b"durable").expect("write");
  for mode in [SyncMode::Data, SyncMode::Barrier, SyncMode::Full] {
    sync_fd(file.as_raw_fd(), mode).expect("flush");
  }
  drop(file);
  fs::remove_file(&path).expect("remove temp file");
}
