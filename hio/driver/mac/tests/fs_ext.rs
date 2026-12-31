#![cfg(all(target_os = "macos", feature = "fs"))]
#![expect(
  clippy::disallowed_types,
  reason = "integration tests share process-wide fixtures across threads with a lock and counters"
)]

//! Integration tests for [`FsExtDriver`] on macOS APFS.

#![expect(
  clippy::disallowed_methods,
  reason = "the test spawns a child process to exercise cross-process file locking"
)]
use std::{
  env, fs,
  io::Write,
  os::fd::{AsRawFd, IntoRawFd},
  path::PathBuf,
  process::{self, Command},
  sync::atomic::{AtomicU64, Ordering},
};

use fs::{File, OpenOptions};
use hio_exec::Executor;
use hio_mac::MacDriver;
use hio_trait::{DriverCfg, FsDriver, FsExtDriver, OpenOpt};
use libc::{EBADF, F_SETLK, F_WRLCK, S_IFMT, S_IFREG, SEEK_SET, flock, off_t};

static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

struct TempDir {
  dir: PathBuf,
}

impl TempDir {
  fn new(tag: &str) -> Self {
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let dir = env::temp_dir().join(format!("hio_mac_fs_ext_{}_{tag}_{seq}", process::id()));
    fs::create_dir_all(&dir).expect("create temp dir");
    Self { dir }
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.dir);
  }
}

fn try_child_flock(path: &str, off: u64, len: u64) -> i32 {
  let f = OpenOptions::new()
    .read(true)
    .write(true)
    .open(path)
    .expect("child open lock file");
  let fl = flock {
    l_start: off as off_t,
    l_len: len as off_t,
    l_pid: 0,
    l_type: F_WRLCK,
    l_whence: SEEK_SET as i16,
  };
  // SAFETY: valid open fd and initialized flock struct.
  let rc = unsafe { libc::fcntl(f.as_raw_fd(), F_SETLK, &raw const fl) };
  if rc >= 0 { 0 } else { 2 }
}

#[test]
fn stat_apfs_birthtime_and_file_from_raw() {
  if let Ok(path) = env::var("HIO_TEST_LOCK_HELPER") {
    process::exit(try_child_flock(&path, 16, 16));
  }

  let tmp = TempDir::new("raw");
  let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("driver");
  let exec = Executor::new(driver);

  exec.block_on(async {
    let path = tmp.dir.join("stat_raw.bin");
    let mut opt = OpenOpt::new();
    opt.read = true;
    opt.write = true;
    opt.create = true;
    opt.truncate = true;
    let file = exec.driver().file_open(vp(&path), opt).await.expect("open");
    let (w_res, _) = exec
      .driver()
      .file_write_at(&file, b"hello_apfs".to_vec(), 0)
      .await;
    assert_eq!(w_res.expect("write"), 10);

    let st_file = exec.driver().file_stat(&file).await.expect("fstat");
    let st_path = exec.driver().fs_stat(vp(&path)).await.expect("stat");
    assert_eq!(st_file.size, 10);
    assert_eq!(st_path.size, 10);
    assert!(st_file.ino > 0);
    assert_eq!(st_file.ino, st_path.ino);
    assert!(st_file.nlink >= 1);
    assert_eq!(st_file.mode & (S_IFMT as u32), S_IFREG as u32);
    assert!(st_file.birthtime_ns.is_some());
    assert!(st_path.birthtime_ns.is_some());
    exec.driver().file_close(file).await.expect("close");

    // Reject invalid raw descriptor without closing anything else.
    // SAFETY: testing documented invalid `-1` rejection path.
    let bad = unsafe { exec.driver().file_from_raw(-1) };
    assert_eq!(bad.expect_err("reject -1").raw_os_error(), Some(EBADF));

    // Adopt a pre-opened std file descriptor.
    let raw_path = tmp.dir.join("adopted.txt");
    {
      let mut std_f = File::create(&raw_path).expect("create");
      std_f.write_all(b"adopted_ok").expect("write std");
    }
    let opened = OpenOptions::new()
      .read(true)
      .write(true)
      .open(&raw_path)
      .expect("reopen");
    let raw_fd = opened.into_raw_fd();
    // SAFETY: exclusive ownership moved from `into_raw_fd` above.
    let adopted = unsafe { exec.driver().file_from_raw(raw_fd) }.expect("adopt raw fd");
    let (r_res, r_buf) = exec.driver().file_read_at(&adopted, vec![0u8; 16], 0).await;
    assert_eq!(r_res.expect("read adopted"), 10);
    assert_eq!(&r_buf[..10], b"adopted_ok");
    exec
      .driver()
      .file_close(adopted)
      .await
      .expect("close adopted");
  });
}

#[test]
fn scatter_gather_readv_writev_and_range_lock() {
  let tmp = TempDir::new("vec_lock");
  let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("driver");
  let exec = Executor::new(driver);

  exec.block_on(async {
    let path = tmp.dir.join("vec_lock.bin");
    let mut opt = OpenOpt::new();
    opt.read = true;
    opt.write = true;
    opt.create = true;
    opt.truncate = true;
    let file = exec.driver().file_open(vp(&path), opt).await.expect("open");

    let chunk_li = vec![b"AAA".to_vec(), b"BBBBBB".to_vec(), b"CCCC".to_vec()];
    let (w_res, _chunk_li) = exec.driver().file_writev_at(&file, chunk_li, 64).await;
    assert_eq!(w_res.expect("writev"), 13);

    let r_buf_li = vec![vec![0u8; 3], vec![0u8; 6], vec![0u8; 8]];
    let (r_res, r_buf_li) = exec.driver().file_readv_at(&file, r_buf_li, 64).await;
    assert_eq!(r_res.expect("readv"), 13);
    assert_eq!(&r_buf_li[0], b"AAA");
    assert_eq!(&r_buf_li[1], b"BBBBBB");
    assert_eq!(&r_buf_li[2], b"CCCC");

    // Acquire exclusive range lock [0, 64) and confirm cross-process contention on [16, 32).
    assert!(
      exec
        .driver()
        .file_try_lock_range(&file, 0, 64, true)
        .await
        .expect("lock range")
    );

    let exe = env::current_exe().expect("current_exe");
    let out1 = Command::new(&exe)
      .arg("--exact")
      .arg("stat_apfs_birthtime_and_file_from_raw")
      .env("HIO_TEST_LOCK_HELPER", &path)
      .output()
      .expect("spawn helper 1");
    assert_eq!(
      out1.status.code(),
      Some(2),
      "expected CONFLICT (exit 2), got {:?}",
      out1.status
    );

    // Unlock range and verify child can now acquire it cleanly.
    exec
      .driver()
      .file_unlock_range(&file, 0, 64)
      .await
      .expect("unlock range");

    let out2 = Command::new(&exe)
      .arg("--exact")
      .arg("stat_apfs_birthtime_and_file_from_raw")
      .env("HIO_TEST_LOCK_HELPER", &path)
      .output()
      .expect("spawn helper 2");
    assert_eq!(
      out2.status.code(),
      Some(0),
      "expected ACQUIRED (exit 0), got {:?}",
      out2.status
    );

    exec.driver().file_close(file).await.expect("close");
  });
}

#[test]
fn link_and_nanosecond_timestamp() {
  let tmp = TempDir::new("links");
  let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("driver");
  let exec = Executor::new(driver);

  exec.block_on(async {
    let target = tmp.dir.join("target.txt");
    let sym = tmp.dir.join("sym.txt");
    let hard = tmp.dir.join("hard.txt");
    fs::write(&target, b"link_data").expect("write target");

    exec
      .driver()
      .fs_symlink(vp(&target), vp(&sym))
      .await
      .expect("symlink");
    let link_val = exec
      .driver()
      .fs_read_link(vp(&sym))
      .await
      .expect("readlink");
    assert_eq!(link_val.as_os_str(), target.as_os_str());

    exec
      .driver()
      .fs_hard_link(vp(&target), vp(&hard))
      .await
      .expect("hardlink");
    let st = exec.driver().fs_stat(vp(&target)).await.expect("stat");
    assert_eq!(st.nlink, 2);

    let atime_ns = 1_700_000_000_123_456_000i64;
    let mtime_ns = 1_700_000_001_654_321_000i64;
    exec
      .driver()
      .fs_set_time(vp(&target), Some(atime_ns), Some(mtime_ns))
      .await
      .expect("set time");
    let updated = exec
      .driver()
      .fs_stat(vp(&target))
      .await
      .expect("stat updated");
    assert_eq!(updated.mtime_ns, mtime_ns);
    assert_eq!(updated.atime_ns, atime_ns);
  });
}

use std::path::Path as StdPath;

use hio_trait::PathView;

/// Borrows `path` as the contract view.
fn vp<T: AsRef<StdPath> + ?Sized>(path: &T) -> PathView<'_> {
  PathView::from(path.as_ref())
}
