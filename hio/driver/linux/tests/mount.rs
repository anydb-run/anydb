#![cfg(all(target_os = "linux", feature = "watch"))]
#![cfg(not(miri))]

//! Integration tests of [`MountWatchDriver`] on both Linux event loops.
//!
//! The snapshot and lifecycle cases run against `io_uring` and `epoll`. The
//! event case needs a real mount-table change, so it re-executes this binary
//! inside a private user and mount namespace and mounts a `tmpfs` there; a host
//! that forbids unprivileged namespaces skips the case instead of failing.

#![expect(
  clippy::disallowed_macros,
  reason = "the test binary reports skipped platform cases on stderr"
)]
#![expect(
  clippy::disallowed_methods,
  reason = "the test crosses a real thread boundary to exercise the cross-core wake and process path"
)]
pub mod support;

use std::{
  env,
  ffi::CString,
  fs,
  future::Future,
  io,
  os::unix::ffi::OsStrExt,
  path::{Path, PathBuf},
  pin::pin,
  process::{self, Command},
  ptr,
  sync::atomic::{AtomicU32, Ordering},
  task::{Context, Poll, Waker},
  thread,
  time::{Duration, Instant},
};

use hio_linux::{LinuxBackend, LinuxDriver, LinuxMountWatchHandle};
use hio_trait::{ErrorKind, IoDriver, MountEvent, MountEventKind, MountWatchDriver};
use support::try_driver;

/// Wall-clock bound of one asynchronous operation.
const OP_TIMEOUT: Duration = Duration::from_secs(10);

/// Variable that tells the re-executed child to run the real mount case.
const LIVE_ENV: &str = "HIO_LINUX_MOUNT_LIVE";

/// Exact name of the case the child re-runs.
const LIVE_TEST: &str = "mount_event_reports_new_and_removed_mount";

/// Counter that keeps the temporary directories of one run apart.
#[expect(
  clippy::disallowed_types,
  reason = "parallel test threads share one directory sequence"
)]
static DIR_SEQ: AtomicU32 = AtomicU32::new(0);

/// Drives `fut` to completion on `driver`, waiting between polls.
fn block_on<F: Future>(driver: &LinuxDriver, fut: F) -> F::Output {
  support::block_on_with(driver, fut, OP_TIMEOUT, support::WAIT_SLICE)
}

/// Temporary tree removed when the case that created it ends.
struct TempDir {
  /// Root of the tree this guard owns.
  path: PathBuf,
}

impl TempDir {
  /// Creates one empty tree under the system temporary directory.
  fn new(tag: &str) -> Self {
    let id = DIR_SEQ.fetch_add(1, Ordering::Relaxed);
    let path = env::temp_dir().join(format!("hio_linux_mount_{tag}_{}_{id}", process::id()));
    let _ = fs::remove_dir_all(&path);
    fs::create_dir_all(&path).expect("temporary directory creation failed");
    Self { path }
  }

  /// Root of the tree.
  fn path(&self) -> &Path {
    &self.path
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.path);
  }
}

/// Runs `case` against both event loops, skipping an unavailable one.
fn run_both(mut case: impl FnMut(&LinuxDriver, &Path)) {
  for backend in [LinuxBackend::IoUring, LinuxBackend::Epoll] {
    let Some(driver) = try_driver(backend) else {
      continue;
    };
    let dir = TempDir::new(&format!("{backend:?}"));
    case(&driver, dir.path());
  }
}

/// Whether `ev_li` holds `kind` for the exact mount point `path`.
fn has_mount(ev_li: &[MountEvent], kind: MountEventKind, path: &Path) -> bool {
  ev_li
    .iter()
    .any(|event| event.kind == kind && event.mount_point.as_bytes() == path.as_os_str().as_bytes())
}

/// Keeps draining the watch until `pred` accepts the accumulated events.
fn wait_until(
  driver: &LinuxDriver,
  watch: &LinuxMountWatchHandle,
  ev_li: &mut Vec<MountEvent>,
  pred: impl Fn(&[MountEvent]) -> bool,
) {
  let deadline = Instant::now() + OP_TIMEOUT;
  while !pred(ev_li) {
    assert!(
      Instant::now() < deadline,
      "timed out waiting for mount events: {ev_li:?}"
    );
    block_on(driver, driver.mount_watch_next(watch, ev_li)).expect("mount watch next failed");
  }
}

/// Mounts one `tmpfs` at `target`.
fn mount_tmpfs(target: &Path) -> io::Result<()> {
  let cpath = CString::new(target.as_os_str().as_bytes())
    .map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))?;
  // SAFETY: every pointer is a NUL-terminated string alive for the call, the
  // data pointer is null as `tmpfs` takes no options, and no memory is shared.
  let rc = unsafe {
    libc::mount(
      c"none".as_ptr(),
      cpath.as_ptr(),
      c"tmpfs".as_ptr(),
      0,
      ptr::null(),
    )
  };
  if rc == 0 {
    Ok(())
  } else {
    Err(io::Error::last_os_error())
  }
}

/// Unmounts the filesystem at `target`.
fn unmount(target: &Path) -> io::Result<()> {
  let cpath = CString::new(target.as_os_str().as_bytes())
    .map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))?;
  // SAFETY: `cpath` is a NUL-terminated string alive for the call and the flag
  // is zero, so only the named mount is detached.
  let rc = unsafe { libc::umount2(cpath.as_ptr(), 0) };
  if rc == 0 {
    Ok(())
  } else {
    Err(io::Error::last_os_error())
  }
}

#[test]
fn mount_list_reports_a_mount_point() {
  run_both(|driver, _dir| {
    let event_li = block_on(driver, driver.mount_list()).expect("snapshot the mount table");
    assert!(
      !event_li.is_empty(),
      "a Linux host always mounts at least its root filesystem"
    );
    for event in &event_li {
      assert_eq!(
        event.kind,
        MountEventKind::Mounted,
        "a snapshot entry is a mount: {event:?}"
      );
      assert!(
        !event.mount_point.is_empty(),
        "a mount point is never empty: {event:?}"
      );
      assert!(
        !event.fs_type.is_empty(),
        "a mount names its filesystem type: {event:?}"
      );
    }
    // A synthetic mount such as `nsfs` refuses `statfs` and keeps the default
    // geometry, so at least one real filesystem must still report a block size.
    assert!(
      event_li.iter().any(|event| event.vol_info.block_size > 0),
      "no mounted volume reported a transfer block size: {event_li:?}"
    );
    for pair in event_li.windows(2) {
      assert!(
        pair[0].mount_point.as_bytes() < pair[1].mount_point.as_bytes(),
        "the snapshot is not strictly sorted: {pair:?}"
      );
    }
  });
}

#[test]
fn mount_watch_open_close_and_drop_is_idempotent() {
  run_both(|driver, _dir| {
    let first = driver
      .mount_watch_open()
      .expect("open the first mount watch");
    let second = driver
      .mount_watch_open()
      .expect("open the second mount watch");
    driver
      .mount_watch_close(first)
      .expect("close the first mount watch");
    // Dropping a watch must release its registration exactly like a close.
    drop(second);
    let third = driver.mount_watch_open().expect("reopen the mount watch");
    driver
      .mount_watch_close(third)
      .expect("close the reopened watch");
    // The loop stays usable for a full snapshot after every watch is gone.
    let event_li = block_on(driver, driver.mount_list()).expect("snapshot after closing");
    assert!(!event_li.is_empty());
  });
}

#[test]
fn cancelled_wait_leaves_the_driver_usable() {
  run_both(|driver, _dir| {
    let watch = driver.mount_watch_open().expect("open the mount watch");
    let mut out_li = Vec::new();
    let deadline = Instant::now() + OP_TIMEOUT;
    loop {
      let polled = {
        // Dropping the future must cancel the ring entry, or clear the readiness
        // waker, without disturbing the handle's snapshot.
        let mut fut = pin!(driver.mount_watch_next(&watch, &mut out_li));
        fut.as_mut().poll(&mut Context::from_waker(Waker::noop()))
      };
      match polled {
        Poll::Pending => break,
        // A concurrent host mount change can satisfy the wait before it parks;
        // consume the event and park again on the now-settled table.
        Poll::Ready(Ok(_)) => assert!(
          Instant::now() < deadline,
          "the mount table never settled for the cancelled-wait case"
        ),
        Poll::Ready(Err(err)) => panic!("the mount wait failed: {err}"),
      }
    }
    let other = driver
      .mount_watch_open()
      .expect("open a watch after a cancelled wait");
    driver
      .mount_watch_close(other)
      .expect("close the second watch");
    driver
      .mount_watch_close(watch)
      .expect("close the cancelled watch");
    let event_li = block_on(driver, driver.mount_list()).expect("snapshot after a cancelled wait");
    assert!(!event_li.is_empty());
  });
}

#[test]
fn foreign_backend_is_rejected() {
  #[cfg(all(feature = "uring", feature = "poll"))]
  {
    let Some(owner) = try_driver(LinuxBackend::IoUring) else {
      return;
    };
    let Some(other) = try_driver(LinuxBackend::Epoll) else {
      return;
    };
    let watch = owner.mount_watch_open().expect("open the mount watch");
    let mut out_li = Vec::new();
    let err = block_on(&other, other.mount_watch_next(&watch, &mut out_li))
      .expect_err("a readiness loop awaited a completion-loop mount watch");
    assert_eq!(err.kind(), ErrorKind::InvalidInput);
    let err = other
      .mount_watch_close(watch)
      .expect_err("a readiness loop closed a completion-loop mount watch");
    assert_eq!(err.kind(), ErrorKind::InvalidInput);
    // The rejected close handed the handle to its own loop's drop path, so a
    // fresh watch opens and closes cleanly.
    let again = owner.mount_watch_open().expect("reopen the mount watch");
    owner
      .mount_watch_close(again)
      .expect("close the reopened watch");
  }
}

#[test]
fn foreign_driver_of_same_backend_is_rejected() {
  for backend in [LinuxBackend::IoUring, LinuxBackend::Epoll] {
    let Some(owner) = try_driver(backend) else {
      continue;
    };
    let Some(other) = try_driver(backend) else {
      continue;
    };
    let watch = owner.mount_watch_open().expect("open the mount watch");
    let mut out_li = Vec::new();
    let err = block_on(&other, other.mount_watch_next(&watch, &mut out_li))
      .expect_err("another loop awaited a mount watch it does not own");
    assert_eq!(err.kind(), ErrorKind::InvalidInput);
    let err = other
      .mount_watch_close(watch)
      .expect_err("another loop closed a mount watch it does not own");
    assert_eq!(err.kind(), ErrorKind::InvalidInput);
  }
}

#[test]
fn mount_event_reports_new_and_removed_mount() {
  if env::var_os(LIVE_ENV).is_some() {
    live_mount_event();
    return;
  }
  let exe = env::current_exe().expect("resolve the test binary");
  let output = Command::new("unshare")
    .args(["-Urm", "--"])
    .arg(&exe)
    .args(["--exact", LIVE_TEST, "--nocapture"])
    .env(LIVE_ENV, "1")
    .env("LC_ALL", "C")
    .env("LANG", "C")
    .env_remove("LANGUAGE")
    .output();
  match output {
    Ok(output) if output.status.success() => {}
    Ok(output) => {
      let stderr = String::from_utf8_lossy(&output.stderr);
      // A host that forbids unprivileged namespaces cannot run this case.
      if stderr.contains("Operation not permitted") || stderr.contains("unshare failed") {
        eprintln!("skipping the live mount event case: {stderr}");
      } else {
        panic!("the user-namespace mount case failed: {stderr}");
      }
    }
    Err(err) if err.kind() == io::ErrorKind::NotFound => {
      eprintln!("skipping the live mount event case: unshare is unavailable");
    }
    Err(err) => panic!("could not re-execute the test under unshare: {err}"),
  }
}

/// Runs one mount operation from another thread after a short delay.
///
/// The delay lets the watcher park first, so the case proves the loop is woken
/// by the kernel notification instead of finding the change in its pre-wait
/// diff. Mount namespaces are shared by every thread of the process, so the
/// helper's mount reaches this test's own `/proc/self/mountinfo`.
fn mount_later(path: PathBuf, on: bool) -> thread::JoinHandle<io::Result<()>> {
  thread::spawn(move || {
    thread::sleep(Duration::from_millis(50));
    if on {
      mount_tmpfs(&path)
    } else {
      unmount(&path)
    }
  })
}

/// Mounts and unmounts one `tmpfs` on each backend while the watcher is parked.
fn live_mount_event() {
  run_both(|driver, dir| {
    let mount_point = dir.join("mnt");
    fs::create_dir_all(&mount_point).expect("create the mount point");

    // Probe the namespace before the watch exists, so a host that forbids the
    // mount reports a skip instead of stranding the parked watcher.
    match mount_tmpfs(&mount_point) {
      Ok(()) => unmount(&mount_point).expect("unmount the probe"),
      Err(err) if err.raw_os_error() == Some(libc::EPERM) => {
        eprintln!("skipping the live mount event case: {err}");
        return;
      }
      Err(err) => panic!("mount failed: {err}"),
    }

    let watch = driver.mount_watch_open().expect("open the mount watch");
    let mut ev_li = Vec::new();

    let mount_thread = mount_later(mount_point.clone(), true);
    wait_until(driver, &watch, &mut ev_li, |ev| {
      has_mount(ev, MountEventKind::Mounted, &mount_point)
    });
    mount_thread
      .join()
      .expect("the mount thread panicked")
      .expect("mount the tmpfs");

    let unmount_thread = mount_later(mount_point.clone(), false);
    wait_until(driver, &watch, &mut ev_li, |ev| {
      has_mount(ev, MountEventKind::Unmounted, &mount_point)
    });
    unmount_thread
      .join()
      .expect("the unmount thread panicked")
      .expect("unmount the tmpfs");

    // A consumed notification must let the loop sleep: a priority flag that
    // stayed asserted would make every turn return immediately.
    let idle_start = Instant::now();
    driver
      .submit_wait(Some(Duration::from_millis(100)))
      .expect("idle wait");
    assert!(
      idle_start.elapsed() >= Duration::from_millis(50),
      "the loop kept spinning on the mount descriptor"
    );

    driver
      .mount_watch_close(watch)
      .expect("close the mount watch");
  });
}
