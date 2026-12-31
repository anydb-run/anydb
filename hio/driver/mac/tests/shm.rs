#![cfg(all(target_os = "macos", feature = "shm"))]
#![expect(
  clippy::disallowed_types,
  reason = "integration tests share process-wide fixtures across threads with a lock and counters"
)]

//! Integration tests for [`ShmDriver`] on macOS and full multi-process E2E SHM + `SCM_RIGHTS` + `SharedPark`.

#[cfg(all(feature = "uds", feature = "proc", feature = "watch"))]
use core::sync::atomic::{AtomicU32, Ordering as AtomOrd};
#[cfg(all(feature = "uds", feature = "proc", feature = "watch"))]
use std::{
  env,
  ffi::OsStr,
  fs,
  future::{Future, poll_fn},
  path::{Path, PathBuf},
  pin::pin,
  process,
  sync::atomic::{AtomicU64, Ordering},
  task::Poll,
  time::Duration,
};
use std::{
  mem::align_of,
  ptr::{NonNull, slice_from_raw_parts},
  slice::from_raw_parts_mut,
};

#[cfg(all(feature = "uds", feature = "proc", feature = "watch"))]
use hio_exec::Executor;
use hio_mac::MacDriver;
#[cfg(all(feature = "uds", feature = "proc", feature = "watch"))]
use hio_queue::{OsSharedPark, ShmSpscRing};
use hio_trait::{DriverCfg, ShmDriver, ShmRegion};
#[cfg(all(feature = "uds", feature = "proc", feature = "watch"))]
use hio_trait::{
  NetDriver, ProcExitStatus, ProcSpawnDriver, SharedPark, SpawnOpt, StdioMode, SyncScope,
  UdsDriver, UdsHandlePassDriver, WaitOutcome, WatchDriver,
};
use libc::{EBADF, dup};

#[test]
fn shm_create_and_adopt_coherent_mapping() {
  let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("driver");
  // SAFETY: verifying invalid negative descriptor rejection.
  match unsafe { driver.shm_from_raw(-1, 4096) } {
    Ok(_) => panic!("expected EBADF rejection for -1"),
    Err(err) => assert_eq!(err.raw_os_error(), Some(EBADF)),
  }

  let shm1 = driver.shm_create(4096).expect("shm_create");
  assert_eq!(shm1.len(), 4096);
  let raw_fd = driver.shm_raw_handle(&shm1);
  // SAFETY: `dup` duplicates a live open shm descriptor into a distinct owned fd.
  let dup_fd = unsafe { dup(raw_fd) };
  assert!(dup_fd >= 0);
  // SAFETY: `dup_fd` is newly opened and transferred into `shm_from_raw`.
  let shm2 = unsafe { driver.shm_from_raw(dup_fd, 4096) }.expect("shm_from_raw");

  // SAFETY: `shm2` maps 4096 writable bytes uniquely touched before reading back.
  unsafe {
    let s2 = from_raw_parts_mut(shm2.as_mut_ptr(), shm2.len());
    s2[..8].copy_from_slice(b"OPENOSQ0");
  }
  // SAFETY: `shm1` maps the same backing shared memory object.
  let s1 = unsafe { &*slice_from_raw_parts(shm1.as_ptr(), shm1.len()) };
  assert_eq!(&s1[..8], b"OPENOSQ0");
}

#[cfg(all(feature = "uds", feature = "proc", feature = "watch"))]
mod e2e_multi_proc {
  use super::*;

  static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

  struct TempDir {
    dir: PathBuf,
  }

  impl TempDir {
    fn new(tag: &str) -> Self {
      let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
      let dir = env::temp_dir().join(format!("hio_mac_shm_e2e_{}_{tag}_{seq}", process::id()));
      fs::create_dir_all(&dir).expect("create temp dir");
      Self { dir }
    }
  }

  impl Drop for TempDir {
    fn drop(&mut self) {
      let _ = fs::remove_dir_all(&self.dir);
    }
  }

  /// Casts an aligned mapped SHM offset pointer to `&'a AtomicU32`.
  unsafe fn shm_atom<'a, T>(ptr: *const u8, off: usize) -> &'a T {
    debug_assert!(ptr.addr().is_multiple_of(align_of::<T>()));
    // SAFETY: caller guarantees mapped shared memory at aligned offset `off`.
    unsafe { &*ptr.add(off).cast::<T>() }
  }

  fn run_child(sock_path: &Path) {
    let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("child driver");
    let exec = Executor::new(driver);
    exec.block_on(async {
      let sock = exec
        .driver()
        .uds_connect(vp(sock_path))
        .await
        .expect("child uds_connect");
      let mut handle_li = Vec::new();
      let (rc_res, _) = exec
        .driver()
        .uds_recv_with_handle(&sock, vec![0u8; 4], &mut handle_li)
        .await;
      assert_eq!(rc_res.expect("child recv handle"), 1);
      assert_eq!(handle_li.len(), 1);
      let shm_fd = handle_li[0];

      // SAFETY: `shm_fd` was atomically received over `SCM_RIGHTS` with length 8192.
      let shm = unsafe { exec.driver().shm_from_raw(shm_fd, 8192) }.expect("child shm_from_raw");
      // SAFETY: parent initialized `ShmSpscRing` in the first 4096 bytes before passing handle.
      let ring = unsafe { ShmSpscRing::<u64>::attach_shm(&shm) }.expect("child attach ring");
      assert_eq!(ring.try_push(101), Ok(()));
      assert_eq!(ring.try_push(202), Ok(()));
      assert_eq!(ring.try_push(303), Ok(()));

      // SAFETY: offset 4096 is 4096-byte aligned within the 8192-byte region for AtomicU32 signal.
      let park_atom = unsafe { shm_atom::<AtomicU32>(shm.as_ptr(), 4096) };
      park_atom.store(1, AtomOrd::Release);
      OsSharedPark
        .wake_one(SyncScope::CrossProcessShared, park_atom)
        .expect("child wake parent");

      exec
        .driver()
        .sock_close(sock)
        .await
        .expect("child close sock");
    });
  }

  #[test]
  fn cross_process_shm_scm_rights_ring_and_park() {
    if let Ok(sock) = env::var("HIO_MAC_SHM_CHILD_SOCK") {
      run_child(Path::new(&sock));
      return;
    }

    let tmp = TempDir::new("e2e");
    let sock_path = tmp.dir.join("bus.sock");
    let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("parent driver");
    let exec = Executor::new(driver);

    exec.block_on(async {
      let shm = exec.driver().shm_create(8192).expect("shm_create 8192");
      // SAFETY: `shm` exposes 8192 writable bytes cleanly split at 4096.
      let ring_buf = unsafe { from_raw_parts_mut(shm.as_mut_ptr(), 4096) };
      // SAFETY: page-aligned 4096-byte slice initialized cleanly in parent before child spawn.
      let ring = unsafe {
        ShmSpscRing::<u64>::init_raw(
          NonNull::new(ring_buf.as_mut_ptr()).expect("nonnull"),
          ring_buf.len(),
          32,
        )
      }
      .expect("init spsc ring");

      let listener = exec.driver().uds_bind(vp(&sock_path)).expect("bind bus");
      exec.driver().uds_listen(&listener, 4).expect("listen bus");

      let exe = env::current_exe().expect("current_exe");
      let arg_li = [
        vp(OsStr::new("--exact")),
        vp(OsStr::new(
          "e2e_multi_proc::cross_process_shm_scm_rights_ring_and_park",
        )),
      ];
      let env_li = [(
        vp(OsStr::new("HIO_MAC_SHM_CHILD_SOCK")),
        vp(sock_path.as_os_str()),
      )];
      let opt = SpawnOpt::new()
        .with_arg_li(&arg_li)
        .with_env_li(&env_li)
        .with_stdin(StdioMode::Null)
        .with_stdout(StdioMode::Inherit)
        .with_stderr(StdioMode::Inherit);

      let child = exec
        .driver()
        .proc_spawn(vp(&exe), &opt, &[])
        .expect("spawn child");

      // The exit watch is armed here, before the handshake releases the child,
      // so `EVFILT_PROC` is registered while the child is still alive. A late
      // registration would otherwise race the exit and surface as `ESRCH`.
      let mut exit_fut = pin!(exec.driver().proc_wait_exit(child.pid));
      poll_fn(|cx| match exit_fut.as_mut().poll(cx) {
        Poll::Pending => Poll::Ready(()),
        Poll::Ready(Ok(status)) => panic!("child exit {status:?} before the handshake"),
        Poll::Ready(Err(err)) => panic!("child exit watch failed before the handshake: {err}"),
      })
      .await;

      let srv_u = exec
        .driver()
        .uds_accept_unbound(&listener)
        .await
        .expect("accept child");
      let srv = exec.driver().sock_adopt(srv_u).expect("adopt srv");
      let raw_shm = exec.driver().shm_raw_handle(&shm);
      let (s_res, _) = exec
        .driver()
        .uds_send_with_handle(&srv, b"S".to_vec(), &[raw_shm])
        .await;
      assert_eq!(s_res.expect("send shm fd"), 1);

      // SAFETY: offset 4096 is page-aligned inside 8192-byte region.
      let park_atom = unsafe { shm_atom::<AtomicU32>(shm.as_ptr(), 4096) };
      while park_atom.load(AtomOrd::Acquire) == 0 {
        let out = OsSharedPark
          .wait_u32(
            SyncScope::CrossProcessShared,
            park_atom,
            0,
            Some(Duration::from_secs(5)),
          )
          .expect("parent shared park");
        assert_ne!(out, WaitOutcome::TimedOut, "child wake timed out");
      }

      assert_eq!(ring.try_pop(), Some(101));
      assert_eq!(ring.try_pop(), Some(202));
      assert_eq!(ring.try_pop(), Some(303));
      assert_eq!(ring.try_pop(), None);

      let exit = exit_fut.await.expect("proc_wait_exit");
      assert_eq!(exit, ProcExitStatus::Exited(0));

      exec.driver().sock_close(srv).await.expect("close srv");
      exec
        .driver()
        .sock_close(listener)
        .await
        .expect("close listener");
    });
  }
}

use std::path::Path as StdPath;

use hio_trait::PathView;

/// Borrows `path` as the contract view.
fn vp<T: AsRef<StdPath> + ?Sized>(path: &T) -> PathView<'_> {
  PathView::from(path.as_ref())
}
