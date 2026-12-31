#![cfg(all(
  target_os = "macos",
  feature = "shm",
  feature = "watch",
  feature = "proc",
  feature = "tty",
  feature = "signal",
  feature = "chan"
))]

//! End-to-end macOS substrate smoke test combining facade modules required by openos.

#[expect(
  clippy::disallowed_types,
  reason = "SharedPark::wait_u32 requires &AtomicU32"
)]
use core::sync::atomic::AtomicU32;
use std::{
  fs::File, future::poll_fn, os::fd::AsRawFd, path::Path, pin::pin, ptr::NonNull, rc::Rc,
  task::Poll,
};

use hio::{
  chan::{MAsyncTx, mpsc},
  proc::{ProcSignal, ProcSpawnDriver, SpawnOpt, StdioMode},
  shm::{SharedPark, ShmDriver, ShmPagedSlab, ShmRegion, ShmSpscRing},
  signal::{ShutdownFlag, watch_shutdown_close},
  tty::TtyDriver,
  watch::{MountEventKind, MountWatchDriver, ProcExitStatus, WatchDriver},
};
use hio_exec::Executor;
use hio_mac::MacDriver;
use hio_queue::OsSharedPark;
use hio_trait::{DriverCfg, PathView, SyncScope, UiWakeAdapter, WaitOutcome};

#[derive(Clone)]
struct UiSpy(MAsyncTx<mpsc::Seg<()>>);

impl UiWakeAdapter for UiSpy {
  fn wake_ui(&self) {
    let _ = self.0.try_send(());
  }
}

#[test]
fn mac_openos_substrate_facade_e2e() {
  let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("MacDriver");
  let exec = Executor::new(driver);
  let drv = exec.driver();

  // 1. Verify `hio::shm` overlay primitives backed by `MacDriver::shm_create`.
  let region = drv.shm_create(64 * 1024).expect("shm_create");
  assert!(region.len() >= 64 * 1024);
  let ring_ptr = NonNull::new(region.as_mut_ptr()).expect("non-null shm");
  // SAFETY: first 4 KiB of freshly zeroed `region` belongs exclusively to this `ShmSpscRing`.
  let ring = unsafe { ShmSpscRing::<u64>::init_raw(ring_ptr, 4096, 64) }.expect("shm ring");
  ring.try_push(0xDEAD_BEEF_u64).expect("push");
  assert_eq!(ring.try_pop(), Some(0xDEAD_BEEF_u64));

  // SAFETY: non-overlapping slice at +4 KiB holds an aligned `ShmPagedSlab`.
  let slab_ptr = NonNull::new(unsafe { region.as_mut_ptr().add(4096) }).expect("slab ptr");
  // SAFETY: slice `[4096..8192]` is page-aligned and exclusive.
  let _slab = unsafe { ShmPagedSlab::<u64>::init_raw(slab_ptr, 4096, 1, 16) }.expect("shm slab");
  let park = OsSharedPark;
  #[expect(
    clippy::disallowed_types,
    reason = "SharedPark::wait_u32 requires &AtomicU32"
  )]
  let atom = AtomicU32::new(7);
  assert_eq!(
    park
      .wait_u32(SyncScope::ProcessLocal, &atom, 9, None)
      .expect("mismatch"),
    WaitOutcome::ValueMismatch
  );

  // 2. Verify `hio::watch`, `hio::proc`, `hio::signal`, and `hio::chan` inside `Executor::block_on`.
  exec.block_on(async {
    let mount_li = drv.mount_list().await.expect("mount_list");
    assert!(
      mount_li
        .iter()
        .any(|ev| ev.mount_point.as_os_str() == "/" && ev.kind == MountEventKind::Mounted)
    );

    let sleep_arg = [PathView::from(Path::new("30"))];
    let opt = SpawnOpt::new()
      .with_arg_li(&sleep_arg)
      .with_stdin(StdioMode::Null)
      .with_stdout(StdioMode::Null)
      .with_stderr(StdioMode::Null);
    let child = drv
      .proc_spawn(PathView::from(Path::new("/bin/sleep")), &opt, &[])
      .expect("spawn sleep");

    // Register the kqueue `EVFILT_PROC` watcher before the kill: a kill that
    // lands first can exit and reap the child before `EV_ADD` sees it, leaving
    // the driver's `waitpid` fallback with nothing to collect.
    let exit_fut = drv.proc_wait_exit(child.pid);
    let mut exit_fut = pin!(exit_fut);
    let armed = poll_fn(|cx| Poll::Ready(exit_fut.as_mut().poll(cx))).await;
    assert!(armed.is_pending(), "sleep 30 must still be running");

    drv
      .proc_kill(child.pid, ProcSignal::Suspend)
      .expect("suspend");
    drv
      .proc_kill(child.pid, ProcSignal::Resume)
      .expect("resume");
    drv.proc_kill(child.pid, ProcSignal::Kill).expect("kill");

    let exit = exit_fut.await.expect("proc_wait_exit");
    assert!(matches!(exit, ProcExitStatus::Signaled(_)));

    // 3. Verify `hio::tty` handles non-TTY file descriptors cleanly without error.
    let dev_null = File::open("/dev/null").expect("open /dev/null");
    let tty_info = drv.tty_info(dev_null.as_raw_fd()).expect("tty_info");
    assert!(!tty_info.is_tty);

    // 4. Verify `hio::chan` UI wake bridge + `hio::signal` shutdown handle wiring.
    let (ui_tx, ui_rx) = mpsc::unbounded_async::<()>();
    let (tx, rx) = mpsc::unbounded_async::<u32>();
    let gate = rx.bind_ui_wake(UiSpy(ui_tx));
    gate.arm();
    tx.try_send(123u32).expect("chan send");
    ui_rx.try_recv().expect("ui wake edge fired");
    assert_eq!(rx.try_recv().expect("chan recv"), 123);

    let shutdown = ShutdownFlag::new();
    assert!(!shutdown.hit());
    let (sig_watch, _close_rx) = watch_shutdown_close(Rc::clone(drv)).expect("watch_shutdown");
    sig_watch.cancel();
  });
}
