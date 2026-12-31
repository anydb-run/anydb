// Only hosted backends run this probe. Bare metal (`target_os = "none"`) is not
// a test target at all: an integration test links the standard test harness,
// while the bare facade assembly is pinned by the bare facade slices in
// `tool/sliceCheck.js`. Hosted backend selection itself is asserted separately
// in `backend.rs`, so it is not repeated here.
#![cfg(all(
  any(unix, windows),
  feature = "shm",
  feature = "watch",
  feature = "proc",
  feature = "uds",
  feature = "ext",
  feature = "chan"
))]

//! End-to-end openos substrate probe.
//!
//! One process spawns a real child, hands it a shared-memory descriptor beside a
//! control byte over a local stream, and then both sides use the mapped region
//! as an SPSC ring, a seqlock slab and a cross-process park word. The parent
//! drives every future through `Executor::poll_step` from a UI-style loop with a
//! `UiWakeAdapter` bridge, watches a working directory, captures the child's
//! exit status, and finally requires an idle step without a reclaim timer.
//!
//! Every step below is platform-neutral and shared by the Unix and Windows
//! backends. The only split is [`park`]: POSIX wakes the shared address
//! directly, while Windows routes through a region-bound notification table
//! because `WaitOnAddress` cannot cross address spaces.

#![expect(
  clippy::disallowed_methods,
  reason = "the test crosses a real thread boundary to exercise the cross-core wake and process path"
)]
#![expect(
  clippy::disallowed_types,
  reason = "SharedPark requires &AtomicU32 over the shared mapping"
)]
use core::sync::atomic::{AtomicU32, Ordering};
use std::{
  env, fs,
  path::{Path, PathBuf},
  process,
  ptr::NonNull,
  rc::Rc,
  thread,
  time::{Duration, Instant},
};

use hio::{
  IoResult, JoinHandle, PlatDriver, PlatPlatform,
  chan::{AsyncRx, MAsyncTx, mpsc},
  net::NetCore,
  proc::{ProcSignal, ProcSpawnDriver, SpawnOpt, StdioMode},
  shm::{ShmDriver, ShmHandle, ShmPagedSlab, ShmRegion, ShmSpscRing},
  r#trait::DriverCfg,
  uds::{UnixListener, UnixStream},
  watch::{ProcExitStatus, WatchDriver, WatchFilter},
};
use hio_exec::{Executor, UiWakeBridge};
use hio_trait::{IntoPathView, Platform, RemoteWake, UiWakeAdapter, WaitOutcome};

/// One mapping page; the ring, slab and park words each receive one region.
const PAGE_BYTE: usize = 4096;
/// Pages of the shared mapping: ring, slab, park words, and on Windows the park
/// table.
#[cfg(unix)]
const PAGE_CNT: usize = 3;
/// Windows needs a fourth page for the cross-process notification table.
#[cfg(windows)]
const PAGE_CNT: usize = 4;
/// Total shared mapping handed to the child.
const REGION_BYTE: usize = PAGE_BYTE * PAGE_CNT;
/// Byte offset of the seqlock slab inside the mapping.
const SLAB_OFF: usize = PAGE_BYTE;
/// Byte offset of the child-to-parent park word.
const PARK_OFF: usize = PAGE_BYTE * 2;
/// Byte offset of the parent-to-child acknowledgement word.
const ACK_OFF: usize = PAGE_BYTE * 2 + 4;
/// Value the parent stores in its slab slot.
const PARENT_VAL: u64 = 0xA1A1_A1A1;
/// Value the child stores in the slot whose snapshot the parent inspects.
const CHILD_VAL: u64 = 0xB2B2_B2B2;
/// Ring capacity used by both processes.
const RING_CAP: u32 = 32;
/// Environment variable carrying the bus path into the child.
const CHILD_SOCK_ENV: &str = "HIO_OPENOS_CHILD_SOCK";
/// Wall-clock bound of one cross-process handshake.
const HANDSHAKE_DEADLINE: Duration = Duration::from_secs(5);
/// Largest single park wait, so a spurious wake rechecks the word.
const PARK_SLICE: Duration = Duration::from_millis(50);
/// Task polls one UI step may run before yielding to the host loop.
const STEP_BUDGET: usize = 64;
/// UI steps a settling loop may take before the probe fails.
const STEP_MAX: usize = 20_000;
/// Idle steps the reclaim-timer assertion may observe.
const IDLE_STEP_MAX: usize = 400;
/// Pause after UI wakes raised by the helper thread.
const WAKE_GAP: Duration = Duration::from_millis(1);
/// UI edges the helper thread raises.
const WAKE_CNT: usize = 64;
/// Pause between idle probe steps.
const IDLE_GAP: Duration = Duration::from_millis(10);

/// Cross-process parking over the mapped region.
///
/// The platform split is the only part of the probe that differs: POSIX wakes
/// the shared address directly, while Windows needs a `ShmParkTable` stored in
/// the region so both sides hash the same waiter bucket and meet on a
/// session-local named semaphore.
mod park {
  #[cfg(windows)]
  use core::ptr;
  use core::sync::atomic::AtomicU32;
  use std::time::Duration;

  use hio::{IoResult, shm::SharedPark};
  #[cfg(unix)]
  use hio_queue::OsSharedPark;
  #[cfg(windows)]
  use hio_queue::{ShmParkCtx, ShmParkTable};
  use hio_trait::{SyncScope, WaitOutcome};

  /// Byte offset of the park table inside the mapping (page 4).
  #[cfg(windows)]
  const TABLE_OFF: usize = super::PAGE_BYTE * 3;
  /// Fixed region identifier both processes hash waiter buckets with.
  #[cfg(windows)]
  const REGION_HASH: u64 = 0x5149_4F50_4F53_5050;

  /// Prepares the park table before the handle crosses to the child.
  #[cfg(unix)]
  pub(super) fn init_table(_base: *mut u8) {}

  /// Table stored in the fourth page of the mapping.
  ///
  /// The address travels through `usize` instead of a byte-pointer cast: the
  /// table claims 128-byte alignment, the mapping starts page aligned and
  /// `TABLE_OFF` counts whole pages, so the recovered address is aligned by
  /// construction, which a cast from `*const u8` could not express.
  #[cfg(windows)]
  fn table_ptr(base: *const u8) -> *mut ShmParkTable {
    // The page-aligned mapping start plus a whole-page offset meets the table
    // alignment, and the mapping outlives the caller's borrow.
    ptr::with_exposed_provenance_mut(base.expose_provenance() + TABLE_OFF)
  }

  /// Prepares the park table before the handle crosses to the child.
  #[cfg(windows)]
  pub(super) fn init_table(base: *mut u8) {
    // SAFETY: `base` maps at least `REGION_BYTE` bytes and only the creator
    // initializes the table before publishing the handle.
    unsafe { (*table_ptr(base)).init_in_place(REGION_HASH) };
  }

  /// Borrows the region table and its base address for one wait or wake.
  #[cfg(windows)]
  fn with_ctx<T>(base: *const u8, f: impl FnOnce(&ShmParkCtx<'_>) -> T) -> T {
    // SAFETY: the creator initialized the table before the child mapped the
    // region, and both sides only read it while they share the mapping.
    let table = unsafe { &*table_ptr(base) };
    f(&ShmParkCtx::new(table, base.addr()))
  }

  /// Waits until `atom` leaves `expected`, bounded by `timeout`.
  #[cfg(unix)]
  pub(super) fn wait(
    _base: *const u8,
    atom: &AtomicU32,
    expected: u32,
    timeout: Duration,
  ) -> IoResult<WaitOutcome> {
    OsSharedPark.wait_u32(SyncScope::CrossProcessShared, atom, expected, Some(timeout))
  }

  /// Waits until `atom` leaves `expected`, bounded by `timeout`.
  #[cfg(windows)]
  pub(super) fn wait(
    base: *const u8,
    atom: &AtomicU32,
    expected: u32,
    timeout: Duration,
  ) -> IoResult<WaitOutcome> {
    with_ctx(base, |ctx| {
      ctx.wait_u32(SyncScope::CrossProcessShared, atom, expected, Some(timeout))
    })
  }

  /// Wakes every waiter parked on `atom` in the other process.
  #[cfg(unix)]
  pub(super) fn wake(_base: *const u8, atom: &AtomicU32) -> IoResult<()> {
    OsSharedPark.wake_one(SyncScope::CrossProcessShared, atom)
  }

  /// Wakes every waiter parked on `atom` in the other process.
  #[cfg(windows)]
  pub(super) fn wake(base: *const u8, atom: &AtomicU32) -> IoResult<()> {
    with_ctx(base, |ctx| {
      ctx.wake_one(SyncScope::CrossProcessShared, atom)
    })
  }
}

/// Working directory removed when the probe finishes.
struct TempDir {
  dir: PathBuf,
}

impl TempDir {
  fn new() -> Self {
    let dir = env::temp_dir().join(format!("hio_openos_probe_{}", process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("create probe directory");
    Self { dir }
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.dir);
  }
}

/// UI wake adapter that forwards each coalesced edge into a `hio_chan` queue.
#[derive(Clone)]
struct UiSpy(MAsyncTx<mpsc::Seg<()>>);

impl UiWakeAdapter for UiSpy {
  fn wake_ui(&self) {
    let _ = self.0.try_send(());
  }
}

/// Kills and reaps the spawned child when an assertion unwinds before the exit
/// task has collected it, so a failing probe never leaks a live child.
struct ChildGuard<'a> {
  driver: Rc<PlatDriver>,
  exec: &'a Executor<PlatDriver>,
  pid: u32,
  armed: bool,
}

impl<'a> ChildGuard<'a> {
  fn new(driver: Rc<PlatDriver>, exec: &'a Executor<PlatDriver>, pid: u32) -> Self {
    Self {
      driver,
      exec,
      pid,
      armed: true,
    }
  }

  /// Stops the guard once the exit task has reaped the child.
  fn disarm(&mut self) {
    self.armed = false;
  }
}

impl Drop for ChildGuard<'_> {
  fn drop(&mut self) {
    if !self.armed {
      return;
    }
    // The exit task never completed, so the child may still be running or a
    // zombie. Kill it first, then reap so the OS releases the process slot.
    let _ = self.driver.proc_kill(self.pid, ProcSignal::Kill);
    let _ = self.exec.block_on(self.driver.proc_wait_exit(self.pid));
  }
}

/// Joins the UI-wake thread on both the normal and the unwinding path.
struct ThreadGuard(Option<thread::JoinHandle<()>>);

impl ThreadGuard {
  fn new(handle: thread::JoinHandle<()>) -> Self {
    Self(Some(handle))
  }

  fn join(&mut self) -> thread::Result<()> {
    match self.0.take() {
      Some(handle) => handle.join(),
      None => Ok(()),
    }
  }
}

impl Drop for ThreadGuard {
  fn drop(&mut self) {
    // The thread stops on its own after a bounded number of wakes; discard a
    // panic it already reported when the probe is unwinding.
    let _ = self.join();
  }
}

/// Isolates the shared-memory park words so the rest of the probe names no
/// atomic types directly.
mod shm_slot {
  use core::{mem::align_of, sync::atomic::AtomicU32};

  /// Borrows an aligned `AtomicU32` from a shared mapping offset.
  ///
  /// # Safety
  ///
  /// `base + off` must stay mapped for `'a` and be aligned for [`AtomicU32`].
  #[expect(
    clippy::cast_ptr_alignment,
    reason = "the park offsets are fixed 4-byte-aligned slots, checked by the debug assertion"
  )]
  pub(super) unsafe fn park<'a>(base: *const u8, off: usize) -> &'a AtomicU32 {
    debug_assert_eq!((base.addr() + off) % align_of::<AtomicU32>(), 0);
    // SAFETY: the caller guarantees a live, aligned mapping slot at `off`, and the
    // debug assertion above checks the alignment this cast relies on.
    unsafe { &*base.add(off).cast::<AtomicU32>() }
  }
}

/// Live views over one mapped probe region.
struct Region<'a> {
  ring: ShmSpscRing<'a, u64>,
  slab: ShmPagedSlab<'a, u64>,
  park_word: &'a AtomicU32,
  ack_word: &'a AtomicU32,
  base: *const u8,
}

/// Initializes the region on the creator side.
fn init_region<R: ShmRegion>(shm: &R) -> Region<'_> {
  let ring_ptr = NonNull::new(shm.as_mut_ptr()).expect("ring base");
  // SAFETY: the first page is exclusively writable and 128-byte aligned.
  let ring =
    unsafe { ShmSpscRing::<u64>::init_raw(ring_ptr, PAGE_BYTE, RING_CAP) }.expect("init ring");
  // SAFETY: `SLAB_OFF` stays inside the live mapping owned by this process.
  let slab_ptr = NonNull::new(unsafe { shm.as_mut_ptr().add(SLAB_OFF) }).expect("slab base");
  // SAFETY: the second page is exclusively writable and 128-byte aligned.
  let slab =
    unsafe { ShmPagedSlab::<u64>::init_raw(slab_ptr, PAGE_BYTE, 1, 16) }.expect("init slab");
  slab.alloc(PARENT_VAL).expect("parent slot");

  let base = shm.as_ptr();
  // SAFETY: the park word is 4-byte aligned inside the writable mapping.
  let park_word = unsafe { shm_slot::park(base, PARK_OFF) };
  // SAFETY: the acknowledgement word shares the park page and stays aligned.
  let ack_word = unsafe { shm_slot::park(base, ACK_OFF) };
  park_word.store(0, Ordering::Release);
  ack_word.store(0, Ordering::Release);
  park::init_table(shm.as_mut_ptr());

  Region {
    ring,
    slab,
    park_word,
    ack_word,
    base,
  }
}

/// Attaches the region on the side that adopted the transferred handle.
fn attach_region<R: ShmRegion>(shm: &R) -> Region<'_> {
  // SAFETY: the creator initialized the ring header before the handle crossed.
  let ring = unsafe { ShmSpscRing::<u64>::attach_shm(shm) }.expect("child ring");
  // SAFETY: `SLAB_OFF` stays inside the live mapping adopted by this process.
  let slab_ptr = NonNull::new(unsafe { shm.as_mut_ptr().add(SLAB_OFF) }).expect("slab base");
  // SAFETY: the slab occupies the second page of the same live mapping.
  let slab = unsafe { ShmPagedSlab::<u64>::attach_raw(slab_ptr, PAGE_BYTE) }.expect("child slab");

  let base = shm.as_ptr();
  // SAFETY: the park words are 4-byte aligned inside the same mapping.
  let park_word = unsafe { shm_slot::park(base, PARK_OFF) };
  // SAFETY: the acknowledgement word shares the park page and stays aligned.
  let ack_word = unsafe { shm_slot::park(base, ACK_OFF) };

  Region {
    ring,
    slab,
    park_word,
    ack_word,
    base,
  }
}

/// Re-executes this binary as the probe child pointed at `sock_path`.
///
/// Windows has no `fork`, so the child is a fresh process that learns the bus
/// path from the environment and receives the section handle later inside the
/// socket frame, exactly like the Unix `SCM_RIGHTS` handoff.
fn spawn_child(driver: &PlatDriver, sock_path: &Path) -> u32 {
  let exe = env::current_exe().expect("current_exe");
  let arg_li = [
    Path::new("--exact").into_path_view(),
    Path::new("openos_probe_child").into_path_view(),
    Path::new("--nocapture").into_path_view(),
    Path::new("--test-threads=1").into_path_view(),
  ];
  let env_li = [(
    Path::new(CHILD_SOCK_ENV).into_path_view(),
    sock_path.into_path_view(),
  )];
  let opt = SpawnOpt::new()
    .with_arg_li(&arg_li)
    .with_env_li(&env_li)
    .with_stdin(StdioMode::Null)
    .with_stdout(StdioMode::Inherit)
    .with_stderr(StdioMode::Inherit);
  driver
    .proc_spawn(exe.as_path().into_path_view(), &opt, &[])
    .expect("spawn child")
    .pid
}

/// Waits on the child-to-parent park word until the child stamps it.
fn parent_wait_child(region: &Region<'_>) {
  // The child stamps the word after publishing its ring entries. The wait is
  // sliced so a spurious wake cannot restart the full deadline, and the word is
  // rechecked once the deadline passes, so a stamp written right at the boundary
  // is observed instead of being reported as a timeout.
  let started = Instant::now();
  while region.park_word.load(Ordering::Acquire) == 0 {
    if started.elapsed() >= HANDSHAKE_DEADLINE {
      assert_ne!(
        region.park_word.load(Ordering::Acquire),
        0,
        "child park timed out"
      );
      break;
    }
    let _ = park::wait(region.base, region.park_word, 0, PARK_SLICE).expect("parent park");
  }
}

/// Collects the ring traffic and the seqlock snapshot the child published.
fn parent_collect_child(region: &Region<'_>) {
  let handle_raw = region.ring.try_pop().expect("child slab handle");
  assert_eq!(region.ring.try_pop(), Some(101));
  assert_eq!(region.ring.try_pop(), Some(202));
  assert_eq!(region.ring.try_pop(), Some(303));
  assert_eq!(region.ring.try_pop(), None);
  assert_eq!(
    region
      .slab
      .try_read_snapshot(ShmHandle::from_u64(handle_raw)),
    Some(CHILD_VAL),
    "seqlock snapshot must observe the child slot"
  );
}

/// Releases the child after the parent collected everything it produced.
fn parent_release_child(region: &Region<'_>) {
  region.ack_word.store(1, Ordering::Release);
  park::wake(region.base, region.ack_word).expect("ack child");
}

/// Publishes the child-side ring traffic and slab slot, then wakes the parent.
fn child_publish(region: &Region<'_>) {
  let mut saw_parent = false;
  region.slab.for_each_live(|_, val| {
    if val == PARENT_VAL {
      saw_parent = true;
    }
  });
  assert!(saw_parent, "child must observe the parent slab slot");

  let handle = region.slab.alloc(CHILD_VAL).expect("child slot");
  assert_eq!(region.ring.try_push(handle.to_u64()), Ok(()));
  assert_eq!(region.ring.try_push(101), Ok(()));
  assert_eq!(region.ring.try_push(202), Ok(()));
  assert_eq!(region.ring.try_push(303), Ok(()));

  region.park_word.store(1, Ordering::Release);
  park::wake(region.base, region.park_word).expect("child wake parent");
}

/// Blocks the child until the parent acknowledges the collected traffic.
fn child_wait_ack(region: &Region<'_>) {
  loop {
    if region.ack_word.load(Ordering::Acquire) != 0 {
      return;
    }
    if park::wait(region.base, region.ack_word, 0, HANDSHAKE_DEADLINE).expect("child park")
      == WaitOutcome::TimedOut
    {
      panic!("parent ack timed out");
    }
  }
}

/// Runs the UI-style loop until both tasks finish and a UI edge arrived.
fn drive_ui_loop(
  exec: &Executor<PlatDriver>,
  ui_rx: &AsyncRx<mpsc::Seg<()>>,
  main_task: &JoinHandle<usize>,
  exit_task: &JoinHandle<IoResult<ProcExitStatus>>,
  file_path: &Path,
) -> usize {
  let mut ui_edge_cnt = 0usize;
  let mut step_cnt = 0usize;
  loop {
    let outcome = exec.poll_step(STEP_BUDGET).expect("poll_step");
    // Windows only reports a change while a read request is outstanding, and
    // the directory task issues that read after the child handshake. Rewriting
    // until the task finishes keeps the event out of that gap.
    if !main_task.is_finished() {
      fs::write(file_path, b"openos").expect("write watched file");
    }
    drain_ui_edges(ui_rx, &mut ui_edge_cnt);
    if main_task.is_finished() && exit_task.is_finished() && ui_edge_cnt > 0 {
      break;
    }
    if !outcome.has_more_work {
      thread::sleep(WAKE_GAP);
    }
    step_cnt += 1;
    assert!(step_cnt < STEP_MAX, "hybrid poll loop did not settle");
  }
  ui_edge_cnt
}

/// Raises UI edges from a helper thread while the main thread owns the loop.
fn spawn_ui_waker(bridge: UiWakeBridge<UiSpy>) -> ThreadGuard {
  ThreadGuard::new(thread::spawn(move || {
    for _ in 0..WAKE_CNT {
      bridge.wake().expect("ui wake");
      thread::sleep(WAKE_GAP);
    }
  }))
}

/// Drains the wake queue during one poll step.
fn drain_ui_edges(ui_rx: &AsyncRx<mpsc::Seg<()>>, cnt: &mut usize) {
  while ui_rx.try_recv().is_ok() {
    *cnt += 1;
  }
}

/// Requires the loop to report no work and no reclaim timer once the load is gone.
fn assert_clean_idle(exec: &Executor<PlatDriver>, ui_rx: &AsyncRx<mpsc::Seg<()>>) {
  let mut drained = 0usize;
  for _ in 0..IDLE_STEP_MAX {
    let outcome = exec.poll_step(STEP_BUDGET).expect("idle poll_step");
    drain_ui_edges(ui_rx, &mut drained);
    if !outcome.has_more_work
      && outcome.next_user_deadline_ns.is_none()
      && outcome.next_reclaim_deadline_ns.is_none()
    {
      assert_eq!(outcome.polled, 0);
      return;
    }
    thread::sleep(IDLE_GAP);
  }
  panic!("executor never reached a clean idle state");
}

#[test]
fn openos_probe_hybrid_e2e() {
  let tmp = TempDir::new();
  let sock_path = tmp.dir.join("bus.sock");
  let file_path = tmp.dir.join("watched.txt");

  let (driver, _wake) = PlatPlatform::new_driver(&DriverCfg::new()).expect("parent driver");
  let exec = Executor::new(driver);

  // The parent owns and initializes the region before the handle exists anywhere
  // else; the child adopts it through the handle-passing frame.
  let shm = exec.driver().shm_create(REGION_BYTE).expect("shm_create");
  assert!(shm.len() >= REGION_BYTE);

  // Bind before spawn, so the child can connect as soon as it starts.
  let core = NetCore::new(exec.driver().clone());
  let listener = UnixListener::bind(core, &sock_path).expect("bind bus");

  // Arm the watch before the UI thread writes the file. A change that lands
  // before the watch is armed is not reported by any backend, so opening it
  // inside the spawned task races with the first loop step on slower hosts.
  let watch = exec
    .driver()
    .dir_watch_open(tmp.dir.as_path().into_path_view(), WatchFilter::ALL)
    .expect("dir watch");

  let pid = spawn_child(exec.driver(), &sock_path);

  // UI bridge: every edge coalesces into one adapter call, which enqueues into
  // the channel the hybrid loop drains.
  let (ui_tx, ui_rx) = mpsc::unbounded_async::<()>();
  let bridge = UiWakeBridge::new(UiSpy(ui_tx));
  exec.set_ui_wake(bridge.clone());

  // Arm the exit watch as its own task before the handshake releases the child.
  let exit_driver = exec.driver().clone();
  // Disarmed once `exit_task` reaps the child; otherwise drop kills and reaps it.
  let mut child_guard = ChildGuard::new(exec.driver().clone(), &exec, pid);
  let exit_task = exec.spawn(async move { exit_driver.proc_wait_exit(pid).await });

  // Cross-process task: init the shared structures, hand off the descriptor,
  // exchange ring and slab traffic, watch the directory, then finish.
  let task_driver = exec.driver().clone();
  let main_task = exec.spawn(async move {
    let driver = task_driver;
    let region = init_region(&shm);

    let stream = listener.accept().await.expect("accept child");
    let raw = driver.shm_raw_handle(&shm);
    let (send_res, _buf) = stream.send_with_handle(vec![b'S'], &[raw]).await;
    assert_eq!(send_res.expect("send shm handle"), 1);

    parent_wait_child(&region);
    parent_collect_child(&region);
    parent_release_child(&region);

    // Collect the directory event the child traffic raced with.
    let mut ev_li = Vec::new();
    let dir_cnt = driver
      .dir_watch_next(&watch, &mut ev_li)
      .await
      .expect("dir watch next");
    driver.dir_watch_close(watch).expect("close dir watch");
    let _ = stream.close().await;
    dir_cnt
  });

  // A separate thread raises UI edges while the main thread owns the loop.
  let mut wake_guard = spawn_ui_waker(bridge);

  let ui_edge_cnt = drive_ui_loop(&exec, &ui_rx, &main_task, &exit_task, &file_path);

  wake_guard.join().expect("ui wake thread");
  let dir_cnt = exec.block_on(main_task).expect("main task");
  let status = exec
    .block_on(exit_task)
    .expect("exit task")
    .expect("proc wait exit");
  // The exit task reaped the child, so the guard must no longer signal it.
  child_guard.disarm();
  assert_eq!(status, ProcExitStatus::Exited(0));
  assert!(dir_cnt >= 1, "directory watch reported no event");
  assert!(ui_edge_cnt >= 1, "UI wake adapter never ran");

  assert_clean_idle(&exec, &ui_rx);
}

#[test]
fn openos_probe_child() {
  let Some(sock) = env::var_os(CHILD_SOCK_ENV) else {
    return;
  };
  let sock_path = PathBuf::from(sock);
  let (driver, _wake) = PlatPlatform::new_driver(&DriverCfg::new()).expect("child driver");
  let exec = Executor::new(driver);

  exec.block_on(async {
    let core = NetCore::new(exec.driver().clone());
    let stream = UnixStream::connect(core, &sock_path)
      .await
      .expect("child connect");
    let mut handle_li = Vec::new();
    let (recv_res, _buf) = stream.recv_with_handle(vec![0u8; 1], &mut handle_li).await;
    assert_eq!(recv_res.expect("recv shm handle"), 1);
    assert_eq!(handle_li.len(), 1);

    // SAFETY: the handle arrived atomically with the length agreed by both
    // processes, and its ownership moves into `shm_from_raw`.
    let shm =
      unsafe { exec.driver().shm_from_raw(handle_li[0], REGION_BYTE) }.expect("child shm_from_raw");
    let region = attach_region(&shm);
    child_publish(&region);
    child_wait_ack(&region);
    let _ = stream.close().await;
  });
}
