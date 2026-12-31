//! Shared memory, process, console, signal and capability simulation tests.

use super::*;

// ---------------------------------------------------------------------------
// Shared memory
// ---------------------------------------------------------------------------

static SHM_ALLOC_CNT: AtomicUsize = AtomicUsize::new(0);
static SHM_FREE_CNT: AtomicUsize = AtomicUsize::new(0);
static SHM_LIVE_BYTE: AtomicUsize = AtomicUsize::new(0);
static SHM_PHYS_SEQ: AtomicU64 = AtomicU64::new(0x1000);

/// Largest request the simulation grants before reporting exhaustion.
const SHM_MAX_BYTE: usize = 1 << 20;

struct TestShm;

static SHM_HOOK: TestShm = TestShm;

impl BareShmHook for TestShm {
  fn shm_alloc(&self, len: usize, align: usize) -> IoResult<BareShmPage> {
    if len > SHM_MAX_BYTE {
      return Err(IoError::from(ErrorKind::OutOfMemory));
    }
    let layout =
      Layout::from_size_align(len, align).map_err(|_| IoError::from(ErrorKind::InvalidInput))?;
    // SAFETY: `layout` has the non-zero size the caller checked.
    let raw = unsafe { alloc_zeroed(layout) };
    let Some(addr) = NonNull::new(raw) else {
      return Err(IoError::from(ErrorKind::OutOfMemory));
    };
    SHM_ALLOC_CNT.fetch_add(1, Ordering::SeqCst);
    SHM_LIVE_BYTE.fetch_add(len, Ordering::SeqCst);
    let phys = SHM_PHYS_SEQ.fetch_add(1, Ordering::SeqCst);
    Ok(BareShmPage {
      addr,
      phys,
      len,
      align,
    })
  }

  fn shm_adopt(&self, raw: u64, len: usize, align: usize) -> IoResult<BareShmPage> {
    if raw == 0 {
      return Err(IoError::from(ErrorKind::InvalidInput));
    }
    self.shm_alloc(len, align)
  }

  fn shm_free(&self, page: BareShmPage) {
    let Ok(layout) = Layout::from_size_align(page.len, page.align) else {
      return;
    };
    // SAFETY: `page` was allocated by `shm_alloc` with this exact layout and
    // ownership moved into the driver, so it is released exactly once here.
    unsafe { dealloc(page.addr.as_ptr(), layout) };
    SHM_FREE_CNT.fetch_add(1, Ordering::SeqCst);
    SHM_LIVE_BYTE.fetch_sub(page.len, Ordering::SeqCst);
  }
}

#[repr(align(16))]
struct AlignedBuf(UnsafeCell<[u8; 64]>);

// SAFETY: the test never writes through the buffer concurrently; it only
// exposes its address to prove a misaligned reservation is refused.
unsafe impl Sync for AlignedBuf {}

static BAD_BUF: AlignedBuf = AlignedBuf(UnsafeCell::new([0; 64]));

struct BadShm;

static BAD_SHM: BadShm = BadShm;

impl BareShmHook for BadShm {
  fn shm_alloc(&self, _len: usize, _align: usize) -> IoResult<BareShmPage> {
    let addr = NonNull::new(BAD_BUF.0.get().cast::<u8>()).expect("static pointer");
    Ok(BareShmPage {
      addr,
      phys: 1,
      len: 64,
      align: 16,
    })
  }

  fn shm_free(&self, _page: BareShmPage) {}
}

fn shm_reset() {
  SHM_ALLOC_CNT.store(0, Ordering::SeqCst);
  SHM_FREE_CNT.store(0, Ordering::SeqCst);
  SHM_LIVE_BYTE.store(0, Ordering::SeqCst);
}

#[test]
fn shm_region_is_aligned_and_reclaimed_on_drop() {
  let _guard = test_lock();
  shm_reset();
  let driver = driver_new();
  driver.set_shm_hook(&SHM_HOOK);

  let region = driver.shm_create(100).expect("shm create");
  assert_eq!(region.len(), 100);
  assert_eq!(region.align(), BARE_SHM_ALIGN);
  assert_eq!(region.as_ptr().addr() % BARE_SHM_ALIGN, 0);
  assert_ne!(driver.shm_raw_handle(&region), 0);
  assert_eq!(SHM_ALLOC_CNT.load(Ordering::SeqCst), 1);
  assert_eq!(SHM_LIVE_BYTE.load(Ordering::SeqCst), 100);

  drop(region);
  assert_eq!(SHM_FREE_CNT.load(Ordering::SeqCst), 1);
  assert_eq!(SHM_LIVE_BYTE.load(Ordering::SeqCst), 0);
}

#[test]
fn shm_large_alignment_is_honoured() {
  let _guard = test_lock();
  shm_reset();
  let driver = driver_new();
  driver.set_shm_hook(&SHM_HOOK);

  let region = driver
    .shm_create_aligned(8192, BARE_SHM_ALIGN_MAX)
    .expect("aligned shm");
  assert_eq!(region.len(), 8192);
  assert_eq!(region.align(), BARE_SHM_ALIGN_MAX);
  assert_eq!(region.as_ptr().addr() % BARE_SHM_ALIGN_MAX, 0);
  drop(region);
  assert_eq!(SHM_LIVE_BYTE.load(Ordering::SeqCst), 0);
}

#[test]
fn shm_reports_oom_and_invalid_input() {
  let _guard = test_lock();
  shm_reset();
  let driver = driver_new();
  driver.set_shm_hook(&SHM_HOOK);

  let err = driver.shm_create(SHM_MAX_BYTE + 1).expect_err("oom");
  assert_eq!(err.kind(), ErrorKind::OutOfMemory);
  let err = driver.shm_create(0).expect_err("zero length");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);
  let err = driver
    .shm_create_aligned(64, 128)
    .expect_err("alignment too small");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);
  assert_eq!(SHM_ALLOC_CNT.load(Ordering::SeqCst), 0);
}

#[test]
fn shm_refuses_misaligned_reservation() {
  let _guard = test_lock();
  let driver = driver_new();
  driver.set_shm_hook(&BAD_SHM);
  let err = driver.shm_create(64).expect_err("misaligned");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);
}

/// Page sized for a naturally aligned reservation of the default alignment.
#[repr(align(4096))]
struct PageBuf([u8; 4096]);

static ZERO_PHYS_BUF: PageBuf = PageBuf([0; 4096]);
static ZERO_PHYS_FREE_CNT: AtomicUsize = AtomicUsize::new(0);

struct ZeroPhysShm;

static ZERO_PHYS_SHM: ZeroPhysShm = ZeroPhysShm;

impl BareShmHook for ZeroPhysShm {
  fn shm_alloc(&self, _len: usize, _align: usize) -> IoResult<BareShmPage> {
    let addr =
      NonNull::new(ZERO_PHYS_BUF.0.as_ptr().cast_mut()).expect("static buffer is not null");
    Ok(BareShmPage {
      addr,
      phys: 0,
      len: ZERO_PHYS_BUF.0.len(),
      align: BARE_SHM_ALIGN,
    })
  }

  fn shm_free(&self, _page: BareShmPage) {
    ZERO_PHYS_FREE_CNT.fetch_add(1, Ordering::SeqCst);
  }
}

#[test]
fn shm_refuses_zero_phys_and_releases_page() {
  let _guard = test_lock();
  ZERO_PHYS_FREE_CNT.store(0, Ordering::SeqCst);
  let driver = driver_new();
  driver.set_shm_hook(&ZERO_PHYS_SHM);
  let err = driver.shm_create(64).expect_err("zero phys");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);
  assert_eq!(ZERO_PHYS_FREE_CNT.load(Ordering::SeqCst), 1);
}

#[test]
fn shm_adopts_raw_handle_and_without_hook_is_unsupported() {
  let _guard = test_lock();
  shm_reset();
  let driver = driver_new();
  driver.set_shm_hook(&SHM_HOOK);

  let region = driver.shm_create(256).expect("shm create");
  let raw = driver.shm_raw_handle(&region);
  // SAFETY: `raw` names the live region owned by this driver and the test
  // transfers a fresh mapping of it, so no unrelated handle is closed.
  let adopted = unsafe { driver.shm_from_raw(raw, 128) }.expect("shm adopt");
  assert_eq!(adopted.len(), 128);
  assert_eq!(adopted.align(), BARE_SHM_ALIGN);
  drop(adopted);
  drop(region);
  assert_eq!(SHM_LIVE_BYTE.load(Ordering::SeqCst), 0);

  let bare = driver_new();
  let err = bare.shm_create(64).expect_err("no hook");
  assert_eq!(err.kind(), ErrorKind::Unsupported);
}

// ---------------------------------------------------------------------------
// Process control
// ---------------------------------------------------------------------------

static PROC_PID_SEQ: AtomicU32 = AtomicU32::new(100);
static PROC_LAST_SIGNAL: AtomicU8 = AtomicU8::new(u8::MAX);

struct TestProc;

static PROC_HOOK: TestProc = TestProc;

fn proc_signal_code(sig: ProcSignal) -> u8 {
  match sig {
    ProcSignal::Interrupt => 1,
    ProcSignal::Terminate => 2,
    ProcSignal::Kill => 3,
    ProcSignal::Suspend => 4,
    ProcSignal::Resume => 5,
  }
}

impl BareProcHook for TestProc {
  fn spawn(
    &self,
    program: &[u8],
    opt: &SpawnOpt<'_>,
    _inherit_li: &[u64],
  ) -> IoResult<SpawnedProc<u64>> {
    if program.is_empty() {
      return Err(IoError::from(ErrorKind::InvalidInput));
    }
    let pid = PROC_PID_SEQ.fetch_add(1, Ordering::SeqCst);
    let pipe = u64::from(pid) + 1000;
    Ok(SpawnedProc {
      pid,
      stdin: matches!(opt.stdin, StdioMode::Pipe).then_some(pipe),
      stdout: matches!(opt.stdout, StdioMode::Pipe).then_some(pipe + 1),
      stderr: matches!(opt.stderr, StdioMode::Pipe).then_some(pipe + 2),
    })
  }

  fn signal(&self, pid: u32, sig: ProcSignal) -> IoResult<()> {
    if pid == 0 {
      return Err(IoError::from(ErrorKind::InvalidInput));
    }
    PROC_LAST_SIGNAL.store(proc_signal_code(sig), Ordering::SeqCst);
    Ok(())
  }
}

fn proc_reset() {
  PROC_PID_SEQ.store(100, Ordering::SeqCst);
  PROC_LAST_SIGNAL.store(u8::MAX, Ordering::SeqCst);
  NET_DONE
    .lock()
    .unwrap_or_else(|poison| poison.into_inner())
    .clear();
}

/// Posts the single pending proc-wait completion the board owes the driver.
fn dispatch_proc_wait(driver: &BareDriver, status: ProcExitStatus) {
  let _ = driver.flush_submit();
  let mut item_li = [BareSubmitItem::EMPTY; 4];
  assert_eq!(
    driver.drain_net_submit_li(&mut item_li),
    1,
    "one network descriptor expected"
  );
  let (res, flag) = match status {
    ProcExitStatus::Exited(code) => (code, 0),
    ProcExitStatus::Signaled(code) => (code, op::EXIT_SIGNALED),
  };
  NET_DONE
    .lock()
    .unwrap_or_else(|poison| poison.into_inner())
    .push(BareDoneItem {
      slot_key: item_li[0].slot_key,
      res,
      flag,
    });
  let _ = driver.submit_wait(Some(Duration::from_millis(1)));
}

#[test]
fn proc_spawn_signal_and_exit_status() {
  let _guard = test_lock();
  proc_reset();
  let driver = driver_new();
  driver.set_proc_hook(&PROC_HOOK);

  let opt = SpawnOpt::new()
    .with_stdin(StdioMode::Pipe)
    .with_stdout(StdioMode::Null);
  let child = driver
    .proc_spawn(PathView::new(b"/bin/task"), &opt, &[])
    .expect("spawn");
  assert_eq!(child.pid, 100);
  assert_eq!(child.stdin, Some(1100));
  assert_eq!(child.stdout, None);

  driver
    .proc_kill(child.pid, ProcSignal::Terminate)
    .expect("signal");
  assert_eq!(PROC_LAST_SIGNAL.load(Ordering::SeqCst), 2);

  // The exit status has one source: the board posts a `PROC_WAIT` completion
  // on the network ring when the child stops.
  let mut wait = pin!(driver.proc_wait_exit(child.pid));
  assert!(poll_fut(wait.as_mut(), Waker::noop()).is_pending());
  dispatch_proc_wait(&driver, ProcExitStatus::Exited(7));
  match poll_fut(wait.as_mut(), Waker::noop()) {
    Poll::Ready(Ok(status)) => assert_eq!(status, ProcExitStatus::Exited(7)),
    _ => panic!("proc exit did not complete on the network ring"),
  }
}

#[test]
fn proc_rejects_empty_program_and_missing_hook() {
  let _guard = test_lock();
  proc_reset();
  let driver = driver_new();
  driver.set_proc_hook(&PROC_HOOK);
  let err = driver
    .proc_spawn(PathView::new(b""), &SpawnOpt::new(), &[])
    .expect_err("empty program");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);
  let err = driver.proc_kill(0, ProcSignal::Kill).expect_err("zero pid");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);

  let bare = driver_new();
  let err = bare
    .proc_spawn(PathView::new(b"/bin/task"), &SpawnOpt::new(), &[])
    .expect_err("no hook");
  assert_eq!(err.kind(), ErrorKind::Unsupported);
}

// ---------------------------------------------------------------------------
// Console
// ---------------------------------------------------------------------------

static CONSOLE_RAW: AtomicBool = AtomicBool::new(false);
static CONSOLE_SET_CNT: AtomicUsize = AtomicUsize::new(0);

struct TestConsole;

static CONSOLE_HOOK: TestConsole = TestConsole;

impl BareConsoleHook for TestConsole {
  fn info(&self, handle: u64) -> IoResult<TtyInfo> {
    if handle == 0 {
      return Err(IoError::from(ErrorKind::InvalidInput));
    }
    Ok(TtyInfo {
      is_tty: true,
      col: 80,
      row: 24,
    })
  }

  fn set_raw(&self, handle: u64, raw: bool) -> IoResult<bool> {
    if handle == 0 {
      return Err(IoError::from(ErrorKind::InvalidInput));
    }
    CONSOLE_SET_CNT.fetch_add(1, Ordering::SeqCst);
    Ok(CONSOLE_RAW.swap(raw, Ordering::SeqCst))
  }
}

fn console_reset() {
  CONSOLE_RAW.store(false, Ordering::SeqCst);
  CONSOLE_SET_CNT.store(0, Ordering::SeqCst);
}

#[test]
fn tty_guard_restores_previous_mode() {
  let _guard = test_lock();
  console_reset();
  let driver = driver_new();
  driver.set_console_hook(&CONSOLE_HOOK);

  let info = driver.tty_info(1).expect("tty info");
  assert!(info.is_tty);
  assert_eq!(info.col, 80);
  assert_eq!(info.row, 24);
  let err = driver.tty_info(0).expect_err("invalid console");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);

  let outer = driver.tty_set_raw(1).expect("raw mode");
  assert!(CONSOLE_RAW.load(Ordering::SeqCst));
  let inner = driver.tty_set_raw(1).expect("nested raw mode");
  assert!(CONSOLE_RAW.load(Ordering::SeqCst));
  drop(inner);
  assert!(CONSOLE_RAW.load(Ordering::SeqCst));
  drop(outer);
  assert!(!CONSOLE_RAW.load(Ordering::SeqCst));
  assert_eq!(CONSOLE_SET_CNT.load(Ordering::SeqCst), 4);

  let bare = driver_new();
  let err = bare.tty_info(1).expect_err("no hook");
  assert_eq!(err.kind(), ErrorKind::Unsupported);
}

#[test]
fn tty_event_wakes_waiter() {
  let _guard = test_lock();
  let driver = driver_new();
  driver.set_console_hook(&CONSOLE_HOOK);

  let (cnt, waker) = counting_waker();
  let mut out_li = Vec::new();
  {
    let mut fut = pin!(driver.tty_next_event(1, &mut out_li));
    assert!(poll_fut(fut.as_mut(), &waker).is_pending());
    driver.inject_tty_event(BareTtyEvent {
      handle: 1,
      kind: BareTtyEventKind::Resize,
      col: 120,
      row: 40,
      key: 0,
    });
    assert_eq!(cnt.0.load(Ordering::SeqCst), 1);
    match poll_fut(fut.as_mut(), &waker) {
      Poll::Ready(Ok(n)) => assert_eq!(n, 1),
      _ => panic!("resize event did not arrive"),
    }
  }
  assert_eq!(out_li.len(), 1);
  assert_eq!(out_li[0].kind, BareTtyEventKind::Resize);
  assert_eq!(out_li[0].col, 120);
  assert_eq!(out_li[0].row, 40);
}

#[test]
fn tty_event_queue_is_bounded() {
  let _guard = test_lock();
  let driver = driver_new();
  driver.set_console_hook(&CONSOLE_HOOK);

  let burst = BARE_TTY_EVENT_MAX as u32 + 6;
  for key in 0..burst {
    driver.inject_tty_event(BareTtyEvent {
      handle: 1,
      kind: BareTtyEventKind::Input,
      col: 80,
      row: 24,
      key,
    });
  }
  let mut out_li = Vec::new();
  let n = ready_fut(driver.tty_next_event(1, &mut out_li)).expect("console burst");
  assert_eq!(n, BARE_TTY_EVENT_MAX);
  assert_eq!(out_li.len(), BARE_TTY_EVENT_MAX);
  // The oldest key was dropped and the newest one is still queued.
  assert_eq!(out_li[0].key, burst - BARE_TTY_EVENT_MAX as u32);
  assert_eq!(out_li[BARE_TTY_EVENT_MAX - 1].key, burst - 1);

  // A drained queue parks the next wait again instead of yielding stale events.
  let mut more = Vec::new();
  {
    let mut fut = pin!(driver.tty_next_event(1, &mut more));
    assert!(poll_fut(fut.as_mut(), Waker::noop()).is_pending());
  }
}

#[test]
fn tty_cancelled_peer_keeps_the_survivor_woken() {
  let _guard = test_lock();
  // Independent wakers and one shared waker, cancelling either the first
  // (inline) or the second (slab) registration.
  for shared in [false, true] {
    for cancel_first in [false, true] {
      let driver = driver_new();
      driver.set_console_hook(&CONSOLE_HOOK);
      let (cnt_a, waker_a) = counting_waker();
      let (cnt_b, waker_b) = counting_waker();
      let waker_b = if shared { waker_a.clone() } else { waker_b };
      let mut out_a = Vec::new();
      let mut out_b = Vec::new();
      let mut fut_a = Box::pin(driver.tty_next_event(1, &mut out_a));
      let mut fut_b = Box::pin(driver.tty_next_event(1, &mut out_b));
      assert!(poll_fut(fut_a.as_mut(), &waker_a).is_pending());
      assert!(poll_fut(fut_b.as_mut(), &waker_b).is_pending());

      let mut survivor;
      let survivor_waker;
      let survivor_cnt;
      if cancel_first {
        drop(fut_a);
        survivor = fut_b;
        survivor_waker = &waker_b;
        survivor_cnt = if shared { &cnt_a } else { &cnt_b };
      } else {
        drop(fut_b);
        survivor = fut_a;
        survivor_waker = &waker_a;
        survivor_cnt = &cnt_a;
      }
      driver.inject_tty_event(BareTtyEvent {
        handle: 1,
        kind: BareTtyEventKind::Input,
        col: 80,
        row: 24,
        key: 7,
      });
      assert_eq!(
        survivor_cnt.0.load(Ordering::SeqCst),
        1,
        "only the surviving console wait is woken"
      );
      match poll_fut(survivor.as_mut(), survivor_waker) {
        Poll::Ready(Ok(n)) => assert_eq!(n, 1),
        _ => panic!("the surviving console wait must consume the event"),
      }
      drop(survivor);
      let out_li = if cancel_first { &out_b } else { &out_a };
      assert_eq!(out_li.len(), 1);
      assert_eq!(out_li[0].key, 7);
    }
  }
}

// ---------------------------------------------------------------------------
// Signals
// ---------------------------------------------------------------------------

static SIGNAL_PENDING: AtomicU16 = AtomicU16::new(0);
static SIGNAL_SUPPORTED: AtomicU16 = AtomicU16::new(SignalSet::ALL.raw());

struct TestSignal;

static SIGNAL_HOOK: TestSignal = TestSignal;

impl BareSignalHook for TestSignal {
  fn supported(&self) -> SignalSet {
    SignalSet::from_raw(SIGNAL_SUPPORTED.load(Ordering::SeqCst))
  }

  fn take_pending(&self) -> SignalSet {
    SignalSet::from_raw(SIGNAL_PENDING.swap(0, Ordering::SeqCst))
  }
}

fn signal_reset() {
  SIGNAL_PENDING.store(0, Ordering::SeqCst);
  SIGNAL_SUPPORTED.store(SignalSet::ALL.raw(), Ordering::SeqCst);
}

#[test]
fn signal_irq_bitmap_and_inject_wake() {
  let _guard = test_lock();
  signal_reset();
  let driver = driver_new();
  driver.set_signal_hook(&SIGNAL_HOOK);
  assert_eq!(driver.cap().signal, SignalSet::ALL);

  let set = SignalSet::INTERRUPT.with(SignalKind::Terminate);
  let sig = driver.signal_open(set).expect("signal open");
  assert_eq!(sig.set(), set);

  // The board raises the interrupt bit; the driver drains it on the next poll.
  SIGNAL_PENDING.store(SignalKind::Interrupt.bit(), Ordering::SeqCst);
  let kind = ready_fut(driver.signal_next(&sig)).expect("irq signal");
  assert_eq!(kind, SignalKind::Interrupt);

  let (cnt, waker) = counting_waker();
  {
    let mut fut = pin!(driver.signal_next(&sig));
    assert!(poll_fut(fut.as_mut(), &waker).is_pending());
    driver.inject_signal(SignalKind::Terminate);
    assert_eq!(cnt.0.load(Ordering::SeqCst), 1);
    match poll_fut(fut.as_mut(), &waker) {
      Poll::Ready(Ok(kind)) => assert_eq!(kind, SignalKind::Terminate),
      _ => panic!("injected signal did not arrive"),
    }
  }

  driver.signal_close(sig).expect("signal close");
}

#[test]
fn signal_coalesces_repeated_kind() {
  let _guard = test_lock();
  signal_reset();
  let driver = driver_new();
  driver.set_signal_hook(&SIGNAL_HOOK);
  let sig = driver
    .signal_open(SignalSet::from_kind(SignalKind::Interrupt))
    .expect("signal open");

  driver.inject_signal(SignalKind::Interrupt);
  driver.inject_signal(SignalKind::Interrupt);
  let kind = ready_fut(driver.signal_next(&sig)).expect("first delivery");
  assert_eq!(kind, SignalKind::Interrupt);

  {
    let mut fut = pin!(driver.signal_next(&sig));
    assert!(poll_fut(fut.as_mut(), Waker::noop()).is_pending());
  }
  driver.signal_close(sig).expect("signal close");
}

#[test]
fn signal_drop_releases_slot() {
  let _guard = test_lock();
  signal_reset();
  let driver = driver_new();
  driver.set_signal_hook(&SIGNAL_HOOK);
  {
    let sig = driver
      .signal_open(SignalSet::from_kind(SignalKind::Interrupt))
      .expect("signal open");
    assert_eq!(driver.signal_watch_cnt(), 1);
    drop(sig);
  }
  assert_eq!(driver.signal_watch_cnt(), 0);
}

#[test]
fn signal_foreign_close_releases_owner_slot() {
  let _guard = test_lock();
  signal_reset();
  let driver_a = driver_new();
  driver_a.set_signal_hook(&SIGNAL_HOOK);
  let sig = driver_a
    .signal_open(SignalSet::from_kind(SignalKind::Interrupt))
    .expect("signal open");
  assert_eq!(driver_a.signal_watch_cnt(), 1);

  let driver_b = driver_new();
  driver_b.set_signal_hook(&SIGNAL_HOOK);
  let err = driver_b.signal_close(sig).expect_err("foreign close");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);
  // The rejected handle still owns the slot of its creating driver, so its
  // destructor must release it there.
  assert_eq!(driver_a.signal_watch_cnt(), 0);
}

#[test]
fn signal_next_wakes_from_board_interrupt() {
  let _guard = test_lock();
  signal_reset();
  let driver = driver_new();
  driver.set_signal_hook(&SIGNAL_HOOK);
  let sig = driver
    .signal_open(SignalSet::from_kind(SignalKind::Interrupt))
    .expect("signal open");

  let (cnt, waker) = counting_waker();
  {
    let mut fut = pin!(driver.signal_next(&sig));
    assert!(poll_fut(fut.as_mut(), &waker).is_pending());

    // The board side runs on another thread: it sets the interrupt bit in its
    // atomic word and raises the driver wake, exactly like an ISR followed by
    // `BareWake::wake`.
    let wake = driver.local_wake();
    let board = thread::spawn(move || {
      thread::sleep(Duration::from_millis(10));
      SIGNAL_PENDING.store(SignalKind::Interrupt.bit(), Ordering::SeqCst);
      wake.wake().expect("board wake");
    });

    // Park like `Executor::block_on` does: a turn that reports no progress does
    // not mean the task was not woken, so a bounded wait is retried until the
    // driver reports the delivery.
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
      match driver.submit_wait(Some(Duration::from_millis(50))) {
        Ok(done_cnt) if done_cnt > 0 => break,
        Ok(_) => {}
        Err(err) => panic!("submit_wait failed: {err}"),
      }
      assert!(Instant::now() < deadline, "signal task re-parked forever");
    }
    board.join().expect("board thread");

    // Draining the bitmap took the registered waker and raised it, so the task
    // is runnable again instead of staying parked.
    assert_eq!(cnt.0.load(Ordering::SeqCst), 1);
    match poll_fut(fut.as_mut(), &waker) {
      Poll::Ready(Ok(kind)) => assert_eq!(kind, SignalKind::Interrupt),
      _ => panic!("board interrupt did not reach the parked watch"),
    }
  }
  driver.signal_close(sig).expect("signal close");
}

#[test]
fn signal_rejects_empty_unsupported_and_foreign() {
  let _guard = test_lock();
  signal_reset();
  let driver = driver_new();
  driver.set_signal_hook(&SIGNAL_HOOK);

  let err = driver
    .signal_open(SignalSet::EMPTY)
    .expect_err("empty selection");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);

  SIGNAL_SUPPORTED.store(
    SignalSet::from_kind(SignalKind::Interrupt).raw(),
    Ordering::SeqCst,
  );
  let err = driver
    .signal_open(SignalSet::from_kind(SignalKind::Terminate))
    .expect_err("unsupported kind");
  assert_eq!(err.kind(), ErrorKind::Unsupported);
  SIGNAL_SUPPORTED.store(SignalSet::ALL.raw(), Ordering::SeqCst);

  let sig = driver
    .signal_open(SignalSet::from_kind(SignalKind::Interrupt))
    .expect("signal open");
  let other = driver_new();
  other.set_signal_hook(&SIGNAL_HOOK);
  let err = ready_fut(other.signal_next(&sig)).expect_err("foreign watch");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);
  let err = other.signal_close(sig).expect_err("foreign close");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);
  // The rejected handle is dropped here and still owes its slot to the driver
  // that opened it.
  assert_eq!(driver.signal_watch_cnt(), 0);

  let bare = driver_new();
  assert!(bare.cap().signal.is_empty());
  let err = bare
    .signal_open(SignalSet::from_kind(SignalKind::Interrupt))
    .expect_err("no hook");
  assert_eq!(err.kind(), ErrorKind::Unsupported);
}

// ---------------------------------------------------------------------------
// Capability reporting
// ---------------------------------------------------------------------------

#[test]
fn cap_reflects_mounted_hook() {
  let _guard = test_lock();
  signal_reset();
  let driver = driver_new();
  let cap = driver.cap();
  assert!(!cap.mount_watch);
  assert!(!cap.shm);
  assert!(!cap.proc_spawn);
  assert!(!cap.tty);
  assert!(cap.signal.is_empty());

  driver.set_blk_volume_hook(&BLK_VOL);
  driver.set_shm_hook(&SHM_HOOK);
  driver.set_proc_hook(&PROC_HOOK);
  driver.set_console_hook(&CONSOLE_HOOK);
  driver.set_signal_hook(&SIGNAL_HOOK);
  let cap = driver.cap();
  assert!(cap.mount_watch);
  assert!(cap.shm);
  assert!(cap.proc_spawn);
  assert!(cap.tty);
  assert_eq!(cap.signal, SignalSet::ALL);
}
