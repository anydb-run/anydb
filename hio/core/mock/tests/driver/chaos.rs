//! Deterministic seeded chaos and slab-lifecycle stress suite.
//!
//! The script below is a pure state machine: a seeded generator chooses which
//! operation to submit, when to cancel a future, when to forget a non-heap
//! frame and when to shrink the 4KB page pool. Two runs with the same seed
//! therefore produce the same counters, which is what
//! [`same_seed_reproduces_identical_stat`] checks.

use core::num::NonZeroU32;
use std::{
  cell::Cell,
  future::Future,
  mem::{self, ManuallyDrop, size_of},
  path::Path,
  pin::{Pin, pin},
  ptr,
  rc::Rc,
  task::{Context, Poll, Waker},
  time::Duration,
};

use fastrand::Rng;
use hio_mock::{ChaosCfg, ChaosStat, MockBufPool, MockDriver, MockFile, MockSock, is_enobufs};
use hio_trait::{
  BufResult, DriverCfg, FsDriver, IntoPathView, IoBuf, IoDriver, NetDriver, OpenOpt, TcpDriver,
};

use super::{block_on, poll_once};

/// Loop steps under Miri, which is far slower but still exercises every path.
#[cfg(miri)]
const CHAOS_ITER: usize = 2_000;
/// Loop steps for a native run.
#[cfg(not(miri))]
const CHAOS_ITER: usize = 100_000;

/// Seed of the stress configuration.
const CHAOS_SEED: u64 = 0x5eed_cafe_u64;
/// Seed of the replay configuration.
const REPLAY_SEED: u64 = 0x1234_5678;
/// Loop steps of one replay run.
const REPLAY_ITER: usize = 1_024;
/// Seed of the script generator itself.
const SCRIPT_SEED: u64 = 0x0dd_ba11;
/// Delay seed whose first zero-copy draw picks the shortest notification delay.
const ZC_SEED: u64 = 2;

/// File touched by the scripted read and write operation.
const FILE_PATH: &str = "/chaos.bin";
/// Largest offset the script targets.
const FILE_SPAN: u64 = 4_096;
/// Chunks in the managed receive pool.
const POOL_CAP: u16 = 16;
/// Bytes in every pooled chunk.
const POOL_LEN: u32 = 64;
/// Inline write buffer: a `Vec` token fits the slot context exactly.
const INLINE_LEN: usize = 24;
/// Boxed write buffer: its token is larger than the inline context.
const BOXED_LEN: usize = 40;
/// Receive capacity of one scripted read.
const READ_CAP: usize = 64;
/// Loop steps between two cancellations.
const CANCEL_PERIOD: usize = 8;
/// Loop steps between two socket drains.
const DRAIN_PERIOD: usize = 256;
/// Loop steps between two page-shrink phases.
const QUIET_PERIOD: usize = 512;
/// Loop steps between two bursts.
const BURST_PERIOD: usize = 2_048;
/// Loop step of the first burst.
const BURST_STEP: usize = 768;
/// Stream sends submitted without draining in one burst.
const BURST_SEND: usize = 160;
/// Managed receives submitted in the same burst.
const BURST_MANAGED: usize = 16;
/// Upper bound of the final completion drain, in loop steps.
const FINAL_SPIN: usize = 256;
/// In-flight frames kept forgotten on purpose, all inside the first page.
const FORGET_MAX: usize = 4;

/// Payload every non-heap frame points at.
static STATIC_PAYLOAD: [u8; 64] = [0x3c; 64];

/// Owned frame whose token is too large for the inline orphan context.
///
/// The raw token is padded to 40 bytes, which is above the 24-byte inline
/// capacity, so `PagedSlab` must take its boxed destructor path. The live
/// counter proves that `into_raw` never drops early and that every allocation
/// is matched by exactly one drop, wherever the slot releases it.
struct OwnedFrame {
  data: Vec<u8>,
  live: Rc<Cell<usize>>,
}

/// Owner token of [`OwnedFrame`].
struct OwnedFrameRaw {
  data_raw: <Vec<u8> as IoBuf>::Raw,
  live: Rc<Cell<usize>>,
  _pad: u64,
}

const _: () = assert!(size_of::<OwnedFrameRaw>() == 40);

impl OwnedFrame {
  /// Wraps `len` initialized bytes and records the new live count.
  fn new(live: Rc<Cell<usize>>, len: usize) -> Self {
    live.set(live.get() + 1);
    Self {
      data: vec![0x5a; len],
      live,
    }
  }
}

impl Drop for OwnedFrame {
  fn drop(&mut self) {
    self.live.set(self.live.get() - 1);
  }
}

// SAFETY: `into_raw` moves the whole owner into the padded token, the data
// address stays fixed while the token is alive, and `from_raw` rebuilds the
// frame from exactly those fields without touching the allocation.
unsafe impl IoBuf for OwnedFrame {
  type Raw = OwnedFrameRaw;

  fn as_init(&self) -> &[u8] {
    &self.data
  }

  fn into_raw(self) -> (Self::Raw, *const u8, usize) {
    let me = ManuallyDrop::new(self);
    // SAFETY: `me` is never dropped, so the vector is moved out exactly once.
    let data = unsafe { ptr::read(&raw const me.data) };
    // SAFETY: `me` is never dropped, so the live counter is moved out once.
    let live = unsafe { ptr::read(&raw const me.live) };
    let (data_raw, head, len) = data.into_raw();
    (
      OwnedFrameRaw {
        data_raw,
        live,
        _pad: 0,
      },
      head,
      len,
    )
  }

  unsafe fn from_raw(raw: Self::Raw) -> Self {
    // SAFETY: `data_raw` came from one un-restored decomposition of this frame.
    let data = unsafe { <Vec<u8> as IoBuf>::from_raw(raw.data_raw) };
    Self {
      data,
      live: raw.live,
    }
  }
}

/// Non-heap frame backed by a static payload.
///
/// Its token is a plain length, so forgetting a future that owns it cannot leak
/// heap memory and Miri's leak checker needs no suppression.
struct StaticFrame {
  len: usize,
}

impl StaticFrame {
  /// Views the first `len` bytes of the static payload.
  fn new(len: usize) -> Self {
    Self {
      len: len.min(STATIC_PAYLOAD.len()),
    }
  }
}

// SAFETY: the frame points into a static array that never moves and owns no
// allocation, so the token only has to carry the visible length.
unsafe impl IoBuf for StaticFrame {
  type Raw = usize;

  fn as_init(&self) -> &[u8] {
    &STATIC_PAYLOAD[..self.len]
  }

  fn into_raw(self) -> (Self::Raw, *const u8, usize) {
    (self.len, STATIC_PAYLOAD.as_ptr(), self.len)
  }

  unsafe fn from_raw(raw: Self::Raw) -> Self {
    Self { len: raw }
  }
}

/// One polled future owned by the script.
struct Job<'a> {
  fut: Pin<Box<dyn Future<Output = ()> + 'a>>,
}

/// Seed-driven operation script over one driver.
struct Stress<'a> {
  driver: &'a MockDriver,
  tx: &'a MockSock,
  rx: &'a MockSock,
  pool: &'a MockBufPool,
  file: &'a MockFile,
  live: &'a Rc<Cell<usize>>,
  job_li: Vec<Job<'a>>,
  /// Slots intentionally left live by [`static_forget`].
  forgotten_cnt: usize,
  rng: Rng,
}

impl<'a> Stress<'a> {
  /// Submits one inline `24`-byte stream send.
  fn push_send(&mut self) {
    let fut = self.driver.tcp_send(self.tx, vec![0x11; INLINE_LEN]);
    self.job_li.push(Job {
      fut: Box::pin(async move {
        let _out = fut.await;
      }),
    });
  }

  /// Submits one zero-copy send holding a boxed `40`-byte frame.
  fn push_send_zc(&mut self) {
    let frame = OwnedFrame::new(Rc::clone(self.live), BOXED_LEN);
    let fut = self.driver.tcp_send_zc(self.tx, frame);
    self.job_li.push(Job {
      fut: Box::pin(async move {
        let _out = fut.await;
      }),
    });
  }

  /// Submits one stream receive.
  fn push_recv(&mut self) {
    let fut = self.driver.tcp_recv(self.rx, vec![0u8; READ_CAP]);
    self.job_li.push(Job {
      fut: Box::pin(async move {
        let _out = fut.await;
      }),
    });
  }

  /// Submits one pooled receive and tolerates an injected exhaustion.
  fn push_managed(&mut self) {
    let fut = self.driver.tcp_recv_managed(self.rx, self.pool);
    self.job_li.push(Job {
      fut: Box::pin(async move {
        match fut.await {
          Ok(buf) => {
            let _ = buf.as_slice();
          }
          Err(err) => assert!(is_enobufs(&err)),
        }
      }),
    });
  }

  /// Submits one positional file write.
  fn push_file_write(&mut self) {
    let off = self.rng.u64(0..FILE_SPAN);
    let fut = self
      .driver
      .file_write_at(self.file, vec![0x22; READ_CAP], off);
    self.job_li.push(Job {
      fut: Box::pin(async move {
        let _out = fut.await;
      }),
    });
  }

  /// Submits one positional file read.
  fn push_file_read(&mut self) {
    let off = self.rng.u64(0..FILE_SPAN);
    let fut = self
      .driver
      .file_read_at(self.file, vec![0u8; READ_CAP], off);
    self.job_li.push(Job {
      fut: Box::pin(async move {
        let _out = fut.await;
      }),
    });
  }

  /// Polls every job once and drops the ones that completed.
  fn poll_all(&mut self) -> usize {
    let mut done_cnt = 0;
    let mut idx = 0;
    while idx < self.job_li.len() {
      let mut cx = Context::from_waker(Waker::noop());
      if self.job_li[idx].fut.as_mut().poll(&mut cx).is_ready() {
        let _job = self.job_li.swap_remove(idx);
        done_cnt += 1;
      } else {
        idx += 1;
      }
    }
    done_cnt
  }

  /// Drops one in-flight future, cancelling its operation.
  fn cancel_one(&mut self) {
    if self.job_li.is_empty() {
      return;
    }
    let idx = self.rng.usize(0..self.job_li.len());
    let _job = self.job_li.swap_remove(idx);
  }

  /// Submits a burst large enough to span several 4KB pages.
  fn burst(&mut self) {
    for _ in 0..BURST_SEND {
      self.push_send();
    }
    for _ in 0..BURST_MANAGED {
      self.push_managed();
    }
    let _ = self.poll_all();
    assert!(self.driver.live_slot_cnt() > 128);
    assert!(self.driver.live_page_cnt() >= 2);
  }

  /// Cancels everything, drains the completions and shrinks the page pool.
  fn quiet(&mut self) {
    self.job_li.clear();
    let mut spin = 0;
    // Forgotten in-flight slots stay live on purpose, so drain only the rest.
    while self.driver.live_slot_cnt() > self.forgotten_cnt && spin < 64 {
      let _ = self.driver.tick();
      spin += 1;
    }
    // Let every queued stale completion and zero-copy notification drain.
    for _ in 0..4 {
      let _ = self.driver.tick();
    }
    assert_eq!(self.driver.live_slot_cnt(), self.forgotten_cnt);
    self.driver.advance_clock(Duration::from_secs(1));
    for _ in 0..4 {
      self.driver.reclaim_idle();
    }
  }

  /// Runs one loop step.
  fn step(&mut self, idx: usize) {
    match self.rng.usize(0..8) {
      0 | 1 => self.push_send(),
      2 => self.push_send_zc(),
      3 => self.push_recv(),
      4 => self.push_managed(),
      5 => self.push_file_write(),
      6 => self.push_file_read(),
      _ => {}
    }

    let _ = self.poll_all();
    let _ = self.driver.tick();

    if idx.is_multiple_of(CANCEL_PERIOD) {
      self.cancel_one();
    }
    if idx != 0 && idx.is_multiple_of(DRAIN_PERIOD) {
      drain_rx(self.driver, self.rx);
    }
    if idx != 0
      && idx.is_multiple_of(QUIET_PERIOD)
      && self.forgotten_cnt < FORGET_MAX
      && static_forget(self.driver, self.tx)
    {
      self.forgotten_cnt += 1;
    }
    if idx % BURST_PERIOD == BURST_STEP {
      self.burst();
    }
    if idx != 0 && idx.is_multiple_of(QUIET_PERIOD) {
      self.quiet();
    }
  }

  /// Runs `iter` loop steps.
  fn run(&mut self, iter: usize) {
    for idx in 0..iter {
      self.step(idx);
    }
  }

  /// Cancels every remaining job and drains the slot table.
  fn finish(&mut self) {
    self.job_li.clear();
    let mut spin = 0;
    while self.driver.live_slot_cnt() != self.forgotten_cnt && spin < FINAL_SPIN {
      let _ = self.driver.tick();
      spin += 1;
    }
    assert_eq!(self.driver.live_slot_cnt(), self.forgotten_cnt);
  }
}

/// Polls a future once, then forgets it so its frame is never dropped.
///
/// Returns `true` when the operation was still in flight, so the abandoned slot
/// deliberately stays live. The frame owns no heap storage, so leaking it leaves
/// nothing for Miri's leak checker to report.
fn forget_in_flight<F: Future + Unpin>(mut fut: F) -> bool {
  let mut cx = Context::from_waker(Waker::noop());
  let pending = Pin::new(&mut fut).poll(&mut cx).is_pending();
  mem::forget(fut);
  pending
}

/// Submits one static-payload send and forgets it while it is in flight.
fn static_forget(driver: &MockDriver, tx: &MockSock) -> bool {
  forget_in_flight(driver.tcp_send(tx, StaticFrame::new(STATIC_PAYLOAD.len())))
}

/// Consumes every queued byte of `rx`, cancelling the terminal empty receive.
fn drain_rx(driver: &MockDriver, rx: &MockSock) {
  for _ in 0..4_096 {
    let terminal = {
      let fut = driver.tcp_recv(rx, vec![0u8; 2_048]);
      let mut fut = pin!(fut);
      if poll_once(fut.as_mut()).is_ready() {
        return;
      }
      let _ = driver.tick();
      !matches!(
        poll_once(fut.as_mut()),
        Poll::Ready((Ok(len), _buf)) if len > 0
      )
    };
    if terminal {
      let _ = driver.tick();
      return;
    }
  }
}

/// Runs the scripted workload and returns its counters and live frame count.
fn run_script(chaos: ChaosCfg, iter: usize) -> (ChaosStat, usize) {
  let (driver, _wake) = MockDriver::with_chaos(&DriverCfg::new(), chaos).expect("new driver");
  let (tx, rx) = driver.tcp_pair().expect("tcp pair");
  let pool = driver
    .buf_pool_new(POOL_CAP, POOL_LEN)
    .expect("buffer pool");
  let opt = OpenOpt::new()
    .with_read(true)
    .with_write(true)
    .with_create(true);
  let file = block_on(
    &driver,
    driver.file_open(Path::new(FILE_PATH).into_path_view(), opt),
  )
  .expect("open file");
  let live = Rc::new(Cell::new(0_usize));
  {
    let mut stress = Stress {
      driver: &driver,
      tx: &tx,
      rx: &rx,
      pool: &pool,
      file: &file,
      live: &live,
      job_li: Vec::new(),
      forgotten_cnt: 0,
      rng: Rng::with_seed(SCRIPT_SEED),
    };
    stress.run(iter);
    stress.finish();
  }
  (driver.chaos_stat(), live.get())
}

#[test]
fn chaos_stress_100k() {
  let (stat, live) = run_script(ChaosCfg::stress(CHAOS_SEED), CHAOS_ITER);

  assert_eq!(live, 0);
  assert!(stat.submit_cnt > 0);
  assert!(stat.complete_cnt > 0);
  assert!(stat.reclaim_page_cnt > 0);
  assert!(stat.stale_cqe_ignored_cnt > 0);
  assert!(stat.zc_more_cnt > 0);
  assert!(stat.zc_notif_cnt > 0);
  assert!(stat.enobufs_cnt > 0);
  assert!(stat.reorder_cnt > 0);
  assert!(stat.short_io_cnt > 0);
  assert!(stat.cancel_cnt > 0);
  assert!(stat.orphan_drop_cnt > 0);
}

#[test]
fn send_zc_cancel_before_more_keeps_frame_until_notif() {
  let cfg = ChaosCfg::new(ZC_SEED).with_zc_notif_delay_max(NonZeroU32::new(2).unwrap());
  let (driver, _wake) = MockDriver::with_chaos(&DriverCfg::new(), cfg).expect("new driver");
  let (tx, _rx) = driver.tcp_pair().expect("tcp pair");
  let live = Rc::new(Cell::new(0_usize));

  {
    let frame = OwnedFrame::new(Rc::clone(&live), BOXED_LEN);
    let fut = driver.tcp_send_zc(&tx, frame);
    let mut fut = pin!(fut);
    assert!(poll_once(fut.as_mut()).is_pending());
    assert_eq!(live.get(), 1);
    assert_eq!(driver.live_slot_cnt(), 1);
  }

  // The future is gone, but the mock kernel still owns the frame.
  assert_eq!(live.get(), 1);
  assert_eq!(driver.live_slot_cnt(), 1);

  let _ = driver.tick();
  assert_eq!(driver.chaos_stat().zc_more_cnt, 1);
  assert_eq!(driver.chaos_stat().cancel_cnt, 1);
  assert_eq!(live.get(), 1);
  assert_eq!(driver.live_slot_cnt(), 1);

  let _ = driver.tick();
  assert_eq!(driver.chaos_stat().zc_notif_cnt, 1);
  assert_eq!(live.get(), 0);
  assert_eq!(driver.live_slot_cnt(), 0);
}

#[test]
fn send_zc_cancel_after_more_keeps_frame_until_notif() {
  let cfg = ChaosCfg::new(ZC_SEED).with_zc_notif_delay_max(NonZeroU32::new(2).unwrap());
  let (driver, _wake) = MockDriver::with_chaos(&DriverCfg::new(), cfg).expect("new driver");
  let (tx, _rx) = driver.tcp_pair().expect("tcp pair");
  let live = Rc::new(Cell::new(0_usize));

  {
    let frame = OwnedFrame::new(Rc::clone(&live), BOXED_LEN);
    let fut = driver.tcp_send_zc(&tx, frame);
    let mut fut = pin!(fut);
    assert!(poll_once(fut.as_mut()).is_pending());

    let _ = driver.tick();
    assert_eq!(driver.chaos_stat().zc_more_cnt, 1);
    assert!(poll_once(fut.as_mut()).is_pending());
  }

  assert_eq!(live.get(), 1);
  assert_eq!(driver.live_slot_cnt(), 1);

  let _ = driver.tick();
  assert_eq!(driver.chaos_stat().zc_notif_cnt, 1);
  assert_eq!(live.get(), 0);
  assert_eq!(driver.live_slot_cnt(), 0);
}

#[test]
fn mem_forget_in_flight_static_frame_is_sound() {
  let cfg = ChaosCfg::new(ZC_SEED).with_zc_notif_delay_max(NonZeroU32::new(2).unwrap());
  let (driver, _wake) = MockDriver::with_chaos(&DriverCfg::new(), cfg).expect("new driver");
  let (tx, _rx) = driver.tcp_pair().expect("tcp pair");

  // (a) Plain send, forgotten while its completion is still pending.
  assert!(static_forget(&driver, &tx));

  // (b) Zero-copy send, forgotten before the first `MORE`.
  assert!(forget_in_flight(
    driver.tcp_send_zc(&tx, StaticFrame::new(STATIC_PAYLOAD.len()))
  ));

  // (c) Zero-copy send polled again after `MORE`, then forgotten.
  let mut fut = driver.tcp_send_zc(&tx, StaticFrame::new(STATIC_PAYLOAD.len()));
  {
    let mut cx = Context::from_waker(Waker::noop());
    assert!(Pin::new(&mut fut).poll(&mut cx).is_pending());
  }
  let _ = driver.tick();
  assert_eq!(driver.chaos_stat().zc_more_cnt, 2);
  {
    let mut cx = Context::from_waker(Waker::noop());
    assert!(Pin::new(&mut fut).poll(&mut cx).is_pending());
  }
  // The frame is forgotten here, so it is never dropped.
  mem::forget(fut);

  let mut spin = 0;
  while driver.chaos_stat().zc_notif_cnt < 2 && spin < 16 {
    let _ = driver.tick();
    spin += 1;
  }
  assert_eq!(driver.chaos_stat().zc_more_cnt, 2);
  assert_eq!(driver.chaos_stat().zc_notif_cnt, 2);
  // Every forgotten future still owns its completed slot.
  assert_eq!(driver.live_slot_cnt(), 3);
}

/// Future of one scripted stream send.
type SendFut<'a> = Pin<Box<dyn Future<Output = BufResult<usize, Vec<u8>>> + 'a>>;

/// Polls one scripted send future.
fn poll_send(fut: &mut SendFut<'_>) -> Poll<BufResult<usize, Vec<u8>>> {
  let mut cx = Context::from_waker(Waker::noop());
  fut.as_mut().poll(&mut cx)
}

#[test]
fn stale_cqe_after_page_reclaim_is_ignored() {
  let cfg = ChaosCfg::new(0x0057_411e_u64).with_stale_cqe_pct(100);
  let (driver, _wake) = MockDriver::with_chaos(&DriverCfg::new(), cfg).expect("new driver");
  let (tx, _rx) = driver.tcp_pair().expect("tcp pair");

  let mut first_li: Vec<SendFut<'_>> = Vec::new();
  for _ in 0..130 {
    first_li.push(Box::pin(driver.tcp_send(&tx, vec![1u8; 8])));
  }
  let page_before = driver.live_page_cnt();
  assert!(page_before >= 2);
  assert_eq!(driver.slab_gen_floor(), 1);
  assert!(driver.live_slot_cnt() > 64);

  let _ = driver.tick();
  for fut in &mut first_li {
    assert!(matches!(poll_send(fut), Poll::Ready((Ok(8), _buf))));
  }
  assert_eq!(driver.live_slot_cnt(), 0);

  driver.reclaim_idle();
  driver.reclaim_idle();
  assert!(driver.live_page_cnt() < page_before);
  assert!(driver.slab_gen_floor() > 1);

  let mut second_li: Vec<SendFut<'_>> = Vec::new();
  for _ in 0..130 {
    second_li.push(Box::pin(driver.tcp_send(&tx, vec![2u8; 8])));
  }
  // The stale completions of the first generation are still pending; they must
  // land after the pages were reused without matching any live slot.
  for _ in 0..4 {
    let _ = driver.tick();
  }
  assert!(driver.chaos_stat().stale_cqe_ignored_cnt > 0);

  for fut in &mut second_li {
    match poll_send(fut) {
      Poll::Ready((Ok(len), buf)) => {
        assert_eq!(len, 8);
        assert_eq!(buf, vec![2u8; 8]);
      }
      Poll::Ready((Err(err), _buf)) => unreachable!("unexpected send failure: {err}"),
      Poll::Pending => unreachable!("completed send must be ready"),
    }
  }
  assert_eq!(driver.live_slot_cnt(), 0);
}

#[test]
fn same_seed_reproduces_identical_stat() {
  let cfg = ChaosCfg::stress(REPLAY_SEED);
  let (stat_a, live_a) = run_script(cfg, REPLAY_ITER);
  let (stat_b, live_b) = run_script(cfg, REPLAY_ITER);
  assert_eq!(live_a, 0);
  assert_eq!(live_b, 0);
  assert_eq!(stat_a, stat_b);
}

#[test]
fn nonzero_cfg_invariants_hold_at_construction() {
  // A zero short length is a legal input: `short_len` normalizes it itself.
  let cfg = ChaosCfg::new(1).with_short_max_len(0);
  assert_eq!(cfg.short_max_len, 0);
  // `NonZeroU32` guarantees the notification delay upper bound is at least one.
  assert_eq!(cfg.zc_notif_delay_max.get(), 1);
}
