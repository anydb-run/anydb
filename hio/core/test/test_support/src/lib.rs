//! Driving fixtures shared by the workspace test suites.
//!
//! Every integration test crate writes its own `block_on`, and most of them also
//! spell out a counting waker or a unique temporary path. This crate is a
//! dev-dependency only: it depends on nothing but `std`, so even `hio_trait`,
//! `hio_slab` and `hio_buf` can drive their tests with it without forming a
//! dependency cycle.
//!
//! # Choosing a driver
//!
//! - [`block_on`] spins on a no-op waker. It suits a future that makes progress
//!   without a driver: a queue operation, a mock backend, a state machine.
//! - [`block_on_once`] requires the future to complete on the first poll, which
//!   asserts that a path really is synchronous.
//! - [`block_on_steps`] runs a caller-supplied step between pending polls. One
//!   mock driver turn is passed in as `driver.tick()`, while a real kernel loop
//!   or a wall-clock deadline keeps its own loop in the test crate.
//!
//! It also carries the one [`current_stack_byte`] probe: a runtime that asks a
//! worker thread for a stack floor is only verified by reading back the size the
//! operating system actually handed that thread.

#![expect(
  clippy::disallowed_types,
  reason = "a test fixture parks and counts wakes across threads, which needs Arc and an atomic counter"
)]

#[cfg(target_os = "macos")]
use std::ffi::c_void;
#[cfg(target_os = "linux")]
use std::fs;
use std::{
  env,
  future::Future,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  path::PathBuf,
  pin::pin,
  process,
  sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
  },
  task::{Context, Poll, Wake, Waker},
};

/// Upper bound of one stepped drive, so a deadlock fails instead of hanging.
const STEP_MAX: usize = 8_000_000;

/// Fails a stepped drive that exhausted [`STEP_MAX`].
#[cold]
fn out_of_steps() -> ! {
  panic!("the drive did not finish within the step budget")
}

/// Polls `fut` to completion on a no-op waker.
///
/// A future that never becomes ready spins here forever, so a test that cannot
/// guarantee progress keeps its own bounded loop.
pub fn block_on<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
  }
}

/// Polls `fut` once and requires it to complete.
///
/// This is the assertion form of [`block_on`]: a path that is supposed to be
/// synchronous must not depend on a second poll.
pub fn block_on_once<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  match fut.as_mut().poll(&mut cx) {
    Poll::Ready(out) => out,
    Poll::Pending => panic!("the future was expected to complete in one poll"),
  }
}

/// Polls `fut` to completion, running `step` between pending polls.
///
/// The step advances whatever the future waits on, so the same mock driver turn
/// drives every suite. A future that never becomes ready fails after the step
/// budget instead of hanging.
pub fn block_on_steps<F: Future>(fut: F, mut step: impl FnMut()) -> F::Output {
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  for _ in 0..STEP_MAX {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    step();
  }
  out_of_steps()
}

/// Polls two futures side by side on the same loop and returns both outputs.
///
/// Each round polls every unfinished future once and then runs `step` once, so
/// the suite observes a single poll round across both.
pub fn join_steps2<A: Future, B: Future>(
  a: A,
  b: B,
  mut step: impl FnMut(),
) -> (A::Output, B::Output) {
  let mut a = pin!(a);
  let mut b = pin!(b);
  let mut a_out = None;
  let mut b_out = None;
  let mut cx = Context::from_waker(Waker::noop());
  for _ in 0..STEP_MAX {
    if a_out.is_none()
      && let Poll::Ready(out) = a.as_mut().poll(&mut cx)
    {
      a_out = Some(out);
    }
    if b_out.is_none()
      && let Poll::Ready(out) = b.as_mut().poll(&mut cx)
    {
      b_out = Some(out);
    }
    if a_out.is_some() && b_out.is_some() {
      return (
        a_out.take().expect("first future completed"),
        b_out.take().expect("second future completed"),
      );
    }
    step();
  }
  out_of_steps()
}

/// Outputs of [`join_steps3`], in argument order.
type StepOut3<A, B, C> = (
  <A as Future>::Output,
  <B as Future>::Output,
  <C as Future>::Output,
);

/// Polls three futures side by side on the same loop and returns all outputs.
///
/// This is [`join_steps2`] with one more future in the same poll round.
pub fn join_steps3<A: Future, B: Future, C: Future>(
  a: A,
  b: B,
  c: C,
  mut step: impl FnMut(),
) -> StepOut3<A, B, C> {
  let mut a = pin!(a);
  let mut b = pin!(b);
  let mut c = pin!(c);
  let mut a_out = None;
  let mut b_out = None;
  let mut c_out = None;
  let mut cx = Context::from_waker(Waker::noop());
  for _ in 0..STEP_MAX {
    if a_out.is_none()
      && let Poll::Ready(out) = a.as_mut().poll(&mut cx)
    {
      a_out = Some(out);
    }
    if b_out.is_none()
      && let Poll::Ready(out) = b.as_mut().poll(&mut cx)
    {
      b_out = Some(out);
    }
    if c_out.is_none()
      && let Poll::Ready(out) = c.as_mut().poll(&mut cx)
    {
      c_out = Some(out);
    }
    if a_out.is_some() && b_out.is_some() && c_out.is_some() {
      return (
        a_out.take().expect("first future completed"),
        b_out.take().expect("second future completed"),
        c_out.take().expect("third future completed"),
      );
    }
    step();
  }
  out_of_steps()
}

/// Wildcard loopback address of a mock fabric.
pub const fn any_addr() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

/// Waker that counts how often it was woken.
#[derive(Debug, Default)]
pub struct CountWake(AtomicUsize);

impl CountWake {
  /// Builds a waker with a zero count.
  #[inline]
  pub const fn new() -> Self {
    Self(AtomicUsize::new(0))
  }

  /// Wakes recorded so far.
  #[inline]
  pub fn cnt(&self) -> usize {
    self.0.load(Ordering::Relaxed)
  }

  /// A [`Waker`] backed by this counter.
  #[inline]
  pub fn waker(self: &Arc<Self>) -> Waker {
    Waker::from(Arc::clone(self))
  }
}

impl Wake for CountWake {
  fn wake(self: Arc<Self>) {
    self.wake_by_ref();
  }

  fn wake_by_ref(self: &Arc<Self>) {
    self.0.fetch_add(1, Ordering::Relaxed);
  }
}

/// A unique path under the system temporary directory.
///
/// The name carries the process id and a per-process counter, so two tests and
/// two concurrently running suites never share one. Nothing is created: the
/// caller decides whether it needs a file, a directory or a shared-memory name.
pub fn tmp_path(tag: &str) -> PathBuf {
  static SEQ: AtomicUsize = AtomicUsize::new(1);
  let seq = SEQ.fetch_add(1, Ordering::Relaxed);
  env::temp_dir().join(format!("hio-{tag}-{}-{seq}", process::id()))
}

/// Bytes the operating system reserved for the calling thread's stack.
///
/// This is the size the OS handed the thread, not the free space left on it, so
/// a test compares it with the floor the runtime asked for. Every platform
/// reports the whole reserved region: Linux the length of the stack mapping,
/// macOS the stack size Darwin recorded for the thread, Windows the span
/// `GetCurrentThreadStackLimits` returns. Linux keeps the guard page in its own
/// mapping just below the stack, while Darwin and Windows fold that page and
/// any alignment pad into the reported size, so the value matches or exceeds
/// the size the thread was created with and a caller asserts the floor directly.
///
/// Only the three hosted platforms are compiled, and each is served by its own
/// system call: the probe adds no dependency, so the crate stays std-only.
#[cfg(target_os = "linux")]
pub fn current_stack_byte() -> usize {
  // A thread stack is one anonymous mapping; the mapping that owns a local
  // variable is the calling thread's reserve, and the page just below it is the
  // guard, which is a mapping of its own.
  let local = 0_u8;
  let addr = (&raw const local) as usize;
  let maps = fs::read_to_string("/proc/self/maps").expect("read /proc/self/maps");
  maps
    .lines()
    .find_map(|line| {
      let (start, rest) = line.split_once('-')?;
      let (end, _) = rest.split_once(' ')?;
      let start = usize::from_str_radix(start, 16).ok()?;
      let end = usize::from_str_radix(end, 16).ok()?;
      (start..end).contains(&addr).then_some(end - start)
    })
    .expect("the calling thread's stack is mapped")
}

/// Bytes the operating system reserved for the calling thread's stack.
///
/// See the Linux variant of this function for the meaning of the value: Darwin
/// records the stack size it mapped, so the answer covers the guard page too.
#[cfg(target_os = "macos")]
pub fn current_stack_byte() -> usize {
  // SAFETY: both symbols live in the system libc the standard library already
  // links, and each declares the signature Apple publishes.
  unsafe extern "C" {
    fn pthread_self() -> *mut c_void;
    fn pthread_get_stacksize_np(thread: *mut c_void) -> usize;
  }
  // SAFETY: both calls only read the calling thread's own stack attributes.
  unsafe { pthread_get_stacksize_np(pthread_self()) }
}

/// Bytes the operating system reserved for the calling thread's stack.
///
/// See the Linux variant of this function for the meaning of the value: the
/// span between the thread's low and high stack limits is the reserved region,
/// guard page included.
#[cfg(target_os = "windows")]
pub fn current_stack_byte() -> usize {
  // `ULONG_PTR` is `usize` on every Windows target, so the two out-parameters
  // are plain `usize` locals.
  // SAFETY: the symbol lives in the `kernel32` that every Windows process links,
  // and the declaration matches the signature the Windows SDK publishes.
  unsafe extern "system" {
    fn GetCurrentThreadStackLimits(low: *mut usize, high: *mut usize);
  }
  let mut low = 0usize;
  let mut high = 0usize;
  // SAFETY: both pointers address locals the call only writes.
  unsafe { GetCurrentThreadStackLimits(&raw mut low, &raw mut high) };
  high - low
}
