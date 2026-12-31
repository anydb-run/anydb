//! Shared accept loops of the stream listeners.
//!
//! A TCP and a Unix listener differ only in how they accept and in what they
//! accept, so the accept-then-handle loops live here once, as the default
//! methods of [`Acceptor`]. [`Acceptor::serve`] keeps the whole flow on the
//! owning core, while [`Acceptor::serve_concurrent`] spawns one local task per
//! accepted connection.

use alloc::rc::Rc;
use core::{cell::Cell, future::Future, ptr::from_ref, time::Duration};

use hio_ctrl::{SPLITMIX_GAMMA, equal_jitter_us};
use hio_exec::{sleep, try_now_ns, try_spawn_local};
use hio_sync::{MAX_PERMIT, Semaphore};
use hio_trait::{ErrorKind, IoError, IoResult};

/// Default connection backlog of the convenience listener constructors.
pub const DEFAULT_BACKLOG: i32 = 1024;

/// Default upper bound on concurrent in-flight connection tasks per listener.
pub const DEFAULT_MAX_CONCURRENT: usize = 1024;

/// Delay floor of the first accept backoff in microseconds.
const ACCEPT_BACKOFF_BASE_US: u64 = 10_000;

/// Largest delay between accept retries in microseconds.
const ACCEPT_BACKOFF_MAX_US: u64 = 1_000_000;

/// What an accept failure asks the loop to do next.
enum AcceptFailure {
  /// The connection or signal failed before reaching the queue; retry now.
  RetryNow,
  /// A transient resource failure; wait out the jittered backoff.
  Backoff,
  /// A permanent listener failure that must end the accept loop.
  Fatal,
}

/// Returns whether a raw OS error inside [`ErrorKind::Other`] represents a
/// transient resource or handshake failure that should back off and retry.
///
/// Uses a strict fail-closed allowlist so permanent handle errors such as
/// `EBADF`, `ENOTSOCK`, `EFAULT`, `ESHUTDOWN`, or code-less `ErrorKind::Other`
/// immediately end the accept loop.
const fn is_transient_accept_os_code(code: i32) -> bool {
  #[cfg(any(target_os = "linux", target_os = "android"))]
  {
    // `ENFILE` (23), `EMFILE` (24), `EPROTO` (71), `ENOBUFS` (105).
    matches!(code, 23 | 24 | 71 | 105)
  }
  #[cfg(any(
    target_os = "macos",
    target_os = "ios",
    target_os = "tvos",
    target_os = "watchos",
    target_os = "visionos",
  ))]
  {
    // `ENFILE` (23), `EMFILE` (24), `ENOBUFS` (55), `EPROTO` (100).
    matches!(code, 23 | 24 | 55 | 100)
  }
  #[cfg(target_os = "freebsd")]
  {
    // `ENFILE` (23), `EMFILE` (24), `ENOBUFS` (55), `EPROTO` (92).
    matches!(code, 23 | 24 | 55 | 92)
  }
  #[cfg(any(target_os = "netbsd", target_os = "openbsd", target_os = "dragonfly"))]
  {
    // `ENFILE` (23), `EMFILE` (24), `ENOBUFS` (55).
    matches!(code, 23 | 24 | 55)
  }
  #[cfg(windows)]
  {
    // `WSAEMFILE` (10024), `WSAENOBUFS` (10055).
    matches!(code, 10024 | 10055)
  }
  #[cfg(not(any(
    target_os = "linux",
    target_os = "android",
    target_os = "macos",
    target_os = "ios",
    target_os = "tvos",
    target_os = "watchos",
    target_os = "visionos",
    target_os = "freebsd",
    target_os = "netbsd",
    target_os = "openbsd",
    target_os = "dragonfly",
    windows,
  )))]
  {
    let _ = code;
    false
  }
}

/// Equal-jittered exponential delay of one accept retry attempt.
fn accept_backoff_delay(attempt: u32, seed: u64) -> Duration {
  Duration::from_micros(equal_jitter_us(
    ACCEPT_BACKOFF_BASE_US,
    ACCEPT_BACKOFF_MAX_US,
    attempt.saturating_add(1),
    seed,
  ))
}

/// Classifies an accept failure against the transient allowlist.
fn classify_accept_failure(err: &IoError) -> AcceptFailure {
  match err.kind() {
    ErrorKind::ConnectionAborted | ErrorKind::ConnectionReset | ErrorKind::Interrupted => {
      AcceptFailure::RetryNow
    }
    ErrorKind::WouldBlock | ErrorKind::OutOfMemory => AcceptFailure::Backoff,
    ErrorKind::Other if err.raw_os_error().is_some_and(is_transient_accept_os_code) => {
      AcceptFailure::Backoff
    }
    _ => AcceptFailure::Fatal,
  }
}

/// Jittered exponential backoff shared by consecutive accept retries.
///
/// Clones share one attempt counter, so a loop can schedule a retry future
/// without borrowing the state, and a successful accept resets the sequence.
#[derive(Debug, Clone)]
pub struct AcceptBackoff {
  /// Number of backed-off accept failures since the last success.
  attempt: Rc<Cell<u32>>,
}

impl AcceptBackoff {
  /// Starts a fresh backoff sequence.
  #[inline]
  #[must_use]
  pub fn new() -> Self {
    Self {
      attempt: Rc::new(Cell::new(0)),
    }
  }

  /// Number of backed-off accept failures since the last reset.
  #[inline]
  #[must_use]
  pub fn attempt(&self) -> u32 {
    self.attempt.get()
  }

  /// Returns the sequence to its first attempt after a successful accept.
  #[inline]
  pub fn reset(&self) {
    self.attempt.set(0);
  }

  /// Waits out one failed accept that did not invalidate the listener.
  ///
  /// A connection aborted or reset before it reached the accept queue is gone,
  /// not the listener, so it retries at once. `WouldBlock` and running out of
  /// descriptors or buffers are retried after a jittered exponential delay
  /// whose window doubles per consecutive failure. Any unrecognized
  /// `ErrorKind::Other` or fatal handle failure (including `EBADF`,
  /// `ENOTSOCK`, `EFAULT`, and `ESHUTDOWN`) ends the loop immediately.
  ///
  /// # Errors
  ///
  /// Returns the original error when it invalidates the listener.
  pub async fn retry(self, err: IoError) -> IoResult<()> {
    match classify_accept_failure(&err) {
      AcceptFailure::RetryNow => Ok(()),
      AcceptFailure::Backoff => {
        let attempt = self.attempt.get();
        self.attempt.set(attempt.saturating_add(1));
        let seed = try_now_ns().unwrap_or(0)
          ^ (Rc::as_ptr(&self.attempt).addr() as u64)
          ^ u64::from(attempt).wrapping_mul(SPLITMIX_GAMMA);
        sleep(accept_backoff_delay(attempt, seed)).await;
        Ok(())
      }
      AcceptFailure::Fatal => Err(err),
    }
  }
}

impl Default for AcceptBackoff {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

/// Waits out one failed accept using a loop-local backoff sequence.
///
/// # Errors
///
/// Returns the original error when it invalidates the listener.
pub async fn retry_accept_with(err: IoError, backoff: &AcceptBackoff) -> IoResult<()> {
  backoff.clone().retry(err).await
}

/// Waits out one failed accept using a caller-owned `attempt` counter.
///
/// Suitable for `Send` accept routers that cannot hold an `Rc`-backed
/// [`AcceptBackoff`]. Updates `*attempt` before sleeping so a canceled wait
/// still advances the backoff sequence.
///
/// # Errors
///
/// Returns the original error when it invalidates the listener.
pub async fn retry_accept_attempt(err: IoError, attempt: &mut u32) -> IoResult<()> {
  match classify_accept_failure(&err) {
    AcceptFailure::RetryNow => Ok(()),
    AcceptFailure::Backoff => {
      let cur = *attempt;
      *attempt = cur.saturating_add(1);
      let seed = try_now_ns().unwrap_or(0)
        ^ (from_ref(attempt).addr() as u64)
        ^ u64::from(cur).wrapping_mul(SPLITMIX_GAMMA);
      sleep(accept_backoff_delay(cur, seed)).await;
      Ok(())
    }
    AcceptFailure::Fatal => Err(err),
  }
}

/// Accepts one connection, retrying the failures that do not invalidate the
/// listener.
async fn accept_retry<A: Acceptor>(acceptor: &A, backoff: &AcceptBackoff) -> IoResult<A::Conn> {
  loop {
    match acceptor.accept_next().await {
      Ok(conn) => {
        backoff.reset();
        return Ok(conn);
      }
      Err(err) => retry_accept_with(err, backoff).await?,
    }
  }
}

/// Source of accepted connections consumed by the shared accept loops.
pub trait Acceptor: Sized {
  /// Connection handed to the handler.
  type Conn;

  /// Waits for one connection.
  fn accept_next(&self) -> impl Future<Output = IoResult<Self::Conn>>;

  /// Accepts connections and runs `handler` on this core for each of them.
  ///
  /// A handler failure closes only the connection it was handed: the failure is
  /// dropped and the loop keeps accepting, so one bad exchange can never stop
  /// the listener. A failed accept ends the loop only when it names the
  /// listening handle; a connection lost during accept is retried. A caller
  /// that needs the handler failures uses [`Acceptor::serve_with`].
  ///
  /// # Errors
  ///
  /// Returns the accept error.
  fn serve<F>(self, mut handler: F) -> impl Future<Output = IoResult<()>>
  where
    F: AsyncFnMut(Self::Conn) -> IoResult<()>,
  {
    async move {
      let backoff = AcceptBackoff::new();
      loop {
        let conn = accept_retry(&self, &backoff).await?;
        let _ = handler(conn).await;
      }
    }
  }

  /// Accepts connections and reports every handler failure to `on_err`.
  ///
  /// The accept contract matches [`Acceptor::serve`], and `on_err` runs on the
  /// core that handled the connection, so a counter, a metric or a log sink
  /// needs no synchronization.
  ///
  /// # Errors
  ///
  /// Returns the accept error.
  fn serve_with<F, E>(self, mut handler: F, mut on_err: E) -> impl Future<Output = IoResult<()>>
  where
    F: AsyncFnMut(Self::Conn) -> IoResult<()>,
    E: FnMut(IoError),
  {
    async move {
      let backoff = AcceptBackoff::new();
      loop {
        let conn = accept_retry(&self, &backoff).await?;
        if let Err(err) = handler(conn).await {
          on_err(err);
        }
      }
    }
  }

  /// Accepts connections and spawns up to `DEFAULT_MAX_CONCURRENT` (1024)
  /// local tasks at a time.
  ///
  /// Every accepted connection is handled by an independent task on this core,
  /// so a slow handler does not delay the accept loop while backpressure at the
  /// concurrency ceiling bounds in-flight tasks and buffers. A spawn failure
  /// ends the loop and is returned; handler errors are confined to their own
  /// task.
  ///
  /// # Errors
  ///
  /// Returns the accept error or the executor spawn error.
  fn serve_concurrent<F>(self, handler: F) -> impl Future<Output = IoResult<()>>
  where
    Self::Conn: 'static,
    F: AsyncFn(Self::Conn) -> IoResult<()> + 'static,
  {
    self.serve_concurrent_with_limit(DEFAULT_MAX_CONCURRENT, handler)
  }

  /// Accepts connections and spawns up to `max_concurrent` local tasks at a
  /// time.
  ///
  /// A permit is acquired before each `accept_next`, so excess connections stay
  /// in the kernel accept queue rather than spawning unbounded tasks. The
  /// permit is released via RAII when the handler finishes, fails, or is
  /// cancelled.
  ///
  /// # Errors
  ///
  /// Returns [`ErrorKind::InvalidInput`] when `max_concurrent == 0`, the accept
  /// error, or the executor spawn error.
  fn serve_concurrent_with_limit<F>(
    self,
    max_concurrent: usize,
    handler: F,
  ) -> impl Future<Output = IoResult<()>>
  where
    Self::Conn: 'static,
    F: AsyncFn(Self::Conn) -> IoResult<()> + 'static,
  {
    async move {
      if max_concurrent == 0 {
        return Err(IoError::new(ErrorKind::InvalidInput));
      }
      let handler = Rc::new(handler);
      let gate = Rc::new(Semaphore::new(max_concurrent.min(MAX_PERMIT)));
      let backoff = AcceptBackoff::new();
      loop {
        let permit = gate
          .acquire_owned(1)
          .await
          .map_err(|_| IoError::new(ErrorKind::BrokenPipe))?;
        let conn = accept_retry(&self, &backoff).await?;
        let handler = Rc::clone(&handler);
        try_spawn_local(async move {
          let _permit = permit;
          (*handler)(conn).await
        })?;
      }
    }
  }
}
