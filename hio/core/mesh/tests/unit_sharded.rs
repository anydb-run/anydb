//! Regression test for the `invoke_on` / `stop` race (#1390).
//!
//! A job queued before the stop request must settle even though the worker may
//! leave its run loop before draining it normally, so no `RemoteJoinHandle` is
//! left pending in an inbox nothing drains again. Producers cannot outlive the
//! stop request: `stop` consumes the container.

use core::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::{
  rc::Rc,
  sync::{Arc, Mutex},
  task::Wake,
  thread::{self, Thread},
  time::{Duration, Instant},
};

use hio_mesh::{MeshError, Sharded};
use hio_trait::{CoreId, IoDriver, IoResult, RemoteWake};

type ParkState = Arc<Mutex<(bool, Option<Thread>)>>;

/// Portable wake handle that unparks the polled driver thread.
#[derive(Clone)]
struct ParkWake {
  state: ParkState,
}

impl RemoteWake for ParkWake {
  fn wake(&self) -> IoResult<()> {
    let mut guard = self
      .state
      .lock()
      .unwrap_or_else(|poison| poison.into_inner());
    guard.0 = true;
    if let Some(th) = guard.1.take() {
      th.unpark();
    }
    Ok(())
  }

  fn wake_from_core(&self, _core: CoreId) -> IoResult<()> {
    self.wake()
  }
}

/// Blocking driver that parks until a wake or the requested timeout.
struct ParkDriver {
  state: ParkState,
}

impl ParkDriver {
  fn new() -> Self {
    Self {
      state: Arc::new(Mutex::new((false, None))),
    }
  }
}

impl IoDriver for ParkDriver {
  type Wake = ParkWake;

  fn local_wake(&self) -> Self::Wake {
    ParkWake {
      state: Arc::clone(&self.state),
    }
  }

  fn flush_submit(&self) -> IoResult<usize> {
    Ok(0)
  }

  fn submit_wait(&self, timeout: Option<Duration>) -> IoResult<usize> {
    let deadline = timeout.map(|dur| Instant::now() + dur);
    loop {
      {
        let mut guard = self
          .state
          .lock()
          .unwrap_or_else(|poison| poison.into_inner());
        if guard.0 {
          guard.0 = false;
          guard.1 = None;
          return Ok(0);
        }
        guard.1 = Some(thread::current());
      }
      match deadline {
        Some(dl) => {
          let now = Instant::now();
          if now >= dl {
            let mut guard = self
              .state
              .lock()
              .unwrap_or_else(|poison| poison.into_inner());
            guard.1 = None;
            return Ok(0);
          }
          thread::park_timeout(dl - now);
        }
        None => thread::park(),
      }
    }
  }
}

/// Waker that unparks the thread driving the test future.
struct ThreadWake(Thread);

impl Wake for ThreadWake {
  fn wake(self: Arc<Self>) {
    self.0.unpark();
  }
}

/// Drives `fut` to completion, failing the test instead of hanging forever.
fn block_settled<F: Future>(fut: F) -> F::Output {
  let waker = Waker::from(Arc::new(ThreadWake(thread::current())));
  let mut cx = Context::from_waker(&waker);
  let mut fut = pin!(fut);
  let deadline = Instant::now() + Duration::from_secs(10);
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    let now = Instant::now();
    assert!(now < deadline, "shard job never settled after stop");
    thread::park_timeout(deadline - now);
  }
}

/// Sentinel service value handed to every shard.
///
/// A single shard calls `init` with `core_idx == 0`, so the old `Ok` shorthand
/// built a service of `0`. Using an explicit non-zero value makes a job that
/// actually ran distinguishable from the default and from `ChannelClosed`.
const SVC: usize = 7;

#[test]
fn stop_settles_jobs_queued_before_shutdown() {
  let mut cluster = Sharded::start_with(
    1,
    |_core| Ok(Rc::new(ParkDriver::new())),
    |_core_idx| Ok::<usize, ()>(SVC),
  )
  .expect("start one shard");

  // Queue one job before the stop request; its handle must settle even though
  // the worker never gets to run it in the normal drain.
  let early = cluster
    .__spawn_shard_call(0, async |svc: &usize| *svc * 2)
    .expect("queue before stop");

  // `stop` consumes the container, so this publishes the same flag it would.
  cluster.__request_stop();

  let settled = block_settled(early);
  const EXECUTED: usize = SVC * 2;
  assert!(
    matches!(
      settled,
      Ok(Ok(EXECUTED)) | Ok(Err(MeshError::ChannelClosed)) | Err(MeshError::ChannelClosed)
    ),
    "queued job must settle as `{EXECUTED}` or ChannelClosed, got {settled:?}"
  );

  drop(cluster);
}
