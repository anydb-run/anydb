//! Every `hio-shard-*` worker must start with a stack large enough for a debug
//! build's deep async frames.
//!
//! A spawned thread gets the platform default, which is only 2 MiB on Darwin, so
//! shard workers ask for their own floor. This gate reads the size the operating
//! system actually gave the thread, on every hosted platform, and compares it
//! with that floor.

#![cfg(not(miri))]

use std::{rc::Rc, time::Duration};

use hio_exec::Executor;
use hio_mesh::Sharded;
use hio_test_support::current_stack_byte;
use hio_trait::{CoreId, IoDriver, IoResult, RemoteWake};

/// Stack the shard workers must reserve: the floor `hio_exec::worker_stack_byte`
/// never drops below.
const STACK_MIN_BYTE: usize = 8 * 1024 * 1024;

/// Portable wake handle that drops every wake on the floor.
#[derive(Clone)]
struct NoopWake;

impl RemoteWake for NoopWake {
  fn wake(&self) -> IoResult<()> {
    Ok(())
  }

  fn wake_from_core(&self, _core: CoreId) -> IoResult<()> {
    Ok(())
  }
}

/// Blocking driver that never actually parks.
struct NoopDriver(NoopWake);

impl IoDriver for NoopDriver {
  type Wake = NoopWake;

  fn local_wake(&self) -> Self::Wake {
    self.0.clone()
  }

  fn flush_submit(&self) -> IoResult<usize> {
    Ok(0)
  }

  fn submit_wait(&self, _timeout: Option<Duration>) -> IoResult<usize> {
    Ok(0)
  }

  fn reclaim_idle(&self) {}
}

#[test]
fn shard_workers_start_with_a_deep_stack() {
  let cluster = Sharded::start_with(
    2,
    |_core| Ok(Rc::new(NoopDriver(NoopWake))),
    |_core| Ok::<_, ()>(()),
  )
  .expect("start 2 shards");

  let exec = Executor::new(Rc::new(NoopDriver(NoopWake)));
  let out = exec
    .block_on(cluster.invoke_on_all(async |_shard| current_stack_byte()))
    .expect("invoke all");

  assert_eq!(out.len(), 2);
  for stack in out {
    assert!(
      stack >= STACK_MIN_BYTE,
      "shard stack is {stack} bytes, below the {STACK_MIN_BYTE}-byte floor"
    );
  }

  exec.block_on(cluster.stop()).expect("graceful stop");
}
