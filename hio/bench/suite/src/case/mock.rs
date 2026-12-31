//! Integrated regression scenes over the deterministic mock backend.
//!
//! The echo scene drives the full userspace path: `hio_exec` tasks on a
//! `CoreContext`, `hio_buf` buffers handed to `hio_mock` sockets and the
//! completion tick that wakes the blocked sides. The chaos twin runs the same
//! scene under `ChaosCfg::stress`, so the ratio of the two rows is the price
//! of the resilience bookkeeping. No competitor takes part: the numbers are a
//! regression baseline for the hio core itself.

use std::rc::Rc;

use hio_buf::LocalBufMut;
use hio_exec::{COOP_BUDGET, CoreContext};
use hio_mock::{ChaosCfg, MockDriver, MockSock, MockWake, is_enobufs};
use hio_trait::{DriverCfg, IoDriver, RemoteWake, TcpDriver};

use crate::{
  Registry,
  base::{SyncCase, Work},
};

/// Payload chunk of the echo scene, in bytes.
const CHUNK: usize = 4096;
/// Seed of the reproducible chaos profile.
const CHAOS_SEED: u64 = 0xa11ce;

/// Echo over one mock TCP pair driven on one core context.
///
/// The driver, the connected pair and the core context are built once, so a
/// timed batch only pays the transfer, the task scheduling and the completion
/// tick instead of rebuilding the fixture for every sample.
struct MockEcho {
  /// Driver that owns both endpoints.
  driver: Rc<MockDriver>,
  /// Sending endpoint.
  a: Rc<MockSock>,
  /// Receiving endpoint.
  b: Rc<MockSock>,
  /// Core context the tasks run on.
  ctx: CoreContext,
}

impl MockEcho {
  /// Builds the fixture, optionally under the chaos profile.
  fn new(chaos: bool) -> Self {
    let cfg = DriverCfg::new();
    let (driver, _wake) = if chaos {
      MockDriver::with_chaos(&cfg, ChaosCfg::stress(CHAOS_SEED)).expect("chaos driver")
    } else {
      MockDriver::new(&cfg).expect("mock driver")
    };
    let (a, b) = driver.tcp_pair().expect("mock tcp pair");
    Self {
      driver,
      a: Rc::new(a),
      b: Rc::new(b),
      ctx: CoreContext::new(),
    }
  }
}

impl SyncCase for MockEcho {
  const NAME: &'static str = "mock";

  fn run(&mut self, iter: u64) -> u64 {
    let send_driver = Rc::clone(&self.driver);
    let a = Rc::clone(&self.a);
    let recv_driver = Rc::clone(&self.driver);
    let b = Rc::clone(&self.b);
    let _guard = self.ctx.enter();
    let sender = hio_exec::spawn_local(async move {
      let mut left = CHUNK * iter as usize;
      while left > 0 {
        let mut buf = LocalBufMut::with_cap(CHUNK);
        buf.put_slice(&PAYLOAD[..CHUNK.min(left)]);
        match send_driver.tcp_send(&a, buf).await {
          (Ok(n), _) => left -= n,
          // The chaos profile only drains or refuses capacity; the receiver
          // stays open for the whole batch, so no other error can arrive.
          (Err(err), _) if is_enobufs(&err) => {}
          (Err(_), _) => unreachable!("mock send beyond chaos exhaustion"),
        }
      }
    });
    let receiver = hio_exec::spawn_local(async move {
      let mut left = CHUNK * iter as usize;
      while left > 0 {
        let buf = LocalBufMut::with_cap(CHUNK);
        let (res, _buf) = recv_driver.tcp_recv(&b, buf).await;
        match res {
          Ok(n) => left -= n,
          // The peer sends the exact batch total, so the pipe cannot report
          // a failure the chaos profile did not inject.
          Err(_) => unreachable!("mock recv beyond chaos exhaustion"),
        }
      }
    });

    drive_mock(&self.ctx, &self.driver);
    // Both tasks finished above, so the join handles only detach.
    drop(sender);
    drop(receiver);
    CHUNK as u64 * iter
  }
}

/// Payload pattern of the echo scene; any resend window reads the same bytes.
static PAYLOAD: [u8; CHUNK] = [0x9c; CHUNK];

/// Drives tasks and mock completions until the core goes idle.
fn drive_mock(ctx: &CoreContext, driver: &Rc<MockDriver>) {
  loop {
    ctx.drive_budget(COOP_BUDGET as usize);
    if !ctx.has_active() {
      return;
    }
    let _ = driver.submit_wait(None);
  }
}

/// Remote wake handle storm of the mock driver.
struct MockWakeStorm {
  /// Driver kept alive for the wake record.
  _driver: Rc<MockDriver>,
  /// Wake handle exercised by the batch.
  wake: MockWake,
}

impl MockWakeStorm {
  /// Builds the driver and its wake handle once.
  fn new() -> Self {
    let (driver, wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
    Self {
      _driver: driver,
      wake,
    }
  }
}

impl SyncCase for MockWakeStorm {
  const NAME: &'static str = "mock";
  fn run(&mut self, iter: u64) -> u64 {
    for _ in 0..iter {
      let _ = self.wake.wake();
    }
    iter
  }
}

/// Registers the mock regression scenes.
pub fn reg(reg: &mut Registry) {
  let unit = vec![("chunk_b", CHUNK as u64)];
  reg.sync("mock/tcp_echo_4k", Work::Byte, unit.clone(), || {
    MockEcho::new(false)
  });
  reg.sync("mock/chaos_echo_4k", Work::Byte, unit, || {
    MockEcho::new(true)
  });
  reg.sync("mock/wake_storm", Work::Op, Vec::new(), MockWakeStorm::new);
}
