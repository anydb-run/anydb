//! Lightweight `MockRuntime` entry over the mock backend without OS drivers.

use std::{num::NonZeroU64, time::Duration};

use hio_exec::{now_ms, sleep};
use hio_mock::{MockDriver, MockRuntime, MockRuntimeBuilder, MockTopo};
use hio_trait::{IoDriver, RemoteWake, Topology};

#[test]
fn runtime_drives_task_wake_and_blocking() {
  let rt = MockRuntime::new().expect("mock runtime");
  assert_eq!(MockRuntime::CAP, <MockDriver as IoDriver>::CAP);
  assert_eq!(rt.cap(), <MockDriver as IoDriver>::CAP);
  assert_eq!(rt.block_on(async { 40u32 + 2 }), 42);

  let spawned = rt.block_on(async {
    let jh = rt.spawn(async { 6u8 * 7 });
    jh.await.expect("spawn join")
  });
  assert_eq!(spawned, 42);

  let blocking = rt.spawn_blocking(|| 21u64 * 2);
  assert_eq!(rt.block_on(blocking).expect("blocking join"), 42);
  rt.local_wake().wake().expect("mock wake");
  let _ = rt.core_state().load();
}

#[test]
fn runtime_advances_virtual_timers() {
  let rt = MockRuntimeBuilder::new()
    .tick_ns(NonZeroU64::new(1_000).expect("tick"))
    .build()
    .expect("mock runtime");
  rt.block_on(async {
    sleep_advances_clock(Duration::from_millis(2)).await;
  });
}

/// Minimal sleep helper proving the deterministic clock drives timers.
async fn sleep_advances_clock(dur: Duration) {
  let start = now_ms();
  sleep(dur).await;
  assert!(
    now_ms().saturating_sub(start) >= 1,
    "the virtual clock must advance across a sleep"
  );
}

#[test]
fn builder_pins_and_prefers_local_numa_node() {
  let topo = MockTopo::probe().expect("mock topology");
  assert!(topo.allowed_cpu_li().len() > 6, "mock layout has two nodes");

  let rt = MockRuntimeBuilder::new()
    .pin_cpu(4)
    .build()
    .expect("pin cpu");
  assert_eq!(rt.pinned_cpu(), Some(4));
  assert!(MockTopo::pin_verify(4));

  let remote = MockRuntimeBuilder::new()
    .pin_li(vec![6, 1])
    .build()
    .expect("pin list");
  assert_eq!(remote.pinned_cpu(), Some(6));

  let local = MockRuntimeBuilder::new()
    .pin_li(vec![6, 1])
    .numa_local(true)
    .build()
    .expect("pin list local");
  assert_eq!(local.pinned_cpu(), Some(1), "numa_local prefers node 0");
  assert!(MockTopo::pin_verify(1));

  assert!(
    MockRuntimeBuilder::new().pin_cpu(u16::MAX).build().is_err(),
    "an unavailable CPU must fail the build"
  );
}
