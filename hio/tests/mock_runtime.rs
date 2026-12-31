//! The single-core runtime shape against the deterministic mock backend.
//!
//! Everything here is memory-only, so the same cases run under Miri while the
//! operating-system backends stay unreachable.

#![cfg(feature = "mock")]

use std::net::UdpSocket;

use hio::{
  ErrorKind, IoError, IoResult, MockRuntime, MockRuntimeBuilder,
  rt::{run_each_mock_with_topo, tuning::CORE_RUNNING},
  topo::{CpuInfo, Placement, Topology},
  r#trait::RemoteWake,
};
use hio_mock::MockTopo;

#[test]
fn mock_runtime_drives_task_and_wake() {
  let rt = MockRuntime::new().expect("mock runtime");
  assert_eq!(rt.block_on(async { 40u32 + 2 }), 42);

  let spawned = rt.block_on(async {
    let jh = rt.spawn(async { 6u8 * 7 });
    jh.await.expect("spawn join")
  });
  assert_eq!(spawned, 42);

  let blocking = rt.spawn_blocking(|| 21u64 * 2);
  assert_eq!(rt.block_on(blocking).expect("blocking join"), 42);
  rt.local_wake().wake().expect("mock wake");
}

#[test]
fn mock_builder_pins_and_prefers_local_numa_node() {
  let topo = MockTopo::probe().expect("mock topology");
  assert!(topo.allowed_cpu_li().len() > 6, "mock layout has two nodes");

  let rt = MockRuntimeBuilder::new()
    .pin_cpu(4)
    .build()
    .expect("pin cpu");
  assert_eq!(rt.pinned_cpu(), Some(4));
  assert!(MockTopo::pin_verify(4));

  // The mock layout has two nodes: CPU 6 is on node 1, CPU 1 on node 0.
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
}

#[test]
fn mock_run_each_is_symmetric() {
  let out = hio::run_each_mock(3, Placement::Auto, |ctx| async move {
    assert!(MockTopo::pin_verify(ctx.cpu.id));
    assert!(
      ctx.core_state().is_shared(),
      "the worker context must share its executor's gate"
    );
    ctx.local_wake().wake().expect("wake the mock loop");
    (ctx.core_idx, ctx.cpu.id, ctx.core_state().load())
  })
  .expect("run_each_mock");
  assert_eq!(out.len(), 3);
  assert!(
    out
      .iter()
      .enumerate()
      .all(|(idx, (core, _, state))| *core == idx && *state == CORE_RUNNING)
  );
}

/// The facade `idle` feature must reach the mock backend, otherwise
/// `MockDriver` loses its idle watch implementation in a `mock,idle` slice.
#[cfg(feature = "idle")]
#[test]
fn mock_driver_implements_idle_poll() {
  fn assert_driver<D: hio_trait::IdlePollDriver>() {}
  assert_driver::<hio_mock::MockDriver>();
}

fn two_cpu_li() -> Vec<CpuInfo> {
  MockTopo::probe()
    .expect("mock topology")
    .allowed_cpu_li()
    .iter()
    .take(2)
    .copied()
    .collect()
}

struct PinErrOnCpu1Topo(Vec<CpuInfo>);

impl Topology for PinErrOnCpu1Topo {
  fn probe() -> IoResult<Self> {
    Ok(Self(two_cpu_li()))
  }

  fn allowed_cpu_li(&self) -> &[CpuInfo] {
    &self.0
  }

  fn pin_current(cpu: &CpuInfo) -> IoResult<()> {
    if cpu.id == 1 {
      return Err(IoError::new(ErrorKind::PermissionDenied));
    }
    Ok(())
  }

  fn pin_verify(cpu: u16) -> bool {
    cpu == 0
  }
}

struct VerifyMismatchOnCpu1Topo(Vec<CpuInfo>);

impl Topology for VerifyMismatchOnCpu1Topo {
  fn probe() -> IoResult<Self> {
    Ok(Self(two_cpu_li()))
  }

  fn allowed_cpu_li(&self) -> &[CpuInfo] {
    &self.0
  }

  fn pin_current(_cpu: &CpuInfo) -> IoResult<()> {
    Ok(())
  }

  fn pin_verify(cpu: u16) -> bool {
    cpu != 1
  }
}

struct HintOnlyUnsupportedTopo(Vec<CpuInfo>);

impl Topology for HintOnlyUnsupportedTopo {
  fn probe() -> IoResult<Self> {
    Ok(Self(two_cpu_li()))
  }

  fn allowed_cpu_li(&self) -> &[CpuInfo] {
    &self.0
  }

  fn pin_current(_cpu: &CpuInfo) -> IoResult<()> {
    Err(IoError::new(ErrorKind::Unsupported))
  }

  fn pin_verify(_cpu: u16) -> bool {
    false
  }
}

#[test]
fn resolve_core_li_validates_auto_and_explicit_lists() {
  let topo = MockTopo::probe().expect("mock topology");
  for cnt in [1usize, 2, 4] {
    let resolved = topo
      .resolve_core_li(cnt, &Placement::Auto)
      .expect("auto placement");
    assert_eq!(resolved.len(), cnt);
  }
  assert!(
    topo.resolve_core_li(0, &Placement::Auto).is_err(),
    "zero cores must fail"
  );
  assert!(
    topo
      .resolve_core_li(1, &Placement::PinList(Vec::new()))
      .is_err(),
    "empty explicit PinList must fail"
  );
  assert!(
    topo
      .resolve_core_li(2, &Placement::PinList(vec![1, 1]))
      .is_err(),
    "duplicate explicit CPU must fail"
  );
  assert!(
    topo
      .resolve_core_li(1, &Placement::PinList(vec![999]))
      .is_err(),
    "unavailable explicit CPU must fail"
  );
  let explicit = topo
    .resolve_core_li(2, &Placement::PinList(vec![6, 1]))
    .expect("valid explicit list preserves order");
  assert_eq!(explicit[0].id, 6);
  assert_eq!(explicit[1].id, 1);
}

#[test]
fn pin_failure_modes_prevent_worker_callbacks_and_readiness() {
  let sink = UdpSocket::bind("127.0.0.1:0").expect("bind sink udp socket");
  sink.set_nonblocking(true).expect("nonblocking sink");
  let dst = sink.local_addr().expect("sink local addr");

  let pin_topo = PinErrOnCpu1Topo::probe().expect("pin err topo");
  let pin_err = run_each_mock_with_topo(
    &pin_topo,
    2,
    Placement::Auto,
    |_, _, builder| builder,
    |ctx| {
      let _ = sink.send_to(&[ctx.core_idx as u8], dst);
      async {}
    },
  );
  assert!(pin_err.is_err(), "pin_current error must fail startup");

  let verify_topo = VerifyMismatchOnCpu1Topo::probe().expect("verify mismatch topo");
  let verify_err = run_each_mock_with_topo(
    &verify_topo,
    2,
    Placement::Auto,
    |_, _, builder| builder,
    |ctx| {
      let _ = sink.send_to(&[ctx.core_idx as u8], dst);
      async {}
    },
  );
  assert!(verify_err.is_err(), "pin_verify mismatch must fail startup");

  let hint_topo = HintOnlyUnsupportedTopo::probe().expect("hint-only topo");
  let hint_err = run_each_mock_with_topo(
    &hint_topo,
    2,
    Placement::Auto,
    |_, _, builder| builder,
    |ctx| {
      let _ = sink.send_to(&[ctx.core_idx as u8], dst);
      async {}
    },
  );
  assert!(
    hint_err.is_err(),
    "hint-only Unsupported must fail hard pinning startup"
  );

  let mut buf = [0u8; 8];
  assert!(
    sink.recv_from(&mut buf).is_err(),
    "zero worker callbacks may run when any core fails hard pinning"
  );
}
