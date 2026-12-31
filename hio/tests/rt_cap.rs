//! Capability forwarding through the runtime handle and the worker context.
//!
//! The operating-system backends cannot run under Miri; `runtime/tests/mock_runtime.rs`
//! and the mock case below cover the same shape against the deterministic backend.

#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
use hio::rt::run_each_unpinned_with;
#[cfg(any(
  feature = "mock",
  not(all(target_os = "macos", target_arch = "aarch64"))
))]
use hio::topo::Placement;
use hio::r#trait::ReactorKind;

/// The runtime handle reports the loop its driver actually built, and a worker
/// context shares that executor's gate.
#[cfg(not(miri))]
#[test]
fn runtime_cap_forwards_driver_cap() {
  use hio::Runtime;
  use hio_trait::IoDriver;

  let rt = Runtime::new().expect("build the platform runtime");
  assert!(
    rt.core_state().is_shared(),
    "the executor shares its single sleep gate with its root and remote wake hooks"
  );

  let check = |ctx: hio::CoreCtx| async move {
    assert!(
      ctx.core_state().is_shared(),
      "the context holds a second handle to the executor's gate"
    );
    assert_eq!(
      ctx.cap().reactor,
      ctx.driver().cap().reactor,
      "the worker context reports its own driver's loop"
    );
  };
  #[cfg(all(target_os = "macos", target_arch = "aarch64"))]
  run_each_unpinned_with(1, |_idx, _cpu, b| b, check).expect("run_each_unpinned_with");
  #[cfg(not(all(target_os = "macos", target_arch = "aarch64")))]
  hio::run_each(1, Placement::Auto, check).expect("run_each");

  #[cfg(target_os = "linux")]
  assert!(
    matches!(rt.cap().reactor, ReactorKind::IoUring | ReactorKind::Epoll),
    "the Linux facade runs io_uring or epoll"
  );
  #[cfg(target_os = "macos")]
  assert_eq!(rt.cap().reactor, ReactorKind::Kqueue);
  #[cfg(target_os = "windows")]
  assert_eq!(rt.cap().reactor, ReactorKind::Iocp);
}

/// Forcing the readiness loop reports that loop, while the compile-time
/// promise keeps naming the primary completion loop.
#[cfg(all(not(miri), target_os = "linux"))]
#[test]
fn epoll_backend_cap_reports_epoll_reactor() {
  use hio::{Backend, Runtime, RuntimeBuilder};

  let rt = RuntimeBuilder::new()
    .backend(Backend::Epoll)
    .build()
    .expect("build the Linux readiness runtime");
  assert_eq!(rt.backend(), Backend::Epoll);
  assert_eq!(rt.cap().reactor, ReactorKind::Epoll);
  assert_eq!(
    Runtime::CAP.reactor,
    ReactorKind::IoUring,
    "the compile-time promise names the primary loop"
  );
}

/// The mock runtime reports its deterministic reactor, and both the runtime
/// handle and the worker context follow a capability injected after building.
#[cfg(feature = "mock")]
#[test]
fn mock_runtime_cap_reports_mock_reactor() {
  use hio::{MockRuntime, r#trait::RemoteWake};

  let rt = MockRuntime::new().expect("build the mock runtime");
  assert_eq!(rt.cap().reactor, ReactorKind::Mock);

  // The injected value differs from the default, so the assertion below cannot
  // pass by re-reading a constant.
  let injected = MockRuntime::CAP.with_uds_pass(false).with_tty(false);
  rt.driver().set_cap(injected);
  assert_eq!(rt.cap(), injected, "the runtime follows the injected cap");

  hio::run_each_mock(1, Placement::Auto, |ctx| async move {
    assert_eq!(ctx.cap().reactor, ReactorKind::Mock);
    assert!(
      ctx.core_state().is_shared(),
      "the context gate is the mock executor's own gate"
    );
    ctx.local_wake().wake().expect("wake the mock loop");
  })
  .expect("run_each_mock");
}
