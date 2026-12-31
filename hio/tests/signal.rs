//! Ctrl+C interception through the `hio::signal` facade.

#![cfg(all(feature = "signal", not(target_os = "none")))]

use hio::{
  Runtime,
  signal::{
    ShutdownFlag, watch_ctrl_c, watch_ctrl_c_shutdown, watch_ctrl_c_shutdown_all_with,
    watch_ctrl_c_shutdown_with, watch_ctrl_c_with, watch_shutdown_all,
  },
};

/// Clones must observe the same latch, so another core or a render loop sees a
/// signal handled on the runtime thread.
#[test]
fn clones_share_the_latch() {
  let sig = ShutdownFlag::new();
  assert!(!sig.hit());
  let other = sig.clone();
  other.set();
  assert!(sig.hit());
}

/// Outside a hio runtime no handler can be armed; the OS default termination
/// must stay in effect and the caller must see the failure.
#[test]
fn watch_without_runtime_is_err() {
  assert!(watch_ctrl_c(&ShutdownFlag::new()).is_err());
  assert!(watch_ctrl_c_shutdown(&ShutdownFlag::new()).is_err());
  assert!(watch_shutdown_all(&ShutdownFlag::new()).is_err());
  assert!(watch_ctrl_c_with(|| {}).is_err());
  assert!(watch_ctrl_c_shutdown_with(|| {}).is_err());
  assert!(watch_ctrl_c_shutdown_all_with(|| {}).is_err());
}

/// Inside a runtime both the latch methods and the free functions arm without
/// reporting an interrupt.
#[test]
fn watch_arms_inside_runtime() {
  let rt = Runtime::new().expect("hio runtime");
  rt.block_on(async {
    let sig = ShutdownFlag::new();
    assert!(watch_ctrl_c(&sig).is_ok());
    assert!(watch_ctrl_c_shutdown(&sig).is_ok());
    assert!(watch_shutdown_all(&sig).is_ok());
    assert!(!sig.hit());
    assert!(watch_ctrl_c_with(|| {}).is_ok());
    assert!(watch_ctrl_c_shutdown_with(|| {}).is_ok());
    assert!(watch_ctrl_c_shutdown_all_with(|| {}).is_ok());
  });
}
