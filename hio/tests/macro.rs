//! End-to-end execution tests for `#[hio::main]` and `#[hio::test]` attributes.

#![cfg(feature = "macro")]

use std::io;
#[cfg(feature = "mock")]
use std::rc::Rc;

use hio::CoreCtx;
#[cfg(target_os = "macos")]
use hio::rt::run_each_unpinned_with;
#[cfg(feature = "mock")]
use hio_mock::MockDriver;

#[hio::test]
async fn test_default_master_unit() {
  let jh = hio::spawn_local(async { 21usize * 2 });
  assert_eq!(jh.await.expect("join"), 42);
}

#[hio::test]
async fn test_master_result_ok() -> io::Result<()> {
  let jh = hio::spawn_local(async { Ok::<_, io::Error>(7u32) });
  assert_eq!(jh.await.expect("join")?, 7);
  Ok(())
}

#[cfg(feature = "mock")]
#[hio::test(mock = true)]
async fn test_mock_driver_default() {
  let jh = hio::spawn_local(async { 99u8 });
  assert_eq!(jh.await.expect("join"), 99);
}

#[cfg(feature = "mock")]
#[hio::test(mock = true)]
async fn test_mock_driver_receives_rc(driver: Rc<MockDriver>) {
  assert_eq!(driver.chaos_stat().submit_cnt, 0);
}

#[cfg(not(target_os = "macos"))]
#[hio::test(core_cnt = 2, mode = "each")]
async fn test_each_two_cores(ctx: CoreCtx) {
  assert!(ctx.core_idx < 2);
  let _ = ctx.driver();
}

#[cfg(target_os = "macos")]
#[hio::test(core_cnt = 2, mode = "each")]
#[should_panic(expected = "hio::run_each failed:")]
async fn test_each_two_cores_rejects_hard_pin_on_macos(ctx: CoreCtx) {
  assert!(ctx.core_idx < 2);
  let _ = ctx.driver();
}

#[cfg(target_os = "macos")]
#[test]
fn test_each_two_cores() {
  let out = run_each_unpinned_with(
    2,
    |_idx, _cpu, builder| builder,
    |ctx| async move {
      assert!(ctx.core_idx < 2);
      let _ = ctx.driver();
      ctx.core_idx
    },
  )
  .expect("run_each_unpinned_with");
  assert_eq!(out, vec![0, 1]);
}

#[hio::test]
#[should_panic(expected = "expected macro panic")]
async fn test_preserves_should_panic() {
  panic!("expected macro panic");
}

#[cfg_attr(not(target_os = "macos"), hio::main(core_cnt = "p_core"))]
#[cfg_attr(target_os = "macos", hio::main)]
async fn sample_main_fn(ctx: CoreCtx) -> Result<usize, &'static str> {
  if ctx.core_idx == 0 {
    Ok(123)
  } else {
    Err("unexpected non-zero master core_idx")
  }
}

#[cfg(target_os = "macos")]
#[hio::main(core_cnt = "p_core")]
async fn sample_main_p_core_fn(ctx: CoreCtx) -> Result<usize, &'static str> {
  if ctx.core_idx == 0 {
    Ok(123)
  } else {
    Err("unexpected non-zero master core_idx")
  }
}

#[test]
fn main_macro_propagates_return_value() {
  assert_eq!(sample_main_fn().expect("main result"), 123);
}

#[cfg(target_os = "macos")]
#[test]
#[should_panic(expected = "failed to build hio Runtime:")]
fn main_macro_p_core_rejects_hard_pin_on_macos() {
  let _ = sample_main_p_core_fn();
}
