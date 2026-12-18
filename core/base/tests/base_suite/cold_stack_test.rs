//! Cold-stack wrapper keeps the future output and stays poll-compatible.

use anydb_base::cold_stack;
use hio::MockRuntime;

#[test]
fn cold_stack_preserves_the_future_output() {
  let rt = MockRuntime::new().expect("mock runtime");
  let value = rt.block_on(cold_stack(async { 41_u32 + 1 }));
  assert_eq!(value, 42);
}

#[test]
fn cold_stack_accepts_a_non_unpin_future() {
  let rt = MockRuntime::new().expect("mock runtime");
  let value = rt.block_on(cold_stack(async {
    let inner = async { 7_u8 };
    inner.await
  }));
  assert_eq!(value, 7);
}
