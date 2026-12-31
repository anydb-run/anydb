//! Cold-path future placement tests (`ColdStack`, `cold_stack`, `cold_pin`).

use core::cell::Cell;
use std::rc::Rc;

use hio_exec::{cold_pin, cold_stack};
use hio_test_support::block_on;

#[test]
fn cold_stack_preserves_the_future_output() {
  let value = block_on(cold_stack(async { 41_u32 + 1 }));
  assert_eq!(value, 42);
}

#[test]
fn cold_stack_accepts_a_non_unpin_future() {
  let value = block_on(cold_stack(async {
    let buf = [7_u8, 8, 9];
    let head = &buf[0];
    let inner = async { *head };
    inner.await
  }));
  assert_eq!(value, 7);
}

#[test]
fn cold_pin_preserves_output_and_non_unpin_future() {
  let constructed = Rc::new(Cell::new(false));
  let flag = Rc::clone(&constructed);
  let fut = cold_pin(move || {
    flag.set(true);
    async {
      let data = [10_u16, 20];
      let slice = &data[..];
      let sub = async { slice[1] };
      sub.await + 5
    }
  });
  assert!(constructed.get());
  assert_eq!(block_on(fut), 25);
}
