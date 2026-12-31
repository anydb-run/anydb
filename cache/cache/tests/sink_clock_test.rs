//! Integration tests for the hybrid cache sink clock.

use core::time::Duration;
use std::rc::Rc;

use hio_cache::SinkClock;
use hio_trait::MockClock;

#[test]
fn sink_clock_uses_injected_mock_clock() {
  let clock = Rc::new(MockClock::new(1_000));
  let sink_clock = SinkClock::new(Rc::clone(&clock));
  assert_eq!(sink_clock.now_ns(), 1_000);
  clock.advance(Duration::from_nanos(250));
  assert_eq!(sink_clock.now_ns(), 1_250);
}
