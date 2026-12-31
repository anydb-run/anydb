//! Protocol and wakeup tests for unbounded MPMC blocking receivers.

use core::time::Duration;
use std::thread;

use hio_chan::mpmc;

/// A receiver parked on the empty queue must be woken by a producer that
/// publishes afterwards.
#[test]
fn parked_unbounded_mpmc_receiver_wakes_on_a_late_send() {
  let (tx, rx) = mpmc::unbounded_block::<u64>();
  thread::scope(|scope| {
    let consumer = scope.spawn(|| rx.recv_timeout(Duration::from_secs(5)));
    thread::sleep(Duration::from_millis(2));
    tx.send(7).expect("send on an open channel");
    let got = consumer.join().expect("consumer panicked");
    assert_eq!(got.expect("parked receiver timed out"), 7);
  });
}
