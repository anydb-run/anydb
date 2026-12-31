//! Worker buffering under ring pressure and shutdown cancellation.

use core::{
  future::Future,
  pin::pin,
  task::{Context, Waker},
};

use anydb_base::{DatabaseId, OrgId, RawUsageDelta, UserId};
use anydb_usage::{LOCAL_USAGE_FLUSH_THRESHOLD, LocalUsageBatch, LocalUsageKey, channel_pair};
use anydb_usage_worker::{FlushError, UsageBuffer};
use hio_chan::spsc;
use hio_mock::MockRuntime;

fn key(hour: u64) -> LocalUsageKey {
  (OrgId::new(1), DatabaseId::new(2), UserId::new(3), hour)
}

fn delta() -> RawUsageDelta {
  RawUsageDelta::default().with_io_byte(11, 7)
}

#[test]
fn full_ring_defers_threshold_retry_until_the_next_tick() {
  let buffer = UsageBuffer::default();
  let (tx, rx) = spsc::bounded_async::<LocalUsageBatch>(1);
  while !tx.is_full() {
    tx.try_send(LocalUsageBatch::default()).unwrap();
  }
  buffer.set_tx(tx);
  for hour in 0..LOCAL_USAGE_FLUSH_THRESHOLD {
    let (accepted, due) = buffer.record(key(hour as u64), delta());
    assert!(accepted);
    assert_eq!(due, hour + 1 == LOCAL_USAGE_FLUSH_THRESHOLD);
  }
  buffer.flush(None);
  assert_eq!(buffer.deferred_cnt(), 1);
  assert_eq!(buffer.flush_cnt(), 0);
  while rx.try_recv().is_ok() {}
  for _ in 0..16 {
    assert_eq!(buffer.record(key(0), delta()), (true, false));
  }
  buffer.flush(None);
  assert_eq!(buffer.flush_cnt(), 1);
  assert_eq!(buffer.deferred_cnt(), 1);
  let batch = rx.try_recv().unwrap();
  assert_eq!(batch.len(), LOCAL_USAGE_FLUSH_THRESHOLD);
  assert_eq!(batch[&key(0)].read_byte, 17 * 11);
  assert_eq!(batch[&key(1)].write_byte, 7);
  buffer.flush(None);
  assert!(rx.try_recv().is_err());
  assert_eq!(buffer.flush_cnt(), 1);
}

#[test]
fn shutdown_returns_missing_and_closed_batches_for_retry() {
  let rt = MockRuntime::new().unwrap();
  let buffer = UsageBuffer::default();
  assert!(buffer.record(key(0), delta()).0);
  assert!(matches!(
    rt.block_on(buffer.shutdown(None)),
    Err(FlushError::Missing)
  ));
  let (tx, rx) = channel_pair(1);
  drop(rx);
  assert!(matches!(
    rt.block_on(buffer.shutdown(Some(tx.sink()))),
    Err(FlushError::Unavailable)
  ));
  let (tx, rx) = spsc::bounded_async(1);
  buffer.set_tx(tx);
  rt.block_on(buffer.shutdown(None)).unwrap();
  assert_eq!(rx.try_recv().unwrap()[&key(0)], delta());
  assert!(buffer.has_tx());
  assert_eq!(buffer.flush_cnt(), 1);
}

#[test]
fn cancellation_and_timeout_restore_the_sender_and_the_exact_batch() {
  let rt = MockRuntime::new().unwrap();
  let buffer = UsageBuffer::default();
  let (tx, rx) = spsc::bounded_async::<LocalUsageBatch>(1);
  while !tx.is_full() {
    tx.try_send(LocalUsageBatch::default()).unwrap();
  }
  buffer.set_tx(tx);
  assert!(buffer.record(key(0), delta()).0);
  rt.block_on(async {
    let mut shutdown = pin!(buffer.shutdown(None));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(shutdown.as_mut().poll(&mut cx).is_pending());
  });
  assert!(buffer.has_tx());
  assert!(matches!(
    rt.block_on(buffer.shutdown(None)),
    Err(FlushError::Unavailable)
  ));
  assert!(buffer.has_tx());
  while rx.try_recv().is_ok() {}
  rt.block_on(buffer.shutdown(None)).unwrap();
  assert_eq!(rx.try_recv().unwrap()[&key(0)], delta());
  assert!(rx.try_recv().is_err());
  assert_eq!(buffer.flush_cnt(), 1);
}

#[test]
fn shared_sink_restores_lua_only_deltas_and_preserves_wire_counters() {
  let (sender, receiver) = channel_pair(1);
  let sink = sender.sink();
  let mut collector = receiver.into_collector(1);
  let mut queued = 0;
  loop {
    let mut batch = LocalUsageBatch::default();
    batch.insert(key(0), delta());
    if sink.try_send_batch(batch).is_err() {
      break;
    }
    queued += 1;
  }
  let buffer = UsageBuffer::default();
  let lua = RawUsageDelta {
    lua_cpu_ns: 91,
    ..Default::default()
  };
  assert!(buffer.record(key(1), lua).0);
  buffer.flush(Some(&sink));
  assert_eq!(collector.drain(), queued);
  assert!(buffer.record(key(1), delta()).0);
  let (tx, rx) = spsc::bounded_async(1);
  buffer.set_tx(tx);
  buffer.flush(Some(&sink));
  assert_eq!(buffer.flush_cnt(), 1);
  let batch = rx.try_recv().unwrap();
  assert_eq!(batch[&key(1)], lua.with_io_byte(11, 7));
  assert_eq!(collector.drain(), 0);
}
