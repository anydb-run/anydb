//! Regression test verifying `UsageSink::record_slice` retries CAS contention.

use std::thread;

use anydb_base::{DatabaseId, EngineKind, OrgId, RoleId, UsageSlice};
use anydb_engine_spi::UsageSinkSpi;
use anydb_usage::channel_pair;

#[test]
fn concurrent_record_slice_never_drops_when_ring_has_capacity() {
  const PRODUCER_CNT: usize = 8;
  const SLICE_PER_PRODUCER: usize = 4_000;
  const RING_CAP: usize = 65_536;

  let (sender, _receiver) = channel_pair(RING_CAP);
  thread::scope(|scope| {
    let mut handle_li = Vec::with_capacity(PRODUCER_CNT);
    for idx in 0..PRODUCER_CNT {
      let sender = sender.clone();
      handle_li.push(scope.spawn(move || {
        let sink = sender.sink();
        let mut slice = UsageSlice::new(
          EngineKind::Pg,
          1,
          OrgId::new(1),
          DatabaseId::new(1),
          RoleId::new((idx + 1) as u64),
        );
        slice.sql_cpu_us = 1;
        slice.window_start_ms = 1_000;
        for _ in 0..SLICE_PER_PRODUCER {
          assert!(
            sink.record_slice(slice),
            "record_slice must retry CAS contention while capacity remains"
          );
        }
        assert_eq!(sink.dropped_cnt(), 0);
      }));
    }
    for handle in handle_li {
      handle.join().expect("producer thread panicked");
    }
  });
}
