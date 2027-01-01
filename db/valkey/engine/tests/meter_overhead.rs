//! Foreground metering overhead boundaries: no extra KV I/O and no CPU sampling
//! for ordinary commands, plus queue-full deferral statistics.

use std::error::Error;

use anydb_base::{DatabaseId, OrgId, RawUsageDelta, UserId};
use anydb_mock_kv::MemKvStore;
use anydb_spi_type::EngineId;
use anydb_usage::{LocalUsageBatch, channel_pair};
use anydb_valkey_engine::{Access, METERING_ENABLED, Meter, Session};
use anydb_valkey_lua::ScriptStore;
use hio::MockRuntime;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn Error>>;

fn session(user: u64) -> Session {
  Session {
    org: OrgId::new(1),
    resource: DatabaseId::new(101),
    user: UserId::new(user),
    generation: 3,
    db: 0,
    access: Access {
      prefix: b"p:".to_vec(),
      read: true,
      write: true,
      script: true,
      replica: false,
    },
    scripts: ScriptStore::new(),
    version: Default::default(),
  }
}

#[test]
fn ordinary_commands_never_sample_thread_cpu() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let kv = MemKvStore::new();
    let (tx, rx) = channel_pair(8);
    let meter = Meter::new(tx.sink());
    let mut collector = rx.into_collector_with_id(1, 2, EngineId::VALKEY);
    let abort = AbortSource::new();
    let mut out = LocalBufMut::new();
    let mut s = session(7);
    let raw = b"PING\r\nSET p:a 1\r\nGET p:a\r\nMSET p:b 2 p:c 3\r\nMGET p:b p:c\r\n\
      DEL p:b\r\nINCR p:a\r\nHSET p:h f v\r\nHGET p:h f\r\nLPUSH p:l a\r\n\
      SADD p:s a\r\nZADD p:z 1 a\r\n";
    assert_eq!(
      s.pipeline(&kv, &meter, raw, &mut out, &abort.token())
        .await?,
      raw.len()
    );
    meter.flush();
    collector.drain();
    let rows = collector
      .batch()
      .try_snapshot_dirty_li()
      .expect("snapshot_dirty_li");
    if METERING_ENABLED {
      assert_eq!(rows.len(), 1);
      assert_eq!(rows[0].1.lua_cpu_ns, 0);
    } else {
      assert!(rows.is_empty());
    }
    assert_eq!(kv.scan_call_cnt(), 0);
    TestResult::Ok(())
  })
}

#[test]
fn queue_full_retains_buckets_and_counts_deferred_handoffs() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let kv = MemKvStore::new();
    let (tx, rx) = channel_pair(1);
    let sink = tx.sink();
    let mut collector = rx.into_collector_with_id(1, 2, EngineId::VALKEY);
    let sentinel_key = (OrgId::new(1), DatabaseId::new(101), UserId::new(9), 0);
    let mut sentinel = LocalUsageBatch::default();
    sentinel.insert(sentinel_key, RawUsageDelta::default().with_io_byte(1, 0));
    assert!(sink.try_send_batch(sentinel).is_ok());

    let meter = Meter::with_limits(sink.clone(), 8, 2);
    let abort = AbortSource::new();
    let mut out = LocalBufMut::new();
    for user in 1..=3 {
      let mut s = session(user);
      let raw = b"SET p:x 1\r\n";
      assert_eq!(
        s.pipeline(&kv, &meter, raw, &mut out, &abort.token())
          .await?,
        raw.len()
      );
      out.clear();
    }
    meter.flush();
    if METERING_ENABLED {
      assert_eq!(meter.pending_cnt(), 2);
      assert_eq!(meter.dropped_cnt(), 1);
      assert_eq!(meter.flush_cnt(), 0);
      assert!(meter.deferred_cnt() >= 1);
    } else {
      assert_eq!(meter.pending_cnt(), 0);
      assert_eq!(meter.dropped_cnt(), 0);
      assert_eq!(meter.flush_cnt(), 0);
    }
    assert_eq!(collector.drain(), 1);
    let before = meter.flush_cnt();
    meter.flush();
    if METERING_ENABLED {
      assert_eq!(meter.pending_cnt(), 0);
      assert_eq!(meter.flush_cnt(), before + 1);
      assert_eq!(collector.drain(), 2);
    } else {
      assert_eq!(collector.drain(), 0);
    }
    TestResult::Ok(())
  })
}
