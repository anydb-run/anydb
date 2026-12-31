use std::error::Error;

use anydb_base::{DatabaseId, OrgId, UserId};
use anydb_mock_kv::MemKvStore;
use anydb_spi_type::EngineId;
use anydb_usage::channel_pair;
use anydb_valkey_engine::{Access, METERING_ENABLED, Meter, PipelineOutcome, ReplySink, Session};
use anydb_valkey_lua::ScriptStore;
use hio::MockRuntime;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn Error>>;

fn session() -> Session {
  Session {
    org: OrgId::new(1),
    resource: DatabaseId::new(101),
    user: UserId::new(7),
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
fn bytes_follow_complete_frames_and_lua_shares_the_transaction() -> TestResult {
  if !METERING_ENABLED {
    return TestResult::Ok(());
  }
  MockRuntime::new()?.block_on(async {
    let kv = MemKvStore::new();
    let (tx, rx) = channel_pair(8);
    let meter = Meter::new(tx.sink());
    let mut collector = rx.into_collector_with_id(1, 2, EngineId::VALKEY);
    let mut s = session();
    let abort = AbortSource::new();
    let mut out = LocalBufMut::new();
    let raw = b"SET p:x 0\r\nGET p:x\r\nGET p:";
    let n = s
      .pipeline(&kv, &meter, raw, &mut out, &abort.token())
      .await?;
    assert_eq!(&raw[n..], b"GET p:");
    assert_eq!(out.as_slice(), b"+OK\r\n$1\r\n0\r\n");
    assert_eq!(collector.drain(), 0);
    meter.flush();
    collector.drain();
    let (_, delta) = collector.batch().snapshot_dirty_li()[0];
    assert_eq!(
      (delta.read_byte, delta.write_byte, delta.lua_cpu_ns),
      (n as u64, out.len() as u64, 0)
    );
    let raw = b"EVAL \"redis.call('SET', KEYS[1], ARGV[1]);\
      return redis.call('GET',KEYS[1])\" 1 p:x hello\r\nGET p:x\r\n";
    let start = out.len();
    assert_eq!(
      s.pipeline(&kv, &meter, raw, &mut out, &abort.token())
        .await?,
      raw.len()
    );
    assert_eq!(&out.as_slice()[start..], b"$5\r\nhello\r\n$5\r\nhello\r\n");
    meter.shutdown().await?;
    collector.drain();
    let all = collector.batch().snapshot_dirty_li();
    assert_eq!(
      all.iter().map(|(_, d)| d.read_byte).sum::<u64>(),
      (n + raw.len()) as u64
    );
    assert_eq!(
      all.iter().map(|(_, d)| d.write_byte).sum::<u64>(),
      out.len() as u64
    );
    assert!(all.iter().any(|(_, d)| d.lua_cpu_ns > 0));
    TestResult::Ok(())
  })
}

#[test]
fn denied_multikey_and_nested_writes_never_escape_scope() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let kv = MemKvStore::new();
    let (tx, _rx) = channel_pair(8);
    let meter = Meter::new(tx.sink());
    let mut s = session();
    let abort = AbortSource::new();
    let mut out = LocalBufMut::new();
    let raw = b"MSET p:one a other b\r\n\
      EVAL_RO \"return redis.call('SET','p:one','b')\" 0\r\nGET p:one\r\n";
    s.pipeline(&kv, &meter, raw, &mut out, &abort.token())
      .await?;
    let text = str::from_utf8(out.as_slice())?;
    assert_eq!(text.matches("NOPERM").count(), 2, "{text}");
    assert!(text.ends_with("$-1\r\n"));
    s.access.replica = true;
    let raw = b"EVAL \"return redis.pcall('SET','p:one','b')\" 0\r\nSET p:one c\r\n";
    s.pipeline(&kv, &meter, raw, &mut out, &abort.token())
      .await?;
    assert_eq!(
      str::from_utf8(out.as_slice())?.matches("READONLY").count(),
      2
    );
    TestResult::Ok(())
  })
}

#[test]
fn repeated_hot_key_traffic_needs_no_metering_io() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let kv = MemKvStore::new();
    let (tx, rx) = channel_pair(1);
    let meter = Meter::new(tx.sink());
    let mut collector = rx.into_collector_with_id(1, 2, EngineId::VALKEY);
    let mut s = session();
    let abort = AbortSource::new();
    let mut out = LocalBufMut::new();
    let raw = b"SET p:x 1\r\nGET p:x\r\n";
    for _ in 0..1024 {
      out.clear();
      assert_eq!(
        s.pipeline(&kv, &meter, raw, &mut out, &abort.token())
          .await?,
        raw.len()
      );
      assert_eq!(out.as_slice(), b"+OK\r\n$1\r\n1\r\n");
    }
    assert_eq!(kv.lookup_cnt(), 1024);
    assert_eq!(kv.mutation_cnt(), 1024);
    assert_eq!(kv.begin_cnt(), 1024);
    assert_eq!(kv.scan_call_cnt(), 0);
    if !METERING_ENABLED {
      assert_eq!(meter.pending_cnt(), 0);
      assert_eq!(meter.flush_cnt(), 0);
      return TestResult::Ok(());
    }
    assert_eq!(collector.drain(), 0);
    meter.flush();
    collector.drain();
    let rows = collector.batch().snapshot_dirty_li();
    assert_eq!(
      rows.iter().map(|(_, d)| d.read_byte).sum::<u64>(),
      1024 * raw.len() as u64
    );
    assert_eq!(
      rows.iter().map(|(_, d)| d.write_byte).sum::<u64>(),
      1024 * out.len() as u64
    );
    assert!(rows.iter().all(|(_, d)| d.lua_cpu_ns == 0));
    out.clear();
    let raw = b"SCRIPT LOAD \"return 1\"\r\nSCRIPT FLUSH\r\n";
    s.pipeline(&kv, &meter, raw, &mut out, &abort.token())
      .await?;
    assert!(out.as_slice().starts_with(b"$40\r\n"));
    assert!(out.as_slice().ends_with(b"+OK\r\n"));
    assert_eq!(kv.begin_cnt(), 1024);
    TestResult::Ok(())
  })
}

#[test]
fn limited_pipeline_breaks_at_watermark_and_executes_frames_once() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let kv = MemKvStore::new();
    let (tx, _rx) = channel_pair(8);
    let meter = Meter::new(tx.sink());
    let mut s = session();
    let abort = AbortSource::new();
    let raw = b"INCR p:i\r\n".repeat(50_000);
    let mut out = LocalBufMut::new();
    let mut offset = 0;
    let mut flush_cnt = 0;
    while offset < raw.len() {
      let used = {
        let mut sink = ReplySink {
          out: &mut out,
          max_output: 8,
        };
        match s
          .pipeline_limited(&kv, &meter, &raw[offset..], &mut sink, &abort.token())
          .await?
        {
          PipelineOutcome::Consumed(used) => used,
          PipelineOutcome::Oversize => return Err("small INCR reply exceeded limit".into()),
        }
      };
      if used == 0 {
        return Err("limited pipeline made no progress".into());
      }
      if out.len() > 256 * 1024 + 8 {
        return Err(format!("reply buffer grew to {} bytes", out.len()).into());
      }
      offset += used;
      out.clear();
      flush_cnt += 1;
    }
    assert!(flush_cnt > 1, "watermark break was not exercised");
    assert_eq!(kv.begin_cnt(), 50_000);
    assert_eq!(kv.mutation_cnt(), 50_000);
    let raw = b"GET p:i\r\n";
    assert_eq!(
      s.pipeline(&kv, &meter, raw, &mut out, &abort.token())
        .await?,
      raw.len()
    );
    assert_eq!(out.as_slice(), b"$5\r\n50000\r\n");
    TestResult::Ok(())
  })
}
