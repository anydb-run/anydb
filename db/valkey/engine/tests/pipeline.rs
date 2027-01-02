use core::cell::Cell;
use std::error::Error;

use anydb_base::{DatabaseId, OrgId, UserId};
use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_spi_kv::{
  KeyRange, KvBatch, KvResult, KvStore, ScanStatus, ShardFence, VersionedVal, WriteItem,
};
use anydb_spi_type::{DeadlineMs, EngineId, Epoch, HlcTs};
use anydb_usage::channel_pair;
use anydb_valkey_engine::{Access, METERING_ENABLED, Meter, PipelineOutcome, ReplySink, Session};
use anydb_valkey_lua::ScriptStore;
use hio::MockRuntime;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn Error>>;

struct WriteCountStore {
  inner: MemKvStore,
  write_batches: Cell<u64>,
}

impl WriteCountStore {
  fn new() -> Self {
    Self {
      inner: MemKvStore::new(),
      write_batches: Cell::new(0),
    }
  }

  fn write_batch_cnt(&self) -> u64 {
    self.write_batches.get()
  }
}

impl KvStore for WriteCountStore {
  type Txn = MemKvTxn;
  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }
  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }
  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, read_ts, deadline).await
  }
  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.inner.get_versioned(key, read_ts, deadline).await
  }
  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, read_ts, deadline).await
  }
  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, read_ts, out, deadline).await
  }
  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.write_batches.set(self.write_batches.get() + 1);
    self.inner.write_batch(fence_li, item_li, deadline).await
  }
  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .inner
      .delete_range(fence_li, start, end, deadline)
      .await
  }
  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    self.inner.begin(deadline).await
  }
}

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
    let (_, delta) = collector
      .batch()
      .try_snapshot_dirty_li()
      .expect("snapshot_dirty_li")[0];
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
    let all = collector
      .batch()
      .try_snapshot_dirty_li()
      .expect("snapshot_dirty_li");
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
    let kv = WriteCountStore::new();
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
    assert_eq!(kv.inner.lookup_cnt(), 1024);
    assert_eq!(kv.inner.mutation_cnt(), 1024);
    assert_eq!(kv.write_batch_cnt(), 1024);
    assert_eq!(kv.inner.begin_cnt(), 0);
    assert_eq!(kv.inner.scan_call_cnt(), 0);
    if !METERING_ENABLED {
      assert_eq!(meter.pending_cnt(), 0);
      assert_eq!(meter.flush_cnt(), 0);
      return TestResult::Ok(());
    }
    assert_eq!(collector.drain(), 0);
    meter.flush();
    collector.drain();
    let rows = collector
      .batch()
      .try_snapshot_dirty_li()
      .expect("snapshot_dirty_li");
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
    s.access.prefix.clear();
    let raw = b"SCRIPT LOAD \"return 1\"\r\nSCRIPT FLUSH\r\n";
    s.pipeline(&kv, &meter, raw, &mut out, &abort.token())
      .await?;
    assert!(out.as_slice().starts_with(b"$40\r\n"));
    assert!(out.as_slice().ends_with(b"+OK\r\n"));
    assert_eq!(kv.inner.begin_cnt(), 0);
    assert_eq!(kv.write_batch_cnt(), 1024);
    TestResult::Ok(())
  })
}

#[test]
fn limited_pipeline_breaks_at_watermark_and_executes_frames_once() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let kv = WriteCountStore::new();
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
    assert_eq!(kv.inner.begin_cnt(), 0);
    assert_eq!(kv.write_batch_cnt(), 50_000);
    assert_eq!(kv.inner.mutation_cnt(), 50_000);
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
