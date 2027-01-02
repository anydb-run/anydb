use core::{
  cell::Cell,
  future::Future,
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
};
use std::{error::Error, rc::Rc};

use anydb_base::{DatabaseId, OrgId, UserId};
use anydb_ddl::{VALKEY_SPACE_IDENTITY, ValkeyDbHead, valkey_meta_key};
use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy, ScanStatus,
  ShardFence, VersionedVal, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_type::{DeadlineMs, EngineId, Epoch, HlcTs};
use anydb_usage::channel_pair;
use anydb_valkey_engine::{Access, METERING_ENABLED, Meter, Session};
use anydb_valkey_lua::ScriptStore;
use anydb_valkey_proto::RespVersion;
use hio::MockRuntime;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;
use ihash::fnv1a64;

type TestResult = Result<(), Box<dyn Error>>;

fn session() -> Session {
  Session {
    org: OrgId::new(61),
    resource: DatabaseId::new(6101),
    user: UserId::new(1),
    generation: 1,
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

async fn run<K: KvStore>(
  store: &K,
  session: &mut Session,
  raw: &str,
) -> Result<String, Box<dyn Error>> {
  let (tx, _rx) = channel_pair(8);
  let meter = Meter::new(tx.sink());
  let mut out = LocalBufMut::new();
  let abort = AbortSource::new();
  let used = session
    .pipeline(store, &meter, raw.as_bytes(), &mut out, &abort.token())
    .await?;
  if used != raw.len() {
    return Err("pipeline did not consume the full request".into());
  }
  Ok(str::from_utf8(out.as_slice())?.to_owned())
}

async fn eval_reply<K: KvStore>(
  store: &K,
  session: &mut Session,
  resp: u8,
  call: &str,
  key: &str,
) -> Result<String, Box<dyn Error>> {
  let raw = format!("EVAL \"redis.setresp({resp}); return {call}\" 1 {key}\r\n");
  run(store, session, &raw).await
}

fn sha1_hex(src: &str) -> Result<String, Box<dyn Error>> {
  Ok(str::from_utf8(&ScriptStore::sha1hex(src.as_bytes()))?.to_owned())
}

async fn corrupt<K: KvStore>(store: &K, raw_key: &[u8], value: &[u8]) -> TestResult {
  let head = ValkeyDbHead::new(OrgId::new(61), 1, VALKEY_SPACE_IDENTITY, 0);
  let key = valkey_meta_key(head, fnv1a64(raw_key).to_be_bytes(), raw_key);
  let fence = store.shard_fence(&key)?;
  let item = WriteItem {
    key,
    op: WriteOp::Put(value.to_vec()),
    cond: WriteCond::None,
  };
  store.write_batch(&[fence], &[item], None).await?;
  Ok(())
}

#[test]
fn script_reads_own_writes_and_mid_script_error_rolls_back() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session();
    let raw = "SET p:keep old\r\n\
      EVAL \"redis.call('SET', KEYS[1], 'new'); return redis.call('GET', KEYS[1])\" 1 p:keep\r\n\
      GET p:keep\r\n\
      EVAL \"redis.call('SET', KEYS[1], 'broken'); error('boom')\" 1 p:keep\r\n\
      GET p:keep\r\n";
    let reply = run(&store, &mut s, raw).await?;
    let boom = format!("-ERR lua error value: Str({:?})\r\n", b"boom");
    assert_eq!(
      reply,
      format!("+OK\r\n$3\r\nnew\r\n$3\r\nnew\r\n{boom}$3\r\nnew\r\n")
    );
    TestResult::Ok(())
  })
}

#[test]
fn evalsha_reads_own_write_and_rolls_back_on_error() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session();
    s.access.prefix.clear();
    let write_src = "redis.call('SET', KEYS[1], ARGV[1]); return redis.call('GET', KEYS[1])";
    let fail_src = "redis.call('SET', KEYS[1], 'broken'); error('stop')";
    let write_sha = sha1_hex(write_src)?;
    let fail_sha = sha1_hex(fail_src)?;
    let raw = format!(
      "SCRIPT LOAD \"{write_src}\"\r\n\
       SCRIPT LOAD \"{fail_src}\"\r\n\
       EVALSHA {write_sha} 1 p:key hello\r\n\
       GET p:key\r\n\
       EVALSHA {fail_sha} 1 p:key\r\n\
       GET p:key\r\n"
    );
    let fail_err = format!("-ERR lua error value: Str({:?})\r\n", b"stop");
    assert_eq!(
      run(&store, &mut s, &raw).await?,
      format!(
        "$40\r\n{write_sha}\r\n$40\r\n{fail_sha}\r\n\
         $5\r\nhello\r\n$5\r\nhello\r\n{fail_err}$5\r\nhello\r\n"
      )
    );
    TestResult::Ok(())
  })
}

#[test]
fn pcall_catches_command_error_and_continues() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session();
    let raw = "SET p:str notint\r\n\
      EVAL \"local r = redis.pcall('INCR', KEYS[1]); \
        redis.call('SET', KEYS[2], r.err); return 'continued'\" 2 p:str p:after\r\n\
      GET p:after\r\n";
    let reply = run(&store, &mut s, raw).await?;
    let err = "ERR value is not an integer or out of range";
    assert_eq!(
      reply,
      format!("+OK\r\n$9\r\ncontinued\r\n${}\r\n{err}\r\n", err.len())
    );
    TestResult::Ok(())
  })
}

#[test]
fn call_command_error_aborts_and_rolls_back_prior_writes() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session();
    assert_eq!(
      run(&store, &mut s, "SET p:str notint\r\nSET p:keep old\r\n").await?,
      "+OK\r\n+OK\r\n"
    );
    let raw = "EVAL \"redis.call('SET', KEYS[2], 'new'); \
      redis.call('INCR', KEYS[1]); \
      redis.call('SET', KEYS[3], 'after'); return 'done'\" 3 p:str p:keep p:after\r\n\
      GET p:keep\r\nGET p:after\r\n";
    assert_eq!(
      run(&store, &mut s, raw).await?,
      "-ERR lua error: ERR value is not an integer or out of range\r\n\
       $3\r\nold\r\n$-1\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn pcall_cannot_swallow_storage_error_and_rolls_back() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = GatedStore::new(Rc::new(Cell::new(true)));
    let mut s = session();
    assert_eq!(run(&store, &mut s, "SET p:keep old\r\n").await?, "+OK\r\n");
    corrupt(&store, b"p:bad", &[1]).await?;
    let script_li = [
      "EVAL \"redis.call('SET', KEYS[2], 'new'); \
        local r = redis.pcall('GET', KEYS[1]); \
        redis.call('SET', KEYS[3], 'after'); return 'survived'\" 3 p:bad p:keep p:after\r\n",
      "EVAL \"redis.call('SET', KEYS[2], 'new'); return redis.call('GET', KEYS[1])\" \
        2 p:bad p:keep\r\n",
      "EVAL \"redis.call('SET', KEYS[2], 'new'); \
        local ok = pcall(redis.call, 'GET', KEYS[1]); \
        redis.call('SET', KEYS[3], 'after'); return tostring(ok)\" 3 p:bad p:keep p:after\r\n",
      "EVAL \"redis.call('SET', KEYS[2], 'new'); \
        local ok = xpcall(redis.call, function(e) return 'handled' end, 'GET', KEYS[1]); \
        redis.call('SET', KEYS[3], 'after'); return tostring(ok)\" 3 p:bad p:keep p:after\r\n",
    ];
    for script in script_li {
      let before = store.writes();
      assert_eq!(run(&store, &mut s, script).await?, "-ERR storage error\r\n");
      assert_eq!(store.writes() - before, 1, "{script}");
    }
    assert_eq!(
      run(&store, &mut s, "GET p:keep\r\nGET p:after\r\n").await?,
      "$3\r\nold\r\n$-1\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn read_only_forms_reject_writes_without_persisting() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session();
    s.access.prefix.clear();
    let read_src = "return redis.call('GET', KEYS[1])";
    let write_src = "redis.call('SET', KEYS[1], ARGV[1]); return 'done'";
    let write_sha = sha1_hex(write_src)?;
    let raw = format!(
      "SET p:ro old\r\n\
       SCRIPT LOAD \"{write_src}\"\r\n\
       EVAL_RO \"{read_src}\" 1 p:ro\r\n\
       EVAL_RO \"{write_src}\" 1 p:ro new\r\n\
       EVALSHA_RO {write_sha} 1 p:ro newer\r\n\
       GET p:ro\r\n"
    );
    let reply = run(&store, &mut s, &raw).await?;
    assert_eq!(
      reply,
      format!(
        "+OK\r\n$40\r\n{write_sha}\r\n$3\r\nold\r\n\
         -ERR lua error: NOPERM access denied\r\n\
         -ERR lua error: NOPERM access denied\r\n$3\r\nold\r\n"
      )
    );
    TestResult::Ok(())
  })
}

#[test]
fn unauthorized_keys_are_rejected_without_persisting() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session();
    assert_eq!(run(&store, &mut s, "SET p:keep old\r\n").await?, "+OK\r\n");
    let raw = "EVAL \"redis.call('SET', KEYS[1], 'new'); \
      redis.call('SET', 'q:bad', 'v'); return 'x'\" 1 p:keep\r\n\
      EVAL \"redis.call('SET', KEYS[1], 'v'); return 'x'\" 1 q:declared\r\n\
      EVAL \"local r = redis.pcall('SET', 'q:pcall', 'v'); return r.err\" 0\r\n\
      GET p:keep\r\n";
    assert_eq!(
      run(&store, &mut s, raw).await?,
      "-ERR lua error: NOPERM access denied\r\n-NOPERM key access denied\r\n\
       $20\r\nNOPERM access denied\r\n$3\r\nold\r\n"
    );
    let mut wide = session();
    wide.access.prefix.clear();
    assert_eq!(
      run(
        &store,
        &mut wide,
        "GET q:bad\r\nGET q:declared\r\nGET q:pcall\r\n"
      )
      .await?,
      "$-1\r\n$-1\r\n$-1\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn abort_token_during_script_rolls_back_writes() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let gate = Rc::new(Cell::new(true));
    let store = GatedStore::new(Rc::clone(&gate));
    let mut s = session();
    assert_eq!(
      run(&store, &mut s, "SET p:changed old\r\n").await?,
      "+OK\r\n"
    );
    gate.set(false);
    let (tx, _rx) = channel_pair(8);
    let meter = Meter::new(tx.sink());
    let mut out = LocalBufMut::new();
    let abort = AbortSource::new();
    let raw = "EVAL \"redis.call('SET', KEYS[1], ARGV[1]); \
      redis.call('GET', KEYS[2]); return 'done'\" 2 p:changed p:wait new\r\n";
    let used = {
      let token = abort.token();
      let mut fut = pin!(s.pipeline(&store, &meter, raw.as_bytes(), &mut out, &token));
      let mut cx = Context::from_waker(Waker::noop());
      assert!(fut.as_mut().poll(&mut cx).is_pending());
      abort.abort();
      gate.set(true);
      let mut used = None;
      for _ in 0..256 {
        if let Poll::Ready(result) = fut.as_mut().poll(&mut cx) {
          used = Some(result);
          break;
        }
      }
      used.ok_or("pipeline did not resume after abort")??
    };
    assert_eq!(used, raw.len());
    let text = str::from_utf8(out.as_slice())?;
    assert_eq!(text, "-ERR operation canceled\r\n");
    assert_eq!(
      run(&store, &mut s, "GET p:changed\r\n").await?,
      "$3\r\nold\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn script_subcalls_do_not_double_count_traffic() -> TestResult {
  if !METERING_ENABLED {
    return TestResult::Ok(());
  }
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let (tx, rx) = channel_pair(8);
    let meter = Meter::new(tx.sink());
    let mut collector = rx.into_collector_with_id(1, 2, EngineId::VALKEY);
    let mut s = session();
    let abort = AbortSource::new();
    let mut out = LocalBufMut::new();
    let raw = b"EVAL \"redis.call('SET', KEYS[1], ARGV[1]); \
      redis.call('GET', KEYS[1]); redis.call('SET', KEYS[2], ARGV[1]); \
      return redis.call('GET', KEYS[2])\" 2 p:a p:b hello\r\n";
    assert_eq!(
      s.pipeline(&store, &meter, raw, &mut out, &abort.token())
        .await?,
      raw.len()
    );
    assert_eq!(out.as_slice(), b"$5\r\nhello\r\n");
    meter.flush();
    collector.drain();
    let rows = collector
      .batch()
      .try_snapshot_dirty_li()
      .expect("snapshot_dirty_li");
    assert_eq!(rows.len(), 1);
    let delta = &rows[0].1;
    assert_eq!(delta.read_byte, raw.len() as u64);
    assert_eq!(delta.write_byte, out.len() as u64);
    assert!(delta.lua_cpu_ns > 0);
    TestResult::Ok(())
  })
}

struct Gate(Rc<Cell<bool>>);

impl Future for Gate {
  type Output = ();

  fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
    if self.0.get() {
      Poll::Ready(())
    } else {
      Poll::Pending
    }
  }
}

struct GatedStore {
  inner: MemKvStore,
  gate: Rc<Cell<bool>>,
  writes: Rc<Cell<u64>>,
}

impl GatedStore {
  fn new(gate: Rc<Cell<bool>>) -> Self {
    Self {
      inner: MemKvStore::new(),
      gate,
      writes: Rc::new(Cell::new(0)),
    }
  }

  fn writes(&self) -> u64 {
    self.writes.get()
  }
}

struct GatedTxn {
  inner: MemKvTxn,
  gate: Rc<Cell<bool>>,
  writes: Rc<Cell<u64>>,
}

impl KvStore for GatedStore {
  type Txn = GatedTxn;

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
    Ok(GatedTxn {
      inner: self.inner.begin(deadline).await?,
      gate: Rc::clone(&self.gate),
      writes: Rc::clone(&self.writes),
    })
  }
}

impl KvTxn for GatedTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    Gate(Rc::clone(&self.gate)).await;
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, out, deadline).await
  }

  fn put(&mut self, key: Vec<u8>, value: Vec<u8>) -> KvResult<()> {
    let result = self.inner.put(key, value);
    if result.is_ok() {
      self.writes.set(self.writes.get() + 1);
    }
    result
  }

  fn put_cond(&mut self, key: Vec<u8>, value: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    let result = self.inner.put_cond(key, value, cond);
    if result.is_ok() {
      self.writes.set(self.writes.get() + 1);
    }
    result
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    let result = self.inner.delete(key);
    if result.is_ok() {
      self.writes.set(self.writes.get() + 1);
    }
    result
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    let result = self.inner.delete_cond(key, cond);
    if result.is_ok() {
      self.writes.set(self.writes.get() + 1);
    }
    result
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self.inner.lock_keys(key_li, mode, wait, deadline).await
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(key_li).await
  }

  async fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

#[derive(Clone, Copy)]
struct CollectionExpect {
  hgetall: &'static [&'static str],
  smembers: &'static [&'static str],
  zscore: &'static str,
  zrange: &'static str,
}

const HGETALL: &str = "redis.call('HGETALL', KEYS[1])";
const SMEMBERS: &str = "redis.call('SMEMBERS', KEYS[1])";
const ZSCORE: &str = "redis.call('ZSCORE', KEYS[1], 'a')";
const ZRANGE: &str = "redis.call('ZRANGE', KEYS[1], 0, -1, 'WITHSCORES')";

async fn check_collection_reply<K: KvStore>(
  store: &K,
  session: &mut Session,
  resp: u8,
  key: &str,
  call: &str,
  expect: &[&str],
) -> TestResult {
  let got = eval_reply(store, session, resp, call, key).await?;
  assert!(
    expect.contains(&got.as_str()),
    "{call} on {key} with setresp({resp}): {got:?}"
  );
  Ok(())
}

#[test]
fn script_resp_switch_keeps_collection_reply_types() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session();
    assert_eq!(
      run(
        &store,
        &mut s,
        "HSET p:h f v\r\nSADD p:s a\r\nZADD p:z 5 a\r\n"
      )
      .await?,
      ":1\r\n:1\r\n:1\r\n"
    );
    assert_eq!(
      run(
        &store,
        &mut s,
        "HSET p:hm f v g w\r\nSADD p:sm a b\r\nZADD p:zm 5 a 2 b\r\n"
      )
      .await?,
      ":2\r\n:2\r\n:2\r\n"
    );
    let flat = "EVAL \"redis.setresp(2); \
      return { redis.call('HGETALL', KEYS[1]), redis.call('SMEMBERS', KEYS[2]), \
      redis.call('ZSCORE', KEYS[3], 'a'), redis.call('ZRANGE', KEYS[3], 0, -1, 'WITHSCORES') }\" \
      3 p:h p:s p:z\r\n";
    assert_eq!(
      run(&store, &mut s, flat).await?,
      "*4\r\n*2\r\n$1\r\nf\r\n$1\r\nv\r\n*1\r\n$1\r\na\r\n\
       $1\r\n5\r\n*2\r\n$1\r\na\r\n$1\r\n5\r\n"
    );
    let mut nested = session();
    nested.version = RespVersion::Resp3;
    let structured = "EVAL \"redis.setresp(3); \
      return { redis.call('HGETALL', KEYS[1]), redis.call('SMEMBERS', KEYS[2]), \
      redis.call('ZSCORE', KEYS[3], 'a'), redis.call('ZRANGE', KEYS[3], 0, -1, 'WITHSCORES') }\" \
      3 p:h p:s p:z\r\n";
    assert_eq!(
      run(&store, &mut nested, structured).await?,
      "*4\r\n%1\r\n$1\r\nf\r\n$1\r\nv\r\n~1\r\n$1\r\na\r\n\
       ,5\r\n*1\r\n*2\r\n$1\r\na\r\n,5\r\n"
    );

    let states = [
      ("p:miss:h", "p:miss:s", "p:miss:z"),
      ("p:h", "p:s", "p:z"),
      ("p:hm", "p:sm", "p:zm"),
    ];
    let flat_expect = [
      CollectionExpect {
        hgetall: &["*0\r\n"],
        smembers: &["*0\r\n"],
        zscore: "$-1\r\n",
        zrange: "*0\r\n",
      },
      CollectionExpect {
        hgetall: &["*2\r\n$1\r\nf\r\n$1\r\nv\r\n"],
        smembers: &["*1\r\n$1\r\na\r\n"],
        zscore: "$1\r\n5\r\n",
        zrange: "*2\r\n$1\r\na\r\n$1\r\n5\r\n",
      },
      CollectionExpect {
        hgetall: &["*4\r\n$1\r\nf\r\n$1\r\nv\r\n$1\r\ng\r\n$1\r\nw\r\n"],
        smembers: &["*2\r\n$1\r\na\r\n$1\r\nb\r\n"],
        zscore: "$1\r\n5\r\n",
        zrange: "*4\r\n$1\r\nb\r\n$1\r\n2\r\n$1\r\na\r\n$1\r\n5\r\n",
      },
    ];
    let structured_expect = [
      CollectionExpect {
        hgetall: &["%0\r\n"],
        smembers: &["~0\r\n"],
        zscore: "_\r\n",
        zrange: "*0\r\n",
      },
      CollectionExpect {
        hgetall: &["%1\r\n$1\r\nf\r\n$1\r\nv\r\n"],
        smembers: &["~1\r\n$1\r\na\r\n"],
        zscore: ",5\r\n",
        zrange: "*1\r\n*2\r\n$1\r\na\r\n,5\r\n",
      },
      CollectionExpect {
        hgetall: &[
          "%2\r\n$1\r\nf\r\n$1\r\nv\r\n$1\r\ng\r\n$1\r\nw\r\n",
          "%2\r\n$1\r\ng\r\n$1\r\nw\r\n$1\r\nf\r\n$1\r\nv\r\n",
        ],
        smembers: &[
          "~2\r\n$1\r\na\r\n$1\r\nb\r\n",
          "~2\r\n$1\r\nb\r\n$1\r\na\r\n",
        ],
        zscore: ",5\r\n",
        zrange: "*2\r\n*2\r\n$1\r\nb\r\n,2\r\n*2\r\n$1\r\na\r\n,5\r\n",
      },
    ];

    // setresp(2) on RESP2 and setresp(3) on RESP3 for missing, single and multi keys.
    for (resp, expects) in [(2u8, &flat_expect), (3u8, &structured_expect)] {
      let target = if resp == 2 { &mut s } else { &mut nested };
      for ((hk, sk, zk), expect) in states.iter().zip(expects) {
        check_collection_reply(&store, target, resp, hk, HGETALL, expect.hgetall).await?;
        check_collection_reply(&store, target, resp, sk, SMEMBERS, expect.smembers).await?;
        check_collection_reply(&store, target, resp, zk, ZSCORE, &[expect.zscore]).await?;
        check_collection_reply(&store, target, resp, zk, ZRANGE, &[expect.zrange]).await?;
      }
    }

    // RESP3 session switching back to setresp(2) keeps flat script replies.
    for ((hk, sk, zk), expect) in states.iter().zip(&flat_expect) {
      check_collection_reply(&store, &mut nested, 2, hk, HGETALL, expect.hgetall).await?;
      check_collection_reply(&store, &mut nested, 2, sk, SMEMBERS, expect.smembers).await?;
      let zscore = if hk.contains("miss") {
        "#f\r\n"
      } else {
        expect.zscore
      };
      check_collection_reply(&store, &mut nested, 2, zk, ZSCORE, &[zscore]).await?;
      check_collection_reply(&store, &mut nested, 2, zk, ZRANGE, &[expect.zrange]).await?;
    }
    TestResult::Ok(())
  })
}
