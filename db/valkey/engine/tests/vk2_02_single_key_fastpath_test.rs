//! Integration tests for `VK2_02`: transaction-free single-key fast paths,
//! direct reply buffer writes, fallback equivalence, `WATCH`, and `CLIENT TRACKING`.

use core::{cell::Cell, future::Future, str::from_utf8, time::Duration};
use std::{error::Error, rc::Rc};

use anydb_base::{DatabaseId, OrgId, UserId, now_ms};
use anydb_ddl::{VALKEY_SPACE_IDENTITY, ValkeyDbHead};
use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_spi_kv::{
  KeyRange, KvBatch, KvResult, KvStore, ScanStatus, ShardFence, VersionedVal, WriteItem,
};
use anydb_spi_tenant::{ApiTokenIssueReq, CapMask, TenantPlaneSpi, VALKEY_ALL, ValkeyOp};
use anydb_spi_type::{DeadlineMs, EngineId, EngineMask, Epoch, HlcTs, PrincipalId, TenantId};
use anydb_tenant::TenantPlane;
use anydb_usage::channel_pair;
use anydb_valkey_engine::{
  Access, ExpireReclaimCfg, Meter, PipelineOutcome, PipelineState, ReplySink, ScanCursors, Session,
  reclaim_db_expired,
  tx::{TxLimits, TxState},
  wire::{ServeCfg, serve},
};
use anydb_valkey_lua::ScriptStore;
use anydb_valkey_proto::RespVersion;
use hio::{
  Either, MockRuntime, Runtime,
  buf::{AsyncReadRent, WriteRentExt},
  join, select,
  tcp::{TcpStream, connect, listen},
  time::sleep,
};
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn Error>>;

const OK: &[u8] = b"+OK\r\n";
const QUEUED: &[u8] = b"+QUEUED\r\n";
const NULL_BULK: &[u8] = b"$-1\r\n";
const SYNTAX_ERR: &[u8] = b"-ERR syntax error\r\n";
const INTEGER_ERR: &[u8] = b"-ERR value is not an integer or out of range\r\n";
const WRONGTYPE_ERR: &[u8] =
  b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
const NOPERM_ERR: &[u8] = b"-NOPERM access denied\r\n";
const READONLY_ERR: &[u8] = b"-READONLY You can't write against a read only replica.\r\n";

#[derive(Clone)]
struct CountingKv {
  inner: MemKvStore,
  begins: Rc<Cell<usize>>,
  gets: Rc<Cell<usize>>,
  versioned_gets: Rc<Cell<usize>>,
  writes: Rc<Cell<usize>>,
}

impl CountingKv {
  fn new() -> Self {
    Self {
      inner: MemKvStore::new(),
      begins: Rc::new(Cell::new(0)),
      gets: Rc::new(Cell::new(0)),
      versioned_gets: Rc::new(Cell::new(0)),
      writes: Rc::new(Cell::new(0)),
    }
  }
  fn reset(&self) {
    self.begins.set(0);
    self.gets.set(0);
    self.versioned_gets.set(0);
    self.writes.set(0);
  }
}

impl KvStore for CountingKv {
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
    self.gets.set(self.gets.get() + 1);
    self.inner.get(key, read_ts, deadline).await
  }
  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.versioned_gets.set(self.versioned_gets.get() + 1);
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
    self.writes.set(self.writes.get() + item_li.len());
    self.inner.write_batch(fence_li, item_li, deadline).await
  }
  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self.writes.set(self.writes.get() + 1);
    self
      .inner
      .delete_range(fence_li, start, end, deadline)
      .await
  }
  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    self.begins.set(self.begins.get() + 1);
    self.inner.begin(deadline).await
  }
}

struct ClientSess {
  sess: Session,
  tx: TxState,
  cursors: ScanCursors,
}

impl ClientSess {
  fn new(org: u64, version: RespVersion) -> Self {
    Self {
      sess: Session {
        org: OrgId::new(org),
        resource: DatabaseId::new(1),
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
        version,
      },
      tx: TxState::new(),
      cursors: ScanCursors::new(),
    }
  }
}

fn resp_cmd(parts: &[&[u8]]) -> Vec<u8> {
  let mut out = format!("*{}\r\n", parts.len()).into_bytes();
  for part in parts {
    out.extend_from_slice(format!("${}\r\n", part.len()).as_bytes());
    out.extend_from_slice(part);
    out.extend_from_slice(b"\r\n");
  }
  out
}

async fn run<K: KvStore>(
  store: &K,
  cs: &mut ClientSess,
  parts: &[&[u8]],
) -> Result<Vec<u8>, Box<dyn Error>> {
  let raw = resp_cmd(parts);
  let (tx, _rx) = channel_pair(4);
  let meter = Meter::new(tx.sink());
  let abort = AbortSource::new().token();
  let limits = TxLimits::default();
  let mut out = LocalBufMut::new();
  let mut sink = ReplySink {
    out: &mut out,
    max_output: usize::MAX,
  };
  let mut state = PipelineState {
    cursors: &mut cs.cursors,
    tx: &mut cs.tx,
    limits: &limits,
    abort: &abort,
  };
  let outcome = cs
    .sess
    .pipeline_with_state(store, &meter, &raw, &mut sink, &mut state)
    .await?;
  let PipelineOutcome::Consumed(used) = outcome else {
    return Err("unexpected oversize reply".into());
  };
  assert_eq!(used, raw.len());
  Ok(out.as_slice().to_vec())
}

async fn check<K: KvStore>(
  store: &K,
  cs: &mut ClientSess,
  parts: &[&[u8]],
  want: &[u8],
) -> TestResult {
  assert_eq!(run(store, cs, parts).await?, want, "cmd={parts:?}");
  Ok(())
}

fn parse_int(raw: &[u8]) -> Result<i64, Box<dyn Error>> {
  let text = from_utf8(raw)?
    .strip_prefix(':')
    .and_then(|s| s.strip_suffix("\r\n"))
    .ok_or("expected integer reply")?;
  Ok(text.parse()?)
}

fn db_head(org: u64) -> ValkeyDbHead {
  ValkeyDbHead::new(OrgId::new(org), 1, VALKEY_SPACE_IDENTITY, 0)
}

async fn bounded(future: impl Future<Output = TestResult>) -> TestResult {
  match select(future, sleep(Duration::from_secs(5))).await {
    Either::Left(result) => result,
    Either::Right(()) => Err("vk2_02 test timed out".into()),
  }
}

async fn read_exact(stream: &mut TcpStream, expected: &[u8]) -> TestResult {
  let mut got = Vec::with_capacity(expected.len());
  while got.len() < expected.len() {
    let (read, buf) = stream.read(vec![0; 4096]).await;
    let read = read?;
    if read == 0 {
      break;
    }
    got.extend_from_slice(&buf[..read]);
  }
  assert_eq!(got, expected);
  Ok(())
}

async fn read_until_contains(
  stream: &mut TcpStream,
  needle: &[u8],
) -> Result<Vec<u8>, Box<dyn Error>> {
  let mut got = Vec::new();
  while !got.windows(needle.len()).any(|w| w == needle) {
    let (read, buf) = stream.read(vec![0; 512]).await;
    let read = read?;
    if read == 0 {
      return Err("stream closed before expected bytes".into());
    }
    got.extend_from_slice(&buf[..read]);
  }
  Ok(got)
}

#[test]
fn set_ex_px_and_conditional_fallbacks_preserve_semantics_and_zero_begin() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = CountingKv::new();
    for version in [RespVersion::Resp2, RespVersion::Resp3] {
      let mut cs = ClientSess::new(1, version);
      store.reset();

      // Plain SET, SET EX, SET PX, and past EXAT/PXAT run without KvStore::begin.
      check(&store, &mut cs, &[b"SET", b"p:k1", b"v1"], OK).await?;
      check(&store, &mut cs, &[b"SET", b"p:k2", b"v2", b"EX", b"60"], OK).await?;
      check(
        &store,
        &mut cs,
        &[b"SET", b"p:k3", b"v3", b"PX", b"60000"],
        OK,
      )
      .await?;
      check(
        &store,
        &mut cs,
        &[b"SET", b"p:past", b"gone", b"EXAT", b"1"],
        OK,
      )
      .await?;
      assert_eq!(store.begins.get(), 0);

      check(&store, &mut cs, &[b"GET", b"p:k1"], b"$2\r\nv1\r\n").await?;
      check(&store, &mut cs, &[b"EXISTS", b"p:past"], b":0\r\n").await?;
      assert!(parse_int(&run(&store, &mut cs, &[b"TTL", b"p:k2"]).await?)? > 0);
      assert!(parse_int(&run(&store, &mut cs, &[b"PTTL", b"p:k3"]).await?)? > 0);
      assert_eq!(store.begins.get(), 0);

      // Error handling before write: NOPERM, READONLY, SYNTAX, INTEGER.
      store.reset();
      check(&store, &mut cs, &[b"SET", b"other:k", b"v"], NOPERM_ERR).await?;
      check(
        &store,
        &mut cs,
        &[b"SET", b"p:bad", b"v", b"EX", b"0"],
        INTEGER_ERR,
      )
      .await?;
      check(
        &store,
        &mut cs,
        &[b"SET", b"p:bad", b"v", b"UNKNOWN"],
        SYNTAX_ERR,
      )
      .await?;
      assert_eq!((store.begins.get(), store.writes.get()), (0, 0));

      cs.sess.access.replica = true;
      check(&store, &mut cs, &[b"SET", b"p:ro", b"v"], READONLY_ERR).await?;
      cs.sess.access.replica = false;

      // Conditional SET (NX/XX/IFEQ/IFNE/KEEPTTL/GET) falls back cleanly to Batch.
      store.reset();
      check(&store, &mut cs, &[b"SET", b"p:k1", b"v1b", b"KEEPTTL"], OK).await?;
      check(
        &store,
        &mut cs,
        &[b"SET", b"p:k1", b"v1c", b"NX"],
        NULL_BULK,
      )
      .await?;
      check(
        &store,
        &mut cs,
        &[b"SET", b"p:k1", b"v1d", b"XX", b"GET"],
        b"$3\r\nv1b\r\n",
      )
      .await?;
      check(
        &store,
        &mut cs,
        &[b"SET", b"p:k1", b"v1e", b"IFEQ", b"v1d"],
        OK,
      )
      .await?;
      check(
        &store,
        &mut cs,
        &[b"SET", b"p:k1", b"v1f", b"IFNE", b"v1e"],
        NULL_BULK,
      )
      .await?;
      assert_eq!(store.begins.get(), 5);
    }

    // Verify fastpath SET EX/PX maintains expiry index and DEL cleans it up.
    let mut cs = ClientSess::new(2, RespVersion::Resp2);
    store.reset();
    let deadline = now_ms() + 100;
    let deadline_str = deadline.to_string();
    check(
      &store,
      &mut cs,
      &[b"SET", b"p:exp", b"v", b"PXAT", deadline_str.as_bytes()],
      OK,
    )
    .await?;
    check(
      &store,
      &mut cs,
      &[b"SET", b"p:del_exp", b"v", b"PXAT", deadline_str.as_bytes()],
      OK,
    )
    .await?;
    check(&store, &mut cs, &[b"DEL", b"p:del_exp"], b":1\r\n").await?;
    assert_eq!(store.begins.get(), 0);
    let reclaim = reclaim_db_expired(
      &store,
      db_head(2),
      deadline + 1,
      ExpireReclaimCfg::default(),
    )
    .await?;
    assert_eq!(reclaim.deleted_entities, 1);
    check(&store, &mut cs, &[b"GET", b"p:exp"], NULL_BULK).await?;
    TestResult::Ok(())
  })
}

#[test]
fn incr_decr_del_exists_ttl_hget_fastpaths_and_errors() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = CountingKv::new();
    for version in [RespVersion::Resp2, RespVersion::Resp3] {
      let org = if version == RespVersion::Resp2 {
        10
      } else {
        11
      };
      let mut cs = ClientSess::new(org, version);
      store.reset();

      // INCR / DECR / INCRBY / DECRBY fastpath with zero begins.
      check(&store, &mut cs, &[b"INCR", b"p:cnt"], b":1\r\n").await?;
      check(&store, &mut cs, &[b"INCRBY", b"p:cnt", b"9"], b":10\r\n").await?;
      check(&store, &mut cs, &[b"DECR", b"p:cnt"], b":9\r\n").await?;
      check(&store, &mut cs, &[b"DECRBY", b"p:cnt", b"12"], b":-3\r\n").await?;
      assert_eq!(store.begins.get(), 0);

      // Preserve existing TTL on INCR; expired key resets to 0.
      check(
        &store,
        &mut cs,
        &[b"SET", b"p:cttl", b"5", b"PX", b"60000"],
        OK,
      )
      .await?;
      check(&store, &mut cs, &[b"INCRBY", b"p:cttl", b"4"], b":9\r\n").await?;
      assert!(parse_int(&run(&store, &mut cs, &[b"PTTL", b"p:cttl"]).await?)? > 0);
      check(
        &store,
        &mut cs,
        &[b"SET", b"p:cexp", b"99", b"PXAT", b"1"],
        OK,
      )
      .await?;
      check(&store, &mut cs, &[b"INCR", b"p:cexp"], b":1\r\n").await?;
      check(&store, &mut cs, &[b"PTTL", b"p:cexp"], b":-1\r\n").await?;
      assert_eq!(store.begins.get(), 0);

      // Overflow and non-integer errors.
      check(&store, &mut cs, &[b"SET", b"p:txt", b"abc"], OK).await?;
      check(&store, &mut cs, &[b"INCR", b"p:txt"], INTEGER_ERR).await?;
      let max_s = i64::MAX.to_string();
      let min_s = i64::MIN.to_string();
      check(&store, &mut cs, &[b"SET", b"p:max", max_s.as_bytes()], OK).await?;
      check(&store, &mut cs, &[b"INCR", b"p:max"], INTEGER_ERR).await?;
      check(&store, &mut cs, &[b"SET", b"p:min", min_s.as_bytes()], OK).await?;
      check(&store, &mut cs, &[b"DECR", b"p:min"], INTEGER_ERR).await?;
      check(&store, &mut cs, &[b"INCRBY", b"p:min", b"+1"], INTEGER_ERR).await?;
      assert_eq!(store.begins.get(), 0);

      // Single-key EXISTS, TTL/PTTL/EXPIRETIME/PEXPIRETIME, and DEL/UNLINK.
      let future_ms = now_ms() + 90_000;
      let future_ms_str = future_ms.to_string();
      check(
        &store,
        &mut cs,
        &[b"SET", b"p:exk", b"v", b"PXAT", future_ms_str.as_bytes()],
        OK,
      )
      .await?;
      store.reset();
      check(&store, &mut cs, &[b"EXISTS", b"p:exk"], b":1\r\n").await?;
      check(&store, &mut cs, &[b"EXISTS", b"p:missing"], b":0\r\n").await?;
      check(&store, &mut cs, &[b"EXISTS", b"other:k"], NOPERM_ERR).await?;
      check(&store, &mut cs, &[b"TTL", b"p:missing"], b":-2\r\n").await?;
      check(&store, &mut cs, &[b"PTTL", b"p:txt"], b":-1\r\n").await?;
      check(
        &store,
        &mut cs,
        &[b"PEXPIRETIME", b"p:exk"],
        format!(":{future_ms}\r\n").as_bytes(),
      )
      .await?;
      assert!(parse_int(&run(&store, &mut cs, &[b"EXPIRETIME", b"p:exk"]).await?)? > 0);
      check(&store, &mut cs, &[b"DEL", b"p:missing"], b":0\r\n").await?;
      check(&store, &mut cs, &[b"DEL", b"p:exk"], b":1\r\n").await?;
      check(&store, &mut cs, &[b"EXISTS", b"p:exk"], b":0\r\n").await?;
      check(&store, &mut cs, &[b"UNLINK", b"p:txt"], b":1\r\n").await?;
      assert_eq!(store.begins.get(), 0);

      // Multi-key EXISTS/DEL fall back cleanly.
      check(
        &store,
        &mut cs,
        &[b"EXISTS", b"p:cnt", b"p:cttl"],
        b":2\r\n",
      )
      .await?;
      check(&store, &mut cs, &[b"DEL", b"p:cnt", b"p:cttl"], b":2\r\n").await?;
      assert_eq!(store.begins.get(), 2);

      // HGET fastpath: missing key, missing field, live field, expired field TTL, WRONGTYPE, long key.
      check(
        &store,
        &mut cs,
        &[b"HSET", b"p:h", b"f1", b"v1", b"f2", b"v2", b"fexp", b"vx"],
        b":3\r\n",
      )
      .await?;
      check(
        &store,
        &mut cs,
        &[b"HEXPIRE", b"p:h", b"60", b"FIELDS", b"1", b"f2"],
        b"*1\r\n:1\r\n",
      )
      .await?;
      check(
        &store,
        &mut cs,
        &[b"HPEXPIREAT", b"p:h", b"1", b"FIELDS", b"1", b"fexp"],
        b"*1\r\n:2\r\n",
      )
      .await?;
      let long_key = [b"p:".as_slice(), &vec![b'p'; 300]].concat();
      check(
        &store,
        &mut cs,
        &[b"HSET", &long_key, b"lf", b"lv"],
        b":1\r\n",
      )
      .await?;
      store.reset();
      check(&store, &mut cs, &[b"HGET", b"p:none", b"f"], NULL_BULK).await?;
      check(&store, &mut cs, &[b"HGET", b"p:h", b"miss"], NULL_BULK).await?;
      check(&store, &mut cs, &[b"HGET", b"p:h", b"fexp"], NULL_BULK).await?;
      check(&store, &mut cs, &[b"HGET", b"p:h", b"f1"], b"$2\r\nv1\r\n").await?;
      check(&store, &mut cs, &[b"HGET", b"p:h", b"f2"], b"$2\r\nv2\r\n").await?;
      check(
        &store,
        &mut cs,
        &[b"HGET", &long_key, b"lf"],
        b"$2\r\nlv\r\n",
      )
      .await?;
      check(&store, &mut cs, &[b"HGET", b"p:cexp", b"f"], WRONGTYPE_ERR).await?;
      check(&store, &mut cs, &[b"INCR", b"p:h"], WRONGTYPE_ERR).await?;
      assert_eq!(store.begins.get(), 0);
      assert!(store.gets.get() >= 6);
      assert!(store.versioned_gets.get() >= 1);
    }

    // Concurrent INCR fastpath CAS resolves cleanly without lost increments.
    let mut s1 = ClientSess::new(12, RespVersion::Resp2);
    let mut s2 = ClientSess::new(12, RespVersion::Resp2);
    let (r1, r2) = join(
      run(&store, &mut s1, &[b"INCR", b"p:race"]),
      run(&store, &mut s2, &[b"INCR", b"p:race"]),
    )
    .await;
    assert!(r1.is_ok() && r2.is_ok());
    check(&store, &mut s1, &[b"GET", b"p:race"], b"$1\r\n2\r\n").await?;
    TestResult::Ok(())
  })
}

#[test]
fn multi_exec_watch_and_oversize_limits_work_with_fastpath() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = CountingKv::new();
    let mut c1 = ClientSess::new(20, RespVersion::Resp2);
    let mut c2 = ClientSess::new(20, RespVersion::Resp2);

    // MULTI/EXEC queues fastpath-eligible commands and executes inside a single Batch.
    store.reset();
    check(&store, &mut c1, &[b"MULTI"], OK).await?;
    check(&store, &mut c1, &[b"SET", b"p:tx", b"10"], QUEUED).await?;
    check(&store, &mut c1, &[b"INCR", b"p:tx"], QUEUED).await?;
    check(&store, &mut c1, &[b"EXISTS", b"p:tx"], QUEUED).await?;
    check(&store, &mut c1, &[b"TTL", b"p:tx"], QUEUED).await?;
    check(&store, &mut c1, &[b"HSET", b"p:htx", b"f", b"v"], QUEUED).await?;
    check(&store, &mut c1, &[b"HGET", b"p:htx", b"f"], QUEUED).await?;
    check(&store, &mut c1, &[b"DEL", b"p:tx"], QUEUED).await?;
    assert_eq!(store.begins.get(), 0);
    check(
      &store,
      &mut c1,
      &[b"EXEC"],
      b"*7\r\n+OK\r\n:11\r\n:1\r\n:-1\r\n:1\r\n$1\r\nv\r\n:1\r\n",
    )
    .await?;
    assert_eq!(store.begins.get(), 1);

    // Fastpath SET, INCR, and DEL each trip WATCH on concurrent or same-session EXEC.
    for (op_name, cmd) in [
      ("SET", [b"SET".as_slice(), b"p:wk", b"v2"].as_slice()),
      ("INCR", [b"INCR".as_slice(), b"p:wk"].as_slice()),
      ("DEL", [b"DEL".as_slice(), b"p:wk"].as_slice()),
    ] {
      check(&store, &mut c2, &[b"SET", b"p:wk", b"1"], OK).await?;
      check(&store, &mut c1, &[b"WATCH", b"p:wk"], OK).await?;
      check(&store, &mut c1, &[b"MULTI"], OK).await?;
      check(&store, &mut c1, &[b"SET", b"p:guard", b"bad"], QUEUED).await?;
      store.reset();
      let _ = run(&store, &mut c2, cmd).await?;
      assert_eq!(store.begins.get(), 0, "{op_name} must stay on fastpath");
      check(&store, &mut c1, &[b"EXEC"], b"*-1\r\n").await?;
      check(&store, &mut c1, &[b"GET", b"p:guard"], NULL_BULK).await?;
    }

    // Oversize reply rejects fastpath write before mutating KV.
    check(&store, &mut c1, &[b"SET", b"p:ov", b"10"], OK).await?;
    let (tx, _rx) = channel_pair(1);
    let meter = Meter::new(tx.sink());
    let abort = AbortSource::new().token();
    let limits = TxLimits::default();
    let mut out = LocalBufMut::new();
    let mut sink = ReplySink {
      out: &mut out,
      max_output: 3,
    };
    let mut state = PipelineState {
      cursors: &mut c1.cursors,
      tx: &mut c1.tx,
      limits: &limits,
      abort: &abort,
    };
    let outcome = c1
      .sess
      .pipeline_with_state(&store, &meter, b"INCR p:ov\r\n", &mut sink, &mut state)
      .await?;
    assert!(matches!(outcome, PipelineOutcome::Oversize));
    assert!(out.is_empty());
    check(&store, &mut c1, &[b"GET", b"p:ov"], b"$2\r\n10\r\n").await?;
    TestResult::Ok(())
  })
}

#[test]
fn tracking_invalidations_work_across_fastpath_reads_and_writes() -> TestResult {
  Runtime::new()?.block_on(bounded(async {
    let store = MemKvStore::new();
    let plane = Rc::new(TenantPlane::new(store.clone())?);
    plane.bootstrap_root(EngineMask::ALL).await?;
    let tenant = TenantId::ROOT;
    let admin = PrincipalId::new(1).ok_or("root")?;
    let id = plane
      .valkey_control(tenant, admin, ValkeyOp::Enable)
      .await?;
    plane
      .valkey_control(
        tenant,
        admin,
        ValkeyOp::AclSet {
          principal: admin,
          db: 0,
          prefix: b"p:".to_vec(),
          mask: VALKEY_ALL,
        },
      )
      .await?;
    let issued = plane
      .issue_api_token(ApiTokenIssueReq {
        tenant_id: tenant,
        caller_principal_id: admin,
        principal_id: None,
        caller_scope: None,
        caller_engine_mask: None,
        caller_resource_id: None,
        label: "vk2-02",
        engine_mask: EngineMask::one(EngineId::VALKEY).ok_or("mask")?,
        cap_mask: CapMask::from_raw(VALKEY_ALL),
        resource_id: Some(id),
        expires_ms: None,
      })
      .await?;

    let listener = listen("127.0.0.1:0")?;
    let addr = listener.local_addr()?;
    let stop = AbortSource::new();
    let server = serve(
      listener,
      Rc::clone(&plane),
      store.clone(),
      store.clone(),
      ServeCfg::new(1, 1000),
      stop.token(),
    );

    let client = async {
      let mut reader = connect(addr).await?;
      let mut writer = connect(addr).await?;
      let hello = format!("HELLO 3 AUTH {} {}\r\n", id.get(), issued.token);
      let expected_hello =
        b"%3\r\n$6\r\nserver\r\n$5\r\nanydb\r\n$5\r\nproto\r\n:3\r\n$4\r\nrole\r\n$6\r\nmaster\r\n";
      reader.write_all(hello.clone().into_bytes()).await.0?;
      writer.write_all(hello.into_bytes()).await.0?;
      read_exact(&mut reader, expected_hello).await?;
      read_exact(&mut writer, expected_hello).await?;

      reader
        .write_all(b"CLIENT TRACKING ON\r\nEXISTS p:tk\r\nHGET p:th f\r\n".to_vec())
        .await
        .0?;
      read_exact(&mut reader, b"+OK\r\n:0\r\n$-1\r\n").await?;

      // Fastpath SET on `p:tk` must push an invalidation frame to `reader`.
      writer.write_all(b"SET p:tk 1\r\n".to_vec()).await.0?;
      read_exact(&mut writer, OK).await?;
      let inv = read_until_contains(&mut reader, b"p:tk\r\n").await?;
      assert!(inv.windows(b"invalidate".len()).any(|w| w == b"invalidate"));

      // Re-read `p:tk` with GET and invalidate via fastpath INCR then DEL.
      reader.write_all(b"GET p:tk\r\n".to_vec()).await.0?;
      read_exact(&mut reader, b"$1\r\n1\r\n").await?;

      writer.write_all(b"INCR p:tk\r\n".to_vec()).await.0?;
      read_exact(&mut writer, b":2\r\n").await?;
      let _ = read_until_contains(&mut reader, b"p:tk\r\n").await?;

      reader.write_all(b"TTL p:tk\r\n".to_vec()).await.0?;
      read_exact(&mut reader, b":-1\r\n").await?;

      writer.write_all(b"DEL p:tk\r\n".to_vec()).await.0?;
      read_exact(&mut writer, b":1\r\n").await?;
      let _ = read_until_contains(&mut reader, b"p:tk\r\n").await?;

      stop.abort();
      TestResult::Ok(())
    };

    let (srv_res, cli_res) = join(server, client).await;
    cli_res?;
    srv_res?;
    TestResult::Ok(())
  }))
}
