//! Regression tests for `w4n-valkey-r3`: `RecvWindow` pipelining >128 commands,
//! single-field `HGET`/hash TTL lookup, `MGET`/`MSET` stack/heap edge cases, and
//! inline `LPUSH`/`RPUSH`/`LPOP`/`RPOP` zero-decode behavior.

use core::{cell::Cell, future::Future, time::Duration};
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

#[derive(Clone)]
struct CountingKv {
  inner: MemKvStore,
  begins: Rc<Cell<usize>>,
  gets: Rc<Cell<usize>>,
  batch_get_fasts: Rc<Cell<usize>>,
}

impl CountingKv {
  fn new() -> Self {
    Self {
      inner: MemKvStore::new(),
      begins: Rc::new(Cell::new(0)),
      gets: Rc::new(Cell::new(0)),
      batch_get_fasts: Rc::new(Cell::new(0)),
    }
  }

  fn reset(&self) {
    self.begins.set(0);
    self.gets.set(0);
    self.batch_get_fasts.set(0);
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
  async fn batch_get_unpinned_fast(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.batch_get_fasts.set(self.batch_get_fasts.get() + 1);
    self.inner.batch_get(key_li, None, deadline).await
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

async fn bounded(future: impl Future<Output = TestResult>) -> TestResult {
  match select(future, sleep(Duration::from_secs(10))).await {
    Either::Left(result) => result,
    Either::Right(()) => Err("w4n_valkey_r3 test timed out".into()),
  }
}

async fn read_exact(
  stream: &mut TcpStream,
  expected_len: usize,
) -> Result<Vec<u8>, Box<dyn Error>> {
  let mut got = Vec::with_capacity(expected_len.min(65536));
  while got.len() < expected_len {
    let (read, buf) = stream.read(vec![0; 16384]).await;
    let n = read?;
    if n == 0 {
      break;
    }
    got.extend_from_slice(&buf[..n]);
  }
  Ok(got)
}

#[test]
fn wire_pipeline_over_128_and_watermark_continuation_drain_without_stall() -> TestResult {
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
        label: "r3-wire",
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
      let mut stream = connect(addr).await?;
      let auth = format!("AUTH {} {}\r\n", id.get(), issued.token);
      stream.write_all(auth.into_bytes()).await.0?;
      assert_eq!(read_exact(&mut stream, 5).await?, OK);

      // 512 pipelined commands in one write (exceeds former 128-command batch cap).
      let mut batch = Vec::new();
      let mut expected = Vec::new();
      for idx in 0..512_u32 {
        if idx % 4 == 0 {
          batch.extend_from_slice(b"INCR p:pipe\r\n");
          expected.extend_from_slice(format!(":{}\r\n", (idx / 4) + 1).as_bytes());
        } else {
          batch.extend_from_slice(b"PING\r\n");
          expected.extend_from_slice(b"+PONG\r\n");
        }
      }
      stream.write_all(batch).await.0?;
      assert_eq!(read_exact(&mut stream, expected.len()).await?, expected);

      // Exercise OUTPUT_WATERMARK (>256 KiB) continuation inside RecvWindow across >128 GETs.
      let val_2k = vec![b'z'; 2048];
      let mut set_frame =
        format!("*3\r\n$3\r\nSET\r\n$6\r\np:big2\r\n${}\r\n", val_2k.len()).into_bytes();
      set_frame.extend_from_slice(&val_2k);
      set_frame.extend_from_slice(b"\r\n");
      stream.write_all(set_frame).await.0?;
      assert_eq!(read_exact(&mut stream, 5).await?, OK);

      let get_req = b"GET p:big2\r\n".repeat(200);
      let mut one_reply = format!("${}\r\n", val_2k.len()).into_bytes();
      one_reply.extend_from_slice(&val_2k);
      one_reply.extend_from_slice(b"\r\n");
      let get_expected = one_reply.repeat(200);
      stream.write_all(get_req).await.0?;
      assert_eq!(
        read_exact(&mut stream, get_expected.len()).await?,
        get_expected
      );

      // Verify BLPOP wakes up when fastpath LPUSH runs on another connection.
      let mut blocker = connect(addr).await?;
      let auth2 = format!("AUTH {} {}\r\n", id.get(), issued.token);
      blocker.write_all(auth2.into_bytes()).await.0?;
      assert_eq!(read_exact(&mut blocker, 5).await?, OK);
      blocker.write_all(b"BLPOP p:blist 2\r\n".to_vec()).await.0?;
      sleep(Duration::from_millis(20)).await;
      stream
        .write_all(b"LPUSH p:blist wake\r\n".to_vec())
        .await
        .0?;
      assert_eq!(read_exact(&mut stream, 4).await?, b":1\r\n");
      let blpop_expected = b"*2\r\n$7\r\np:blist\r\n$4\r\nwake\r\n";
      assert_eq!(
        read_exact(&mut blocker, blpop_expected.len()).await?,
        blpop_expected
      );

      stop.abort();
      TestResult::Ok(())
    };

    let (srv_res, cli_res) = join(server, client).await;
    cli_res?;
    srv_res?;
    TestResult::Ok(())
  }))
}

#[test]
fn hget_single_field_ttl_and_inline_hash_field_lookup_edge_cases() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = CountingKv::new();
    let mut cs = ClientSess::new(1, RespVersion::Resp2);

    // Inline hash: HGET, HMGET, HTTL, HPERSIST, HGETEX work without decoding whole map.
    check(
      &store,
      &mut cs,
      &[b"HSET", b"p:inh", b"f1", b"v1", b"f2", b"v2", b"f3", b"v3"],
      b":3\r\n",
    )
    .await?;
    store.reset();
    check(
      &store,
      &mut cs,
      &[b"HGET", b"p:inh", b"f2"],
      b"$2\r\nv2\r\n",
    )
    .await?;
    assert_eq!(store.begins.get(), 0);
    assert_eq!(store.batch_get_fasts.get(), 0);
    check(
      &store,
      &mut cs,
      &[b"HMGET", b"p:inh", b"f3", b"miss", b"f1", b"f3"],
      b"*4\r\n$2\r\nv3\r\n$-1\r\n$2\r\nv1\r\n$2\r\nv3\r\n",
    )
    .await?;
    check(
      &store,
      &mut cs,
      &[b"HTTL", b"p:inh", b"FIELDS", b"2", b"f1", b"miss"],
      b"*2\r\n:-1\r\n:-2\r\n",
    )
    .await?;
    check(
      &store,
      &mut cs,
      &[b"HPERSIST", b"p:inh", b"FIELDS", b"2", b"f1", b"miss"],
      b"*2\r\n:-1\r\n:-2\r\n",
    )
    .await?;
    check(
      &store,
      &mut cs,
      &[b"HGETEX", b"p:inh", b"FIELDS", b"2", b"f2", b"miss"],
      b"*2\r\n$2\r\nv2\r\n$-1\r\n",
    )
    .await?;

    // Outline hash with per-field TTL: fastpath HGET uses a single batch_get_unpinned_fast.
    check(
      &store,
      &mut cs,
      &[b"HEXPIRE", b"p:inh", b"60", b"FIELDS", b"1", b"f1"],
      b"*1\r\n:1\r\n",
    )
    .await?;
    check(
      &store,
      &mut cs,
      &[b"HPEXPIREAT", b"p:inh", b"1", b"FIELDS", b"1", b"f2"],
      b"*1\r\n:2\r\n",
    )
    .await?;
    store.reset();
    check(
      &store,
      &mut cs,
      &[b"HGET", b"p:inh", b"f1"],
      b"$2\r\nv1\r\n",
    )
    .await?;
    assert_eq!(store.begins.get(), 0);
    assert_eq!(store.batch_get_fasts.get(), 1);
    check(&store, &mut cs, &[b"HGET", b"p:inh", b"f2"], b"$-1\r\n").await?;
    assert_eq!(store.begins.get(), 0);
    check(
      &store,
      &mut cs,
      &[b"HGET", b"p:inh", b"f3"],
      b"$2\r\nv3\r\n",
    )
    .await?;
    assert_eq!(store.begins.get(), 0);

    // Multi-field HTTL & HMGET on outline hash with mixed live/expired/persistent fields.
    check(
      &store,
      &mut cs,
      &[b"HMGET", b"p:inh", b"f1", b"f2", b"f3", b"miss"],
      b"*4\r\n$2\r\nv1\r\n$-1\r\n$2\r\nv3\r\n$-1\r\n",
    )
    .await?;
    let httl = String::from_utf8(
      run(
        &store,
        &mut cs,
        &[
          b"HTTL", b"p:inh", b"FIELDS", b"4", b"f1", b"f2", b"f3", b"miss",
        ],
      )
      .await?,
    )?;
    assert!(httl.starts_with("*4\r\n:"), "httl={httl:?}");
    assert!(httl.ends_with("\r\n:-2\r\n:-1\r\n:-2\r\n"), "httl={httl:?}");
    TestResult::Ok(())
  })
}

#[test]
fn mget_and_mset_stack_and_heap_edge_cases() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = CountingKv::new();
    let mut cs = ClientSess::new(2, RespVersion::Resp2);

    // >16 keys (heap path) and >8 pairs with duplicate keys (last wins).
    let mut mset_args: Vec<Vec<u8>> = vec![b"MSET".to_vec()];
    let mut mget_args: Vec<Vec<u8>> = vec![b"MGET".to_vec()];
    for idx in 0..20_u32 {
      mset_args.push(format!("p:mk:{idx:02}").into_bytes());
      mset_args.push(format!("v1:{idx:02}").into_bytes());
      mget_args.push(format!("p:mk:{idx:02}").into_bytes());
    }
    // Overwrite two keys later in the same MSET call.
    mset_args.push(b"p:mk:00".to_vec());
    mset_args.push(b"v2:00".to_vec());
    mset_args.push(b"p:mk:19".to_vec());
    mset_args.push(b"v2:19".to_vec());
    mget_args.push(b"p:missing".to_vec());

    // Seed expired key and non-string key.
    check(
      &store,
      &mut cs,
      &[b"SET", b"p:mexp", b"gone", b"PXAT", b"1"],
      OK,
    )
    .await?;
    check(
      &store,
      &mut cs,
      &[b"HSET", b"p:mhash", b"f", b"v"],
      b":1\r\n",
    )
    .await?;
    mget_args.push(b"p:mexp".to_vec());
    mget_args.push(b"p:mhash".to_vec());

    store.reset();
    let mset_refs: Vec<&[u8]> = mset_args.iter().map(Vec::as_slice).collect();
    check(&store, &mut cs, &mset_refs, OK).await?;
    assert_eq!(store.begins.get(), 0);

    let mget_refs: Vec<&[u8]> = mget_args.iter().map(Vec::as_slice).collect();
    let got = run(&store, &mut cs, &mget_refs).await?;
    assert_eq!(store.begins.get(), 0);
    assert_eq!(store.batch_get_fasts.get(), 1);

    let mut expected = format!("*{}\r\n", mget_refs.len() - 1).into_bytes();
    for idx in 0..20_u32 {
      let val = if idx == 0 {
        "v2:00".to_owned()
      } else if idx == 19 {
        "v2:19".to_owned()
      } else {
        format!("v1:{idx:02}")
      };
      expected.extend_from_slice(format!("${}\r\n{val}\r\n", val.len()).as_bytes());
    }
    expected.extend_from_slice(b"$-1\r\n$-1\r\n$-1\r\n");
    assert_eq!(got, expected);

    // Small <=8 duplicate dedup path in MSET.
    store.reset();
    check(
      &store,
      &mut cs,
      &[b"MSET", b"p:d1", b"old", b"p:d1", b"new", b"p:d2", b"x"],
      OK,
    )
    .await?;
    check(
      &store,
      &mut cs,
      &[b"MGET", b"p:d1", b"p:d2"],
      b"*2\r\n$3\r\nnew\r\n$1\r\nx\r\n",
    )
    .await?;
    assert_eq!(store.begins.get(), 0);
    TestResult::Ok(())
  })
}

#[test]
fn lpush_rpush_lpop_rpop_inline_pack_watch_expiry_and_outline_fallback() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = CountingKv::new();
    for version in [RespVersion::Resp2, RespVersion::Resp3] {
      let org = if version == RespVersion::Resp2 {
        30
      } else {
        31
      };
      let mut cs = ClientSess::new(org, version);
      let mut other = ClientSess::new(org, version);
      store.reset();

      // Absent pops respect RESP2 vs RESP3 NullArray.
      check(&store, &mut cs, &[b"LPOP", b"p:absent"], b"$-1\r\n").await?;
      let null_arr = if version == RespVersion::Resp2 {
        b"*-1\r\n".as_slice()
      } else {
        b"_\r\n".as_slice()
      };
      check(&store, &mut cs, &[b"RPOP", b"p:absent", b"2"], null_arr).await?;

      // LPUSH & RPUSH & LPOP & RPOP on inline lists decode zero chunk rows (1 txn begin + 1 get).
      store.reset();
      check(
        &store,
        &mut cs,
        &[b"LPUSH", b"p:lst", b"a", b"b"],
        b":2\r\n",
      )
      .await?;
      assert_eq!(store.begins.get(), 1);
      store.reset();
      check(
        &store,
        &mut cs,
        &[b"RPUSH", b"p:lst", b"c", b"d"],
        b":4\r\n",
      )
      .await?;
      assert_eq!(store.begins.get(), 1);
      check(&store, &mut cs, &[b"LPOP", b"p:lst", b"0"], b"*0\r\n").await?;
      check(&store, &mut cs, &[b"LPOP", b"p:lst"], b"$1\r\nb\r\n").await?;
      check(
        &store,
        &mut cs,
        &[b"RPOP", b"p:lst", b"2"],
        b"*2\r\n$1\r\nd\r\n$1\r\nc\r\n",
      )
      .await?;
      check(&store, &mut cs, &[b"RPOP", b"p:lst"], b"$1\r\na\r\n").await?;
      check(&store, &mut cs, &[b"EXISTS", b"p:lst"], b":0\r\n").await?;

      // WRONGTYPE rejection works cleanly.
      check(&store, &mut cs, &[b"SET", b"p:str", b"1"], OK).await?;
      check(
        &store,
        &mut cs,
        &[b"LPUSH", b"p:str", b"x"],
        b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
      )
      .await?;
      check(
        &store,
        &mut cs,
        &[b"RPOP", b"p:str"],
        b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
      )
      .await?;

      // Emptying a list with TTL cleans its expiry index cleanly.
      let future_ms = (now_ms() + 100).to_string();
      check(&store, &mut cs, &[b"LPUSH", b"p:lexp", b"v"], b":1\r\n").await?;
      check(
        &store,
        &mut cs,
        &[b"PEXPIREAT", b"p:lexp", future_ms.as_bytes()],
        b":1\r\n",
      )
      .await?;
      check(&store, &mut cs, &[b"RPOP", b"p:lexp"], b"$1\r\nv\r\n").await?;
      let head = ValkeyDbHead::new(OrgId::new(org), 1, VALKEY_SPACE_IDENTITY, 0);
      let reclaim =
        reclaim_db_expired(&store, head, now_ms() + 5_000, ExpireReclaimCfg::default()).await?;
      assert_eq!(reclaim.deleted_entities, 0);
      assert_eq!(reclaim.stale_index, 0);

      // WATCH trips when LPUSH / RPOP mutates a watched list key.
      check(
        &store,
        &mut cs,
        &[b"RPUSH", b"p:wlst", b"1", b"2"],
        b":2\r\n",
      )
      .await?;
      check(&store, &mut other, &[b"WATCH", b"p:wlst"], OK).await?;
      check(&store, &mut other, &[b"MULTI"], OK).await?;
      check(
        &store,
        &mut other,
        &[b"SET", b"p:guard", b"bad"],
        b"+QUEUED\r\n",
      )
      .await?;
      check(&store, &mut cs, &[b"RPOP", b"p:wlst"], b"$1\r\n2\r\n").await?;
      check(&store, &mut other, &[b"EXEC"], null_arr).await?;
      check(&store, &mut cs, &[b"GET", b"p:guard"], b"$-1\r\n").await?;

      // Pushing >32 items promotes seamlessly into outline chunks.
      let mut push_33: Vec<Vec<u8>> = vec![b"RPUSH".to_vec(), b"p:biglist".to_vec()];
      for i in 0..33_u32 {
        push_33.push(format!("e{i}").into_bytes());
      }
      let push_refs: Vec<&[u8]> = push_33.iter().map(Vec::as_slice).collect();
      store.reset();
      check(&store, &mut cs, &push_refs, b":33\r\n").await?;
      assert_eq!(store.begins.get(), 1);
      check(&store, &mut cs, &[b"LPOP", b"p:biglist"], b"$2\r\ne0\r\n").await?;
      check(&store, &mut cs, &[b"RPOP", b"p:biglist"], b"$3\r\ne32\r\n").await?;
      assert_eq!(store.begins.get(), 3);
    }
    TestResult::Ok(())
  })
}
