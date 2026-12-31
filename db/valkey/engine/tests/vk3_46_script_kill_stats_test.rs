//! Integration tests for `VK3_46`: `SCRIPT KILL`, `FUNCTION KILL`,
//! `FUNCTION HELP`, and resource-scoped `FUNCTION STATS`.

use core::{
  cell::Cell,
  future::Future,
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
};
use std::{error::Error, rc::Rc};

use anydb_base::{DatabaseId, OrgId, UserId};
use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy, ScanStatus,
  ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch, HlcTs};
use anydb_usage::channel_pair;
use anydb_valkey_engine::{Access, Meter, Session};
use anydb_valkey_lua::ScriptStore;
use anydb_valkey_proto::RespVersion;
use hio::MockRuntime;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn Error>>;
type BulkList = Vec<Vec<u8>>;

const NOT_BUSY_ERR: &[u8] = b"-NOTBUSY No scripts in execution right now.\r\n";
const UNKILLABLE_ERR: &[u8] = b"-UNKILLABLE Sorry the script already executed write commands against the dataset. You can either wait the script termination or kill the server in a hard way using the SHUTDOWN NOSAVE command.\r\n";
const CANCELED_ERR: &[u8] = b"-ERR operation canceled\r\n";
const SYNTAX_ERR: &[u8] = b"-ERR syntax error\r\n";
const NOPERM_SCRIPT_ERR: &[u8] = b"-NOPERM script access denied\r\n";

const LIB_ALPHA_SRC: &[u8] = b"#!lua name=alpha\n\
  redis.register_function{function_name='ro_wait', callback=function() redis.call('GET', 'p:wait') return 'ro_done' end, flags={'no-writes'}}\n\
  redis.register_function('rw_wait', function() redis.call('SET', 'p:written', '1') redis.call('GET', 'p:wait') return 'rw_done' end)\n";

const LIB_BETA_SRC: &[u8] = b"#!lua name=beta\n\
  redis.register_function{function_name='ping_fn', callback=function() return 'pong' end, flags={'no-writes'}}\n";

/// Future that yields until the shared gate flips to `true`.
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

/// Wrapper store that pauses `KvTxn::get` while `gate` is closed.
struct GatedStore {
  inner: MemKvStore,
  gate: Rc<Cell<bool>>,
}

impl GatedStore {
  fn new(gate: Rc<Cell<bool>>) -> Self {
    Self {
      inner: MemKvStore::new(),
      gate,
    }
  }
}

struct GatedTxn {
  inner: MemKvTxn,
  gate: Rc<Cell<bool>>,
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
    })
  }
}

impl KvTxn for GatedTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    if key.ends_with(b"p:wait") {
      Gate(Rc::clone(&self.gate)).await;
    }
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
    self.inner.put(key, value)
  }

  fn put_cond(&mut self, key: Vec<u8>, value: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.put_cond(key, value, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.delete_cond(key, cond)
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

fn session(org: u64, resource: u64, version: RespVersion, write: bool, script: bool) -> Session {
  Session {
    org: OrgId::new(org),
    resource: DatabaseId::new(resource),
    user: UserId::new(1),
    generation: resource,
    db: 0,
    access: Access {
      prefix: b"p:".to_vec(),
      read: true,
      write,
      script,
      replica: false,
    },
    scripts: ScriptStore::new(),
    version,
  }
}

fn resp_cmd(part_li: &[&[u8]]) -> Vec<u8> {
  let mut out = format!("*{}\r\n", part_li.len()).into_bytes();
  for part in part_li {
    out.extend_from_slice(format!("${}\r\n", part.len()).as_bytes());
    out.extend_from_slice(part);
    out.extend_from_slice(b"\r\n");
  }
  out
}

fn bulk_frame(raw: &[u8]) -> Vec<u8> {
  let mut out = format!("${}\r\n", raw.len()).into_bytes();
  out.extend_from_slice(raw);
  out.extend_from_slice(b"\r\n");
  out
}

async fn run<K: KvStore>(
  store: &K,
  sess: &mut Session,
  raw: &[u8],
) -> Result<Vec<u8>, Box<dyn Error>> {
  let (tx, _rx) = channel_pair(1);
  let meter = Meter::new(tx.sink());
  let mut out = LocalBufMut::new();
  let abort = AbortSource::new();
  let used = sess
    .pipeline(store, &meter, raw, &mut out, &abort.token())
    .await?;
  if used != raw.len() {
    return Err("pipeline did not consume full request".into());
  }
  Ok(out.as_slice().to_vec())
}

fn take_crlf<'a>(raw: &'a [u8], at: &mut usize) -> Result<&'a [u8], Box<dyn Error>> {
  let rest = raw.get(*at..).ok_or("truncated RESP frame")?;
  let end = rest
    .windows(2)
    .position(|pair| pair == b"\r\n")
    .ok_or("missing CRLF in RESP frame")?;
  let line = &rest[..end];
  *at += end + 2;
  Ok(line)
}

fn decode_bulk_array(raw: &[u8]) -> Result<BulkList, Box<dyn Error>> {
  let mut at = 0;
  let head = take_crlf(raw, &mut at)?;
  let count_raw = head.strip_prefix(b"*").ok_or("expected RESP array")?;
  let count: usize = str::from_utf8(count_raw)?.parse()?;
  let mut items = Vec::with_capacity(count);
  for _ in 0..count {
    let len_head = take_crlf(raw, &mut at)?;
    let len_raw = len_head.strip_prefix(b"$").ok_or("expected bulk string")?;
    let len: usize = str::from_utf8(len_raw)?.parse()?;
    let end = at.checked_add(len).ok_or("bulk length overflow")?;
    let body = raw.get(at..end).ok_or("truncated bulk payload")?;
    if raw.get(end..end + 2) != Some(b"\r\n") {
      return Err("missing trailing CRLF after bulk payload".into());
    }
    items.push(body.to_vec());
    at = end + 2;
  }
  if at != raw.len() {
    return Err("unexpected trailing bytes after RESP array".into());
  }
  Ok(items)
}

fn contains_bytes(haystack: &[u8], needle: &[u8]) -> bool {
  haystack.windows(needle.len()).any(|win| win == needle)
}

fn idle_stats_frame(version: RespVersion, libraries: usize, functions: usize) -> Vec<u8> {
  let (root_head, null_frame, engines_head, lua_head) = match version {
    RespVersion::Resp2 => ("*4\r\n", "$-1\r\n", "*2\r\n", "*4\r\n"),
    RespVersion::Resp3 => ("%2\r\n", "_\r\n", "%1\r\n", "%2\r\n"),
  };
  format!(
    "{root_head}$14\r\nrunning_script\r\n{null_frame}$7\r\nengines\r\n{engines_head}$3\r\nLUA\r\n{lua_head}$15\r\nlibraries_count\r\n:{libraries}\r\n$15\r\nfunctions_count\r\n:{functions}\r\n"
  )
  .into_bytes()
}

fn assert_active_stats(raw: &[u8], version: RespVersion, cmd: &[u8], name: &[u8]) {
  let root_head = match version {
    RespVersion::Resp2 => b"*4\r\n",
    RespVersion::Resp3 => b"%2\r\n",
  };
  assert!(raw.starts_with(root_head), "unexpected stats header");
  assert!(contains_bytes(raw, b"$14\r\nrunning_script\r\n"));
  assert!(contains_bytes(raw, b"$4\r\nname\r\n"));
  assert!(contains_bytes(raw, &bulk_frame(name)));
  assert!(contains_bytes(raw, b"$7\r\ncommand\r\n"));
  assert!(contains_bytes(raw, &bulk_frame(cmd)));
  assert!(contains_bytes(raw, b"$11\r\nduration_ms\r\n:"));
  assert!(contains_bytes(raw, b"$7\r\nengines\r\n"));
  assert!(contains_bytes(raw, b"$3\r\nLUA\r\n"));
}

#[test]
fn vk3_46_idle_errors_help_and_permissions() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut sess = session(46, 4601, RespVersion::Resp2, true, true);
    let mut resp3 = session(46, 4601, RespVersion::Resp3, true, true);
    let mut no_script = session(46, 4601, RespVersion::Resp2, true, false);

    assert_eq!(
      run(&store, &mut sess, &resp_cmd(&[b"SCRIPT", b"KILL"])).await?,
      NOT_BUSY_ERR
    );
    assert_eq!(
      run(&store, &mut sess, &resp_cmd(&[b"FUNCTION", b"KILL"])).await?,
      NOT_BUSY_ERR
    );
    assert_eq!(
      run(&store, &mut sess, &resp_cmd(&[b"FUNCTION", b"STATS"])).await?,
      idle_stats_frame(RespVersion::Resp2, 0, 0)
    );
    assert_eq!(
      run(&store, &mut resp3, &resp_cmd(&[b"FUNCTION", b"STATS"])).await?,
      idle_stats_frame(RespVersion::Resp3, 0, 0)
    );

    // Invalid arity fails with syntax error.
    for bad in [
      &[b"SCRIPT".as_slice(), b"KILL", b"extra"][..],
      &[b"FUNCTION".as_slice(), b"KILL", b"extra"][..],
      &[b"FUNCTION".as_slice(), b"HELP", b"extra"][..],
      &[b"FUNCTION".as_slice(), b"STATS", b"extra"][..],
    ] {
      assert_eq!(
        run(&store, &mut sess, &resp_cmd(bad)).await?,
        SYNTAX_ERR,
        "{bad:?}"
      );
    }

    // Sessions without script grant are denied.
    for denied in [
      &[b"SCRIPT".as_slice(), b"KILL"][..],
      &[b"FUNCTION".as_slice(), b"KILL"][..],
      &[b"FUNCTION".as_slice(), b"HELP"][..],
      &[b"FUNCTION".as_slice(), b"STATS"][..],
    ] {
      assert_eq!(
        run(&store, &mut no_script, &resp_cmd(denied)).await?,
        NOPERM_SCRIPT_ERR,
        "{denied:?}"
      );
    }

    // FUNCTION HELP matches implemented subcommands in capability table order.
    let help_raw = run(&store, &mut sess, &resp_cmd(&[b"FUNCTION", b"HELP"])).await?;
    let lines = decode_bulk_array(&help_raw)?;
    assert!(!lines.is_empty());
    assert!(lines.iter().all(|line| !line.is_empty()));
    for sub in [
      b"DELETE".as_slice(),
      b"FLUSH",
      b"HELP",
      b"KILL",
      b"LIST",
      b"LOAD",
      b"STATS",
    ] {
      assert!(
        lines.iter().any(|line| contains_bytes(line, sub)),
        "missing FUNCTION HELP entry for {}",
        str::from_utf8(sub)?
      );
    }
    TestResult::Ok(())
  })
}

#[test]
fn vk3_46_ro_script_cancel_isolation_and_clean_next_call() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let gate = Rc::new(Cell::new(false));
    let store = GatedStore::new(Rc::clone(&gate));
    let mut owner = session(46, 4611, RespVersion::Resp2, true, true);
    let mut ro_peer = session(46, 4611, RespVersion::Resp2, false, true);
    let mut other_db = session(46, 4612, RespVersion::Resp2, true, true);
    let mut other_org = session(47, 4611, RespVersion::Resp2, true, true);

    assert_eq!(
      run(
        &store,
        &mut owner,
        &resp_cmd(&[b"FUNCTION", b"LOAD", LIB_ALPHA_SRC]),
      )
      .await?,
      bulk_frame(b"alpha")
    );
    assert_eq!(
      run(
        &store,
        &mut owner,
        &resp_cmd(&[b"FUNCTION", b"LOAD", LIB_BETA_SRC]),
      )
      .await?,
      bulk_frame(b"beta")
    );
    assert_eq!(
      run(&store, &mut ro_peer, &resp_cmd(&[b"FUNCTION", b"STATS"])).await?,
      idle_stats_frame(RespVersion::Resp2, 2, 3)
    );
    assert_eq!(
      run(&store, &mut other_db, &resp_cmd(&[b"FUNCTION", b"STATS"])).await?,
      idle_stats_frame(RespVersion::Resp2, 0, 0)
    );

    let script_src = b"redis.call('GET', 'p:wait') return 'script_done'";
    let script_sha = ScriptStore::sha1hex(script_src);
    let parent = AbortSource::new();
    let parent_token = parent.token();
    let (tx, _rx) = channel_pair(1);
    let meter = Meter::new(tx.sink());
    let req = resp_cmd(&[b"EVAL", script_src, b"1", b"p:wait"]);
    let mut out = LocalBufMut::new();

    {
      let mut fut = pin!(owner.pipeline(&store, &meter, &req, &mut out, &parent_token));
      let waker = Waker::noop();
      let mut cx = Context::from_waker(waker);
      assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));

      assert_eq!(ro_peer.scripts.active_call_count(), 1);
      assert_eq!(other_db.scripts.active_call_count(), 0);
      assert_eq!(other_org.scripts.active_call_count(), 0);
      let stats = run(&store, &mut ro_peer, &resp_cmd(&[b"FUNCTION", b"STATS"])).await?;
      assert_active_stats(&stats, RespVersion::Resp2, b"EVALSHA", &script_sha);

      // Cross-resource isolation: other db and org see idle and cannot cancel.
      assert_eq!(
        run(&store, &mut other_db, &resp_cmd(&[b"SCRIPT", b"KILL"])).await?,
        NOT_BUSY_ERR
      );
      assert_eq!(
        run(&store, &mut other_org, &resp_cmd(&[b"SCRIPT", b"KILL"])).await?,
        NOT_BUSY_ERR
      );
      assert_eq!(
        run(&store, &mut other_db, &resp_cmd(&[b"FUNCTION", b"STATS"])).await?,
        idle_stats_frame(RespVersion::Resp2, 0, 0)
      );

      // Wrong-kind kill reports NOTBUSY.
      assert_eq!(
        run(&store, &mut ro_peer, &resp_cmd(&[b"FUNCTION", b"KILL"])).await?,
        NOT_BUSY_ERR
      );

      // Read-only script session on the same resource can kill read-only script.
      assert_eq!(
        run(&store, &mut ro_peer, &resp_cmd(&[b"SCRIPT", b"KILL"])).await?,
        b"+OK\r\n"
      );
      assert_eq!(
        run(&store, &mut ro_peer, &resp_cmd(&[b"SCRIPT", b"KILL"])).await?,
        NOT_BUSY_ERR
      );

      gate.set(true);
      let Poll::Ready(res) = fut.as_mut().poll(&mut cx) else {
        return Err("killed EVAL did not finish after gate opened".into());
      };
      assert_eq!(res?, req.len());
    }

    assert_eq!(out.as_slice(), CANCELED_ERR);
    assert!(!parent.is_aborted());
    assert_eq!(owner.scripts.active_call_count(), 0);
    assert_eq!(
      run(&store, &mut owner, &resp_cmd(&[b"SCRIPT", b"KILL"])).await?,
      NOT_BUSY_ERR
    );
    assert_eq!(
      run(&store, &mut owner, &resp_cmd(&[b"FUNCTION", b"STATS"])).await?,
      idle_stats_frame(RespVersion::Resp2, 2, 3)
    );

    // Next call must not be poisoned by the previous cancellation.
    assert_eq!(
      run(
        &store,
        &mut owner,
        &resp_cmd(&[b"EVAL", b"return 'next_ok'", b"0"]),
      )
      .await?,
      bulk_frame(b"next_ok")
    );
    assert_eq!(owner.scripts.active_call_count(), 0);

    // Deleting a library updates engine counts on the same resource only.
    assert_eq!(
      run(
        &store,
        &mut owner,
        &resp_cmd(&[b"FUNCTION", b"DELETE", b"beta"]),
      )
      .await?,
      b"+OK\r\n"
    );
    assert_eq!(
      run(&store, &mut ro_peer, &resp_cmd(&[b"FUNCTION", b"STATS"])).await?,
      idle_stats_frame(RespVersion::Resp2, 1, 2)
    );
    TestResult::Ok(())
  })
}

#[test]
fn vk3_46_ro_fcall_cancel_and_stats_resp3() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let gate = Rc::new(Cell::new(false));
    let store = GatedStore::new(Rc::clone(&gate));
    let mut owner = session(46, 4621, RespVersion::Resp3, true, true);
    let mut peer = session(46, 4621, RespVersion::Resp3, false, true);

    assert_eq!(
      run(
        &store,
        &mut owner,
        &resp_cmd(&[b"FUNCTION", b"LOAD", LIB_ALPHA_SRC]),
      )
      .await?,
      bulk_frame(b"alpha")
    );

    let parent = AbortSource::new();
    let parent_token = parent.token();
    let (tx, _rx) = channel_pair(1);
    let meter = Meter::new(tx.sink());
    let req = resp_cmd(&[b"FCALL_RO", b"ro_wait", b"1", b"p:wait"]);
    let mut out = LocalBufMut::new();

    {
      let mut fut = pin!(owner.pipeline(&store, &meter, &req, &mut out, &parent_token));
      let waker = Waker::noop();
      let mut cx = Context::from_waker(waker);
      assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));

      let stats = run(&store, &mut peer, &resp_cmd(&[b"FUNCTION", b"STATS"])).await?;
      assert_active_stats(&stats, RespVersion::Resp3, b"FCALL", b"ro_wait");

      assert_eq!(
        run(&store, &mut peer, &resp_cmd(&[b"SCRIPT", b"KILL"])).await?,
        NOT_BUSY_ERR
      );
      assert_eq!(
        run(&store, &mut peer, &resp_cmd(&[b"FUNCTION", b"KILL"])).await?,
        b"+OK\r\n"
      );
      assert_eq!(
        run(&store, &mut peer, &resp_cmd(&[b"FUNCTION", b"KILL"])).await?,
        NOT_BUSY_ERR
      );

      gate.set(true);
      let Poll::Ready(res) = fut.as_mut().poll(&mut cx) else {
        return Err("killed FCALL_RO did not finish after gate opened".into());
      };
      assert_eq!(res?, req.len());
    }

    assert_eq!(out.as_slice(), CANCELED_ERR);
    assert!(!parent.is_aborted());
    assert_eq!(owner.scripts.active_call_count(), 0);
    assert_eq!(
      run(&store, &mut peer, &resp_cmd(&[b"FUNCTION", b"KILL"])).await?,
      NOT_BUSY_ERR
    );

    // Subsequent FCALL completes normally.
    assert_eq!(
      run(
        &store,
        &mut owner,
        &resp_cmd(&[b"FCALL_RO", b"ro_wait", b"1", b"p:wait"]),
      )
      .await?,
      bulk_frame(b"ro_done")
    );
    assert_eq!(owner.scripts.active_call_count(), 0);
    TestResult::Ok(())
  })
}

#[test]
fn vk3_46_wrote_script_and_function_are_unkillable() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let gate = Rc::new(Cell::new(false));
    let store = GatedStore::new(Rc::clone(&gate));
    let mut owner = session(46, 4631, RespVersion::Resp2, true, true);
    let mut peer = session(46, 4631, RespVersion::Resp2, true, true);

    assert_eq!(
      run(
        &store,
        &mut owner,
        &resp_cmd(&[b"FUNCTION", b"LOAD", LIB_ALPHA_SRC]),
      )
      .await?,
      bulk_frame(b"alpha")
    );

    // 1. EVAL that wrote before waiting rejects SCRIPT KILL and commits cleanly.
    let rw_script = b"redis.call('SET', 'p:k', 'v1') redis.call('GET', 'p:wait') return 'wrote_ok'";
    let parent = AbortSource::new();
    let parent_tok = parent.token();
    let (tx, _rx) = channel_pair(1);
    let meter = Meter::new(tx.sink());
    let req = resp_cmd(&[b"EVAL", rw_script, b"2", b"p:k", b"p:wait"]);
    let mut out = LocalBufMut::new();

    {
      let mut fut = pin!(owner.pipeline(&store, &meter, &req, &mut out, &parent_tok));
      let waker = Waker::noop();
      let mut cx = Context::from_waker(waker);
      assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
      assert_eq!(
        run(&store, &mut peer, &resp_cmd(&[b"SCRIPT", b"KILL"])).await?,
        UNKILLABLE_ERR
      );
      gate.set(true);
      let Poll::Ready(res) = fut.as_mut().poll(&mut cx) else {
        return Err("rw EVAL did not complete".into());
      };
      assert_eq!(res?, req.len());
    }
    assert_eq!(out.as_slice(), bulk_frame(b"wrote_ok"));
    assert_eq!(owner.scripts.active_call_count(), 0);
    assert_eq!(
      run(&store, &mut peer, &resp_cmd(&[b"GET", b"p:k"])).await?,
      bulk_frame(b"v1")
    );
    assert_eq!(
      run(&store, &mut peer, &resp_cmd(&[b"SCRIPT", b"KILL"])).await?,
      NOT_BUSY_ERR
    );

    // 2. FCALL that wrote before waiting rejects FUNCTION KILL and commits cleanly.
    gate.set(false);
    let req_fn = resp_cmd(&[b"FCALL", b"rw_wait", b"2", b"p:written", b"p:wait"]);
    let mut out_fn = LocalBufMut::new();

    {
      let mut fut = pin!(owner.pipeline(&store, &meter, &req_fn, &mut out_fn, &parent_tok));
      let waker = Waker::noop();
      let mut cx = Context::from_waker(waker);
      assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
      assert_eq!(
        run(&store, &mut peer, &resp_cmd(&[b"FUNCTION", b"KILL"])).await?,
        UNKILLABLE_ERR
      );
      gate.set(true);
      let Poll::Ready(res) = fut.as_mut().poll(&mut cx) else {
        return Err("rw FCALL did not complete".into());
      };
      assert_eq!(res?, req_fn.len());
    }
    assert_eq!(out_fn.as_slice(), bulk_frame(b"rw_done"));
    assert_eq!(owner.scripts.active_call_count(), 0);
    assert_eq!(
      run(&store, &mut peer, &resp_cmd(&[b"GET", b"p:written"])).await?,
      bulk_frame(b"1")
    );
    assert_eq!(
      run(&store, &mut peer, &resp_cmd(&[b"FUNCTION", b"KILL"])).await?,
      NOT_BUSY_ERR
    );

    // 3. Denied write inside pcall does not mark the call unkillable.
    gate.set(false);
    let mut ro_owner = session(46, 4631, RespVersion::Resp2, false, true);
    let denied_script =
      b"redis.pcall('SET', 'p:nope', '1') redis.call('GET', 'p:wait') return 'nope'";
    let req_denied = resp_cmd(&[b"EVAL", denied_script, b"2", b"p:nope", b"p:wait"]);
    let mut out_denied = LocalBufMut::new();

    {
      let mut fut =
        pin!(ro_owner.pipeline(&store, &meter, &req_denied, &mut out_denied, &parent_tok,));
      let waker = Waker::noop();
      let mut cx = Context::from_waker(waker);
      assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
      assert_eq!(
        run(&store, &mut peer, &resp_cmd(&[b"SCRIPT", b"KILL"])).await?,
        b"+OK\r\n"
      );
      gate.set(true);
      let Poll::Ready(res) = fut.as_mut().poll(&mut cx) else {
        return Err("denied-write EVAL did not finish".into());
      };
      assert_eq!(res?, req_denied.len());
    }
    assert_eq!(out_denied.as_slice(), CANCELED_ERR);
    assert_eq!(ro_owner.scripts.active_call_count(), 0);
    TestResult::Ok(())
  })
}
