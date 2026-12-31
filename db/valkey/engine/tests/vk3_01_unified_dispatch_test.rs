//! Integration tests for `VK3_01`: unified static capability table,
//! three-entry permission enforcement, zero-txn rejection before `Batch::begin`,
//! and shared `GET` / script read semantics.

use core::{cell::Cell, mem::size_of};
use std::{error::Error, rc::Rc};

use anydb_base::{DatabaseId, OrgId, UserId};
use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy, ScanStatus,
  ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch, HlcTs};
use anydb_usage::channel_pair;
use anydb_valkey_engine::{
  Access, Meter, Session,
  cmd::{CmdId, Entry, ResolveErr, ResolvedCmd, commands, is_control_cmd, resolve},
  replica::{Checkpoint, Receiver},
};
use anydb_valkey_lua::ScriptStore;
use anydb_valkey_proto::RespVersion;
use anydb_valkey_repl::{ReplPos, ReplicaAction as Action, ReplicaApply, ReplicaWrite};
use hio::MockRuntime;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;
use ihash::{HashSet, HashSetExt};

type TestResult = Result<(), Box<dyn Error>>;

const UNSUPPORTED_ERR: &[u8] = b"-ERR unsupported command\r\n";
const SYNTAX_ERR: &[u8] = b"-ERR syntax error\r\n";

/// Single-core [`MemKvStore`] wrapper counting `begin`, point reads, and mutations.
#[derive(Clone)]
struct CountingKv {
  inner: MemKvStore,
  begins: Rc<Cell<usize>>,
  gets: Rc<Cell<usize>>,
  writes: Rc<Cell<usize>>,
}

impl CountingKv {
  fn new() -> Self {
    Self {
      inner: MemKvStore::new(),
      begins: Rc::new(Cell::new(0)),
      gets: Rc::new(Cell::new(0)),
      writes: Rc::new(Cell::new(0)),
    }
  }

  fn reset(&self) {
    self.begins.set(0);
    self.gets.set(0);
    self.writes.set(0);
  }

  fn counts(&self) -> (usize, usize, usize) {
    (self.begins.get(), self.gets.get(), self.writes.get())
  }
}

struct CountingTxn {
  inner: MemKvTxn,
  writes: Rc<Cell<usize>>,
}

impl KvTxn for CountingTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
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

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.writes.set(self.writes.get() + 1);
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.writes.set(self.writes.get() + 1);
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.writes.set(self.writes.get() + 1);
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.writes.set(self.writes.get() + 1);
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

impl KvStore for CountingKv {
  type Txn = CountingTxn;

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
    Ok(CountingTxn {
      inner: self.inner.begin(deadline).await?,
      writes: Rc::clone(&self.writes),
    })
  }
}

fn session(org: u64, resource: u64) -> Session {
  Session {
    org: OrgId::new(org),
    resource: DatabaseId::new(resource),
    user: UserId::new(1),
    generation: resource,
    db: 0,
    access: Access {
      prefix: b"p:".to_vec(),
      read: true,
      write: true,
      script: true,
      replica: false,
    },
    scripts: ScriptStore::new(),
    version: RespVersion::Resp2,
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

async fn run(
  store: &CountingKv,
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
    return Err("pipeline did not consume complete frame".into());
  }
  Ok(out.as_slice().to_vec())
}

fn write_action(offset: u64, arg_li: &[&[u8]]) -> Action {
  Action::Write(ReplicaWrite {
    offset: Some(offset),
    arg_li: arg_li.iter().map(|part| part.to_vec()).collect(),
  })
}

#[test]
fn static_command_table_is_sorted_unique_and_aligned_with_proto() {
  let mut prev: Option<&[u8]> = None;
  let mut seen_names = HashSet::new();
  let mut seen_ids = HashSet::new();
  for desc in commands() {
    if let Some(last) = prev {
      assert!(
        last < desc.name,
        "table out of order: {:?} >= {:?}",
        last,
        desc.name
      );
    }
    prev = Some(desc.name);
    assert!(
      seen_names.insert(desc.name),
      "duplicate name: {:?}",
      desc.name
    );
    assert!(seen_ids.insert(desc.id), "duplicate id: {:?}", desc.id);
    assert!(
      desc.spec().is_some(),
      "missing proto CommandSpec for {:?}",
      desc.name
    );
    assert_eq!(desc.sub().is_some(), desc.name.contains(&b'|'));
  }
  assert_eq!(commands().len(), 249);
  // Resolved descriptor stays two borrowed static pointers (zero heap allocation).
  assert_eq!(size_of::<ResolvedCmd>(), 2 * size_of::<usize>());
  assert_eq!(size_of::<CmdId>(), 1);
}

#[test]
fn resolve_enforces_all_three_entries_case_and_arity() -> TestResult {
  assert!(is_control_cmd(b"AUTH"));
  assert!(is_control_cmd(b"hello"));
  assert!(!is_control_cmd(b"PING"));

  // Case-insensitive lookup across regular commands and subcommands.
  assert_eq!(
    resolve(Entry::Session, b"gEt", None, 1)
      .map_err(|e| format!("{e:?}"))?
      .desc
      .id,
    CmdId::Get
  );
  assert_eq!(
    resolve(Entry::Session, b"script", Some(b"load"), 2)
      .map_err(|e| format!("{e:?}"))?
      .desc
      .id,
    CmdId::ScriptLoad
  );
  assert_eq!(
    resolve(Entry::Session, b"Function", Some(b"List"), 1)
      .map_err(|e| format!("{e:?}"))?
      .desc
      .id,
    CmdId::FunctionList
  );

  // Direct `CONTAINER|SUB` wire tokens must not resolve as single commands.
  assert_eq!(
    resolve(Entry::Session, b"SCRIPT|LOAD", None, 1),
    Err(ResolveErr::Unsupported)
  );
  assert_eq!(
    resolve(Entry::Session, b"FUNCTION|LIST", None, 0),
    Err(ResolveErr::Unsupported)
  );

  // Missing or unknown subcommands reject on Session with Syntax, elsewhere with NotAllowed.
  for container in [b"SCRIPT".as_slice(), b"FUNCTION"] {
    assert_eq!(
      resolve(Entry::Session, container, None, 0),
      Err(ResolveErr::Syntax)
    );
    assert_eq!(
      resolve(Entry::Session, container, Some(b"BOGUS"), 1),
      Err(ResolveErr::Syntax)
    );
    assert_eq!(
      resolve(Entry::Script, container, Some(b"LIST"), 1),
      Err(ResolveErr::NotAllowed)
    );
    assert_eq!(
      resolve(Entry::Replica, container, Some(b"LOAD"), 2),
      Err(ResolveErr::NotAllowed)
    );
  }

  // PING enforces the engine ceiling of 1 argument and is Session-only.
  assert_eq!(
    resolve(Entry::Session, b"PING", None, 0)
      .map_err(|e| format!("{e:?}"))?
      .desc
      .id,
    CmdId::Ping
  );
  assert_eq!(
    resolve(Entry::Session, b"PING", None, 1)
      .map_err(|e| format!("{e:?}"))?
      .desc
      .id,
    CmdId::Ping
  );
  assert_eq!(
    resolve(Entry::Session, b"PING", None, 2),
    Err(ResolveErr::Unsupported)
  );
  assert_eq!(
    resolve(Entry::Script, b"PING", None, 0),
    Err(ResolveErr::NotAllowed)
  );
  assert_eq!(
    resolve(Entry::Replica, b"PING", None, 0),
    Err(ResolveErr::NotAllowed)
  );

  // SELECT is Session + Replica only.
  assert_eq!(
    resolve(Entry::Replica, b"SELECT", None, 1)
      .map_err(|e| format!("{e:?}"))?
      .desc
      .id,
    CmdId::Select
  );
  assert_eq!(
    resolve(Entry::Script, b"SELECT", None, 1),
    Err(ResolveErr::NotAllowed)
  );

  // Replica allows write commands + SELECT only, rejecting reads and scripts.
  for (read_cmd, arg_cnt) in [
    (b"GET".as_slice(), 1),
    (b"HGET", 2),
    (b"LRANGE", 3),
    (b"SMEMBERS", 1),
    (b"ZRANGE", 3),
  ] {
    assert_eq!(
      resolve(Entry::Replica, read_cmd, None, arg_cnt),
      Err(ResolveErr::NotAllowed)
    );
    assert!(resolve(Entry::Script, read_cmd, None, arg_cnt).is_ok());
  }
  for write_cmd in [
    (b"SET".as_slice(), 2),
    (b"MSET", 2),
    (b"INCR", 1),
    (b"INCRBY", 2),
    (b"DECR", 1),
    (b"DEL", 1),
    (b"UNLINK", 1),
    (b"PEXPIREAT", 2),
    (b"PERSIST", 1),
    (b"HSET", 3),
    (b"HDEL", 2),
    (b"LPUSH", 2),
    (b"RPUSH", 2),
    (b"LPOP", 1),
    (b"RPOP", 1),
    (b"SADD", 2),
    (b"SREM", 2),
    (b"ZADD", 3),
    (b"ZREM", 2),
  ] {
    assert!(
      resolve(Entry::Replica, write_cmd.0, None, write_cmd.1).is_ok(),
      "replica should accept {:?}",
      write_cmd.0
    );
    assert!(
      resolve(Entry::Script, write_cmd.0, None, write_cmd.1).is_ok(),
      "script should accept {:?}",
      write_cmd.0
    );
  }
  for script_cmd in [
    b"EVAL".as_slice(),
    b"EVAL_RO",
    b"EVALSHA",
    b"EVALSHA_RO",
    b"FCALL",
    b"FCALL_RO",
  ] {
    assert_eq!(
      resolve(Entry::Script, script_cmd, None, 2),
      Err(ResolveErr::NotAllowed)
    );
    assert_eq!(
      resolve(Entry::Replica, script_cmd, None, 2),
      Err(ResolveErr::NotAllowed)
    );
  }

  Ok(())
}

#[test]
fn rejected_session_commands_start_zero_transactions_and_writes() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = CountingKv::new();
    let mut sess = session(1, 101);
    type RejectCase<'a> = (&'a [&'a [u8]], &'a [u8]);
    let cases: &[RejectCase<'_>] = &[
      (&[b"NOPE"], UNSUPPORTED_ERR),
      (&[b"CONFIG", b"GET", b"maxmemory"], UNSUPPORTED_ERR),
      (&[b"FLUSHALL"], UNSUPPORTED_ERR),
      (&[b"PING", b"a", b"b"], UNSUPPORTED_ERR),
      (&[b"SCRIPT|LOAD", b"return 1"], UNSUPPORTED_ERR),
      (&[b"GET"], SYNTAX_ERR),
      (&[b"GET", b"p:a", b"p:b"], SYNTAX_ERR),
      (&[b"SET", b"p:a"], SYNTAX_ERR),
      (&[b"HSET", b"p:h", b"f"], SYNTAX_ERR),
      (&[b"SCRIPT"], SYNTAX_ERR),
      (&[b"SCRIPT", b"BOGUS"], SYNTAX_ERR),
      (&[b"SCRIPT", b"SHOW"], SYNTAX_ERR),
      (&[b"SCRIPT", b"LOAD", b"a", b"b"], SYNTAX_ERR),
      (&[b"FUNCTION"], SYNTAX_ERR),
      (&[b"FUNCTION", b"BOGUS"], SYNTAX_ERR),
      (&[b"FUNCTION", b"DELETE"], SYNTAX_ERR),
      (&[b"FUNCTION", b"LOAD"], SYNTAX_ERR),
      (&[b"EVAL", b"return 1"], SYNTAX_ERR),
    ];
    for (parts, expected) in cases {
      store.reset();
      let reply = run(&store, &mut sess, &resp_cmd(parts)).await?;
      assert_eq!(reply, *expected, "cmd={parts:?}");
      assert_eq!(store.counts(), (0, 0, 0), "cmd={parts:?}");
    }

    // Valid GET uses direct point read without starting a transaction.
    assert_eq!(
      run(&store, &mut sess, &resp_cmd(&[b"SET", b"p:k", b"v"])).await?,
      b"+OK\r\n"
    );
    store.reset();
    assert_eq!(
      run(&store, &mut sess, &resp_cmd(&[b"GET", b"p:k"])).await?,
      b"$1\r\nv\r\n"
    );
    assert_eq!(store.counts(), (0, 1, 0));

    // Shared value validation rejects WRONGTYPE on direct GET too.
    assert_eq!(
      run(
        &store,
        &mut sess,
        &resp_cmd(&[b"HSET", b"p:h", b"f", b"val"]),
      )
      .await?,
      b":1\r\n"
    );
    store.reset();
    let wrongtype = run(&store, &mut sess, &resp_cmd(&[b"GET", b"p:h"])).await?;
    assert!(wrongtype.starts_with(b"-WRONGTYPE "));
    assert_eq!(store.counts(), (0, 1, 0));

    TestResult::Ok(())
  })
}

#[test]
fn script_and_replica_entries_share_table_and_value_checks() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = CountingKv::new();
    let mut sess = session(2, 202);
    assert_eq!(
      run(&store, &mut sess, &resp_cmd(&[b"SET", b"p:s", b"ok"])).await?,
      b"+OK\r\n"
    );
    assert_eq!(
      run(&store, &mut sess, &resp_cmd(&[b"HSET", b"p:h", b"f", b"v"])).await?,
      b":1\r\n"
    );

    // Script GET executes inside the script transaction and shares WRONGTYPE handling.
    store.reset();
    assert_eq!(
      run(
        &store,
        &mut sess,
        &resp_cmd(&[b"EVAL", b"return redis.call('GET', KEYS[1])", b"1", b"p:s"]),
      )
      .await?,
      b"$2\r\nok\r\n"
    );
    assert_eq!(store.counts(), (1, 0, 0));

    store.reset();
    let err_reply = run(
      &store,
      &mut sess,
      &resp_cmd(&[b"EVAL", b"return redis.call('GET', KEYS[1])", b"1", b"p:h"]),
    )
    .await?;
    assert!(err_reply.starts_with(b"-ERR lua error: WRONGTYPE "));
    assert_eq!(store.counts(), (1, 0, 0));

    // Script rejects disallowed/unknown commands and wrong arity with zero writes.
    for lua in [
      b"return redis.call('NOPE')".as_slice(),
      b"return redis.call('PING')",
      b"return redis.call('SELECT', '0')",
      b"return redis.call('SCRIPT', 'HELP')",
      b"return redis.call('FUNCTION', 'LIST')",
      b"return redis.call('SET', 'p:bad')",
    ] {
      store.reset();
      let reply = run(&store, &mut sess, &resp_cmd(&[b"EVAL", lua, b"0"])).await?;
      assert!(reply.starts_with(b"-ERR "), "lua={lua:?}");
      assert_eq!(store.counts().2, 0, "lua={lua:?}");
    }

    // Replica replays allowed writes and rejects reads, unknown commands, and containers.
    let org = OrgId::new(3);
    let pos = ReplPos::new([b'a'; 40], 10);
    let mut rx = Receiver::open(&store, org).await?;
    rx.apply(vec![Action::FullResync(pos), Action::Streaming], 10)
      .await?;
    rx.apply(
      vec![
        write_action(20, &[b"SELECT", b"0"]),
        write_action(30, &[b"SET", b"k", b"v"]),
      ],
      30,
    )
    .await?;
    let cp = rx.checkpoint().ok_or("missing checkpoint")?;
    let bad_li: &[&[&[u8]]] = &[
      &[b"GET", b"k"],
      &[b"FLUSHALL"],
      &[b"SCRIPT", b"HELP"],
      &[b"FUNCTION", b"LIST"],
      &[b"SET", b"only_key"],
    ];
    for bad in bad_li {
      let mut bad_rx = Receiver::open(&store, org).await?;
      store.reset();
      let res = bad_rx
        .apply(vec![Action::Continue(None), write_action(40, bad)], 40)
        .await;
      assert!(res.is_err(), "replica should reject {bad:?}");
      assert_eq!(store.counts().0, 0, "replica txn for {bad:?}");
      assert_eq!(store.counts().2, 0, "replica write for {bad:?}");
      assert_eq!(Checkpoint::load(&store, org).await?, Some(cp));
    }

    TestResult::Ok(())
  })
}
