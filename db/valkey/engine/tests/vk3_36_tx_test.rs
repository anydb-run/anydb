//! Integration tests for `VK3_36`: `MULTI`, `EXEC`, `DISCARD`, `WATCH`, and
//! `UNWATCH` session transactions, optimistic conflict detection, conditional
//! `EXEC` (`IFEQ`/`IFNE`/`NX`/`XX`), bounded queues, and atomic rollback.
//!
//! Tests drive commands through `Session::pipeline` / `Session::pipeline_limited`
//! and expect `src/tx/` to be wired into `Session` alongside `CMD_TABLE`.

use core::time::Duration;
use std::{error::Error, sync::Barrier, thread};

use anydb_base::{DatabaseId, OrgId, UserId};
use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::KvStore;
use anydb_usage::channel_pair;
use anydb_valkey_engine::{
  Access, Meter, PipelineOutcome, PipelineState, ReplySink, ScanCursors, Session,
  tx::{TxLimits, TxState},
};
use anydb_valkey_lua::ScriptStore;
use anydb_valkey_proto::RespVersion;
use hio::MockRuntime;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;

#[path = "support/fail_kv.rs"]
mod fail_kv;
#[path = "support/shared_kv.rs"]
mod shared_kv;
use fail_kv::FailKv;
use shared_kv::SharedMemKv;

type TestResult = Result<(), Box<dyn Error>>;

const OK: &str = "+OK\r\n";
const QUEUED: &str = "+QUEUED\r\n";
const NULL_ARRAY_RESP2: &str = "*-1\r\n";
const NULL_RESP3: &str = "_\r\n";
const EMPTY_ARRAY: &str = "*0\r\n";
const SYNTAX_ERR: &str = "-ERR syntax error\r\n";
const MULTI_NESTED_ERR: &str = "-ERR MULTI calls can not be nested\r\n";
const WATCH_IN_MULTI_ERR: &str = "-ERR WATCH inside MULTI is not allowed\r\n";
const EXEC_WITHOUT_MULTI_ERR: &str = "-ERR EXEC without MULTI\r\n";
const DISCARD_WITHOUT_MULTI_ERR: &str = "-ERR DISCARD without MULTI\r\n";
const EXECABORT_ERR: &str = "-EXECABORT Transaction discarded because of previous errors.\r\n";
const WRONGTYPE_ERR: &str =
  "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
const NOPERM_ERR: &str = "-NOPERM access denied\r\n";
const STORAGE_ERR: &str = "-ERR storage error\r\n";
const UNSUPPORTED_ERR: &str = "-ERR unsupported command\r\n";
const QUEUE_COUNT_ERR: &str = "-ERR transaction queue command limit exceeded\r\n";

struct TxSess {
  inner: Session,
  tx: TxState,
  cursors: ScanCursors,
}

fn session(access: Access, version: RespVersion) -> TxSess {
  TxSess {
    inner: Session {
      org: OrgId::new(1),
      resource: DatabaseId::new(1),
      user: UserId::new(1),
      generation: 1,
      db: 0,
      access,
      scripts: ScriptStore::new(),
      version,
    },
    tx: TxState::new(),
    cursors: ScanCursors::new(),
  }
}

fn rw_access(prefix: &[u8]) -> Access {
  Access {
    prefix: prefix.to_vec(),
    read: true,
    write: true,
    script: true,
    replica: false,
  }
}

fn resp_cmd(parts: &[&[u8]]) -> Vec<u8> {
  let mut buf = Vec::new();
  buf.extend_from_slice(format!("*{}\r\n", parts.len()).as_bytes());
  for part in parts {
    buf.extend_from_slice(format!("${}\r\n", part.len()).as_bytes());
    buf.extend_from_slice(part);
    buf.extend_from_slice(b"\r\n");
  }
  buf
}

type CmdStep<'a> = (&'a [&'a [u8]], &'a str);

fn check_seq<K: KvStore>(
  rt: &MockRuntime,
  sess: &mut TxSess,
  store: &K,
  steps: &[CmdStep<'_>],
) -> TestResult {
  for &(parts, want) in steps {
    expect_reply(rt, sess, store, parts, want)?;
  }
  Ok(())
}

fn run<K: KvStore>(
  rt: &MockRuntime,
  sess: &mut TxSess,
  store: &K,
  parts: &[&[u8]],
) -> Result<String, Box<dyn Error>> {
  let raw = resp_cmd(parts);
  let (tx, _rx) = channel_pair(1);
  let meter = Meter::new(tx.sink());
  let abort = AbortSource::new().token();
  let mut out = LocalBufMut::new();
  let limits = TxLimits::default();
  let mut sink = ReplySink {
    out: &mut out,
    max_output: usize::MAX,
  };
  let mut state = PipelineState {
    cursors: &mut sess.cursors,
    tx: &mut sess.tx,
    limits: &limits,
    abort: &abort,
  };
  let outcome = rt.block_on(
    sess
      .inner
      .pipeline_with_state(store, &meter, &raw, &mut sink, &mut state),
  )?;
  let PipelineOutcome::Consumed(consumed) = outcome else {
    return Err("unexpected oversize reply".into());
  };
  assert_eq!(consumed, raw.len());
  Ok(String::from_utf8(out.as_slice().to_vec())?)
}

fn expect_reply<K: KvStore>(
  rt: &MockRuntime,
  sess: &mut TxSess,
  store: &K,
  parts: &[&[u8]],
  want: &str,
) -> TestResult {
  assert_eq!(run(rt, sess, store, parts)?, want);
  Ok(())
}

#[test]
fn basic_multi_exec_discard_and_read_your_writes() -> TestResult {
  let rt = MockRuntime::new()?;
  let store = MemKvStore::new();
  let mut sess = session(rw_access(b""), RespVersion::Resp2);

  check_seq(
    &rt,
    &mut sess,
    &store,
    &[
      (&[b"EXEC"], EXEC_WITHOUT_MULTI_ERR),
      (&[b"DISCARD"], DISCARD_WITHOUT_MULTI_ERR),
      (&[b"MULTI", b"x"], SYNTAX_ERR),
      (&[b"DISCARD", b"x"], SYNTAX_ERR),
      (&[b"UNWATCH", b"x"], SYNTAX_ERR),
      (&[b"WATCH"], SYNTAX_ERR),
      (&[b"MULTI"], OK),
      (&[b"EXEC"], EMPTY_ARRAY),
      (&[b"MULTI"], OK),
      (&[b"SET", b"k", b"41"], QUEUED),
      (&[b"INCR", b"k"], QUEUED),
      (&[b"GET", b"k"], QUEUED),
      (&[b"EXEC"], "*3\r\n+OK\r\n:42\r\n$2\r\n42\r\n"),
      (&[b"MULTI"], OK),
      (&[b"SET", b"k", b"99"], QUEUED),
      (&[b"DISCARD"], OK),
      (&[b"GET", b"k"], "$2\r\n42\r\n"),
    ],
  )
}

#[test]
fn queue_errors_execabort_vs_runtime_errors() -> TestResult {
  let rt = MockRuntime::new()?;
  let store = MemKvStore::new();
  let mut sess = session(rw_access(b""), RespVersion::Resp2);
  let rt_reply = format!("*3\r\n+OK\r\n{WRONGTYPE_ERR}+OK\r\n");
  check_seq(
    &rt,
    &mut sess,
    &store,
    &[
      (&[b"MULTI"], OK),
      (&[b"SET", b"a", b"1"], QUEUED),
      (&[b"MULTI"], MULTI_NESTED_ERR),
      (&[b"EXEC"], "*1\r\n+OK\r\n"),
      (&[b"MULTI"], OK),
      (&[b"SET", b"b", b"2"], QUEUED),
      (&[b"NOSUCHCMD"], UNSUPPORTED_ERR),
      (&[b"EXEC"], EXECABORT_ERR),
      (&[b"GET", b"b"], "$-1\r\n"),
      (&[b"MULTI"], OK),
      (&[b"SET", b"onlykey"], SYNTAX_ERR),
      (&[b"EXEC"], EXECABORT_ERR),
      (&[b"MULTI"], OK),
      (&[b"WATCH", b"k"], WATCH_IN_MULTI_ERR),
      (&[b"EXEC"], EXECABORT_ERR),
      (&[b"LPUSH", b"listk", b"x"], ":1\r\n"),
      (&[b"MULTI"], OK),
      (&[b"SET", b"c", b"ok"], QUEUED),
      (&[b"INCR", b"listk"], QUEUED),
      (&[b"SET", b"d", b"yes"], QUEUED),
      (&[b"EXEC"], &rt_reply),
      (&[b"GET", b"c"], "$2\r\nok\r\n"),
      (&[b"GET", b"d"], "$3\r\nyes\r\n"),
    ],
  )
}

#[test]
fn watch_two_connections_concurrent_modify_and_delete_recreate() -> TestResult {
  let shared = SharedMemKv::new();
  let s1_store = shared.clone();
  let s2_store = shared.clone();
  let rt = MockRuntime::new()?;
  let mut c1 = session(rw_access(b""), RespVersion::Resp2);
  let mut c2 = session(rw_access(b""), RespVersion::Resp3);

  assert_eq!(run(&rt, &mut c1, &s1_store, &[b"SET", b"wk", b"v1"])?, OK);
  assert_eq!(run(&rt, &mut c1, &s1_store, &[b"WATCH", b"wk"])?, OK);
  assert_eq!(run(&rt, &mut c1, &s1_store, &[b"MULTI"])?, OK);
  assert_eq!(
    run(
      &rt,
      &mut c1,
      &s1_store,
      &[b"SET", b"out", b"should_not_commit"]
    )?,
    QUEUED
  );

  // Another OS thread / connection modifies the watched key.
  let handle = thread::Builder::new()
    .name("vk3-36-writer".to_owned())
    .spawn(move || -> Result<(), String> {
      let rt2 = MockRuntime::new().map_err(|err| err.to_string())?;
      let mut writer = session(rw_access(b""), RespVersion::Resp2);
      let reply = run(&rt2, &mut writer, &s2_store, &[b"SET", b"wk", b"v2"])
        .map_err(|err| err.to_string())?;
      if reply != OK {
        return Err(format!("unexpected writer reply: {reply}"));
      }
      Ok(())
    })?;
  handle
    .join()
    .map_err(|_| "writer thread panicked")?
    .map_err(Into::<Box<dyn Error>>::into)?;

  assert_eq!(run(&rt, &mut c1, &s1_store, &[b"EXEC"])?, NULL_ARRAY_RESP2);
  assert_eq!(run(&rt, &mut c1, &s1_store, &[b"GET", b"out"])?, "$-1\r\n");

  // Delete + recreate with the exact same value still conflicts (version changed).
  assert_eq!(run(&rt, &mut c2, &shared, &[b"WATCH", b"wk"])?, OK);
  // Duplicate WATCH must preserve the original snapshot baseline.
  assert_eq!(run(&rt, &mut c1, &shared, &[b"DEL", b"wk"])?, ":1\r\n");
  assert_eq!(run(&rt, &mut c1, &shared, &[b"SET", b"wk", b"v2"])?, OK);
  assert_eq!(run(&rt, &mut c2, &shared, &[b"WATCH", b"wk"])?, OK);
  assert_eq!(run(&rt, &mut c2, &shared, &[b"MULTI"])?, OK);
  assert_eq!(
    run(&rt, &mut c2, &shared, &[b"SET", b"out", b"bad"])?,
    QUEUED
  );
  assert_eq!(run(&rt, &mut c2, &shared, &[b"EXEC"])?, NULL_RESP3);
  assert_eq!(run(&rt, &mut c1, &shared, &[b"GET", b"out"])?, "$-1\r\n");
  Ok(())
}

#[test]
fn watch_expiry_unwatch_discard_and_disconnect_reset() -> TestResult {
  let rt = MockRuntime::new()?;
  let store = MemKvStore::new();
  let mut c1 = session(rw_access(b""), RespVersion::Resp2);
  let mut c2 = session(rw_access(b""), RespVersion::Resp2);

  // Expiry between WATCH and EXEC aborts the transaction.
  expect_reply(
    &rt,
    &mut c1,
    &store,
    &[b"SET", b"ek", b"val", b"PX", b"80"],
    OK,
  )?;
  expect_reply(&rt, &mut c1, &store, &[b"WATCH", b"ek"], OK)?;
  thread::sleep(Duration::from_millis(120));
  rt.block_on(async {
    anydb_base::update_wall_clock();
  });
  expect_reply(&rt, &mut c1, &store, &[b"MULTI"], OK)?;
  expect_reply(&rt, &mut c1, &store, &[b"SET", b"eout", b"1"], QUEUED)?;
  expect_reply(&rt, &mut c1, &store, &[b"EXEC"], NULL_ARRAY_RESP2)?;
  expect_reply(&rt, &mut c1, &store, &[b"GET", b"eout"], "$-1\r\n")?;

  // UNWATCH outside MULTI clears watches so concurrent writes no longer conflict.
  expect_reply(&rt, &mut c1, &store, &[b"SET", b"uk", b"1"], OK)?;
  expect_reply(&rt, &mut c1, &store, &[b"WATCH", b"uk"], OK)?;
  expect_reply(&rt, &mut c1, &store, &[b"UNWATCH"], OK)?;
  expect_reply(&rt, &mut c2, &store, &[b"SET", b"uk", b"2"], OK)?;
  expect_reply(&rt, &mut c1, &store, &[b"MULTI"], OK)?;
  expect_reply(&rt, &mut c1, &store, &[b"SET", b"uout", b"ok"], QUEUED)?;
  expect_reply(&rt, &mut c1, &store, &[b"EXEC"], "*1\r\n+OK\r\n")?;

  // UNWATCH inside MULTI queues and returns OK during EXEC.
  expect_reply(&rt, &mut c1, &store, &[b"MULTI"], OK)?;
  expect_reply(&rt, &mut c1, &store, &[b"UNWATCH"], QUEUED)?;
  expect_reply(&rt, &mut c1, &store, &[b"EXEC"], "*1\r\n+OK\r\n")?;

  // DISCARD clears watches from before MULTI.
  expect_reply(&rt, &mut c1, &store, &[b"WATCH", b"uk"], OK)?;
  expect_reply(&rt, &mut c1, &store, &[b"MULTI"], OK)?;
  expect_reply(&rt, &mut c1, &store, &[b"DISCARD"], OK)?;
  expect_reply(&rt, &mut c2, &store, &[b"SET", b"uk", b"3"], OK)?;
  expect_reply(&rt, &mut c1, &store, &[b"MULTI"], OK)?;
  expect_reply(&rt, &mut c1, &store, &[b"SET", b"dout", b"ok"], QUEUED)?;
  expect_reply(&rt, &mut c1, &store, &[b"EXEC"], "*1\r\n+OK\r\n")?;

  // Dropping a session after WATCH + MULTI leaves no residual watch on a new session.
  expect_reply(&rt, &mut c1, &store, &[b"WATCH", b"uk"], OK)?;
  expect_reply(&rt, &mut c1, &store, &[b"MULTI"], OK)?;
  expect_reply(&rt, &mut c1, &store, &[b"SET", b"drop", b"1"], QUEUED)?;
  drop(c1);
  let mut c3 = session(rw_access(b""), RespVersion::Resp2);
  expect_reply(&rt, &mut c2, &store, &[b"SET", b"uk", b"4"], OK)?;
  expect_reply(&rt, &mut c3, &store, &[b"MULTI"], OK)?;
  expect_reply(&rt, &mut c3, &store, &[b"SET", b"fresh", b"1"], QUEUED)?;
  expect_reply(&rt, &mut c3, &store, &[b"EXEC"], "*1\r\n+OK\r\n")?;
  expect_reply(&rt, &mut c3, &store, &[b"GET", b"drop"], "$-1\r\n")?;
  Ok(())
}

#[test]
fn exec_conditions_all_branches_repeated_groups_and_errors() -> TestResult {
  let rt = MockRuntime::new()?;
  let store = MemKvStore::new();
  let mut sess = session(rw_access(b""), RespVersion::Resp2);

  assert_eq!(run(&rt, &mut sess, &store, &[b"SET", b"a", b"1"])?, OK);
  assert_eq!(run(&rt, &mut sess, &store, &[b"SET", b"b", b"2"])?, OK);
  assert_eq!(run(&rt, &mut sess, &store, &[b"SET", b"c", b"3"])?, OK);
  assert_eq!(
    run(&rt, &mut sess, &store, &[b"HSET", b"hk", b"f", b"v"])?,
    ":1\r\n"
  );

  // Repeated groups across IFEQ, IFNE, NX, and XX all pass.
  assert_eq!(run(&rt, &mut sess, &store, &[b"MULTI"])?, OK);
  assert_eq!(
    run(&rt, &mut sess, &store, &[b"SET", b"res", b"ok"])?,
    QUEUED
  );
  let exec_ok = run(
    &rt,
    &mut sess,
    &store,
    &[
      b"EXEC", b"IFEQ", b"a", b"1", b"IFEQ", b"b", b"2", b"IFNE", b"c", b"9", b"IFNE", b"miss1",
      b"x", b"NX", b"miss1", b"NX", b"miss2", b"XX", b"a", b"XX", b"hk",
    ],
  )?;
  assert_eq!(exec_ok, "*1\r\n+OK\r\n");
  assert_eq!(
    run(&rt, &mut sess, &store, &[b"GET", b"res"])?,
    "$2\r\nok\r\n"
  );

  // Failing any single condition discards transaction and returns null array.
  for exec_args in [
    [b"EXEC".as_slice(), b"IFEQ", b"a", b"wrong"].as_slice(),
    [b"EXEC".as_slice(), b"IFNE", b"a", b"1"].as_slice(),
    [b"EXEC".as_slice(), b"NX", b"hk"].as_slice(),
    [b"EXEC".as_slice(), b"XX", b"missing"].as_slice(),
  ] {
    expect_reply(&rt, &mut sess, &store, &[b"MULTI"], OK)?;
    expect_reply(&rt, &mut sess, &store, &[b"SET", b"res", b"bad"], QUEUED)?;
    expect_reply(&rt, &mut sess, &store, exec_args, NULL_ARRAY_RESP2)?;
  }
  expect_reply(&rt, &mut sess, &store, &[b"GET", b"res"], "$2\r\nok\r\n")?;

  // Expired key behaves as absent across IFEQ, IFNE, NX, and XX.
  expect_reply(
    &rt,
    &mut sess,
    &store,
    &[b"SET", b"exp", b"v", b"PX", b"60"],
    OK,
  )?;
  thread::sleep(Duration::from_millis(100));
  rt.block_on(async {
    anydb_base::update_wall_clock();
  });
  for (exec_args, want) in [
    (
      [b"EXEC".as_slice(), b"IFEQ", b"exp", b"v"].as_slice(),
      NULL_ARRAY_RESP2,
    ),
    (
      [b"EXEC".as_slice(), b"XX", b"exp"].as_slice(),
      NULL_ARRAY_RESP2,
    ),
    (
      [b"EXEC".as_slice(), b"IFNE", b"exp", b"v", b"NX", b"exp"].as_slice(),
      EMPTY_ARRAY,
    ),
  ] {
    expect_reply(&rt, &mut sess, &store, &[b"MULTI"], OK)?;
    expect_reply(&rt, &mut sess, &store, exec_args, want)?;
  }

  // Non-string key on IFEQ / IFNE returns WRONGTYPE and commits nothing.
  for exec_args in [
    [b"EXEC".as_slice(), b"IFEQ", b"hk", b"v"].as_slice(),
    [b"EXEC".as_slice(), b"IFNE", b"hk", b"v"].as_slice(),
  ] {
    expect_reply(&rt, &mut sess, &store, &[b"MULTI"], OK)?;
    expect_reply(&rt, &mut sess, &store, &[b"SET", b"res", b"bad"], QUEUED)?;
    expect_reply(&rt, &mut sess, &store, exec_args, WRONGTYPE_ERR)?;
  }

  // Illegal condition syntax combinations fail cleanly.
  for bad in [
    [b"EXEC".as_slice(), b"IFEQ"].as_slice(),
    [b"EXEC".as_slice(), b"IFEQ", b"a"].as_slice(),
    [b"EXEC".as_slice(), b"IFNE", b"a"].as_slice(),
    [b"EXEC".as_slice(), b"NX"].as_slice(),
    [b"EXEC".as_slice(), b"XX"].as_slice(),
    [b"EXEC".as_slice(), b"BOGUS", b"a"].as_slice(),
  ] {
    assert_eq!(run(&rt, &mut sess, &store, &[b"MULTI"])?, OK);
    assert_eq!(run(&rt, &mut sess, &store, bad)?, SYNTAX_ERR);
  }
  Ok(())
}

#[test]
fn storage_failure_oversize_permissions_and_queue_bound() -> TestResult {
  let rt = MockRuntime::new()?;
  let store = FailKv::new();
  let mut sess = session(rw_access(b""), RespVersion::Resp2);

  // Storage failure during commit rolls back all queued writes.
  expect_reply(&rt, &mut sess, &store, &[b"MULTI"], OK)?;
  expect_reply(&rt, &mut sess, &store, &[b"SET", b"s1", b"1"], QUEUED)?;
  expect_reply(&rt, &mut sess, &store, &[b"SET", b"s2", b"2"], QUEUED)?;
  store.fail_commit.set(true);
  expect_reply(&rt, &mut sess, &store, &[b"EXEC"], STORAGE_ERR)?;
  expect_reply(&rt, &mut sess, &store, &[b"GET", b"s1"], "$-1\r\n")?;
  expect_reply(&rt, &mut sess, &store, &[b"GET", b"s2"], "$-1\r\n")?;

  // Storage failure during WATCH leaves watches clean and returns storage error.
  store.fail_versioned.set(true);
  expect_reply(&rt, &mut sess, &store, &[b"WATCH", b"s1"], STORAGE_ERR)?;

  // Oversize EXEC reply rolls back writes without partial commit.
  expect_reply(&rt, &mut sess, &store, &[b"MULTI"], OK)?;
  expect_reply(
    &rt,
    &mut sess,
    &store,
    &[b"SET", b"ov", b"0123456789abcdef"],
    QUEUED,
  )?;
  expect_reply(&rt, &mut sess, &store, &[b"GET", b"ov"], QUEUED)?;
  let exec_wire = resp_cmd(&[b"EXEC"]);
  let (tx, _rx) = channel_pair(1);
  let meter = Meter::new(tx.sink());
  let abort = AbortSource::new().token();
  let mut out = LocalBufMut::new();
  let mut sink = ReplySink {
    out: &mut out,
    max_output: 12,
  };
  let limits = TxLimits::default();
  let mut state = PipelineState {
    cursors: &mut sess.cursors,
    tx: &mut sess.tx,
    limits: &limits,
    abort: &abort,
  };
  let outcome = rt.block_on(
    sess
      .inner
      .pipeline_with_state(&store, &meter, &exec_wire, &mut sink, &mut state),
  )?;
  assert!(matches!(outcome, PipelineOutcome::Oversize));
  expect_reply(&rt, &mut sess, &store, &[b"GET", b"ov"], "$-1\r\n")?;

  // Prefix ACL enforcement on WATCH and EXEC condition keys.
  let mut scoped = session(rw_access(b"ns:"), RespVersion::Resp2);
  expect_reply(
    &rt,
    &mut scoped,
    &store,
    &[b"WATCH", b"other:k"],
    NOPERM_ERR,
  )?;
  expect_reply(&rt, &mut scoped, &store, &[b"MULTI"], OK)?;
  expect_reply(
    &rt,
    &mut scoped,
    &store,
    &[b"EXEC", b"NX", b"other:k"],
    NOPERM_ERR,
  )?;

  // Exceeding queue command bound rejects queueing and triggers EXECABORT.
  expect_reply(&rt, &mut sess, &store, &[b"MULTI"], OK)?;
  for idx in 0..4096_usize {
    let key_name = format!("q{idx}");
    expect_reply(
      &rt,
      &mut sess,
      &store,
      &[b"GET", key_name.as_bytes()],
      QUEUED,
    )?;
  }
  expect_reply(
    &rt,
    &mut sess,
    &store,
    &[b"GET", b"overflow"],
    QUEUE_COUNT_ERR,
  )?;
  expect_reply(&rt, &mut sess, &store, &[b"EXEC"], EXECABORT_ERR)?;
  Ok(())
}

#[test]
fn gate2_concurrent_incr_script_unwatch_and_dirty_priority() -> TestResult {
  let shared = SharedMemKv::new();
  let rt = MockRuntime::new()?;
  let mut sess = session(rw_access(b""), RespVersion::Resp2);
  let mut peer = session(rw_access(b""), RespVersion::Resp2);

  // Two concurrent WATCH+MULTI+INCR+EXEC: one succeeds, one returns NullArray.
  expect_reply(&rt, &mut sess, &shared, &[b"SET", b"ck", b"0"], OK)?;
  let barrier = Barrier::new(2);
  let (r1, r2) = thread::scope(|scope| {
    let spawn_inc = |ver: RespVersion| {
      let kv = shared.clone();
      let gate = &barrier;
      scope.spawn(move || -> Result<String, String> {
        let rt2 = MockRuntime::new().map_err(|e| e.to_string())?;
        let mut c = session(rw_access(b""), ver);
        let _ = run(&rt2, &mut c, &kv, &[b"WATCH", b"ck"]).map_err(|e| e.to_string())?;
        gate.wait();
        let _ = run(&rt2, &mut c, &kv, &[b"MULTI"]).map_err(|e| e.to_string())?;
        let _ = run(&rt2, &mut c, &kv, &[b"INCR", b"ck"]).map_err(|e| e.to_string())?;
        run(&rt2, &mut c, &kv, &[b"EXEC"]).map_err(|e| e.to_string())
      })
    };
    let h1 = spawn_inc(RespVersion::Resp2);
    let h2 = spawn_inc(RespVersion::Resp3);
    (h1.join(), h2.join())
  });
  let r1 = r1
    .map_err(|_| "t1 panic")?
    .map_err(Into::<Box<dyn Error>>::into)?;
  let r2 = r2
    .map_err(|_| "t2 panic")?
    .map_err(Into::<Box<dyn Error>>::into)?;
  let ok_cnt = usize::from(r1 == "*1\r\n:1\r\n") + usize::from(r2 == "*1\r\n:1\r\n");
  let null_cnt = usize::from(r1 == NULL_ARRAY_RESP2) + usize::from(r2 == NULL_RESP3);
  assert_eq!((ok_cnt, null_cnt), (1, 1), "r1={r1:?} r2={r2:?}");
  expect_reply(&rt, &mut sess, &shared, &[b"GET", b"ck"], "$1\r\n1\r\n")?;

  // SCRIPT LOAD inside MULTI is rejected and poisons the queue.
  expect_reply(&rt, &mut sess, &shared, &[b"MULTI"], OK)?;
  expect_reply(
    &rt,
    &mut sess,
    &shared,
    &[b"SCRIPT", b"LOAD", b"return 1"],
    UNSUPPORTED_ERR,
  )?;
  expect_reply(&rt, &mut sess, &shared, &[b"EXEC"], EXECABORT_ERR)?;

  // Queued UNWATCH does not disarm WATCH before EXEC verifies the key.
  expect_reply(&rt, &mut sess, &shared, &[b"WATCH", b"ck"], OK)?;
  expect_reply(&rt, &mut sess, &shared, &[b"MULTI"], OK)?;
  expect_reply(&rt, &mut sess, &shared, &[b"UNWATCH"], QUEUED)?;
  expect_reply(&rt, &mut peer, &shared, &[b"SET", b"ck", b"9"], OK)?;
  expect_reply(&rt, &mut sess, &shared, &[b"EXEC"], NULL_ARRAY_RESP2)?;

  // Arity errors on MULTI/DISCARD/UNWATCH inside MULTI poison the queue.
  for bad in [b"MULTI".as_slice(), b"DISCARD", b"UNWATCH"] {
    expect_reply(&rt, &mut sess, &shared, &[b"MULTI"], OK)?;
    expect_reply(&rt, &mut sess, &shared, &[b"SET", b"a", b"1"], QUEUED)?;
    expect_reply(&rt, &mut sess, &shared, &[bad, b"x"], SYNTAX_ERR)?;
    expect_reply(&rt, &mut sess, &shared, &[b"EXEC"], EXECABORT_ERR)?;
  }

  // EXECABORT takes priority over illegal EXEC condition syntax.
  expect_reply(&rt, &mut sess, &shared, &[b"MULTI"], OK)?;
  expect_reply(&rt, &mut sess, &shared, &[b"NOSUCHCMD"], UNSUPPORTED_ERR)?;
  expect_reply(&rt, &mut sess, &shared, &[b"EXEC", b"BOGUS"], EXECABORT_ERR)?;

  // Repeated DISCARD / UNWATCH cycles release queue and watch budgets cleanly.
  let keys: Vec<Vec<u8>> = (0..512_usize)
    .map(|i| format!("w{i}").into_bytes())
    .collect();
  let mut watch_cmd: Vec<&[u8]> = Vec::with_capacity(keys.len() + 1);
  watch_cmd.push(b"WATCH");
  watch_cmd.extend(keys.iter().map(Vec::as_slice));
  for _ in 0..2 {
    expect_reply(&rt, &mut sess, &shared, &[b"MULTI"], OK)?;
    for k in &keys {
      expect_reply(&rt, &mut sess, &shared, &[b"GET", k.as_slice()], QUEUED)?;
    }
    expect_reply(&rt, &mut sess, &shared, &[b"DISCARD"], OK)?;
    expect_reply(&rt, &mut sess, &shared, &watch_cmd, OK)?;
    expect_reply(&rt, &mut sess, &shared, &[b"UNWATCH"], OK)?;
  }
  expect_reply(&rt, &mut peer, &shared, &[b"SET", b"w0", b"10"], OK)?;
  expect_reply(&rt, &mut sess, &shared, &[b"MULTI"], OK)?;
  expect_reply(&rt, &mut sess, &shared, &[b"EXEC"], EMPTY_ARRAY)?;

  // Oversize MULTI reply leaves the session outside MULTI mode.
  let (tx, _rx) = channel_pair(1);
  let meter = Meter::new(tx.sink());
  let abort = AbortSource::new().token();
  let mut out = LocalBufMut::new();
  let mut sink = ReplySink {
    out: &mut out,
    max_output: 4,
  };
  let wire = resp_cmd(&[b"MULTI"]);
  let limits = TxLimits::default();
  let mut state = PipelineState {
    cursors: &mut sess.cursors,
    tx: &mut sess.tx,
    limits: &limits,
    abort: &abort,
  };
  let outc = rt.block_on(
    sess
      .inner
      .pipeline_with_state(&shared, &meter, &wire, &mut sink, &mut state),
  )?;
  assert!(matches!(outc, PipelineOutcome::Oversize));
  expect_reply(&rt, &mut sess, &shared, &[b"EXEC"], EXEC_WITHOUT_MULTI_ERR)?;
  Ok(())
}
