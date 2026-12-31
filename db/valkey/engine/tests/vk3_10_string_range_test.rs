//! Integration tests for `VK3_10`: `GETRANGE`, `SUBSTR`, `SETRANGE`, `APPEND` and `STRLEN`.

use std::error::Error;

use anydb_base::{DatabaseId, OrgId, UserId, now_ms};
use anydb_mock_kv::MemKvStore;
use anydb_valkey_engine::{
  Access, Meter, Session,
  replica::{Checkpoint, Receiver},
};
use anydb_valkey_lua::ScriptStore;
use anydb_valkey_repl::{
  ReplPos, ReplicaAction as Action, ReplicaApply, ReplicaWrite, SnapshotEntry, SnapshotValue,
};
use hio::MockRuntime;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn Error>>;

const WRONGTYPE_ERR: &str =
  "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
const INTEGER_ERR: &str = "-ERR value is not an integer or out of range\r\n";
const OFFSET_ERR: &str = "-ERR offset is out of range\r\n";
const TOO_BIG_ERR: &str = "-ERR string exceeds maximum allowed size (proto-max-bulk-len)\r\n";

fn session(org: OrgId, generation: u64) -> Session {
  Session {
    org,
    resource: DatabaseId::new(1),
    user: UserId::new(1),
    generation,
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

fn replica_session(org: OrgId, generation: u64) -> Session {
  Session {
    org,
    resource: DatabaseId::new(1),
    user: UserId::new(2),
    generation,
    db: 0,
    access: Access {
      read: true,
      write: true,
      replica: true,
      ..Default::default()
    },
    scripts: ScriptStore::new(),
    version: Default::default(),
  }
}

async fn run_bytes(
  store: &MemKvStore,
  session: &mut Session,
  raw: &[u8],
) -> Result<Vec<u8>, Box<dyn Error>> {
  let (tx, _rx) = anydb_usage::channel_pair(1);
  let meter = Meter::new(tx.sink());
  let mut out = LocalBufMut::new();
  let abort = AbortSource::new();
  assert_eq!(
    session
      .pipeline(store, &meter, raw, &mut out, &abort.token())
      .await?,
    raw.len()
  );
  Ok(out.as_slice().to_vec())
}

async fn run(
  store: &MemKvStore,
  session: &mut Session,
  raw: &str,
) -> Result<String, Box<dyn Error>> {
  Ok(String::from_utf8(
    run_bytes(store, session, raw.as_bytes()).await?,
  )?)
}

fn resp_cmd(arg_li: &[&[u8]]) -> Vec<u8> {
  let mut out = Vec::new();
  out.push(b'*');
  out.extend_from_slice(arg_li.len().to_string().as_bytes());
  out.extend_from_slice(b"\r\n");
  for arg in arg_li {
    out.push(b'$');
    out.extend_from_slice(arg.len().to_string().as_bytes());
    out.extend_from_slice(b"\r\n");
    out.extend_from_slice(arg);
    out.extend_from_slice(b"\r\n");
  }
  out
}

fn resp_bulk(body: &[u8]) -> Vec<u8> {
  let mut out = Vec::new();
  out.push(b'$');
  out.extend_from_slice(body.len().to_string().as_bytes());
  out.extend_from_slice(b"\r\n");
  out.extend_from_slice(body);
  out.extend_from_slice(b"\r\n");
  out
}

fn parse_pttl(reply: &str) -> Result<i64, Box<dyn Error>> {
  let body = reply
    .strip_prefix(':')
    .and_then(|s| s.strip_suffix("\r\n"))
    .ok_or("expected integer PTTL reply")?;
  Ok(body.parse::<i64>()?)
}

fn write_act(offset: u64, cmd: &[&[u8]]) -> Action {
  Action::Write(ReplicaWrite {
    offset: Some(offset),
    arg_li: cmd.iter().map(|x| x.to_vec()).collect(),
  })
}

#[test]
fn getrange_and_substr_share_valkey_bounds_and_errors() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(OrgId::new(1), 1);

    // Missing key and empty string both return an empty bulk string.
    assert_eq!(
      run(
        &store,
        &mut s,
        "GETRANGE p:missing 0 -1\r\nSUBSTR p:missing 0 -1\r\n\
         SET p:empty \"\"\r\nGETRANGE p:empty 0 -1\r\nSUBSTR p:empty 0 -1\r\n\
         STRLEN p:missing\r\nSTRLEN p:empty\r\n"
      )
      .await?,
      "$0\r\n\r\n$0\r\n\r\n+OK\r\n$0\r\n\r\n$0\r\n\r\n:0\r\n:0\r\n"
    );

    assert_eq!(run(&store, &mut s, "SET p:k hello\r\n").await?, "+OK\r\n");
    let cases = [
      ("0", "0", "$1\r\nh\r\n"),
      ("0", "3", "$4\r\nhell\r\n"),
      ("0", "-1", "$5\r\nhello\r\n"),
      ("-1", "-1", "$1\r\no\r\n"),
      ("-3", "-1", "$3\r\nllo\r\n"),
      ("-10", "-1", "$5\r\nhello\r\n"),
      ("-10", "2", "$3\r\nhel\r\n"),
      ("-100", "-100", "$1\r\nh\r\n"),
      ("-10", "-7", "$1\r\nh\r\n"),
      ("0", "100", "$5\r\nhello\r\n"),
      ("2", "1", "$0\r\n\r\n"),
      ("-1", "-3", "$0\r\n\r\n"),
      ("5", "10", "$0\r\n\r\n"),
      ("-9223372036854775808", "-1", "$5\r\nhello\r\n"),
      (
        "-9223372036854775808",
        "9223372036854775807",
        "$5\r\nhello\r\n",
      ),
      ("1", "-9223372036854775808", "$0\r\n\r\n"),
    ];
    for (start, end, expected) in cases {
      let cmd = format!("GETRANGE p:k {start} {end}\r\nSUBSTR p:k {start} {end}\r\n");
      let want = format!("{expected}{expected}");
      assert_eq!(
        run(&store, &mut s, &cmd).await?,
        want,
        "range {start} {end}"
      );
    }

    // Invalid integer bounds are rejected before type checking.
    assert_eq!(
      run(
        &store,
        &mut s,
        "HSET p:h f v\r\nGETRANGE p:h abc 1\r\nSUBSTR p:h 0 +1\r\n\
         GETRANGE p:h 0 01\r\nGETRANGE p:h 0 1\r\nSUBSTR p:h 0 1\r\nSTRLEN p:h\r\n"
      )
      .await?,
      format!(
        ":1\r\n{INTEGER_ERR}{INTEGER_ERR}{INTEGER_ERR}{WRONGTYPE_ERR}{WRONGTYPE_ERR}{WRONGTYPE_ERR}"
      )
    );

    // Expired keys behave as absent.
    assert_eq!(
      run(
        &store,
        &mut s,
        "SET p:exp value\r\nPEXPIREAT p:exp 1\r\n\
         GETRANGE p:exp 0 -1\r\nSUBSTR p:exp 0 -1\r\nSTRLEN p:exp\r\n"
      )
      .await?,
      "+OK\r\n:1\r\n$0\r\n\r\n$0\r\n\r\n:0\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn setrange_pads_zeros_checks_limits_and_preserves_ttl() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(OrgId::new(2), 1);

    // Empty value on a missing or expired key must not create it.
    assert_eq!(
      run(
        &store,
        &mut s,
        "SETRANGE p:none 0 \"\"\r\nEXISTS p:none\r\n\
         SETRANGE p:none 5 \"\"\r\nEXISTS p:none\r\n\
         SET p:exp abc\r\nPEXPIREAT p:exp 1\r\nSETRANGE p:exp 2 \"\"\r\nEXISTS p:exp\r\n"
      )
      .await?,
      ":0\r\n:0\r\n:0\r\n:0\r\n+OK\r\n:1\r\n:0\r\n:0\r\n"
    );

    // Zero-pad missing key from offset 5.
    assert_eq!(
      run_bytes(
        &store,
        &mut s,
        &resp_cmd(&[b"SETRANGE", b"p:pad", b"5", b"x"])
      )
      .await?,
      b":6\r\n"
    );
    assert_eq!(
      run_bytes(&store, &mut s, &resp_cmd(&[b"GET", b"p:pad"])).await?,
      resp_bulk(b"\0\0\0\0\0x")
    );

    // Zero-pad existing shorter key and preserve TTL.
    let deadline = now_ms() + 60_000;
    assert_eq!(
      run(
        &store,
        &mut s,
        &format!("SET p:ttl hi\r\nPEXPIREAT p:ttl {deadline}\r\n")
      )
      .await?,
      "+OK\r\n:1\r\n"
    );
    assert_eq!(
      run_bytes(
        &store,
        &mut s,
        &resp_cmd(&[b"SETRANGE", b"p:ttl", b"5", b"x"])
      )
      .await?,
      b":6\r\n"
    );
    assert_eq!(
      run_bytes(&store, &mut s, &resp_cmd(&[b"GET", b"p:ttl"])).await?,
      resp_bulk(b"hi\0\0\0x")
    );
    assert!(parse_pttl(&run(&store, &mut s, "PTTL p:ttl\r\n").await?)? > 0);

    // Empty value on an existing key returns its length and preserves TTL.
    assert_eq!(
      run(&store, &mut s, "SETRANGE p:ttl 10 \"\"\r\n").await?,
      ":6\r\n"
    );
    assert!(parse_pttl(&run(&store, &mut s, "PTTL p:ttl\r\n").await?)? > 0);

    // Strictly interior overwrite keeps existing length and TTL.
    assert_eq!(
      run(&store, &mut s, "SETRANGE p:ttl 1 XY\r\n").await?,
      ":6\r\n"
    );
    assert_eq!(
      run_bytes(&store, &mut s, &resp_cmd(&[b"GET", b"p:ttl"])).await?,
      resp_bulk(b"hXY\0\0x")
    );
    assert!(parse_pttl(&run(&store, &mut s, "PTTL p:ttl\r\n").await?)? > 0);

    // Negative offset and non-canonical integers fail before touching keys.
    assert_eq!(
      run(
        &store,
        &mut s,
        "HSET p:h f v\r\nSETRANGE p:h -1 \"\"\r\nSETRANGE p:h -1 x\r\n\
         SETRANGE p:h 0 \"\"\r\nSETRANGE p:h +1 x\r\nSETRANGE p:h 01 x\r\n\
         SETRANGE p:none -9223372036854775808 x\r\n"
      )
      .await?,
      format!(
        ":1\r\n{OFFSET_ERR}{OFFSET_ERR}{WRONGTYPE_ERR}{INTEGER_ERR}{INTEGER_ERR}{OFFSET_ERR}"
      )
    );

    // Upper-bound and overflow checks reject before allocating or modifying state.
    assert_eq!(
      run(
        &store,
        &mut s,
        "SETRANGE p:over 536870912 x\r\nEXISTS p:over\r\n\
         SETRANGE p:over 536870911 ab\r\nEXISTS p:over\r\n\
         SETRANGE p:over 9223372036854775807 x\r\nEXISTS p:over\r\n"
      )
      .await?,
      format!("{TOO_BIG_ERR}:0\r\n{TOO_BIG_ERR}:0\r\n{TOO_BIG_ERR}:0\r\n")
    );
    TestResult::Ok(())
  })
}

#[test]
fn append_handles_empty_ttl_wrongtype_and_binary_roundtrip() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(OrgId::new(3), 1);

    // APPEND with empty value creates a missing key with length 0.
    assert_eq!(
      run(
        &store,
        &mut s,
        "APPEND p:empty \"\"\r\nEXISTS p:empty\r\nSTRLEN p:empty\r\n\
         APPEND p:empty \"\"\r\nSTRLEN p:empty\r\n"
      )
      .await?,
      ":0\r\n:1\r\n:0\r\n:0\r\n:0\r\n"
    );

    // APPEND preserves TTL on existing key and ignores expired key deadlines.
    let deadline = now_ms() + 60_000;
    assert_eq!(
      run(
        &store,
        &mut s,
        &format!(
          "SET p:ttl ab\r\nPEXPIREAT p:ttl {deadline}\r\n\
           APPEND p:ttl \"\"\r\nAPPEND p:ttl cd\r\nGET p:ttl\r\nSTRLEN p:ttl\r\n"
        )
      )
      .await?,
      "+OK\r\n:1\r\n:2\r\n:4\r\n$4\r\nabcd\r\n:4\r\n"
    );
    assert!(parse_pttl(&run(&store, &mut s, "PTTL p:ttl\r\n").await?)? > 0);
    assert_eq!(
      run(
        &store,
        &mut s,
        "SET p:exp old\r\nPEXPIREAT p:exp 1\r\nAPPEND p:exp new\r\nPTTL p:exp\r\nGET p:exp\r\n"
      )
      .await?,
      "+OK\r\n:1\r\n:3\r\n:-1\r\n$3\r\nnew\r\n"
    );

    // WRONGTYPE applies to APPEND even when appending an empty string.
    assert_eq!(
      run(
        &store,
        &mut s,
        "LPUSH p:l a\r\nAPPEND p:l \"\"\r\nAPPEND p:l x\r\n"
      )
      .await?,
      format!(":1\r\n{WRONGTYPE_ERR}{WRONGTYPE_ERR}")
    );

    // Arbitrary binary bytes round-trip across APPEND, SETRANGE, GETRANGE, SUBSTR and STRLEN.
    let key = b"p:bin\x00\xff";
    let part1 = b"\x00\x01\xff\r\n";
    let part2 = b"\xfe\x00ab";
    let patch = b"\x7f\x00";
    assert_eq!(
      run_bytes(&store, &mut s, &resp_cmd(&[b"APPEND", key, part1])).await?,
      b":5\r\n"
    );
    assert_eq!(
      run_bytes(&store, &mut s, &resp_cmd(&[b"APPEND", key, part2])).await?,
      b":9\r\n"
    );
    assert_eq!(
      run_bytes(&store, &mut s, &resp_cmd(&[b"STRLEN", key])).await?,
      b":9\r\n"
    );
    assert_eq!(
      run_bytes(&store, &mut s, &resp_cmd(&[b"SETRANGE", key, b"3", patch])).await?,
      b":9\r\n"
    );
    assert_eq!(
      run_bytes(&store, &mut s, &resp_cmd(&[b"GETRANGE", key, b"0", b"-1"])).await?,
      resp_bulk(b"\x00\x01\xff\x7f\x00\xfe\x00ab")
    );
    assert_eq!(
      run_bytes(&store, &mut s, &resp_cmd(&[b"SUBSTR", key, b"2", b"5"])).await?,
      resp_bulk(b"\xff\x7f\x00\xfe")
    );
    TestResult::Ok(())
  })
}

#[test]
fn scripts_and_replica_replay_commit_string_range_writes_with_checkpoint() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(OrgId::new(4), 1);

    // Lua script access covers all 5 commands through the unified dispatcher.
    let lua = b"redis.call('APPEND', KEYS[1], 'hi'); \
      local n = redis.call('SETRANGE', KEYS[1], 4, '!'); \
      return {n, redis.call('STRLEN', KEYS[1]), \
      redis.call('GETRANGE', KEYS[1], 0, -1), \
      redis.call('SUBSTR', KEYS[1], -1, -1)}";
    assert_eq!(
      run_bytes(&store, &mut s, &resp_cmd(&[b"EVAL", lua, b"1", b"p:lua"])).await?,
      b"*4\r\n:5\r\n:5\r\n$5\r\nhi\0\0!\r\n$1\r\n!\r\n"
    );

    // Replication replays APPEND and SETRANGE and commits data with the checkpoint.
    let org = OrgId::new(5);
    let deadline = now_ms() + 60_000;
    let pos = ReplPos::new([b'c'; 40], 10);
    let mut rx = Receiver::open(&store, org).await?;
    rx.apply(
      vec![
        Action::FullResync(pos),
        Action::Snapshot(SnapshotEntry {
          db_id: 0,
          key: b"k".to_vec(),
          expire_at_ms: Some(deadline),
          value: SnapshotValue::String(b"ab".to_vec()),
        }),
        Action::Streaming,
      ],
      10,
    )
    .await?;
    rx.apply(
      vec![
        write_act(24, &[b"APPEND", b"k", b"cd"]),
        write_act(44, &[b"SETRANGE", b"k", b"6", b"z"]),
        write_act(60, &[b"APPEND", b"e", b""]),
      ],
      60,
    )
    .await?;
    let ckpt = Checkpoint::load(&store, org)
      .await?
      .ok_or("missing checkpoint")?;
    assert_eq!(ckpt.pos.offset, 60);
    let mut reader = replica_session(org, ckpt.generation);
    assert_eq!(
      run_bytes(&store, &mut reader, &resp_cmd(&[b"GET", b"k"])).await?,
      resp_bulk(b"abcd\0\0z")
    );
    assert_eq!(
      run(&store, &mut reader, "STRLEN k\r\nEXISTS e\r\nSTRLEN e\r\n").await?,
      ":7\r\n:1\r\n:0\r\n"
    );
    assert!(parse_pttl(&run(&store, &mut reader, "PTTL k\r\n").await?)? > 0);

    // A failing write rolls back both data and checkpoint atomically.
    let mut rx2 = Receiver::open(&store, org).await?;
    assert!(
      rx2
        .apply(
          vec![
            Action::Continue(None),
            write_act(72, &[b"APPEND", b"k", b"!"]),
            write_act(88, &[b"SETRANGE", b"k", b"-1", b"x"]),
          ],
          88,
        )
        .await
        .is_err()
    );
    assert_eq!(Checkpoint::load(&store, org).await?, Some(ckpt));
    assert_eq!(
      run_bytes(&store, &mut reader, &resp_cmd(&[b"GET", b"k"])).await?,
      resp_bulk(b"abcd\0\0z")
    );
    TestResult::Ok(())
  })
}
