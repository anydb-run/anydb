//! Integration tests for `VK3_08`: conditional string updates, old-value return and deletes.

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
use hio::{MockRuntime, join};
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn Error>>;

const SYNTAX_ERR: &str = "-ERR syntax error\r\n";
const INTEGER_ERR: &str = "-ERR value is not an integer or out of range\r\n";
const WRONGTYPE_ERR: &str =
  "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
const STORAGE_ERR: &str = "-ERR storage error\r\n";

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
fn set_ext_handles_ifeq_ifne_get_expiry_and_wrongtype() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(OrgId::new(1), 1);

    // IFEQ with GET returns old value on match and updates value and TTL.
    assert_eq!(
      run(
        &store,
        &mut s,
        "SET p:k old PX 60000\r\nSET p:k v IFEQ old GET KEEPTTL\r\nGET p:k\r\n"
      )
      .await?,
      "+OK\r\n$3\r\nold\r\n$1\r\nv\r\n"
    );
    assert!(parse_pttl(&run(&store, &mut s, "PTTL p:k\r\n").await?)? > 0);

    // Failed IFEQ leaves value and TTL untouched, and still returns old value with GET.
    let before = parse_pttl(&run(&store, &mut s, "PTTL p:k\r\n").await?)?;
    assert_eq!(
      run(
        &store,
        &mut s,
        "SET p:k bad IFEQ wrong GET EX 10\r\nSET p:k bad IFEQ wrong\r\nGET p:k\r\n"
      )
      .await?,
      "$1\r\nv\r\n$-1\r\n$1\r\nv\r\n"
    );
    let after = parse_pttl(&run(&store, &mut s, "PTTL p:k\r\n").await?)?;
    assert!(after > 10_000 && after <= before);

    // IFNE succeeds on missing and expired keys, and aborts when equal.
    assert_eq!(
      run(
        &store,
        &mut s,
        "SET p:miss a IFNE x GET\r\nSET p:miss b IFNE a GET\r\nGET p:miss\r\n\
         SET p:miss c IFNE x GET\r\nGET p:miss\r\n"
      )
      .await?,
      "$-1\r\n$1\r\na\r\n$1\r\na\r\n$1\r\na\r\n$1\r\nc\r\n"
    );
    assert_eq!(
      run(
        &store,
        &mut s,
        "SET p:exp old\r\nPEXPIREAT p:exp 1\r\n\
         SET p:exp new IFEQ old GET\r\nSET p:exp new IFNE old GET\r\nGET p:exp\r\n"
      )
      .await?,
      "+OK\r\n:1\r\n$-1\r\n$-1\r\n$3\r\nnew\r\n"
    );

    // Option ordering is flexible and comparison values may match option keywords.
    assert_eq!(
      run(
        &store,
        &mut s,
        "SET p:kw GET\r\nSET p:kw next GET EX 30 IFEQ GET\r\nGET p:kw\r\n"
      )
      .await?,
      "+OK\r\n$3\r\nGET\r\n$4\r\nnext\r\n"
    );
    assert!(parse_pttl(&run(&store, &mut s, "PTTL p:kw\r\n").await?)? > 0);

    // Unconditional SET clears an existing TTL, and a past positive EXAT deletes immediately.
    assert_eq!(
      run(
        &store,
        &mut s,
        "SET p:kw plain\r\nPTTL p:kw\r\nSET p:kw gone EXAT 1 GET\r\nEXISTS p:kw\r\n\
         SET p:never gone EXAT 1\r\nEXISTS p:never\r\n"
      )
      .await?,
      "+OK\r\n:-1\r\n$5\r\nplain\r\n:0\r\n+OK\r\n:0\r\n"
    );

    // NX/XX/GET/IFEQ/IFNE behavior against a non-string key.
    assert_eq!(
      run(
        &store,
        &mut s,
        "HSET p:h f v\r\nSET p:h x NX\r\nSET p:h x NX GET\r\n\
         SET p:h x XX GET\r\nSET p:h x IFEQ v\r\nSET p:h x IFNE v\r\n\
         HGET p:h f\r\nSET p:h x XX\r\nGET p:h\r\n"
      )
      .await?,
      format!(
        ":1\r\n$-1\r\n{WRONGTYPE_ERR}{WRONGTYPE_ERR}{WRONGTYPE_ERR}{WRONGTYPE_ERR}$1\r\nv\r\n+OK\r\n$1\r\nx\r\n"
      )
    );

    // Duplicate/conflicting flags, missing arguments and invalid expiry values fail.
    let syntax_cases = [
      "SET p:e 1 NX XX\r\n",
      "SET p:e 1 NX IFEQ a\r\n",
      "SET p:e 1 IFEQ a IFNE b\r\n",
      "SET p:e 1 IFEQ a IFEQ a\r\n",
      "SET p:e 1 IFEQ\r\n",
      "SET p:e 1 IFNE\r\n",
      "SET p:e 1 EX 10 PX 20\r\n",
      "SET p:e 1 EX 10 KEEPTTL\r\n",
      "SET p:e 1 KEEPTTL KEEPTTL\r\n",
      "SET p:e 1 EX\r\n",
      "SET p:e 1 UNKNOWN\r\n",
    ];
    for cmd in syntax_cases {
      assert_eq!(run(&store, &mut s, cmd).await?, SYNTAX_ERR, "cmd: {cmd}");
    }
    for cmd in [
      "SET p:e 1 EX 0\r\n",
      "SET p:e 1 PX -1\r\n",
      "SET p:e 1 EX +5\r\n",
      "SET p:e 1 EX 01\r\n",
      "SET p:e 1 PXAT 9223372036854775808\r\n",
      "SET p:e 1 EX abc\r\n",
    ] {
      assert_eq!(run(&store, &mut s, cmd).await?, INTEGER_ERR, "cmd: {cmd}");
    }
    TestResult::Ok(())
  })
}

#[test]
fn getdel_getex_getset_setnx_setex_psetex_cover_branches_and_errors() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(OrgId::new(2), 1);

    // GETDEL returns and removes string values; misses on absent/expired; errors on wrong type.
    assert_eq!(
      run(
        &store,
        &mut s,
        "GETDEL p:none\r\nSET p:gd hello\r\nGETDEL p:gd\r\nEXISTS p:gd\r\n\
         SET p:gde old\r\nPEXPIREAT p:gde 1\r\nGETDEL p:gde\r\n\
         HSET p:h f v\r\nGETDEL p:h\r\nHGET p:h f\r\n"
      )
      .await?,
      format!("$-1\r\n+OK\r\n$5\r\nhello\r\n:0\r\n+OK\r\n:1\r\n$-1\r\n:1\r\n{WRONGTYPE_ERR}$1\r\nv\r\n")
    );

    // GETEX without options preserves TTL; EX/PX/EXAT/PXAT/PERSIST update or clear TTL.
    let future_sec = (now_ms() / 1000) + 120;
    let future_ms = now_ms() + 90_000;
    assert_eq!(
      run(&store, &mut s, "SET p:gx val PX 60000\r\nGETEX p:gx\r\n").await?,
      "+OK\r\n$3\r\nval\r\n"
    );
    assert!(parse_pttl(&run(&store, &mut s, "PTTL p:gx\r\n").await?)? > 0);
    assert_eq!(
      run(&store, &mut s, "GETEX p:gx PERSIST\r\nPTTL p:gx\r\n").await?,
      "$3\r\nval\r\n:-1\r\n"
    );
    assert_eq!(
      run(&store, &mut s, "GETEX p:gx PERSIST\r\nPTTL p:gx\r\n").await?,
      "$3\r\nval\r\n:-1\r\n"
    );
    assert_eq!(
      run(&store, &mut s, "GETEX p:gx EX 30\r\n").await?,
      "$3\r\nval\r\n"
    );
    assert!(parse_pttl(&run(&store, &mut s, "PTTL p:gx\r\n").await?)? > 0);
    assert_eq!(
      run(&store, &mut s, "GETEX p:gx PX 45000\r\n").await?,
      "$3\r\nval\r\n"
    );
    assert!(parse_pttl(&run(&store, &mut s, "PTTL p:gx\r\n").await?)? > 30_000);
    assert_eq!(
      run(&store, &mut s, &format!("GETEX p:gx EXAT {future_sec}\r\n")).await?,
      "$3\r\nval\r\n"
    );
    assert!(parse_pttl(&run(&store, &mut s, "PTTL p:gx\r\n").await?)? > 60_000);
    assert_eq!(
      run(&store, &mut s, &format!("GETEX p:gx PXAT {future_ms}\r\n")).await?,
      "$3\r\nval\r\n"
    );
    assert!(parse_pttl(&run(&store, &mut s, "PTTL p:gx\r\n").await?)? > 60_000);
    assert_eq!(
      run(&store, &mut s, "GETEX p:gx EXAT 1\r\nEXISTS p:gx\r\n").await?,
      "$3\r\nval\r\n:0\r\n"
    );
    assert_eq!(
      run(
        &store,
        &mut s,
        "GETEX p:missing EX 10\r\nEXISTS p:missing\r\n\
         GETEX p:missing EX 0\r\nGETEX p:missing KEEPTTL\r\n\
         GETEX p:missing EX 10 PX 20\r\nGETEX p:missing PERSIST 1\r\n\
         GETEX p:h EX 10\r\nPTTL p:h\r\n"
      )
      .await?,
      format!("$-1\r\n:0\r\n{INTEGER_ERR}{SYNTAX_ERR}{SYNTAX_ERR}{SYNTAX_ERR}{WRONGTYPE_ERR}:-1\r\n")
    );

    // GETSET returns old value and clears TTL; refuses non-string keys.
    let gs_deadline = now_ms() + 60_000;
    assert_eq!(
      run(
        &store,
        &mut s,
        &format!(
          "GETSET p:gs first\r\nPEXPIREAT p:gs {gs_deadline}\r\nGETSET p:gs second\r\n\
           GET p:gs\r\nPTTL p:gs\r\nSET p:gse old\r\nPEXPIREAT p:gse 1\r\n\
           GETSET p:gse fresh\r\nGETSET p:h x\r\nHGET p:h f\r\n"
        )
      )
      .await?,
      format!(
        "$-1\r\n:1\r\n$5\r\nfirst\r\n$6\r\nsecond\r\n:-1\r\n+OK\r\n:1\r\n$-1\r\n{WRONGTYPE_ERR}$1\r\nv\r\n"
      )
    );

    // SETNX treats non-string keys as existing and preserves value and TTL on conflict.
    let nx_deadline = now_ms() + 60_000;
    assert_eq!(
      run(
        &store,
        &mut s,
        &format!(
          "SETNX p:nx one\r\nPEXPIREAT p:nx {nx_deadline}\r\nSETNX p:nx two\r\nGET p:nx\r\n\
           SET p:nxe old\r\nPEXPIREAT p:nxe 1\r\nSETNX p:nxe new\r\nPTTL p:nxe\r\n\
           SETNX p:h x\r\nHGET p:h f\r\n"
        )
      )
      .await?,
      ":1\r\n:1\r\n:0\r\n$3\r\none\r\n+OK\r\n:1\r\n:1\r\n:-1\r\n:0\r\n$1\r\nv\r\n"
    );
    assert!(parse_pttl(&run(&store, &mut s, "PTTL p:nx\r\n").await?)? > 0);

    // SETEX and PSETEX share the same expire validation and overwrite existing TTL.
    assert_eq!(
      run(
        &store,
        &mut s,
        "SETEX p:se 30 a\r\nPSETEX p:pse 45000 b\r\nGET p:se\r\nGET p:pse\r\n\
         SETEX p:se 0 x\r\nPSETEX p:pse -5 x\r\nSETEX p:se 01 x\r\n"
      )
      .await?,
      format!("+OK\r\n+OK\r\n$1\r\na\r\n$1\r\nb\r\n{INTEGER_ERR}{INTEGER_ERR}{INTEGER_ERR}")
    );
    assert!(parse_pttl(&run(&store, &mut s, "PTTL p:se\r\n").await?)? > 0);
    assert!(parse_pttl(&run(&store, &mut s, "PTTL p:pse\r\n").await?)? > 0);
    TestResult::Ok(())
  })
}

#[test]
fn delex_delifeq_and_binary_roundtrip_work_atomically() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(OrgId::new(3), 1);

    // DELEX IFEQ/IFNE and DELIFEQ handle match, mismatch, missing, expired and wrong type.
    assert_eq!(
      run(
        &store,
        &mut s,
        "DELEX p:none IFEQ a\r\nDELEX p:none IFNE a\r\nDELIFEQ p:none a\r\n\
         SET p:d1 val PX 60000\r\nDELEX p:d1 IFEQ other\r\nDELIFEQ p:d1 other\r\n\
         DELEX p:d1 IFNE val\r\nGET p:d1\r\n"
      )
      .await?,
      ":0\r\n:0\r\n:0\r\n+OK\r\n:0\r\n:0\r\n:0\r\n$3\r\nval\r\n"
    );
    assert!(parse_pttl(&run(&store, &mut s, "PTTL p:d1\r\n").await?)? > 0);
    assert_eq!(
      run(
        &store,
        &mut s,
        "DELEX p:d1 IFEQ val\r\nEXISTS p:d1\r\n\
         SET p:d2 val\r\nDELIFEQ p:d2 val\r\nEXISTS p:d2\r\n\
         SET p:d3 val\r\nDELEX p:d3 IFNE other\r\nEXISTS p:d3\r\n\
         SET p:de old\r\nPEXPIREAT p:de 1\r\nDELEX p:de IFEQ old\r\nDELEX p:de IFNE other\r\n\
         HSET p:h f v\r\nDELEX p:h IFEQ v\r\nDELEX p:h IFNE v\r\nDELIFEQ p:h v\r\nHGET p:h f\r\n"
      )
      .await?,
      format!(
        ":1\r\n:0\r\n+OK\r\n:1\r\n:0\r\n+OK\r\n:1\r\n:0\r\n+OK\r\n:1\r\n:0\r\n:0\r\n\
         :1\r\n{WRONGTYPE_ERR}{WRONGTYPE_ERR}{WRONGTYPE_ERR}$1\r\nv\r\n"
      )
    );

    // Unsupported DELEX operators (including non-Valkey digest flags) return syntax error.
    for cmd in [
      "DELEX p:d1 IFDEQ deadbeef\r\n",
      "DELEX p:d1 IFDNE deadbeef\r\n",
      "DELEX p:d1 FOO bar\r\n",
    ] {
      assert_eq!(run(&store, &mut s, cmd).await?, SYNTAX_ERR, "cmd: {cmd}");
    }

    // Binary keys and values containing NUL and CRLF round-trip across conditional ops.
    let key = b"p:bin\x00\xff";
    let v1 = b"\x00\x01\r\n\xff";
    let v2 = b"\xfe\x00\x02";
    assert_eq!(
      run_bytes(&store, &mut s, &resp_cmd(&[b"SETNX", key, v1])).await?,
      b":1\r\n"
    );
    assert_eq!(
      run_bytes(
        &store,
        &mut s,
        &resp_cmd(&[b"SET", key, v2, b"IFEQ", v1, b"GET"])
      )
      .await?,
      resp_bulk(v1)
    );
    assert_eq!(
      run_bytes(&store, &mut s, &resp_cmd(&[b"GETDEL", key])).await?,
      resp_bulk(v2)
    );
    assert_eq!(
      run_bytes(&store, &mut s, &resp_cmd(&[b"SETEX", key, b"30", v1])).await?,
      b"+OK\r\n"
    );
    assert_eq!(
      run_bytes(&store, &mut s, &resp_cmd(&[b"DELIFEQ", key, v2])).await?,
      b":0\r\n"
    );
    assert_eq!(
      run_bytes(&store, &mut s, &resp_cmd(&[b"DELIFEQ", key, v1])).await?,
      b":1\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn concurrent_compare_and_set_allows_only_one_winner() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s1 = session(OrgId::new(4), 1);
    let mut s2 = session(OrgId::new(4), 1);
    assert_eq!(run(&store, &mut s1, "SET p:cas init\r\n").await?, "+OK\r\n");

    let (r1, r2) = join(
      run(&store, &mut s1, "SET p:cas left IFEQ init\r\n"),
      run(&store, &mut s2, "SET p:cas right IFEQ init\r\n"),
    )
    .await;
    let r1 = r1?;
    let r2 = r2?;
    let left_won = r1 == "+OK\r\n";
    let right_won = r2 == "+OK\r\n";
    assert!(left_won ^ right_won, "r1={r1:?} r2={r2:?}");
    let loser = if left_won { &r2 } else { &r1 };
    assert!(
      loser == "$-1\r\n" || loser == STORAGE_ERR,
      "loser={loser:?}"
    );
    let expected = if left_won {
      "$4\r\nleft\r\n"
    } else {
      "$5\r\nright\r\n"
    };
    assert_eq!(run(&store, &mut s1, "GET p:cas\r\n").await?, expected);

    // Concurrent SETNX also admits only one writer.
    let (n1, n2) = join(
      run(&store, &mut s1, "SETNX p:once a\r\n"),
      run(&store, &mut s2, "SETNX p:once b\r\n"),
    )
    .await;
    let n1 = n1?;
    let n2 = n2?;
    let a_won = n1 == ":1\r\n";
    let b_won = n2 == ":1\r\n";
    assert!(a_won ^ b_won, "n1={n1:?} n2={n2:?}");
    let expected_once = if a_won { "$1\r\na\r\n" } else { "$1\r\nb\r\n" };
    assert_eq!(run(&store, &mut s1, "GET p:once\r\n").await?, expected_once);
    TestResult::Ok(())
  })
}

#[test]
fn scripts_and_replica_replay_commit_string_cond_writes_with_checkpoint() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(OrgId::new(5), 1);

    let lua = b"redis.call('SETNX', KEYS[1], 'v0'); \
      local a = redis.call('SET', KEYS[1], 'v1', 'IFEQ', 'v0', 'GET'); \
      local b = redis.call('GETSET', KEYS[1], 'v2'); \
      local c = redis.call('GETEX', KEYS[1], 'EX', '30'); \
      local d = redis.call('DELEX', KEYS[1], 'IFNE', 'other'); \
      redis.call('SETEX', KEYS[2], '30', 's1'); \
      redis.call('PSETEX', KEYS[3], '30000', 'p1'); \
      local e = redis.call('GETDEL', KEYS[2]); \
      local f = redis.call('DELIFEQ', KEYS[3], 'p1'); \
      return {a, b, c, d, e, f}";
    assert_eq!(
      run_bytes(
        &store,
        &mut s,
        &resp_cmd(&[b"EVAL", lua, b"3", b"p:k1", b"p:k2", b"p:k3"])
      )
      .await?,
      b"*6\r\n$2\r\nv0\r\n$2\r\nv1\r\n$2\r\nv2\r\n:1\r\n$2\r\ns1\r\n:1\r\n"
    );

    // Replica replay commits conditional string writes together with the checkpoint.
    let org = OrgId::new(6);
    let pos = ReplPos::new([b'd'; 40], 10);
    let mut rx = Receiver::open(&store, org).await?;
    rx.apply(
      vec![
        Action::FullResync(pos),
        Action::Snapshot(SnapshotEntry {
          db_id: 0,
          key: b"k".to_vec(),
          expire_at_ms: None,
          value: SnapshotValue::String(b"init".to_vec()),
        }),
        Action::Streaming,
      ],
      10,
    )
    .await?;
    let future_ms = now_ms() + 120_000;
    let future_s = future_ms.to_string();
    rx.apply(
      vec![
        write_act(24, &[b"SET", b"k", b"next", b"IFEQ", b"init", b"GET"]),
        write_act(40, &[b"SETNX", b"nx", b"1"]),
        write_act(56, &[b"SET", b"sx", b"2", b"PXAT", future_s.as_bytes()]),
        write_act(72, &[b"SET", b"px", b"3", b"PXAT", future_s.as_bytes()]),
        write_act(88, &[b"GETEX", b"k", b"PXAT", future_s.as_bytes()]),
        write_act(104, &[b"DELIFEQ", b"nx", b"1"]),
      ],
      104,
    )
    .await?;
    let ckpt = Checkpoint::load(&store, org)
      .await?
      .ok_or("missing checkpoint")?;
    assert_eq!(ckpt.pos.offset, 104);
    let mut reader = replica_session(org, ckpt.generation);
    assert_eq!(
      run(
        &store,
        &mut reader,
        "GET k\r\nEXISTS nx\r\nGET sx\r\nGET px\r\n"
      )
      .await?,
      "$4\r\nnext\r\n:0\r\n$1\r\n2\r\n$1\r\n3\r\n"
    );
    assert!(parse_pttl(&run(&store, &mut reader, "PTTL k\r\n").await?)? > 0);
    assert!(parse_pttl(&run(&store, &mut reader, "PTTL sx\r\n").await?)? > 0);
    assert!(parse_pttl(&run(&store, &mut reader, "PTTL px\r\n").await?)? > 0);

    // A failing write rolls back both conditional writes and checkpoint atomically.
    let mut rx2 = Receiver::open(&store, org).await?;
    assert!(
      rx2
        .apply(
          vec![
            Action::Continue(None),
            write_act(120, &[b"DELEX", b"sx", b"IFEQ", b"2"]),
            write_act(136, &[b"SETEX", b"bad", b"0", b"v"]),
          ],
          136,
        )
        .await
        .is_err()
    );
    assert_eq!(Checkpoint::load(&store, org).await?, Some(ckpt));
    assert_eq!(run(&store, &mut reader, "GET sx\r\n").await?, "$1\r\n2\r\n");
    TestResult::Ok(())
  })
}
