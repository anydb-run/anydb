//! Integration tests for `VK3_33`: Valkey 9.2 stream core commands.

use std::error::Error;

use anydb_base::{DatabaseId, OrgId, UserId, now_ms};
use anydb_mock_kv::MemKvStore;
use anydb_valkey_engine::{
  Access, Meter, Session,
  replica::{Checkpoint, Receiver},
};
use anydb_valkey_lua::ScriptStore;
use anydb_valkey_repl::{ReplPos, ReplicaAction as Action, ReplicaApply, ReplicaWrite};
use hio::MockRuntime;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn Error>>;

const SYNTAX_ERR: &str = "-ERR syntax error\r\n";
const WRONGTYPE_ERR: &str =
  "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
const NO_SUCH_KEY_ERR: &str = "-ERR no such key\r\n";
const INVALID_ID_ERR: &str = "-ERR Invalid stream ID specified as stream command argument\r\n";
const ID_GT_ZERO_ERR: &str = "-ERR The ID specified in XADD must be greater than 0-0\r\n";
const ID_NOT_GREATER_ERR: &str =
  "-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n";
const ID_EXHAUSTED_ERR: &str =
  "-ERR The stream has exhausted the last possible ID, unable to add more items\r\n";
const BAD_LIMIT_ERR: &str = "-ERR The LIMIT argument must be >= 0.\r\n";
const BAD_NUMIDS_ERR: &str = "-ERR numids must be greater than zero\r\n";
const BAD_ENTRIES_ADDED_ERR: &str = "-ERR entries_added must be positive\r\n";
const BAD_XINFO_COUNT_ERR: &str = "-ERR COUNT must be non-negative\r\n";
const SETID_SMALLER_TOP_ERR: &str =
  "-ERR The ID specified in XSETID is smaller than the target stream top item\r\n";
const SETID_SMALLER_LEN_ERR: &str =
  "-ERR The entries_added specified in XSETID is smaller than the target stream length\r\n";
const SETID_SMALLER_MAX_DEL_ERR: &str =
  "-ERR The ID specified in XSETID is smaller than provided max-deleted-entry-id\r\n";
const INTEGER_ERR: &str = "-ERR value is not an integer or out of range\r\n";

fn session(org: OrgId, generation: u64) -> Session {
  Session {
    org,
    resource: DatabaseId::new(1),
    user: UserId::new(1),
    generation,
    db: 0,
    access: Access {
      prefix: b"s:".to_vec(),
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

fn parse_bulk(reply: &str) -> Result<String, Box<dyn Error>> {
  let rest = reply.strip_prefix('$').ok_or("expected bulk reply")?;
  let nl = rest.find("\r\n").ok_or("missing crlf")?;
  let len: usize = rest[..nl].parse()?;
  let body = &rest[nl + 2..nl + 2 + len];
  Ok(body.to_string())
}

fn write_act(offset: u64, cmd: &[&[u8]]) -> Action {
  Action::Write(ReplicaWrite {
    offset: Some(offset),
    arg_li: cmd.iter().map(|x| x.to_vec()).collect(),
  })
}

type EntryId = (u64, u64);

fn parse_id(raw: &str) -> Result<EntryId, Box<dyn Error>> {
  let (ms, seq) = raw.split_once('-').ok_or("expected ms-seq id")?;
  Ok((ms.parse()?, seq.parse()?))
}

#[test]
fn xadd_auto_explicit_same_ms_clock_regression_and_max_id() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(OrgId::new(1), 1);

    // NOMKSTREAM on missing key does nothing.
    assert_eq!(
      run(
        &store,
        &mut s,
        "XADD s:ev NOMKSTREAM * a 1\r\nXLEN s:ev\r\nEXISTS s:ev\r\n"
      )
      .await?,
      "$-1\r\n:0\r\n:0\r\n"
    );

    // 0-* emits 0-1, explicit 0-0 and duplicates are rejected.
    assert_eq!(
      run(
        &store,
        &mut s,
        "XADD s:ev 0-0 a 1\r\n\
         XADD s:ev 0-* a 1 b 2\r\n\
         XADD s:ev 0-* a 3 a 4\r\n\
         XADD s:ev 0-2 a 5\r\n\
         XADD s:ev 100 a 6\r\n\
         XADD s:ev 100-* a 7\r\n\
         XADD s:ev 99-* a 8\r\n\
         XLEN s:ev\r\n"
      )
      .await?,
      format!(
        "{ID_GT_ZERO_ERR}$3\r\n0-1\r\n$3\r\n0-2\r\n{ID_NOT_GREATER_ERR}\
         $5\r\n100-0\r\n$5\r\n100-1\r\n{ID_NOT_GREATER_ERR}:4\r\n"
      )
    );

    // Clock regression: advance top id far ahead of wall clock, then auto-append with `*`.
    let future_ms = now_ms() + 100_000;
    assert_eq!(
      run(&store, &mut s, &format!("XADD s:reg {future_ms}-5 k v\r\n")).await?,
      format!("${}\r\n{future_ms}-5\r\n", format!("{future_ms}-5").len())
    );
    let r1 = parse_bulk(&run(&store, &mut s, "XADD s:reg * k 1\r\n").await?)?;
    let r2 = parse_bulk(&run(&store, &mut s, "XADD s:reg * k 2\r\n").await?)?;
    assert_eq!(parse_id(&r1)?, (future_ms, 6));
    assert_eq!(parse_id(&r2)?, (future_ms, 7));

    // Rollover when seq == u64::MAX and ms < u64::MAX, then exhaust at MAX_ID.
    let roll_id = format!("{}-{}", future_ms + 1, u64::MAX);
    assert_eq!(
      run(&store, &mut s, &format!("XADD s:max {roll_id} a 1\r\n")).await?,
      format!("${}\r\n{roll_id}\r\n", roll_id.len())
    );
    let rolled = parse_bulk(&run(&store, &mut s, "XADD s:max * a 2\r\n").await?)?;
    assert_eq!(parse_id(&rolled)?, (future_ms + 2, 0));
    let max_id = format!("{}-{}", u64::MAX, u64::MAX);
    assert_eq!(
      run(&store, &mut s, &format!("XADD s:max {max_id} a 3\r\n")).await?,
      format!("${}\r\n{max_id}\r\n", max_id.len())
    );
    assert_eq!(
      run(&store, &mut s, "XADD s:max * a 4\r\n").await?,
      ID_EXHAUSTED_ERR
    );
    assert_eq!(
      run(
        &store,
        &mut s,
        &format!("XADD s:max {}-* a 5\r\n", u64::MAX)
      )
      .await?,
      ID_EXHAUSTED_ERR
    );
    TestResult::Ok(())
  })
}

#[test]
fn xrange_xrevrange_open_intervals_count_and_binary_fields() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(OrgId::new(2), 1);

    assert_eq!(
      run(
        &store,
        &mut s,
        "XADD s:r 100-0 f1 v1\r\n\
         XADD s:r 100-1 f2 v2\r\n\
         XADD s:r 200-0 f3 v3\r\n\
         XADD s:r 200-1 f4 v4\r\n\
         XADD s:r 300-0 f5 v5\r\n"
      )
      .await?,
      "$5\r\n100-0\r\n$5\r\n100-1\r\n$5\r\n200-0\r\n$5\r\n200-1\r\n$5\r\n300-0\r\n"
    );

    // Inclusive, open interval `(100-0`, `(200`, `COUNT`, and negative `COUNT`.
    assert_eq!(
      run(
        &store,
        &mut s,
        "XRANGE s:r (100-0 (200\r\n\
         XRANGE s:r - + COUNT 2\r\n\
         XREVRANGE s:r (200-1 100 COUNT 2\r\n\
         XRANGE s:r 300-0 100-0\r\n\
         XRANGE s:r - + COUNT 0\r\n\
         XRANGE s:r - + COUNT -1\r\n\
         XRANGE s:r (18446744073709551615-18446744073709551615 +\r\n\
         XRANGE s:r - (0-0\r\n\
         XRANGE s:missing - +\r\n"
      )
      .await?,
      "*1\r\n*2\r\n$5\r\n100-1\r\n*2\r\n$2\r\nf2\r\n$2\r\nv2\r\n\
       *2\r\n*2\r\n$5\r\n100-0\r\n*2\r\n$2\r\nf1\r\n$2\r\nv1\r\n\
       *2\r\n$5\r\n100-1\r\n*2\r\n$2\r\nf2\r\n$2\r\nv2\r\n\
       *2\r\n*2\r\n$5\r\n200-0\r\n*2\r\n$2\r\nf3\r\n$2\r\nv3\r\n\
       *2\r\n$5\r\n100-1\r\n*2\r\n$2\r\nf2\r\n$2\r\nv2\r\n\
       *0\r\n*0\r\n*0\r\n*0\r\n*0\r\n*0\r\n"
    );

    // Binary empty field/value and embedded NUL bytes preserved with duplicates.
    let add = resp_cmd(&[
      b"XADD",
      b"s:bin",
      b"1-0",
      b"",
      b"\x00\xff",
      b"k\x00",
      b"",
      b"",
      b"dup",
    ]);
    assert_eq!(run_bytes(&store, &mut s, &add).await?, b"$3\r\n1-0\r\n");
    let got = run_bytes(
      &store,
      &mut s,
      &resp_cmd(&[b"XRANGE", b"s:bin", b"-", b"+"]),
    )
    .await?;
    assert!(got.windows(2).any(|w| w == b"\x00\xff"));
    assert!(got.windows(3).any(|w| w == b"dup"));
    TestResult::Ok(())
  })
}

#[test]
fn xdel_xdelex_xtrim_empty_stream_persistence_and_xsetid() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(OrgId::new(3), 1);

    assert_eq!(
      run(
        &store,
        &mut s,
        "XADD s:t 1-0 a 1\r\n\
         XADD s:t 2-0 a 2\r\n\
         XADD s:t 3-0 a 3\r\n\
         XADD s:t 4-0 a 4\r\n\
         XADD s:t 5-0 a 5\r\n\
         XDEL s:t 1-0 1-0 99-0\r\n\
         XDELEX s:t KEEPREF IDS 2 2-0 99-0\r\n\
         XDELEX s:t DELREF IDS 2 3-0 3-0\r\n\
         XDELEX s:t ACKED IDS 1 88-0\r\n\
         XDELEX s:missing IDS 2 1-0 2-0\r\n\
         XLEN s:t\r\n"
      )
      .await?,
      "$3\r\n1-0\r\n$3\r\n2-0\r\n$3\r\n3-0\r\n$3\r\n4-0\r\n$3\r\n5-0\r\n\
       :1\r\n\
       *2\r\n:1\r\n:-1\r\n\
       *2\r\n:1\r\n:-1\r\n\
       *1\r\n:-1\r\n\
       *2\r\n:-1\r\n:-1\r\n\
       :2\r\n"
    );

    // XTRIM MAXLEN = / ~ / LIMIT and MINID.
    assert_eq!(
      run(
        &store,
        &mut s,
        "XADD s:t 6-0 a 6\r\n\
         XADD s:t 7-0 a 7\r\n\
         XTRIM s:t MAXLEN ~ 1 LIMIT 1\r\n\
         XTRIM s:t MINID = 6-0\r\n\
         XTRIM s:t MAXLEN 0\r\n\
         EXISTS s:t\r\n\
         XLEN s:t\r\n\
         XADD s:t 7-0 a 8\r\n"
      )
      .await?,
      "$3\r\n6-0\r\n$3\r\n7-0\r\n:1\r\n:1\r\n:2\r\n:1\r\n:0\r\n".to_string() + ID_NOT_GREATER_ERR
    );

    // XADD with inline MAXLEN 0 keeps empty stream and last_id monotonic.
    assert_eq!(
      run(
        &store,
        &mut s,
        "XADD s:empty MAXLEN 0 50-0 a 1\r\n\
         EXISTS s:empty\r\n\
         XLEN s:empty\r\n\
         XADD s:empty 50-0 a 2\r\n"
      )
      .await?,
      format!("$4\r\n50-0\r\n:1\r\n:0\r\n{ID_NOT_GREATER_ERR}")
    );

    // XSETID updates metadata and rejects regressions.
    assert_eq!(
      run(
        &store,
        &mut s,
        "XSETID s:missing 1-0\r\n\
         XSETID s:empty 49-0\r\n\
         XSETID s:empty 60-0 ENTRIESADDED 5 MAXDELETEDID 55-0\r\n\
         XSETID s:empty 60-0 MAXDELETEDID 61-0\r\n\
         XADD s:empty 60-1 a 1\r\n\
         XSETID s:empty 60-1 ENTRIESADDED 0\r\n"
      )
      .await?,
      format!(
        "{NO_SUCH_KEY_ERR}{SETID_SMALLER_TOP_ERR}+OK\r\n\
         {SETID_SMALLER_MAX_DEL_ERR}$4\r\n60-1\r\n{SETID_SMALLER_LEN_ERR}"
      )
    );
    TestResult::Ok(())
  })
}

#[test]
fn xinfo_stream_wrongtype_and_error_matrix() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(OrgId::new(4), 1);

    assert_eq!(
      run(
        &store,
        &mut s,
        "XADD s:i 10-0 k1 v1\r\n\
         XADD s:i 20-0 k2 v2\r\n\
         XDEL s:i 10-0\r\n"
      )
      .await?,
      "$4\r\n10-0\r\n$4\r\n20-0\r\n:1\r\n"
    );

    let info = run(&store, &mut s, "XINFO STREAM s:i\r\n").await?;
    assert!(info.contains("last-generated-id\r\n$4\r\n20-0\r\n"));
    assert!(info.contains("max-deleted-entry-id\r\n$4\r\n10-0\r\n"));
    assert!(info.contains("entries-added\r\n:2\r\n"));
    assert!(info.contains("recorded-first-entry-id\r\n$4\r\n20-0\r\n"));
    assert!(info.contains("first-entry"));
    assert!(info.contains("last-entry"));

    let full = run(&store, &mut s, "XINFO STREAM s:i FULL COUNT 1\r\n").await?;
    assert!(full.contains("entries"));
    assert!(full.contains("groups"));
    assert!(full.contains("20-0"));

    // Missing key & WRONGTYPE checks.
    assert_eq!(
      run(
        &store,
        &mut s,
        "XINFO STREAM s:missing\r\n\
         SET s:str hello\r\n\
         XLEN s:str\r\n\
         XADD s:str * a 1\r\n\
         XRANGE s:str - +\r\n\
         XDEL s:str 1-0\r\n\
         XTRIM s:str MAXLEN 1\r\n\
         XINFO STREAM s:str\r\n"
      )
      .await?,
      format!(
        "{NO_SUCH_KEY_ERR}+OK\r\n{WRONGTYPE_ERR}{WRONGTYPE_ERR}{WRONGTYPE_ERR}\
         {WRONGTYPE_ERR}{WRONGTYPE_ERR}{WRONGTYPE_ERR}"
      )
    );

    // Exhaustive syntax / option / illegal combination checks.
    assert_eq!(
      run(
        &store,
        &mut s,
        "XADD s:e * a\r\n\
         XADD s:e (- a 1\r\n\
         XADD s:e MAXLEN = 5 LIMIT 10 * a 1\r\n\
         XADD s:e MAXLEN 5 LIMIT 10 * a 1\r\n\
         XADD s:e MAXLEN ~ 5 LIMIT -1 * a 1\r\n\
         XADD s:e MAXLEN abc * a 1\r\n\
         XTRIM s:e BAD 5\r\n\
         XTRIM s:e MAXLEN 5 extra\r\n\
         XDELEX s:e KEEPREF DELREF IDS 1 1-0\r\n\
         XDELEX s:e IDS 0 1-0\r\n\
         XDELEX s:e IDS 2 1-0\r\n\
         XRANGE s:e (- +\r\n\
         XRANGE s:e - (+ \r\n\
         XRANGE s:e - + BAD 1\r\n\
         XSETID s:e 1-0 ENTRIESADDED -1\r\n\
         XSETID s:e 1-0 ENTRIESADDED 1 ENTRIESADDED 2\r\n\
         XINFO STREAM s:i COUNT 1\r\n\
         XINFO STREAM s:i FULL COUNT -1\r\n"
      )
      .await?,
      format!(
        "{SYNTAX_ERR}{INVALID_ID_ERR}{SYNTAX_ERR}{SYNTAX_ERR}{BAD_LIMIT_ERR}{INTEGER_ERR}\
         {SYNTAX_ERR}{SYNTAX_ERR}{SYNTAX_ERR}{BAD_NUMIDS_ERR}{SYNTAX_ERR}\
         {INVALID_ID_ERR}{INVALID_ID_ERR}{SYNTAX_ERR}{BAD_ENTRIES_ADDED_ERR}{SYNTAX_ERR}\
         {SYNTAX_ERR}{BAD_XINFO_COUNT_ERR}"
      )
    );
    TestResult::Ok(())
  })
}

#[test]
fn scripts_large_pagination_and_replica_replay_commit_atomically() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(OrgId::new(5), 1);

    // >256 entries exercise multi-page forward scan, reverse scan, and trim pagination.
    for i in 1..=270_u64 {
      let id = format!("{i}-0");
      let val = format!("v{i}");
      let cmd = resp_cmd(&[b"XADD", b"s:big", id.as_bytes(), b"n", val.as_bytes()]);
      assert_eq!(
        run_bytes(&store, &mut s, &cmd).await?,
        format!("${}\r\n{id}\r\n", id.len()).into_bytes()
      );
    }
    assert_eq!(run(&store, &mut s, "XLEN s:big\r\n").await?, ":270\r\n");
    let fwd = run(&store, &mut s, "XRANGE s:big - +\r\n").await?;
    assert!(fwd.starts_with("*270\r\n"));
    let rev = run(&store, &mut s, "XREVRANGE s:big + -\r\n").await?;
    assert!(rev.starts_with("*270\r\n"));
    assert!(rev.contains("270-0"));
    assert_eq!(
      run(&store, &mut s, "XTRIM s:big MAXLEN 5\r\nXLEN s:big\r\n").await?,
      ":265\r\n:5\r\n"
    );

    // Lua script access.
    let lua = b"local id = redis.call('XADD', KEYS[1], '10-0', 'f', 'v'); \
      return {id, redis.call('XLEN', KEYS[1])}";
    assert_eq!(
      run_bytes(&store, &mut s, &resp_cmd(&[b"EVAL", lua, b"1", b"s:lua"])).await?,
      b"*2\r\n$4\r\n10-0\r\n:1\r\n"
    );

    // Replica replay using primary's explicit-ID propagation form commits data + checkpoint.
    let org = OrgId::new(6);
    let pos = ReplPos::new([b'a'; 40], 10);
    let mut rx = Receiver::open(&store, org).await?;
    rx.apply(vec![Action::FullResync(pos), Action::Streaming], 10)
      .await?;
    rx.apply(
      vec![
        write_act(20, &[b"XADD", b"ev", b"100-0", b"a", b"1"]),
        write_act(40, &[b"XADD", b"ev", b"100-1", b"a", b"2"]),
        write_act(60, &[b"XADD", b"ev", b"100-2", b"a", b"3"]),
        write_act(80, &[b"XDEL", b"ev", b"100-0"]),
        write_act(100, &[b"XTRIM", b"ev", b"MINID", b"=", b"100-2"]),
      ],
      100,
    )
    .await?;
    let ckpt = Checkpoint::load(&store, org)
      .await?
      .ok_or("missing checkpoint")?;
    assert_eq!(ckpt.pos.offset, 100);
    let mut reader = replica_session(org, ckpt.generation);
    assert_eq!(
      run(&store, &mut reader, "XLEN ev\r\nXRANGE ev - +\r\n").await?,
      ":1\r\n*1\r\n*2\r\n$5\r\n100-2\r\n*2\r\n$1\r\na\r\n$1\r\n3\r\n"
    );

    // Failed write rolls back both stream mutation and checkpoint atomically.
    let mut rx2 = Receiver::open(&store, org).await?;
    assert!(
      rx2
        .apply(
          vec![
            Action::Continue(None),
            write_act(120, &[b"XADD", b"ev", b"100-3", b"a", b"4"]),
            write_act(140, &[b"XSETID", b"ev", b"1-0"]),
          ],
          140,
        )
        .await
        .is_err()
    );
    assert_eq!(Checkpoint::load(&store, org).await?, Some(ckpt));
    assert_eq!(run(&store, &mut reader, "XLEN ev\r\n").await?, ":1\r\n");
    TestResult::Ok(())
  })
}
