//! Conditional `PEXPIREAT` replay semantics of the inbound receiver.

use std::{
  error::Error,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_base::{DatabaseId, OrgId, UserId};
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

fn session(org: OrgId, resource: u64, generation: u64, db: u64) -> Session {
  Session {
    org,
    resource: DatabaseId::new(resource),
    user: UserId::new(2),
    generation,
    db,
    access: Access {
      read: true,
      write: true,
      script: true,
      replica: true,
      ..Default::default()
    },
    scripts: ScriptStore::new(),
    version: Default::default(),
  }
}

async fn run(
  store: &MemKvStore,
  session: &mut Session,
  raw: &str,
) -> Result<String, Box<dyn Error>> {
  let (tx, _rx) = anydb_usage::channel_pair(1);
  let meter = Meter::new(tx.sink());
  let mut out = LocalBufMut::new();
  let abort = AbortSource::new();
  assert_eq!(
    session
      .pipeline(store, &meter, raw.as_bytes(), &mut out, &abort.token())
      .await?,
    raw.len()
  );
  Ok(str::from_utf8(out.as_slice())?.to_owned())
}

async fn pttl(store: &MemKvStore, session: &mut Session, key: &str) -> Result<i64, Box<dyn Error>> {
  let raw = run(store, session, &format!("PTTL {key}\r\n")).await?;
  let body = raw
    .strip_suffix("\r\n")
    .and_then(|line| line.strip_prefix(':'))
    .ok_or("pttl did not return an integer")?;
  Ok(body.parse()?)
}

fn assert_deadline(pttl_ms: i64, expiry_ms: i64) -> TestResult {
  assert!(pttl_ms > 0, "expected a live deadline, got {pttl_ms} ms");
  let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis() as i64;
  let expected = expiry_ms - now;
  assert!(
    (pttl_ms - expected).abs() < 5_000,
    "pttl {pttl_ms} ms, expected about {expected} ms"
  );
  Ok(())
}

fn snapshot(db_id: u64, value: &[u8]) -> Action {
  Action::Snapshot(SnapshotEntry {
    db_id,
    key: b"x".to_vec(),
    value: SnapshotValue::String(value.to_vec()),
    expire_at_ms: None,
  })
}

fn full(pos: ReplPos, value: &[u8]) -> Vec<Action> {
  vec![
    Action::FullResync(pos),
    snapshot(0, value),
    Action::Streaming,
  ]
}

fn write(offset: u64, cmd: &[&[u8]]) -> Action {
  Action::Write(ReplicaWrite {
    offset: Some(offset),
    arg_li: cmd.iter().map(|x| x.to_vec()).collect(),
  })
}

#[test]
fn conditional_pexpireat_matches_primary_semantics() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(OrgId::new(3), 1, 1, 0);
    s.access.replica = false;
    let ts = 4102444800000_i64;
    // Missing keys reject every condition without creating data or writes.
    let before_lookup = store.lookup_cnt();
    let before_mutation = store.mutation_cnt();
    let cmd = format!(
      "PEXPIREAT missing {ts} NX\r\nPEXPIREAT missing {ts} XX\r\n\
       PEXPIREAT missing {ts} GT\r\nPEXPIREAT missing {ts} LT\r\n\
       PEXPIREAT missing {ts} XX GT\r\nPEXPIREAT missing -1 NX\r\n"
    );
    assert_eq!(
      run(&store, &mut s, &cmd).await?,
      ":0\r\n:0\r\n:0\r\n:0\r\n:0\r\n:0\r\n"
    );
    assert_eq!(store.lookup_cnt() - before_lookup, 6);
    assert_eq!(store.mutation_cnt(), before_mutation);
    // Persistent keys behave as infinite TTL: XX and GT fail, while NX and LT pass.
    let cmd = format!(
      "SET p:nx 1\r\nSET p:xx 1\r\nSET p:gt 1\r\nSET p:lt 1\r\n\
       SET p:xxgt 1\r\nSET p:xxlt 1\r\n\
       PEXPIREAT p:nx {ts} NX\r\nPEXPIREAT p:xx {ts} XX\r\n\
       PEXPIREAT p:gt {ts} GT\r\nPEXPIREAT p:lt {ts} LT\r\n\
       PEXPIREAT p:xxgt {ts} XX GT\r\nPEXPIREAT p:xxlt {ts} XX LT\r\n"
    );
    assert_eq!(
      run(&store, &mut s, &cmd).await?,
      "+OK\r\n+OK\r\n+OK\r\n+OK\r\n+OK\r\n+OK\r\n\
       :1\r\n:0\r\n:0\r\n:1\r\n:0\r\n:0\r\n"
    );
    assert_deadline(pttl(&store, &mut s, "p:nx").await?, ts)?;
    assert_deadline(pttl(&store, &mut s, "p:lt").await?, ts)?;
    for key in ["p:xx", "p:gt", "p:xxgt", "p:xxlt"] {
      assert_eq!(pttl(&store, &mut s, key).await?, -1);
    }
    // Failed conditions on persistent keys keep their data and deadline untouched.
    let before_lookup = store.lookup_cnt();
    let before_mutation = store.mutation_cnt();
    let cmd = format!("PEXPIREAT p:xx {ts} XX\r\nPEXPIREAT p:gt {ts} GT\r\n");
    assert_eq!(run(&store, &mut s, &cmd).await?, ":0\r\n:0\r\n");
    assert_eq!(store.lookup_cnt() - before_lookup, 2);
    assert_eq!(store.mutation_cnt(), before_mutation);
    assert_eq!(pttl(&store, &mut s, "p:xx").await?, -1);
    assert_eq!(pttl(&store, &mut s, "p:gt").await?, -1);
    // GT and LT compare against the current absolute deadline and reject equality.
    let cmd = format!(
      "SET q 2 PXAT {ts}\r\nPEXPIREAT q {ts} GT\r\nPEXPIREAT q {ts} LT\r\n\
       PEXPIREAT q {} GT\r\nPEXPIREAT q {} LT\r\n\
       PEXPIREAT q {} NX\r\nPEXPIREAT q {} XX\r\n",
      ts + 1,
      ts + 1,
      ts + 2,
      ts + 2
    );
    assert_eq!(
      run(&store, &mut s, &cmd).await?,
      "+OK\r\n:0\r\n:0\r\n:1\r\n:0\r\n:0\r\n:1\r\n"
    );
    assert_deadline(pttl(&store, &mut s, "q").await?, ts + 2)?;
    // Legal combined options compare against the same current deadline.
    let cmd = format!(
      "PEXPIREAT q {ts} XX GT\r\nPEXPIREAT q {ts} XX LT\r\n\
       PEXPIREAT q {ts} XX LT\r\nPEXPIREAT q {} XX GT\r\n",
      ts + 1
    );
    assert_eq!(run(&store, &mut s, &cmd).await?, ":0\r\n:1\r\n:0\r\n:1\r\n");
    assert_deadline(pttl(&store, &mut s, "q").await?, ts + 1)?;
    // A missed condition writes nothing and still costs one point lookup.
    let before_lookup = store.lookup_cnt();
    let before_mutation = store.mutation_cnt();
    let cmd = format!("PEXPIREAT q {ts} XX GT\r\n");
    assert_eq!(run(&store, &mut s, &cmd).await?, ":0\r\n");
    assert_eq!(store.lookup_cnt() - before_lookup, 1);
    assert_eq!(store.mutation_cnt(), before_mutation);
    assert_deadline(pttl(&store, &mut s, "q").await?, ts + 1)?;
    // A successful update also performs a single point lookup.
    let before_lookup = store.lookup_cnt();
    let before_mutation = store.mutation_cnt();
    let cmd = format!("PEXPIREAT q {} XX GT\r\n", ts + 2);
    assert_eq!(run(&store, &mut s, &cmd).await?, ":1\r\n");
    assert_eq!(store.lookup_cnt() - before_lookup, 1);
    // Updating an expiring primary key writes the meta key, deletes the old
    // expiry index entry, and writes the new one (still one point lookup).
    assert_eq!(store.mutation_cnt(), before_mutation + 3);
    assert_deadline(pttl(&store, &mut s, "q").await?, ts + 2)?;
    // Negative deadlines expire the key while still honoring conditions.
    let cmd = format!(
      "SET n:nx 1\r\nPEXPIREAT n:nx -1 NX\r\nEXISTS n:nx\r\n\
       SET n:xx 1\r\nPEXPIREAT n:xx -1 XX\r\nEXISTS n:xx\r\n\
       SET n:gt 1\r\nPEXPIREAT n:gt -1 GT\r\nEXISTS n:gt\r\n\
       SET n:lt 1\r\nPEXPIREAT n:lt -1 LT\r\nEXISTS n:lt\r\n\
       SET n:gtlive 1\r\nPEXPIREAT n:gtlive {ts}\r\n\
       PEXPIREAT n:gtlive -1 GT\r\nEXISTS n:gtlive\r\n\
       SET n:ltlive 1\r\nPEXPIREAT n:ltlive {ts}\r\n\
       PEXPIREAT n:ltlive -1 LT\r\nEXISTS n:ltlive\r\n\
       SET n:xxlive 1\r\nPEXPIREAT n:xxlive {ts}\r\n\
       PEXPIREAT n:xxlive -1 XX\r\nEXISTS n:xxlive\r\n"
    );
    assert_eq!(
      run(&store, &mut s, &cmd).await?,
      "+OK\r\n:1\r\n:0\r\n+OK\r\n:0\r\n:1\r\n+OK\r\n:0\r\n:1\r\n\
       +OK\r\n:1\r\n:0\r\n+OK\r\n:1\r\n:0\r\n:1\r\n+OK\r\n:1\r\n:1\r\n:0\r\n\
       +OK\r\n:1\r\n:1\r\n:0\r\n"
    );
    // PERSIST accepts only a key and keeps the unconditional behavior.
    let cmd = format!(
      "SET persist 1\r\nPEXPIREAT persist {ts}\r\nPERSIST persist extra\r\n\
       PERSIST persist\r\nPTTL persist\r\n"
    );
    assert_eq!(
      run(&store, &mut s, &cmd).await?,
      "+OK\r\n:1\r\n-ERR syntax error\r\n:1\r\n:-1\r\n"
    );
    // Duplicate flags are legal, while incompatible combinations and unknown
    // options are rejected without mutating the key.
    assert_eq!(
      run(
        &store,
        &mut s,
        &format!("SET r 3\r\nPEXPIREAT r {ts} NX NX\r\n")
      )
      .await?,
      "+OK\r\n:1\r\n"
    );
    assert_deadline(pttl(&store, &mut s, "r").await?, ts)?;
    let before_mutation = store.mutation_cnt();
    for opt in ["NX XX", "NX GT", "NX LT"] {
      let cmd = format!("PEXPIREAT r {ts} {opt}\r\n");
      assert_eq!(
        run(&store, &mut s, &cmd).await?,
        "-ERR NX and XX, GT or LT options at the same time are not compatible\r\n"
      );
    }
    let cmd = format!("PEXPIREAT r {ts} GT LT\r\n");
    assert_eq!(
      run(&store, &mut s, &cmd).await?,
      "-ERR GT and LT options at the same time are not compatible\r\n"
    );
    let cmd = format!("PEXPIREAT r {ts} BAD\r\n");
    assert_eq!(run(&store, &mut s, &cmd).await?, "-ERR syntax error\r\n");
    assert_eq!(
      run(&store, &mut s, "PEXPIREAT r\r\n").await?,
      "-ERR syntax error\r\n"
    );
    assert_eq!(store.mutation_cnt(), before_mutation);
    assert_deadline(pttl(&store, &mut s, "r").await?, ts)?;
    TestResult::Ok(())
  })
}

#[test]
fn conditional_pexpireat_replays_across_packets_with_tail_key() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(3);
    let mut rx = Receiver::open(&store, org).await?;
    let pos = ReplPos::new([b'a'; 40], 14);
    rx.apply(full(pos, b"41"), 14).await?;
    let published = rx.checkpoint().ok_or("missing snapshot")?;
    let mut reader = session(org, 1, published.generation, 0);
    let ts = 4102444800000_i64;
    let ts_text = ts.to_string();
    // Disconnect before EXEC commits the transaction.
    assert_eq!(
      rx.apply(
        vec![
          write(20, &[b"MULTI"]),
          write(30, &[b"INCR", b"x"]),
          write(40, &[b"PEXPIREAT", b"x", ts_text.as_bytes(), b"NX"]),
        ],
        40
      )
      .await?,
      None
    );
    assert_eq!(Checkpoint::load(&store, org).await?, Some(published));
    assert_eq!(
      run(&store, &mut reader, "GET x\r\nGET tail\r\nPTTL x\r\n").await?,
      "$2\r\n41\r\n$-1\r\n:-1\r\n"
    );
    drop(rx);
    let mut resumed = Receiver::open(&store, org).await?;
    assert_eq!(
      resumed
        .apply(
          vec![
            Action::Continue(None),
            write(20, &[b"MULTI"]),
            write(30, &[b"INCR", b"x"]),
            write(40, &[b"PEXPIREAT", b"x", ts_text.as_bytes(), b"NX"]),
            write(50, &[b"SET", b"tail", b"ok"]),
            write(60, &[b"EXEC"]),
          ],
          60
        )
        .await?,
      Some(60)
    );
    let state = Checkpoint::load(&store, org).await?.ok_or("checkpoint")?;
    assert_eq!(
      (state.pos.offset, state.generation),
      (60, published.generation)
    );
    assert_eq!(
      run(&store, &mut reader, "GET x\r\nGET tail\r\n").await?,
      "$2\r\n42\r\n$2\r\nok\r\n"
    );
    assert_deadline(pttl(&store, &mut reader, "x").await?, ts)?;
    assert_eq!(pttl(&store, &mut reader, "tail").await?, -1);
    TestResult::Ok(())
  })
}
