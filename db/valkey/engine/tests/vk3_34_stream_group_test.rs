//! Integration tests for `VK3_34`: Valkey 9.2 stream consumer group and PEL commands.

use std::error::Error;

use anydb_base::{DatabaseId, OrgId, UserId};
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
const NO_GROUP_ERR: &str = "-NOGROUP No such key or consumer group in stream\r\n";
const BUSY_GROUP_ERR: &str = "-BUSYGROUP Consumer Group name already exists\r\n";
const INVALID_ID_ERR: &str = "-ERR Invalid stream ID specified as stream command argument\r\n";
const BAD_AUTOCLAIM_IDLE_ERR: &str = "-ERR Invalid min-idle-time argument for XAUTOCLAIM\r\n";
const BAD_CLAIM_IDLE_ERR: &str = "-ERR Invalid min-idle-time argument for XCLAIM\r\n";
const BAD_AUTOCLAIM_COUNT_ERR: &str = "-ERR COUNT must be >= 1\r\n";
const BAD_CLAIM_IDLE_OPT_ERR: &str = "-ERR Invalid IDLE option argument for XCLAIM\r\n";
const BAD_CLAIM_TIME_OPT_ERR: &str = "-ERR Invalid TIME option argument for XCLAIM\r\n";
const BAD_CLAIM_RETRY_OPT_ERR: &str = "-ERR Invalid RETRYCOUNT argument for XCLAIM\r\n";
const BAD_PENDING_IDLE_ERR: &str = "-ERR Invalid min-idle-time argument for XPENDING\r\n";
const BAD_ENTRIES_READ_ERR: &str = "-ERR value for ENTRIESREAD can't be negative\r\n";
const CREATE_REQUIRES_KEY_ERR: &str = "-ERR The XGROUP subcommand requires the key to exist. Note that for CREATE you may want to use the MKSTREAM option to create an empty stream automatically.\r\n";
const NOPERM_ERR: &str = "-NOPERM access denied\r\n";
const READONLY_ERR: &str = "-READONLY You can't write against a read only replica.\r\n";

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

fn session_with_access(org: OrgId, access: Access) -> Session {
  Session {
    org,
    resource: DatabaseId::new(1),
    user: UserId::new(1),
    generation: 1,
    db: 0,
    access,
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

fn write_act(offset: u64, cmd: &[&[u8]]) -> Action {
  Action::Write(ReplicaWrite {
    offset: Some(offset),
    arg_li: cmd.iter().map(|x| x.to_vec()).collect(),
  })
}

#[test]
fn xgroup_lifecycle_multi_group_and_xinfo() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(OrgId::new(1), 1);

    // CREATE requires existing key unless MKSTREAM is set.
    assert_eq!(
      run(
        &store,
        &mut s,
        "XGROUP CREATE s:ev g1 $\r\n\
         XGROUP CREATE s:ev g1 $ MKSTREAM\r\n\
         XGROUP CREATE s:ev g1 0-0\r\n\
         XGROUP CREATE s:ev g2 0-0 ENTRIESREAD 0\r\n\
         XADD s:ev 1-0 k v1\r\n\
         XADD s:ev 2-0 k v2\r\n\
         XGROUP SETID s:ev g1 $\r\n\
         XGROUP SETID s:ev g2 1-0 ENTRIESREAD 1\r\n"
      )
      .await?,
      format!("{CREATE_REQUIRES_KEY_ERR}+OK\r\n{BUSY_GROUP_ERR}+OK\r\n$3\r\n1-0\r\n$3\r\n2-0\r\n+OK\r\n+OK\r\n")
    );

    let groups = run(&store, &mut s, "XINFO GROUPS s:ev\r\n").await?;
    assert!(groups.contains("g1"));
    assert!(groups.contains("g2"));
    assert!(groups.contains("last-delivered-id\r\n$3\r\n2-0\r\n"));
    assert!(groups.contains("entries-read\r\n:2\r\n"));
    assert!(groups.contains("lag\r\n:0\r\n"));
    assert!(groups.contains("entries-read\r\n:1\r\n"));
    assert!(groups.contains("lag\r\n:1\r\n"));

    // CREATECONSUMER is idempotent and DELCONSUMER returns deleted pending count.
    assert_eq!(
      run(
        &store,
        &mut s,
        "XGROUP CREATECONSUMER s:ev g1 c1\r\n\
         XGROUP CREATECONSUMER s:ev g1 c1\r\n\
         XGROUP CREATECONSUMER s:ev g1 c2\r\n\
         XGROUP DELCONSUMER s:ev g1 missing\r\n\
         XGROUP DELCONSUMER s:ev g1 c2\r\n"
      )
      .await?,
      ":1\r\n:0\r\n:1\r\n:0\r\n:0\r\n"
    );

    let consumers = run(&store, &mut s, "XINFO CONSUMERS s:ev g1\r\n").await?;
    assert!(consumers.contains("c1"));
    assert!(consumers.contains("pending\r\n:0\r\n"));
    assert!(consumers.contains("inactive\r\n:-1\r\n"));
    assert!(!consumers.contains("c2"));

    // DESTROY isolates stale consumers/PEL when the same group name is recreated.
    assert_eq!(
      run(
        &store,
        &mut s,
        "XCLAIM s:ev g1 c1 0 1-0 FORCE\r\n\
         XGROUP DESTROY s:ev g1\r\n\
         XGROUP DESTROY s:ev g1\r\n\
         XGROUP CREATE s:ev g1 0-0\r\n\
         XINFO CONSUMERS s:ev g1\r\n\
         XPENDING s:ev g1\r\n"
      )
      .await?,
      "*1\r\n*2\r\n$3\r\n1-0\r\n*2\r\n$1\r\nk\r\n$2\r\nv1\r\n\
       :1\r\n:0\r\n+OK\r\n*0\r\n*4\r\n:0\r\n$-1\r\n$-1\r\n*0\r\n"
    );

    // HELP subcommands succeed without keys.
    let gh = run(&store, &mut s, "XGROUP HELP\r\n").await?;
    assert!(gh.contains("CREATE"));
    let ih = run(&store, &mut s, "XINFO HELP\r\n").await?;
    assert!(ih.contains("CONSUMERS"));
    TestResult::Ok(())
  })
}

#[test]
fn xclaim_xautoclaim_competition_retry_and_trimmed_cleanup() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(OrgId::new(2), 1);

    assert_eq!(
      run(
        &store,
        &mut s,
        "XADD s:q 1-0 m 1\r\n\
         XADD s:q 2-0 m 2\r\n\
         XADD s:q 3-0 m 3\r\n\
         XGROUP CREATE s:q g 0-0\r\n\
         XCLAIM s:q g c1 0 1-0 2-0 3-0 FORCE IDLE 5000 RETRYCOUNT 1 LASTID 3-0\r\n"
      )
      .await?,
      "$3\r\n1-0\r\n$3\r\n2-0\r\n$3\r\n3-0\r\n+OK\r\n\
       *3\r\n\
       *2\r\n$3\r\n1-0\r\n*2\r\n$1\r\nm\r\n$1\r\n1\r\n\
       *2\r\n$3\r\n2-0\r\n*2\r\n$1\r\nm\r\n$1\r\n2\r\n\
       *2\r\n$3\r\n3-0\r\n*2\r\n$1\r\nm\r\n$1\r\n3\r\n"
    );

    // Consumer c2 competes for 1-0: succeeds when min-idle <= 5000, increments retry count.
    assert_eq!(
      run(
        &store,
        &mut s,
        "XCLAIM s:q g c2 60000 1-0\r\n\
         XCLAIM s:q g c2 1000 1-0\r\n\
         XCLAIM s:q g c2 0 1-0 JUSTID\r\n\
         XCLAIM s:q g c2 0 1-0 JUSTID RETRYCOUNT 5\r\n"
      )
      .await?,
      "*0\r\n\
       *1\r\n*2\r\n$3\r\n1-0\r\n*2\r\n$1\r\nm\r\n$1\r\n1\r\n\
       *1\r\n$3\r\n1-0\r\n\
       *1\r\n$3\r\n1-0\r\n"
    );

    // Verify XPENDING summary and consumer-filtered extended form.
    let summary = run(&store, &mut s, "XPENDING s:q g\r\n").await?;
    assert!(summary.contains(":3\r\n$3\r\n1-0\r\n$3\r\n3-0\r\n"));
    assert!(summary.contains("c1"));
    assert!(summary.contains("c2"));

    let ext_c2 = run(&store, &mut s, "XPENDING s:q g - + 10 c2\r\n").await?;
    assert!(ext_c2.contains("1-0"));
    assert!(ext_c2.contains(":5\r\n"));
    assert!(!ext_c2.contains("2-0"));

    // Trim/delete 2-0 while pending, then XAUTOCLAIM must prune 2-0 and return it in deleted list.
    assert_eq!(
      run(
        &store,
        &mut s,
        "XDEL s:q 2-0\r\n\
         XAUTOCLAIM s:q g c3 1000 0-0 COUNT 1 JUSTID\r\n\
         XPENDING s:q g\r\n"
      )
      .await?,
      ":1\r\n\
       *3\r\n$3\r\n0-0\r\n*1\r\n$3\r\n3-0\r\n*1\r\n$3\r\n2-0\r\n\
       *4\r\n:2\r\n$3\r\n1-0\r\n$3\r\n3-0\r\n\
       *2\r\n*2\r\n$2\r\nc2\r\n$1\r\n1\r\n*2\r\n$2\r\nc3\r\n$1\r\n1\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn xack_duplicate_xackdel_policies_and_delconsumer() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(OrgId::new(3), 1);

    assert_eq!(
      run(
        &store,
        &mut s,
        "XADD s:a 1-0 v 1\r\n\
         XADD s:a 2-0 v 2\r\n\
         XADD s:a 3-0 v 3\r\n\
         XGROUP CREATE s:a g1 0-0\r\n\
         XGROUP CREATE s:a g2 0-0\r\n\
         XCLAIM s:a g1 c1 0 1-0 2-0 3-0 FORCE JUSTID\r\n\
         XCLAIM s:a g2 c2 0 1-0 2-0 3-0 FORCE JUSTID\r\n\
         XACK s:a g1 1-0 1-0 99-0\r\n\
         XACK s:missing g1 1-0\r\n\
         XACK s:a nogroup 1-0\r\n"
      )
      .await?,
      "$3\r\n1-0\r\n$3\r\n2-0\r\n$3\r\n3-0\r\n+OK\r\n+OK\r\n\
       *3\r\n$3\r\n1-0\r\n$3\r\n2-0\r\n$3\r\n3-0\r\n\
       *3\r\n$3\r\n1-0\r\n$3\r\n2-0\r\n$3\r\n3-0\r\n\
       :1\r\n:0\r\n:0\r\n"
    );

    // ACKED returns 2 when g2 still holds 2-0 pending; KEEPREF deletes stream entry leaving g2 PEL.
    assert_eq!(
      run(
        &store,
        &mut s,
        "XACKDEL s:a g1 ACKED IDS 2 2-0 99-0\r\n\
         XACKDEL s:a g1 KEEPREF IDS 1 2-0\r\n\
         XACKDEL s:a g1 DELREF IDS 2 3-0 3-0\r\n\
         XLEN s:a\r\n\
         XPENDING s:a g2\r\n"
      )
      .await?,
      "*2\r\n:2\r\n:-1\r\n\
       *1\r\n:1\r\n\
       *2\r\n:1\r\n:-1\r\n\
       :1\r\n\
       *4\r\n:2\r\n$3\r\n1-0\r\n$3\r\n2-0\r\n*1\r\n*2\r\n$2\r\nc2\r\n$1\r\n2\r\n"
    );

    // DELCONSUMER drops c2's remaining 2 pending entries and returns 2.
    assert_eq!(
      run(
        &store,
        &mut s,
        "XGROUP DELCONSUMER s:a g2 c2\r\n\
         XPENDING s:a g2\r\n"
      )
      .await?,
      ":2\r\n*4\r\n:0\r\n$-1\r\n$-1\r\n*0\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn error_matrix_wrongtype_and_pagination_restart_replay() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(OrgId::new(4), 1);

    assert_eq!(
      run(
        &store,
        &mut s,
        "SET s:str val\r\n\
         XACK s:str g 1-0\r\n\
         XGROUP CREATE s:str g $\r\n\
         XINFO GROUPS s:str\r\n\
         XINFO GROUPS s:missing\r\n\
         XINFO CONSUMERS s:missing g\r\n\
         XPENDING s:missing g\r\n\
         XCLAIM s:missing g c 0 1-0\r\n\
         XAUTOCLAIM s:missing g c 0 0-0\r\n\
         XACKDEL s:missing g IDS 2 1-0 2-0\r\n"
      )
      .await?,
      format!(
        "+OK\r\n{WRONGTYPE_ERR}{WRONGTYPE_ERR}{WRONGTYPE_ERR}{NO_SUCH_KEY_ERR}\
         {NO_GROUP_ERR}{NO_GROUP_ERR}{NO_GROUP_ERR}{NO_GROUP_ERR}*2\r\n:-1\r\n:-1\r\n"
      )
    );

    // Option validation and illegal combinations.
    assert_eq!(
      run(
        &store,
        &mut s,
        "XGROUP CREATE s:e g 0-0 MKSTREAM ENTRIESREAD -1\r\n\
         XGROUP CREATE s:e g 0-0 MKSTREAM\r\n\
         XGROUP CREATE s:e g 0-0 BADOPT\r\n\
         XACKDEL s:e g KEEPREF DELREF IDS 1 1-0\r\n\
         XACKDEL s:e g IDS 0\r\n\
         XACKDEL s:e g IDS 2 1-0\r\n\
         XAUTOCLAIM s:e g c bad 0-0\r\n\
         XAUTOCLAIM s:e g c 0 0-0 COUNT 0\r\n\
         XAUTOCLAIM s:e g c 0 0-0 COUNT 1 COUNT 2\r\n\
         XCLAIM s:e g c bad 1-0\r\n\
         XCLAIM s:e g c 0 FORCE\r\n\
         XCLAIM s:e g c 0 1-0 IDLE -1\r\n\
         XCLAIM s:e g c 0 1-0 TIME -1\r\n\
         XCLAIM s:e g c 0 1-0 RETRYCOUNT -1\r\n\
         XCLAIM s:e g c 0 1-0 LASTID bad\r\n\
         XPENDING s:e g IDLE bad - + 10\r\n"
      )
      .await?,
      format!(
        "{BAD_ENTRIES_READ_ERR}+OK\r\n{SYNTAX_ERR}{SYNTAX_ERR}{SYNTAX_ERR}{SYNTAX_ERR}\
         {BAD_AUTOCLAIM_IDLE_ERR}{BAD_AUTOCLAIM_COUNT_ERR}{SYNTAX_ERR}{BAD_CLAIM_IDLE_ERR}\
         {SYNTAX_ERR}{BAD_CLAIM_IDLE_OPT_ERR}{BAD_CLAIM_TIME_OPT_ERR}{BAD_CLAIM_RETRY_OPT_ERR}\
         {INVALID_ID_ERR}{BAD_PENDING_IDLE_ERR}"
      )
    );

    // >256 pending entries verify paginated XPENDING, XAUTOCLAIM, DELCONSUMER, and restart.
    assert_eq!(
      run(&store, &mut s, "XGROUP CREATE s:big g 0-0 MKSTREAM\r\n").await?,
      "+OK\r\n"
    );
    for i in 1..=265_u64 {
      let id = format!("{i}-0");
      assert_eq!(
        run_bytes(
          &store,
          &mut s,
          &resp_cmd(&[b"XADD", b"s:big", id.as_bytes(), b"n", id.as_bytes()])
        )
        .await?,
        format!("${}\r\n{id}\r\n", id.len()).into_bytes()
      );
      let _ = run_bytes(
        &store,
        &mut s,
        &resp_cmd(&[
          b"XCLAIM",
          b"s:big",
          b"g",
          b"worker",
          b"0",
          id.as_bytes(),
          b"FORCE",
          b"JUSTID",
        ]),
      )
      .await?;
    }
    let mut reopened = session(OrgId::new(4), 1);
    let page = run(&store, &mut reopened, "XPENDING s:big g - + 300\r\n").await?;
    assert!(page.starts_with("*265\r\n"));

    // XAUTOCLAIM crosses the 256-entry KV scan page boundary and returns the next cursor.
    let mut expected_claim = String::from("*3\r\n$5\r\n261-0\r\n*260\r\n");
    for i in 1..=260_u64 {
      let id = format!("{i}-0");
      expected_claim.push_str(&format!("${}\r\n{id}\r\n", id.len()));
    }
    expected_claim.push_str("*0\r\n");
    assert_eq!(
      run(
        &store,
        &mut reopened,
        "XAUTOCLAIM s:big g c2 0 0-0 COUNT 260 JUSTID\r\n"
      )
      .await?,
      expected_claim
    );
    assert_eq!(
      run(
        &store,
        &mut reopened,
        "XAUTOCLAIM s:big g c2 0 261-0 COUNT 260 JUSTID\r\n\
         XPENDING s:big g\r\n\
         XGROUP DELCONSUMER s:big g c2\r\n"
      )
      .await?,
      "*3\r\n$3\r\n0-0\r\n*5\r\n$5\r\n261-0\r\n$5\r\n262-0\r\n$5\r\n263-0\r\n$5\r\n264-0\r\n$5\r\n265-0\r\n*0\r\n\
       *4\r\n:265\r\n$3\r\n1-0\r\n$5\r\n265-0\r\n*1\r\n*2\r\n$2\r\nc2\r\n$3\r\n265\r\n\
       :265\r\n"
    );

    // Replica replay commits group state and checkpoint atomically.
    let org = OrgId::new(5);
    let pos = ReplPos::new([b'a'; 40], 10);
    let mut rx = Receiver::open(&store, org).await?;
    rx.apply(vec![Action::FullResync(pos), Action::Streaming], 10)
      .await?;
    rx.apply(
      vec![
        write_act(20, &[b"XADD", b"ev", b"1-0", b"k", b"v1"]),
        write_act(40, &[b"XGROUP", b"CREATE", b"ev", b"g", b"0-0"]),
        write_act(
          60,
          &[
            b"XCLAIM", b"ev", b"g", b"c1", b"0", b"1-0", b"FORCE", b"JUSTID",
          ],
        ),
        write_act(80, &[b"XACK", b"ev", b"g", b"1-0"]),
      ],
      80,
    )
    .await?;
    let ckpt = Checkpoint::load(&store, org)
      .await?
      .ok_or("missing checkpoint")?;
    assert_eq!(ckpt.pos.offset, 80);
    let mut reader = replica_session(org, ckpt.generation);
    assert_eq!(
      run(&store, &mut reader, "XPENDING ev g\r\n").await?,
      "*4\r\n:0\r\n$-1\r\n$-1\r\n*0\r\n"
    );

    // Failed replicated command rolls back group state and checkpoint together.
    let mut rx2 = Receiver::open(&store, org).await?;
    assert!(
      rx2
        .apply(
          vec![
            Action::Continue(None),
            write_act(100, &[b"XGROUP", b"CREATE", b"ev", b"g2", b"0-0"]),
            write_act(120, &[b"XGROUP", b"CREATE", b"ev", b"g2", b"0-0"]),
          ],
          120,
        )
        .await
        .is_err()
    );
    assert_eq!(Checkpoint::load(&store, org).await?, Some(ckpt));
    let info = run(&store, &mut reader, "XINFO GROUPS ev\r\n").await?;
    assert!(info.contains("g"));
    assert!(!info.contains("g2"));
    TestResult::Ok(())
  })
}

#[test]
fn xclaim_duplicate_id_and_xackdel_delref_multi() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(OrgId::new(6), 1);

    // Duplicate IDs in XCLAIM FORCE must never double-increment group or consumer pel_len.
    assert_eq!(
      run(
        &store,
        &mut s,
        "XADD s:dup 1-0 v 1\r\n\
         XGROUP CREATE s:dup g 0-0\r\n\
         XCLAIM s:dup g c1 0 1-0 1-0 FORCE\r\n\
         XPENDING s:dup g\r\n"
      )
      .await?,
      "$3\r\n1-0\r\n+OK\r\n\
       *2\r\n*2\r\n$3\r\n1-0\r\n*2\r\n$1\r\nv\r\n$1\r\n1\r\n\
       *2\r\n$3\r\n1-0\r\n*2\r\n$1\r\nv\r\n$1\r\n1\r\n\
       *4\r\n:1\r\n$3\r\n1-0\r\n$3\r\n1-0\r\n*1\r\n*2\r\n$2\r\nc1\r\n$1\r\n1\r\n"
    );
    let ext = run(&store, &mut s, "XPENDING s:dup g - + 10\r\n").await?;
    assert!(ext.starts_with("*1\r\n*4\r\n$3\r\n1-0\r\n$2\r\nc1\r\n:"));
    assert!(ext.ends_with(":2\r\n"));

    // Transfer with duplicate JUSTID preserves pel_len = 1 and delivery_count = 2.
    assert_eq!(
      run(
        &store,
        &mut s,
        "XCLAIM s:dup g c2 0 1-0 1-0 JUSTID\r\n\
         XPENDING s:dup g\r\n"
      )
      .await?,
      "*2\r\n$3\r\n1-0\r\n$3\r\n1-0\r\n\
       *4\r\n:1\r\n$3\r\n1-0\r\n$3\r\n1-0\r\n*1\r\n*2\r\n$2\r\nc2\r\n$1\r\n1\r\n"
    );

    // Duplicate deleted ID in XCLAIM must prune once without underflow.
    assert_eq!(
      run(
        &store,
        &mut s,
        "XDEL s:dup 1-0\r\n\
         XCLAIM s:dup g c1 0 1-0 1-0 FORCE\r\n\
         XPENDING s:dup g\r\n"
      )
      .await?,
      ":1\r\n*0\r\n*4\r\n:0\r\n$-1\r\n$-1\r\n*0\r\n"
    );

    // XACKDEL DELREF deleting 2 entries owned by the same consumer in another group
    // must decrement both group.pel_len and consumer.pel_len twice.
    assert_eq!(
      run(
        &store,
        &mut s,
        "XADD s:dr 1-0 v 1\r\n\
         XADD s:dr 2-0 v 2\r\n\
         XADD s:dr 3-0 v 3\r\n\
         XGROUP CREATE s:dr g1 0-0\r\n\
         XGROUP CREATE s:dr g2 0-0\r\n\
         XCLAIM s:dr g1 c1 0 1-0 2-0 3-0 FORCE JUSTID\r\n\
         XCLAIM s:dr g2 c2 0 1-0 2-0 3-0 FORCE JUSTID\r\n\
         XACKDEL s:dr g1 DELREF IDS 2 1-0 2-0\r\n\
         XPENDING s:dr g1\r\n\
         XPENDING s:dr g2\r\n"
      )
      .await?,
      "$3\r\n1-0\r\n$3\r\n2-0\r\n$3\r\n3-0\r\n+OK\r\n+OK\r\n\
       *3\r\n$3\r\n1-0\r\n$3\r\n2-0\r\n$3\r\n3-0\r\n\
       *3\r\n$3\r\n1-0\r\n$3\r\n2-0\r\n$3\r\n3-0\r\n\
       *2\r\n:1\r\n:1\r\n\
       *4\r\n:1\r\n$3\r\n3-0\r\n$3\r\n3-0\r\n*1\r\n*2\r\n$2\r\nc1\r\n$1\r\n1\r\n\
       *4\r\n:1\r\n$3\r\n3-0\r\n$3\r\n3-0\r\n*1\r\n*2\r\n$2\r\nc2\r\n$1\r\n1\r\n"
    );
    let info = run(&store, &mut s, "XINFO CONSUMERS s:dr g2\r\n").await?;
    assert!(info.contains("pending\r\n:1\r\n"));
    TestResult::Ok(())
  })
}

#[test]
fn xgroup_xinfo_noperm_and_readonly() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(7);
    let mut rw = session(org, 1);

    assert_eq!(
      run(
        &store,
        &mut rw,
        "XADD s:acl 1-0 k v\r\nXGROUP CREATE s:acl g 0-0\r\n"
      )
      .await?,
      "$3\r\n1-0\r\n+OK\r\n"
    );

    // Prefix mismatch denies every XGROUP write and XINFO read subcommand.
    assert_eq!(
      run(
        &store,
        &mut rw,
        "XGROUP CREATE other:acl g 0-0\r\n\
         XGROUP CREATECONSUMER other:acl g c1\r\n\
         XGROUP DELCONSUMER other:acl g c1\r\n\
         XGROUP DESTROY other:acl g\r\n\
         XGROUP SETID other:acl g 0-0\r\n\
         XINFO GROUPS other:acl\r\n\
         XINFO CONSUMERS other:acl g\r\n"
      )
      .await?,
      NOPERM_ERR.repeat(7)
    );

    // Read-only ACL rejects XGROUP writes with NOPERM while allowing XINFO reads.
    let mut ro = session_with_access(
      org,
      Access {
        prefix: b"s:".to_vec(),
        read: true,
        write: false,
        script: false,
        replica: false,
      },
    );
    assert_eq!(
      run(
        &store,
        &mut ro,
        "XGROUP CREATE s:acl g2 0-0\r\n\
         XGROUP CREATECONSUMER s:acl g c1\r\n\
         XGROUP DELCONSUMER s:acl g c1\r\n\
         XGROUP DESTROY s:acl g\r\n\
         XGROUP SETID s:acl g 0-0\r\n"
      )
      .await?,
      NOPERM_ERR.repeat(5)
    );
    let groups = run(&store, &mut ro, "XINFO GROUPS s:acl\r\n").await?;
    assert!(groups.contains("g"));
    assert_eq!(
      run(&store, &mut ro, "XINFO CONSUMERS s:acl g\r\n").await?,
      "*0\r\n"
    );

    // Write-only ACL rejects XINFO reads with NOPERM.
    let mut wo = session_with_access(
      org,
      Access {
        prefix: b"s:".to_vec(),
        read: false,
        write: true,
        script: false,
        replica: false,
      },
    );
    assert_eq!(
      run(
        &store,
        &mut wo,
        "XINFO GROUPS s:acl\r\nXINFO CONSUMERS s:acl g\r\n"
      )
      .await?,
      NOPERM_ERR.repeat(2)
    );

    // Read-only replica rejects XGROUP writes with READONLY while allowing XINFO reads.
    let mut rep = session_with_access(
      org,
      Access {
        prefix: b"s:".to_vec(),
        read: true,
        write: true,
        script: false,
        replica: true,
      },
    );
    assert_eq!(
      run(
        &store,
        &mut rep,
        "XGROUP CREATE s:acl g2 0-0\r\n\
         XGROUP CREATECONSUMER s:acl g c1\r\n\
         XGROUP DELCONSUMER s:acl g c1\r\n\
         XGROUP DESTROY s:acl g\r\n\
         XGROUP SETID s:acl g 0-0\r\n"
      )
      .await?,
      READONLY_ERR.repeat(5)
    );
    // Replica sessions read from VALKEY_SPACE_ROTATION, which is empty in this primary-only test.
    let rep_groups = run(&store, &mut rep, "XINFO GROUPS s:acl\r\n").await?;
    assert_eq!(rep_groups, NO_SUCH_KEY_ERR);
    assert_eq!(
      run(&store, &mut rep, "XINFO CONSUMERS s:acl g\r\n").await?,
      NO_GROUP_ERR
    );
    TestResult::Ok(())
  })
}
