//! Integration tests for `VK3_14`: `EXPIRE`, `EXPIREAT`, `PEXPIRE`, `EXPIRETIME` and `PEXPIRETIME`.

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

const INTEGER_ERR: &str = "-ERR value is not an integer or out of range\r\n";
const SYNTAX_ERR: &str = "-ERR syntax error\r\n";
const NX_CONFLICT_ERR: &str =
  "-ERR NX and XX, GT or LT options at the same time are not compatible\r\n";
const GT_LT_CONFLICT_ERR: &str = "-ERR GT and LT options at the same time are not compatible\r\n";
const DENIED_ERR: &str = "-NOPERM access denied\r\n";
const READ_ONLY_ERR: &str = "-READONLY You can't write against a read only replica.\r\n";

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
  Ok(String::from_utf8(out.as_slice().to_vec())?)
}

fn parse_int(reply: &str) -> Result<i64, Box<dyn Error>> {
  let body = reply
    .strip_prefix(':')
    .and_then(|s| s.strip_suffix("\r\n"))
    .ok_or("expected integer reply")?;
  Ok(body.parse::<i64>()?)
}

fn write_act(offset: u64, cmd: &[&[u8]]) -> Action {
  Action::Write(ReplicaWrite {
    offset: Some(offset),
    arg_li: cmd.iter().map(|x| x.to_vec()).collect(),
  })
}

#[test]
fn expire_and_pexpire_relative_conditions_and_delete() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(OrgId::new(1), 1);

    // Missing keys fail every condition with one lookup and zero mutations.
    let before_lookup = store.lookup_cnt();
    let before_mutation = store.mutation_cnt();
    assert_eq!(
      run(
        &store,
        &mut s,
        "EXPIRE p:miss 60\r\nEXPIRE p:miss 60 NX\r\nEXPIRE p:miss 60 XX\r\n\
         EXPIRE p:miss 60 GT\r\nEXPIRE p:miss 60 LT\r\nEXPIRE p:miss 60 XX GT\r\n\
         PEXPIRE p:miss 60000\r\nPEXPIRE p:miss 60000 NX\r\nPEXPIRE p:miss 60000 XX\r\n\
         PEXPIRE p:miss 60000 GT\r\nPEXPIRE p:miss 60000 LT\r\nPEXPIRE p:miss 60000 XX LT\r\n"
      )
      .await?,
      ":0\r\n:0\r\n:0\r\n:0\r\n:0\r\n:0\r\n:0\r\n:0\r\n:0\r\n:0\r\n:0\r\n:0\r\n"
    );
    assert_eq!(store.lookup_cnt() - before_lookup, 12);
    assert_eq!(store.mutation_cnt(), before_mutation);

    // Persistent keys behave as infinite TTL under EXPIRE and PEXPIRE.
    assert_eq!(
      run(
        &store,
        &mut s,
        "SET p:e_nx 1\r\nSET p:e_xx 1\r\nSET p:e_gt 1\r\nSET p:e_lt 1\r\n\
         SET p:p_nx 1\r\nSET p:p_xx 1\r\nSET p:p_gt 1\r\nSET p:p_lt 1\r\n\
         EXPIRE p:e_nx 60 nx\r\nEXPIRE p:e_xx 60 xx\r\n\
         EXPIRE p:e_gt 60 gt\r\nEXPIRE p:e_lt 60 lt\r\n\
         PEXPIRE p:p_nx 60000 NX\r\nPEXPIRE p:p_xx 60000 XX\r\n\
         PEXPIRE p:p_gt 60000 GT\r\nPEXPIRE p:p_lt 60000 LT\r\n"
      )
      .await?,
      "+OK\r\n+OK\r\n+OK\r\n+OK\r\n+OK\r\n+OK\r\n+OK\r\n+OK\r\n\
       :1\r\n:0\r\n:0\r\n:1\r\n:1\r\n:0\r\n:0\r\n:1\r\n"
    );
    for key in ["p:e_nx", "p:e_lt", "p:p_nx", "p:p_lt"] {
      let ttl = parse_int(&run(&store, &mut s, &format!("PTTL {key}\r\n")).await?)?;
      assert!((55_000..=61_000).contains(&ttl), "{key} ttl={ttl}");
    }
    for key in ["p:e_xx", "p:e_gt", "p:p_xx", "p:p_gt"] {
      assert_eq!(
        run(&store, &mut s, &format!("PTTL {key}\r\n")).await?,
        ":-1\r\n"
      );
    }

    // Legal combinations and relative comparisons on a finite deadline.
    assert_eq!(
      run(
        &store,
        &mut s,
        "SET p:rel v\r\nEXPIRE p:rel 60\r\n\
         EXPIRE p:rel 30 XX GT\r\nEXPIRE p:rel 120 XX LT\r\n\
         EXPIRE p:rel 120 XX GT\r\nPEXPIRE p:rel 100000 XX LT\r\n\
         EXPIRE p:rel 100 NX NX\r\nPEXPIRE p:rel 100000 XX XX\r\n"
      )
      .await?,
      "+OK\r\n:1\r\n:0\r\n:0\r\n:1\r\n:1\r\n:0\r\n:1\r\n"
    );
    let pexpiretime = parse_int(&run(&store, &mut s, "PEXPIRETIME p:rel\r\n").await?)?;
    let expected = now_ms() as i64 + 100_000;
    assert!(
      (pexpiretime - expected).abs() < 5_000,
      "pexpiretime={pexpiretime} expected~={expected}"
    );

    // Zero and negative values delete immediately while honoring conditions.
    assert_eq!(
      run(
        &store,
        &mut s,
        "SET p:z0 1\r\nEXPIRE p:z0 0\r\nEXISTS p:z0\r\n\
         SET p:z1 1\r\nPEXPIRE p:z1 0\r\nEXISTS p:z1\r\n\
         SET p:n1 1\r\nEXPIRE p:n1 -5 XX\r\nEXISTS p:n1\r\n\
         SET p:n2 1\r\nEXPIRE p:n2 -5 GT\r\nEXISTS p:n2\r\n\
         SET p:n3 1\r\nEXPIRE p:n3 -5 LT\r\nEXISTS p:n3\r\n\
         SET p:n4 1\r\nPEXPIRE p:n4 -1 NX\r\nEXISTS p:n4\r\n"
      )
      .await?,
      "+OK\r\n:1\r\n:0\r\n+OK\r\n:1\r\n:0\r\n+OK\r\n:0\r\n:1\r\n\
       +OK\r\n:0\r\n:1\r\n+OK\r\n:1\r\n:0\r\n+OK\r\n:1\r\n:0\r\n"
    );

    // Non-string types retain their value and expire normally.
    assert_eq!(
      run(
        &store,
        &mut s,
        "HSET p:h f v\r\nEXPIRE p:h 60\r\nHGET p:h f\r\n\
         LPUSH p:l a\r\nPEXPIRE p:l 60000\r\nLLEN p:l\r\n"
      )
      .await?,
      ":1\r\n:1\r\n$1\r\nv\r\n:1\r\n:1\r\n:1\r\n"
    );
    assert!(parse_int(&run(&store, &mut s, "EXPIRETIME p:h\r\n").await?)? > 0);
    assert!(parse_int(&run(&store, &mut s, "PEXPIRETIME p:l\r\n").await?)? > 0);
    TestResult::Ok(())
  })
}

#[test]
fn expireat_expiretime_and_pexpiretime_match_valkey_rounding() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(OrgId::new(2), 1);

    // Missing, expired and persistent keys.
    assert_eq!(
      run(
        &store,
        &mut s,
        "EXPIRETIME p:miss\r\nPEXPIRETIME p:miss\r\n\
         SET p:perm 1\r\nEXPIRETIME p:perm\r\nPEXPIRETIME p:perm\r\n\
         SET p:exp 1\r\nPEXPIREAT p:exp 1\r\n\
         EXPIRETIME p:exp\r\nPEXPIRETIME p:exp\r\n\
         EXPIREAT p:exp 4102444800\r\n"
      )
      .await?,
      ":-2\r\n:-2\r\n+OK\r\n:-1\r\n:-1\r\n+OK\r\n:1\r\n:-2\r\n:-2\r\n:0\r\n"
    );

    // EXPIREAT converts seconds to milliseconds and honors conditions.
    let sec = 4_102_444_800_i64;
    let ms = sec * 1000;
    assert_eq!(
      run(
        &store,
        &mut s,
        &format!(
          "SET p:at v\r\nEXPIREAT p:at {sec} NX\r\n\
           EXPIRETIME p:at\r\nPEXPIRETIME p:at\r\n\
           EXPIREAT p:at {sec} GT\r\nEXPIREAT p:at {sec} LT\r\n\
           EXPIREAT p:at {} XX GT\r\nEXPIRETIME p:at\r\nPEXPIRETIME p:at\r\n\
           EXPIREAT p:at {} XX LT\r\nEXPIRETIME p:at\r\n\
           EXPIREAT p:at 0\r\nEXISTS p:at\r\n",
          sec + 10,
          sec + 5
        )
      )
      .await?,
      format!(
        "+OK\r\n:1\r\n:{sec}\r\n:{ms}\r\n:0\r\n:0\r\n:1\r\n:{}\r\n:{}\r\n:1\r\n:{}\r\n:1\r\n:0\r\n",
        sec + 10,
        (sec + 10) * 1000,
        sec + 5
      )
    );

    // Half-up rounding boundaries and maximum i64 deadline without overflow.
    assert_eq!(
      run(
        &store,
        &mut s,
        "SET p:r1 1\r\nPEXPIREAT p:r1 4102444800499\r\n\
         EXPIRETIME p:r1\r\nPEXPIRETIME p:r1\r\n\
         SET p:r2 1\r\nPEXPIREAT p:r2 4102444800500\r\n\
         EXPIRETIME p:r2\r\nPEXPIRETIME p:r2\r\n\
         SET p:rmax 1\r\nPEXPIREAT p:rmax 9223372036854775807\r\n\
         EXPIRETIME p:rmax\r\nPEXPIRETIME p:rmax\r\n"
      )
      .await?,
      "+OK\r\n:1\r\n:4102444800\r\n:4102444800499\r\n\
       +OK\r\n:1\r\n:4102444801\r\n:4102444800500\r\n\
       +OK\r\n:1\r\n:9223372036854776\r\n:9223372036854775807\r\n"
    );

    // Queries are read-only and never mutate storage.
    let before_mutation = store.mutation_cnt();
    assert_eq!(
      run(
        &store,
        &mut s,
        "EXPIRETIME p:r1\r\nPEXPIRETIME p:r1\r\nEXPIRETIME p:perm\r\nPEXPIRETIME p:miss\r\n"
      )
      .await?,
      ":4102444800\r\n:4102444800499\r\n:-1\r\n:-2\r\n"
    );
    assert_eq!(store.mutation_cnt(), before_mutation);
    TestResult::Ok(())
  })
}

#[test]
fn overflow_syntax_and_access_checks_reject_before_mutating() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(OrgId::new(3), 1);
    assert_eq!(
      run(&store, &mut s, "SET p:k keep\r\n").await?,
      "+OK\r\n"
    );

    // Overflow and non-canonical integers fail with zero mutations.
    let before_lookup = store.lookup_cnt();
    let before_mutation = store.mutation_cnt();
    let err_cases = [
      "EXPIRE p:k 9223372036854775\r\n",
      "EXPIRE p:k 9223372036854776\r\n",
      "EXPIRE p:k -9223372036854776\r\n",
      "EXPIREAT p:k 9223372036854776\r\n",
      "EXPIREAT p:k -9223372036854776\r\n",
      "PEXPIRE p:k 9223372036854775807\r\n",
      "PEXPIREAT p:k 9223372036854775808\r\n",
      "EXPIRE p:k +60\r\n",
      "EXPIREAT p:k 010\r\n",
      "PEXPIRE p:k -0\r\n",
      "EXPIRE p:k abc\r\n",
      "EXPIRE p:k 1.5\r\n",
    ];
    for cmd in err_cases {
      assert_eq!(run(&store, &mut s, cmd).await?, INTEGER_ERR, "cmd={cmd}");
    }
    assert_eq!(store.lookup_cnt(), before_lookup);
    assert_eq!(store.mutation_cnt(), before_mutation);

    // Incompatible flags, unknown options and wrong arity fail cleanly.
    for opt in ["NX XX", "NX GT", "NX LT"] {
      assert_eq!(
        run(&store, &mut s, &format!("EXPIRE p:k 60 {opt}\r\n")).await?,
        NX_CONFLICT_ERR
      );
      assert_eq!(
        run(
          &store,
          &mut s,
          &format!("EXPIREAT p:k 4102444800 {opt}\r\n")
        )
        .await?,
        NX_CONFLICT_ERR
      );
      assert_eq!(
        run(&store, &mut s, &format!("PEXPIRE p:k 60000 {opt}\r\n")).await?,
        NX_CONFLICT_ERR
      );
    }
    assert_eq!(
      run(&store, &mut s, "EXPIRE p:k 60 GT LT\r\n").await?,
      GT_LT_CONFLICT_ERR
    );
    assert_eq!(
      run(&store, &mut s, "EXPIRE p:k 60 BAD\r\n").await?,
      SYNTAX_ERR
    );
    assert_eq!(
      run(&store, &mut s, "EXPIRETIME p:k extra\r\n").await?,
      SYNTAX_ERR
    );
    assert_eq!(
      run(&store, &mut s, "PEXPIRETIME p:k extra\r\n").await?,
      SYNTAX_ERR
    );
    assert_eq!(run(&store, &mut s, "EXPIRE p:k\r\n").await?, SYNTAX_ERR);
    assert_eq!(store.mutation_cnt(), before_mutation);

    // Valid negative boundary values delete the key as in Valkey 9.2.
    assert_eq!(
      run(
        &store,
        &mut s,
        "SET p:min1 1\r\nEXPIRE p:min1 -9223372036854775\r\nEXISTS p:min1\r\n\
         SET p:min2 1\r\nEXPIREAT p:min2 -9223372036854775\r\nEXISTS p:min2\r\n\
         SET p:min3 1\r\nPEXPIRE p:min3 -9223372036854775808\r\nEXISTS p:min3\r\n\
         SET p:maxat 1\r\nEXPIREAT p:maxat 9223372036854775\r\nPEXPIRETIME p:maxat\r\n"
      )
      .await?,
      "+OK\r\n:1\r\n:0\r\n+OK\r\n:1\r\n:0\r\n+OK\r\n:1\r\n:0\r\n+OK\r\n:1\r\n:9223372036854775000\r\n"
    );

    // SET rejects duplicate expiry options through the shared parser.
    assert_eq!(
      run(
        &store,
        &mut s,
        "SET p:dup 1 EX 10 PX 20\r\nSET p:dup 1 EX 10 KEEPTTL\r\n\
         SET p:dup 1 KEEPTTL EX 10\r\nSET p:dup 1 KEEPTTL KEEPTTL\r\n"
      )
      .await?,
      format!("{SYNTAX_ERR}{SYNTAX_ERR}{SYNTAX_ERR}{SYNTAX_ERR}")
    );

    // Access control checks key prefix and read-only replica enforcement.
    assert_eq!(
      run(&store, &mut s, "EXPIRE other 10\r\n").await?,
      DENIED_ERR
    );
    assert_eq!(
      run(&store, &mut s, "EXPIRETIME other\r\n").await?,
      DENIED_ERR
    );
    let mut ro = replica_session(OrgId::new(3), 1);
    assert_eq!(run(&store, &mut ro, "EXPIRE p:k 10\r\n").await?, READ_ONLY_ERR);
    assert_eq!(
      run(&store, &mut ro, "EXPIREAT p:k 4102444800\r\n").await?,
      READ_ONLY_ERR
    );
    assert_eq!(
      run(&store, &mut ro, "PEXPIRE p:k 10000\r\n").await?,
      READ_ONLY_ERR
    );
    let mut reader = session(OrgId::new(3), 1);
    reader.access.write = false;
    assert_eq!(
      run(&store, &mut reader, "EXPIRETIME p:k\r\n").await?,
      ":-1\r\n"
    );
    assert_eq!(
      run(&store, &mut reader, "PEXPIRETIME p:k\r\n").await?,
      ":-1\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn scripts_and_replica_replay_preserve_expiry_and_checkpoint() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(OrgId::new(4), 1);

    let script = "EVAL \"redis.call('SET', KEYS[1], 'v'); \
      local a = redis.call('EXPIREAT', KEYS[1], 4102444800); \
      local b = redis.call('EXPIRETIME', KEYS[1]); \
      local c = redis.call('PEXPIRETIME', KEYS[1]); \
      local d = redis.call('EXPIRE', KEYS[1], 10, 'LT'); \
      local e = redis.call('PEXPIRE', KEYS[1], 20000, 'GT'); \
      return {a, b, c, d, e}\" 1 p:lua\r\n";
    assert_eq!(
      run(&store, &mut s, script).await?,
      "*5\r\n:1\r\n:4102444800\r\n:4102444800000\r\n:1\r\n:1\r\n"
    );

    // Replication replays the primary's canonical PEXPIREAT form and never extends TTL on LT.
    let org = OrgId::new(5);
    let pos = ReplPos::new([b'd'; 40], 10);
    let mut rx = Receiver::open(&store, org).await?;
    rx.apply(
      vec![
        Action::FullResync(pos),
        Action::Snapshot(SnapshotEntry {
          db_id: 0,
          key: b"k".to_vec(),
          expire_at_ms: None,
          value: SnapshotValue::String(b"val".to_vec()),
        }),
        Action::Streaming,
      ],
      10,
    )
    .await?;
    rx.apply(
      vec![
        write_act(30, &[b"PEXPIREAT", b"k", b"4102444800500", b"NX"]),
        write_act(50, &[b"PEXPIREAT", b"k", b"4102444809999", b"LT"]),
      ],
      50,
    )
    .await?;
    let ckpt = Checkpoint::load(&store, org)
      .await?
      .ok_or("missing checkpoint")?;
    assert_eq!(ckpt.pos.offset, 50);
    let mut reader = replica_session(org, ckpt.generation);
    assert_eq!(
      run(&store, &mut reader, "EXPIRETIME k\r\nPEXPIRETIME k\r\n").await?,
      ":4102444801\r\n:4102444800500\r\n"
    );

    // Failing write rolls back both deadline change and checkpoint atomically.
    let mut rx2 = Receiver::open(&store, org).await?;
    assert!(
      rx2
        .apply(
          vec![
            Action::Continue(None),
            write_act(70, &[b"PEXPIREAT", b"k", b"4102444800100", b"LT"]),
            write_act(90, &[b"EXPIRE", b"k", b"9223372036854776"]),
          ],
          90,
        )
        .await
        .is_err()
    );
    assert_eq!(Checkpoint::load(&store, org).await?, Some(ckpt));
    assert_eq!(
      run(&store, &mut reader, "PEXPIRETIME k\r\n").await?,
      ":4102444800500\r\n"
    );
    TestResult::Ok(())
  })
}
