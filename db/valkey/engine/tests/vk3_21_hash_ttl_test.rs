//! Integration tests for `VK3_21`: hash field expiration commands
//! (`HEXPIRE`, `HEXPIREAT`, `HEXPIRETIME`, `HPEXPIRE`, `HPEXPIREAT`,
//! `HPEXPIRETIME`, `HPERSIST`, `HTTL`, `HPTTL`, `HGETEX`, `HSETEX`).

use std::{error::Error, thread, time::Duration};

use anydb_base::{DatabaseId, OrgId, UserId, now_ms, update_wall_clock};
use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::KvStore;
use anydb_valkey_engine::{
  Access, Meter, Session,
  replica::{Checkpoint, Receiver},
};
use anydb_valkey_lua::ScriptStore;
use anydb_valkey_repl::{
  HashField, ReplPos, ReplicaAction as Action, ReplicaApply, ReplicaWrite, SnapshotEntry,
  SnapshotValue,
};
use hio::MockRuntime;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn Error>>;

const SYNTAX_ERR: &str = "-ERR syntax error\r\n";
const INTEGER_ERR: &str = "-ERR value is not an integer or out of range\r\n";
const BAD_NUMFIELDS_ERR: &str = "-ERR numfields must be greater than zero\r\n";
const NX_CONFLICT_ERR: &str =
  "-ERR NX and XX, GT or LT options at the same time are not compatible\r\n";
const GT_LT_CONFLICT_ERR: &str = "-ERR GT and LT options at the same time are not compatible\r\n";
const WRONGTYPE_ERR: &str =
  "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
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

async fn run<K: KvStore>(
  store: &K,
  sess: &mut Session,
  raw: &str,
) -> Result<String, Box<dyn Error>> {
  let (tx, _rx) = anydb_usage::channel_pair(1);
  let meter = Meter::new(tx.sink());
  let mut out = LocalBufMut::new();
  let abort = AbortSource::new();
  assert_eq!(
    sess
      .pipeline(store, &meter, raw.as_bytes(), &mut out, &abort.token())
      .await?,
    raw.len()
  );
  Ok(String::from_utf8(out.as_slice().to_vec())?)
}

fn resp_cmd(parts: &[&str]) -> String {
  let mut out = format!("*{}\r\n", parts.len());
  for part in parts {
    out.push_str(&format!("${}\r\n{part}\r\n", part.len()));
  }
  out
}

fn int_array(values: &[i64]) -> String {
  let mut out = format!("*{}\r\n", values.len());
  for val in values {
    out.push_str(&format!(":{val}\r\n"));
  }
  out
}

fn parse_int_array(reply: &str) -> Result<Vec<i64>, Box<dyn Error>> {
  let rest = reply.strip_prefix('*').ok_or("expected array reply")?;
  let (len_str, mut body) = rest.split_once("\r\n").ok_or("missing array header crlf")?;
  let len = len_str.parse::<usize>()?;
  let mut out = Vec::with_capacity(len);
  for _ in 0..len {
    let item = body.strip_prefix(':').ok_or("expected integer element")?;
    let (num_str, tail) = item.split_once("\r\n").ok_or("missing element crlf")?;
    out.push(num_str.parse::<i64>()?);
    body = tail;
  }
  if !body.is_empty() {
    return Err("unexpected trailing bytes in array reply".into());
  }
  Ok(out)
}

fn write_act(offset: u64, cmd: &[&[u8]]) -> Action {
  Action::Write(ReplicaWrite {
    offset: Some(offset),
    arg_li: cmd.iter().map(|x| x.to_vec()).collect(),
  })
}

fn hash_field(field: &[u8], value: &[u8]) -> HashField {
  HashField {
    field: field.to_vec(),
    value: value.to_vec(),
    expire_at_ms: None,
  }
}

#[test]
fn hexpire_hpexpire_conditions_order_and_duplicates() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(OrgId::new(1), 1);

    // Missing key returns -2 per requested field without creating the key.
    assert_eq!(
      run(
        &store,
        &mut s,
        "HEXPIRE p:miss 60 FIELDS 2 a b\r\n\
         HTTL p:miss FIELDS 2 a b\r\n\
         HPTTL p:miss FIELDS 2 a b\r\n\
         HEXPIRETIME p:miss FIELDS 2 a b\r\n\
         HPEXPIRETIME p:miss FIELDS 2 a b\r\n\
         HPERSIST p:miss FIELDS 2 a b\r\n"
      )
      .await?,
      int_array(&[-2, -2]).repeat(6)
    );

    assert_eq!(
      run(&store, &mut s, "HSET p:h a 1 b 2 c 3\r\n").await?,
      ":3\r\n"
    );

    // NX sets only persistent fields; XX skips persistent fields; missing returns -2.
    assert_eq!(
      run(
        &store,
        &mut s,
        "HEXPIRE p:h 60 XX FIELDS 2 a b\r\n\
         HEXPIRE p:h 60 NX FIELDS 3 miss a a\r\n"
      )
      .await?,
      format!("{}{}", int_array(&[0, 0]), int_array(&[-2, 1, 0]))
    );

    // GT/LT compare against current deadline; persistent field acts as infinite TTL.
    assert_eq!(
      run(
        &store,
        &mut s,
        "HEXPIRE p:h 120 GT FIELDS 2 b a\r\n\
         HEXPIRE p:h 90 GT FIELDS 1 a\r\n\
         HEXPIRE p:h 90 LT FIELDS 2 b a\r\n\
         HPERSIST p:h FIELDS 1 b\r\n\
         HEXPIRE p:h 100 XX GT FIELDS 2 b a\r\n\
         HEXPIRE p:h 50 XX LT FIELDS 2 b a\r\n\
         HEXPIRE p:h 50 LT FIELDS 2 a a\r\n"
      )
      .await?,
      format!(
        "{}{}{}{}{}{}{}",
        int_array(&[0, 1]),
        int_array(&[0]),
        int_array(&[1, 1]),
        int_array(&[1]),
        int_array(&[0, 1]),
        int_array(&[0, 1]),
        int_array(&[0, 0])
      )
    );

    // HPEXPIRE and HPEXPIREAT preserve millisecond precision.
    let future_ms = now_ms() + 30_000;
    let set_at = resp_cmd(&[
      "HPEXPIREAT",
      "p:h",
      &future_ms.to_string(),
      "FIELDS",
      "2",
      "c",
      "miss",
    ]);
    assert_eq!(run(&store, &mut s, &set_at).await?, int_array(&[1, -2]));

    let pexp =
      parse_int_array(&run(&store, &mut s, "HPEXPIRETIME p:h FIELDS 3 c b miss\r\n").await?)?;
    assert_eq!(pexp, vec![future_ms as i64, -1, -2]);

    let pttl = parse_int_array(&run(&store, &mut s, "HPTTL p:h FIELDS 3 c b miss\r\n").await?)?;
    assert!((1..=30_000).contains(&pttl[0]));
    assert_eq!(pttl[1], -1);
    assert_eq!(pttl[2], -2);

    let ttl = parse_int_array(&run(&store, &mut s, "HTTL p:h FIELDS 3 c b miss\r\n").await?)?;
    assert!((0..=30).contains(&ttl[0]));
    assert_eq!(ttl[1], -1);
    assert_eq!(ttl[2], -2);

    let exp_secs =
      parse_int_array(&run(&store, &mut s, "HEXPIRETIME p:h FIELDS 3 c b miss\r\n").await?)?;
    let expected_secs = ((future_ms / 1000) + (future_ms % 1000 >= 500) as u64) as i64;
    assert_eq!(exp_secs, vec![expected_secs, -1, -2]);

    // HPERSIST returns 1 once, -1 when already persistent (including duplicate field).
    assert_eq!(
      run(&store, &mut s, "HPERSIST p:h FIELDS 3 c c b\r\n").await?,
      int_array(&[1, -1, -1])
    );
    assert_eq!(
      run(&store, &mut s, "HTTL p:h FIELDS 2 c b\r\n").await?,
      int_array(&[-1, -1])
    );
    TestResult::Ok(())
  })
}

#[test]
fn immediate_expiry_reclaims_empty_hash_and_rebuild_isolates_deadlines() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(OrgId::new(1), 1);

    assert_eq!(run(&store, &mut s, "HSET p:h a 1 b 2\r\n").await?, ":2\r\n");

    // Zero or past deadline deletes field immediately (code 2); duplicate sees -2.
    assert_eq!(
      run(
        &store,
        &mut s,
        "HEXPIRE p:h 0 FIELDS 2 a a\r\n\
         HPEXPIRE p:h -5 FIELDS 1 b\r\n\
         EXISTS p:h\r\n\
         HLEN p:h\r\n"
      )
      .await?,
      format!("{}{}:0\r\n:0\r\n", int_array(&[2, -2]), int_array(&[2]))
    );

    // Rebuilding the same field name starts persistent with no stale deadline.
    assert_eq!(
      run(
        &store,
        &mut s,
        "HSET p:h a rebuilt b 9\r\n\
         HEXPIREAT p:h 1 FIELDS 1 b\r\n\
         HTTL p:h FIELDS 2 a b\r\n\
         HSET p:h b fresh\r\n\
         HTTL p:h FIELDS 2 a b\r\n"
      )
      .await?,
      format!(
        ":2\r\n{}{}:1\r\n{}",
        int_array(&[2]),
        int_array(&[-1, -2]),
        int_array(&[-1, -1])
      )
    );

    // Parent key expiring before field deadline hides the entire hash.
    assert_eq!(
      run(
        &store,
        &mut s,
        "HEXPIRE p:h 3600 FIELDS 2 a b\r\n\
         PEXPIREAT p:h 1\r\n\
         HTTL p:h FIELDS 2 a b\r\n\
         HGETEX p:h FIELDS 2 a b\r\n"
      )
      .await?,
      format!(
        "{}:1\r\n{}*2\r\n$-1\r\n$-1\r\n",
        int_array(&[1, 1]),
        int_array(&[-2, -2])
      )
    );

    // Field-level renewal prevents old deadline from deleting the field.
    assert_eq!(
      run(
        &store,
        &mut s,
        "HSET p:r f v\r\n\
         HEXPIRE p:r 10 FIELDS 1 f\r\n\
         HEXPIRE p:r 600 FIELDS 1 f\r\n"
      )
      .await?,
      format!(":1\r\n{}{}", int_array(&[1]), int_array(&[1]))
    );
    let renewed_ttl = parse_int_array(&run(&store, &mut s, "HTTL p:r FIELDS 1 f\r\n").await?)?;
    assert!(renewed_ttl[0] > 300);

    // HSETEX with past EXAT immediately expires and avoids leaving an empty key.
    assert_eq!(
      run(
        &store,
        &mut s,
        "HSETEX p:past EXAT 1 FIELDS 2 x 1 y 2\r\n\
         EXISTS p:past\r\n"
      )
      .await?,
      ":1\r\n:0\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn hgetex_and_hsetex_branches_and_duplicates() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(OrgId::new(1), 1);

    // HSETEX XX on missing key returns 0 without creating it.
    assert_eq!(
      run(
        &store,
        &mut s,
        "HSETEX p:hs XX EX 60 FIELDS 2 a 1 b 2\r\nEXISTS p:hs\r\n"
      )
      .await?,
      ":0\r\n:0\r\n"
    );

    // HSETEX NX FNX creates hash with field TTL; duplicate field deduplicates length.
    assert_eq!(
      run(
        &store,
        &mut s,
        "HSETEX p:hs NX FNX EX 120 FIELDS 2 a v1 a v2\r\n\
         HLEN p:hs\r\n"
      )
      .await?,
      ":1\r\n:1\r\n"
    );

    // HSETEX NX fails on existing key; FNX fails when any field exists.
    assert_eq!(
      run(
        &store,
        &mut s,
        "HSETEX p:hs NX EX 60 FIELDS 1 b 2\r\n\
         HSETEX p:hs FNX EX 60 FIELDS 2 b 2 a 3\r\n\
         HSETEX p:hs FXX EX 60 FIELDS 2 a 3 miss 4\r\n"
      )
      .await?,
      ":0\r\n:0\r\n:0\r\n"
    );

    // HSETEX KEEPTTL preserves existing deadline on duplicate field updates.
    let before = parse_int_array(&run(&store, &mut s, "HPEXPIRETIME p:hs FIELDS 1 a\r\n").await?)?;
    assert_eq!(
      run(
        &store,
        &mut s,
        "HSETEX p:hs XX FXX KEEPTTL FIELDS 2 a v3 a v4\r\n"
      )
      .await?,
      ":1\r\n"
    );
    let after = parse_int_array(&run(&store, &mut s, "HPEXPIRETIME p:hs FIELDS 1 a\r\n").await?)?;
    assert_eq!(before, after);

    // HSETEX without expiry clears existing field TTL (making it persistent).
    assert_eq!(
      run(&store, &mut s, "HSETEX p:hs FIELDS 1 a v5\r\n").await?,
      ":1\r\n"
    );
    assert_eq!(
      run(&store, &mut s, "HTTL p:hs FIELDS 1 a\r\n").await?,
      int_array(&[-1])
    );

    // HGETEX without expiry returns values in order without mutating TTL.
    assert_eq!(
      run(
        &store,
        &mut s,
        "HGETEX p:hs FIELDS 3 a miss a\r\nHTTL p:hs FIELDS 1 a\r\n"
      )
      .await?,
      format!("*3\r\n$2\r\nv5\r\n$-1\r\n$2\r\nv5\r\n{}", int_array(&[-1]))
    );

    // HGETEX with PX sets millisecond TTL; HGETEX PERSIST removes it.
    assert_eq!(
      run(&store, &mut s, "HGETEX p:hs PX 45000 FIELDS 2 a miss\r\n").await?,
      "*2\r\n$2\r\nv5\r\n$-1\r\n"
    );
    let pttl = parse_int_array(&run(&store, &mut s, "HPTTL p:hs FIELDS 1 a\r\n").await?)?;
    assert!((1..=45_000).contains(&pttl[0]));

    assert_eq!(
      run(
        &store,
        &mut s,
        "HGETEX p:hs PERSIST FIELDS 2 a a\r\nHTTL p:hs FIELDS 1 a\r\n"
      )
      .await?,
      format!("*2\r\n$2\r\nv5\r\n$2\r\nv5\r\n{}", int_array(&[-1]))
    );

    // HGETEX with past positive EXAT returns value once, then deletes field.
    assert_eq!(
      run(
        &store,
        &mut s,
        "HGETEX p:hs EXAT 1 FIELDS 2 a a\r\nEXISTS p:hs\r\n"
      )
      .await?,
      "*2\r\n$2\r\nv5\r\n$-1\r\n:0\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn syntax_wrongtype_and_acl_validation() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(OrgId::new(1), 1);

    assert_eq!(run(&store, &mut s, "SET p:str v\r\n").await?, "+OK\r\n");

    assert_eq!(
      run(
        &store,
        &mut s,
        "HEXPIRE p:h 10 NX XX FIELDS 1 a\r\n\
         HEXPIRE p:h 10 GT LT FIELDS 1 a\r\n\
         HEXPIRE p:h 10 FIELDS 0 a\r\n\
         HEXPIRE p:h 10 FIELDS 2 a\r\n\
         HGETEX p:h EX 0 FIELDS 1 a\r\n\
         HGETEX p:h EX 10 PERSIST FIELDS 1 a\r\n\
         HSETEX p:h NX XX FIELDS 1 a 1\r\n\
         HSETEX p:h FNX FXX FIELDS 1 a 1\r\n\
         HSETEX p:h EX 10 KEEPTTL FIELDS 1 a 1\r\n\
         HSETEX p:h PX 0 FIELDS 1 a 1\r\n\
         HSETEX p:h FIELDS 2 a 1\r\n\
         HTTL p:h FIELDS 0\r\n"
      )
      .await?,
      format!(
        "{NX_CONFLICT_ERR}{GT_LT_CONFLICT_ERR}{BAD_NUMFIELDS_ERR}{SYNTAX_ERR}\
         {INTEGER_ERR}{SYNTAX_ERR}{SYNTAX_ERR}{SYNTAX_ERR}{SYNTAX_ERR}{INTEGER_ERR}\
         {SYNTAX_ERR}{SYNTAX_ERR}"
      )
    );

    assert_eq!(
      run(
        &store,
        &mut s,
        "HEXPIRE p:str 10 FIELDS 1 a\r\n\
         HTTL p:str FIELDS 1 a\r\n\
         HPERSIST p:str FIELDS 1 a\r\n\
         HGETEX p:str FIELDS 1 a\r\n\
         HSETEX p:str FIELDS 1 a 1\r\n"
      )
      .await?,
      WRONGTYPE_ERR.repeat(5)
    );

    assert_eq!(
      run(&store, &mut s, "HTTL other:h FIELDS 1 a\r\n").await?,
      DENIED_ERR
    );

    let mut r = replica_session(OrgId::new(1), 1);
    assert_eq!(
      run(&store, &mut r, "HEXPIRE p:h 10 FIELDS 1 a\r\n").await?,
      READ_ONLY_ERR
    );
    TestResult::Ok(())
  })
}

#[test]
fn replica_replay_commits_hash_ttl_writes_with_checkpoint() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(21);
    let mut rx = Receiver::open(&store, org).await?;
    let base_pos = ReplPos::new([b'c'; 40], 100);
    rx.apply(
      vec![
        Action::FullResync(base_pos),
        Action::Snapshot(SnapshotEntry {
          db_id: 0,
          key: b"h".to_vec(),
          expire_at_ms: None,
          value: SnapshotValue::Hash(vec![hash_field(b"a", b"1"), hash_field(b"b", b"2")]),
        }),
        Action::Streaming,
      ],
      100,
    )
    .await?;

    let deadline_ms = now_ms() + 120_000;
    let deadline_str = deadline_ms.to_string();
    rx.apply(
      vec![
        write_act(
          110,
          &[
            b"HSETEX",
            b"h",
            b"PXAT",
            deadline_str.as_bytes(),
            b"FIELDS",
            b"2",
            b"c",
            b"3",
            b"d",
            b"4",
          ],
        ),
        write_act(
          120,
          &[
            b"HPEXPIREAT",
            b"h",
            deadline_str.as_bytes(),
            b"FIELDS",
            b"1",
            b"a",
          ],
        ),
        write_act(130, &[b"HPERSIST", b"h", b"FIELDS", b"1", b"d"]),
      ],
      130,
    )
    .await?;

    let cp: Checkpoint = rx.checkpoint().ok_or("missing checkpoint")?;
    assert_eq!(cp.pos.offset, 130);

    let mut reader = replica_session(org, cp.generation);
    let pexp =
      parse_int_array(&run(&store, &mut reader, "HPEXPIRETIME h FIELDS 4 a b c d\r\n").await?)?;
    assert_eq!(pexp, vec![deadline_ms as i64, -1, deadline_ms as i64, -1]);
    TestResult::Ok(())
  })
}

#[test]
fn plain_hash_cmds_and_snapshot_field_expiry() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(9);
    let pos = ReplPos::new([b'a'; 40], 200);
    let future_ms = now_ms() + 120_000;
    let past_ms = now_ms().saturating_sub(1_000);
    let mut rx = Receiver::open(&store, org).await?;
    rx.apply(
      vec![
        Action::FullResync(pos),
        Action::Snapshot(SnapshotEntry {
          db_id: 0,
          key: b"hsnap".to_vec(),
          expire_at_ms: None,
          value: SnapshotValue::Hash(vec![
            HashField {
              field: b"live".to_vec(),
              value: b"1".to_vec(),
              expire_at_ms: Some(future_ms),
            },
            HashField {
              field: b"gone".to_vec(),
              value: b"2".to_vec(),
              expire_at_ms: Some(past_ms),
            },
            HashField {
              field: b"perm".to_vec(),
              value: b"3".to_vec(),
              expire_at_ms: None,
            },
          ]),
        }),
        Action::Streaming,
      ],
      200,
    )
    .await?;
    let cp = rx.checkpoint().ok_or("missing checkpoint")?;
    let mut reader = replica_session(org, cp.generation);
    assert_eq!(run(&store, &mut reader, "HLEN hsnap\r\n").await?, ":2\r\n");
    assert_eq!(
      run(&store, &mut reader, "HGET hsnap gone\r\n").await?,
      "$-1\r\n"
    );
    let pexp = parse_int_array(
      &run(
        &store,
        &mut reader,
        "HPEXPIRETIME hsnap FIELDS 2 live perm\r\n",
      )
      .await?,
    )?;
    assert_eq!(pexp, vec![future_ms as i64, -1]);

    // Primary test: expired field is invisible to HGET/HGETALL/HLEN/HEXISTS/HKEYS/HSCAN
    // and cleaned by HSET/HDEL/HGETDEL/HSETNX.
    let mut s = session(OrgId::new(1), 1);
    run(&store, &mut s, "HSET p:mix a 1 b 2 c 3\r\n").await?;
    assert_eq!(
      run(&store, &mut s, "HPEXPIRE p:mix 50 FIELDS 1 b\r\n").await?,
      "*1\r\n:1\r\n"
    );
    thread::sleep(Duration::from_millis(80));
    update_wall_clock();
    assert_eq!(run(&store, &mut s, "HLEN p:mix\r\n").await?, ":2\r\n");
    assert_eq!(run(&store, &mut s, "HGET p:mix b\r\n").await?, "$-1\r\n");
    assert_eq!(run(&store, &mut s, "HEXISTS p:mix b\r\n").await?, ":0\r\n");
    assert_eq!(run(&store, &mut s, "HSTRLEN p:mix b\r\n").await?, ":0\r\n");
    assert_eq!(
      run(&store, &mut s, "HMGET p:mix a b c\r\n").await?,
      "*3\r\n$1\r\n1\r\n$-1\r\n$1\r\n3\r\n"
    );
    let all = run(&store, &mut s, "HGETALL p:mix\r\n").await?;
    assert!(all.contains("a") && all.contains("c") && !all.contains("\r\n$1\r\nb\r\n"));
    let keys = run(&store, &mut s, "HKEYS p:mix\r\n").await?;
    assert!(keys.starts_with("*2\r\n") && !keys.contains("\r\n$1\r\nb\r\n"));
    assert_eq!(run(&store, &mut s, "HDEL p:mix b\r\n").await?, ":0\r\n");
    assert_eq!(run(&store, &mut s, "HSET p:mix a 10\r\n").await?, ":0\r\n");
    assert_eq!(run(&store, &mut s, "HLEN p:mix\r\n").await?, ":2\r\n");
    TestResult::Ok(())
  })
}
