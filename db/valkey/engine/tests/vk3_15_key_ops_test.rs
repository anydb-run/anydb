//! Integration tests for `VK3_15`: `TYPE`, `COPY`, `RENAME`, and `RENAMENX`.

use std::error::Error;

use anydb_base::{DatabaseId, OrgId, UserId, now_ms};
use anydb_ddl::{VALKEY_SPACE_IDENTITY, ValkeyDbHead, valkey_meta_key};
use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::KvStore;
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
use ihash::fnv1a64;

type TestResult = Result<(), Box<dyn Error>>;

const SYNTAX_ERR: &str = "-ERR syntax error\r\n";
const INTEGER_ERR: &str = "-ERR value is not an integer or out of range\r\n";
const NO_SUCH_KEY_ERR: &str = "-ERR no such key\r\n";
const SAME_OBJECT_ERR: &str = "-ERR source and destination objects are the same\r\n";
const DB_RANGE_ERR: &str = "-ERR DB index is out of range\r\n";
const DB_DENIED_ERR: &str = "-NOPERM database not granted\r\n";
const DENIED_ERR: &str = "-NOPERM access denied\r\n";
const READ_ONLY_ERR: &str = "-READONLY You can't write against a read only replica.\r\n";
const HASH_TTL_SUBKEY_TAG: u8 = b'E';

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

fn resp_cmd(parts: &[&[u8]]) -> Vec<u8> {
  let mut out = format!("*{}\r\n", parts.len()).into_bytes();
  for part in parts {
    out.extend_from_slice(format!("${}\r\n", part.len()).as_bytes());
    out.extend_from_slice(part);
    out.extend_from_slice(b"\r\n");
  }
  out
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

fn parse_int(reply: &str) -> Result<i64, Box<dyn Error>> {
  let body = reply
    .strip_prefix(':')
    .and_then(|s| s.strip_suffix("\r\n"))
    .ok_or("expected integer reply")?;
  Ok(body.parse::<i64>()?)
}

fn meta_key(org: OrgId, generation: u64, raw: &[u8]) -> Vec<u8> {
  let head = ValkeyDbHead::new(org, generation, VALKEY_SPACE_IDENTITY, 0);
  valkey_meta_key(head, fnv1a64(raw).to_be_bytes(), raw)
}

fn subkey(main_key: &[u8], tag: u8, instance: u128, suffix: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(main_key.len() + 17 + suffix.len());
  out.extend_from_slice(main_key);
  out.push(tag);
  out.extend_from_slice(&instance.to_le_bytes());
  out.extend_from_slice(suffix);
  out
}

async fn read_instance(
  store: &MemKvStore,
  org: OrgId,
  generation: u64,
  raw: &[u8],
) -> Result<u128, Box<dyn Error>> {
  let k = meta_key(org, generation, raw);
  let val = store.get(&k, None, None).await?.ok_or("missing main key")?;
  if val.get(9).copied() != Some(0) {
    return Err("expected outline collection header".into());
  }
  let id: [u8; 16] = val
    .get(10..26)
    .ok_or("short collection header")?
    .try_into()?;
  Ok(u128::from_le_bytes(id))
}

fn write_act(offset: u64, cmd: &[&[u8]]) -> Action {
  Action::Write(ReplicaWrite {
    offset: Some(offset),
    arg_li: cmd.iter().map(|x| x.to_vec()).collect(),
  })
}

#[test]
fn type_reports_every_value_kind_and_expired_keys() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(OrgId::new(1), 1);

    assert_eq!(
      run(
        &store,
        &mut s,
        "TYPE p:miss\r\n\
         SET p:s hello\r\nTYPE p:s\r\n\
         PFADD p:hll a b\r\nTYPE p:hll\r\n\
         HSET p:h f v\r\nTYPE p:h\r\n\
         RPUSH p:l a b\r\nTYPE p:l\r\n\
         SADD p:set m1\r\nTYPE p:set\r\n\
         ZADD p:z 1.5 m1\r\nTYPE p:z\r\n\
         PHSET p:ph /a FIELDS 1 f v\r\nTYPE p:ph\r\n"
      )
      .await?,
      "+none\r\n+OK\r\n+string\r\n:1\r\n+string\r\n:1\r\n+hash\r\n\
       :2\r\n+list\r\n:1\r\n+set\r\n:1\r\n+zset\r\n+OK\r\n+pathhash\r\n"
    );

    // Expired key reports `none`.
    let past_ms = now_ms().saturating_sub(1_000);
    assert_eq!(
      run(
        &store,
        &mut s,
        &format!("SET p:exp v\r\nPEXPIREAT p:exp {past_ms}\r\nTYPE p:exp\r\n")
      )
      .await?,
      "+OK\r\n:1\r\n+none\r\n"
    );

    // Arity and prefix checks.
    assert_eq!(run(&store, &mut s, "TYPE\r\n").await?, SYNTAX_ERR);
    assert_eq!(run(&store, &mut s, "TYPE p:s extra\r\n").await?, SYNTAX_ERR);
    assert_eq!(run(&store, &mut s, "TYPE q:other\r\n").await?, DENIED_ERR);
    TestResult::Ok(())
  })
}

#[test]
fn copy_clones_all_types_with_isolated_instances_and_ttl() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(2);
    let mut s = session(org, 1);

    // String with TTL and HLL.
    assert_eq!(
      run(
        &store,
        &mut s,
        "SET p:s val EX 120\r\nCOPY p:s p:s2\r\nGET p:s2\r\n\
         SET p:s changed\r\nGET p:s2\r\n\
         PFADD p:hll x y z\r\nCOPY p:hll p:hll2\r\nPFCOUNT p:hll2\r\n"
      )
      .await?,
      "+OK\r\n:1\r\n$3\r\nval\r\n+OK\r\n$3\r\nval\r\n:1\r\n:1\r\n:3\r\n"
    );
    let s_ttl = parse_int(&run(&store, &mut s, "PTTL p:s2\r\n").await?)?;
    assert!((100_000..=121_000).contains(&s_ttl), "s_ttl={s_ttl}");

    // Hash with field TTL sidecar (`b'E'`).
    assert_eq!(
      run(&store, &mut s, "HSET p:h f1 v1 f2 v2\r\nEXPIRE p:h 120\r\n").await?,
      ":2\r\n:1\r\n"
    );
    let field_deadline = now_ms() + 90_000;
    assert_eq!(
      run(
        &store,
        &mut s,
        &format!("HPEXPIREAT p:h {field_deadline} FIELDS 1 f1\r\n"),
      )
      .await?,
      "*1\r\n:1\r\n"
    );
    let h_src_inst = read_instance(&store, org, 1, b"p:h").await?;

    assert_eq!(
      run(
        &store,
        &mut s,
        "COPY p:h p:h2\r\nHSET p:h f1 v99\r\nHGET p:h2 f1\r\n"
      )
      .await?,
      ":1\r\n:0\r\n$2\r\nv1\r\n"
    );
    let h_dst_inst = read_instance(&store, org, 1, b"p:h2").await?;
    assert_ne!(h_src_inst, h_dst_inst);
    let h_dst_main = meta_key(org, 1, b"p:h2");
    let copied_deadline = store
      .get(
        &subkey(&h_dst_main, HASH_TTL_SUBKEY_TAG, h_dst_inst, b"f1"),
        None,
        None,
      )
      .await?
      .ok_or("missing copied hash field TTL sidecar")?;
    assert_eq!(copied_deadline, field_deadline.to_le_bytes());

    // Multi-chunk list (>64 items) stays isolated after source mutation.
    let mut push_cmd = vec![b"RPUSH".as_slice(), b"p:l"];
    let items: Vec<Vec<u8>> = (0..80).map(|i| format!("it{i}").into_bytes()).collect();
    for item in &items {
      push_cmd.push(item);
    }
    assert_eq!(
      run_bytes(&store, &mut s, &resp_cmd(&push_cmd)).await?,
      b":80\r\n"
    );
    assert_eq!(
      run(
        &store,
        &mut s,
        "EXPIRE p:l 120\r\nCOPY p:l p:l2\r\nRPOP p:l\r\nLLEN p:l\r\nLLEN p:l2\r\n\
         LRANGE p:l2 79 79\r\n"
      )
      .await?,
      ":1\r\n:1\r\n$4\r\nit79\r\n:79\r\n:80\r\n*1\r\n$4\r\nit79\r\n"
    );
    assert_ne!(
      read_instance(&store, org, 1, b"p:l").await?,
      read_instance(&store, org, 1, b"p:l2").await?
    );

    // Zset (compact inline) clones independently on COPY.
    assert_eq!(
      run(
        &store,
        &mut s,
        "ZADD p:z 1.5 a 2.5 b\r\nEXPIRE p:z 120\r\nCOPY p:z p:z2\r\n\
         ZADD p:z 9.5 a\r\nZSCORE p:z2 a\r\nZRANGE p:z2 0 -1 WITHSCORES\r\n"
      )
      .await?,
      ":2\r\n:1\r\n:1\r\n:0\r\n$3\r\n1.5\r\n*4\r\n$1\r\na\r\n$3\r\n1.5\r\n$1\r\nb\r\n$3\r\n2.5\r\n"
    );

    // PathHash clones all paths and fields independently.
    assert_eq!(
      run(
        &store,
        &mut s,
        "PHSET p:ph /a FIELDS 2 f1 v1 f2 v2\r\n\
         PHSET p:ph /a/b FIELDS 1 f3 v3\r\n\
         COPY p:ph p:ph2\r\n\
         PHSET p:ph /a FIELDS 1 f1 modified\r\n\
         PHGET p:ph2 /a f1 f2\r\nPHPATHCOUNT p:ph2\r\n"
      )
      .await?,
      "+OK\r\n+OK\r\n:1\r\n+OK\r\n*2\r\n$2\r\nv1\r\n$2\r\nv2\r\n:2\r\n"
    );
    assert_ne!(
      read_instance(&store, org, 1, b"p:ph").await?,
      read_instance(&store, org, 1, b"p:ph2").await?
    );
    TestResult::Ok(())
  })
}

#[test]
fn copy_paginated_scan_preserves_prefix_overlapping_members() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(3);
    let mut s = session(org, 1);

    // 255 members before `z` put `z` at index 255 (page 1 tail) and `z\0` / `z\0\0` on page 2.
    let mut members: Vec<Vec<u8>> = (0..255).map(|i| format!("m{i:03}").into_bytes()).collect();
    members.push(b"z".to_vec());
    members.push(b"z\0".to_vec());
    members.push(b"z\0\0".to_vec());
    let expected_len = members.len();
    let mut sadd = vec![b"SADD".as_slice(), b"p:bigset"];
    for member in &members {
      sadd.push(member);
    }
    assert_eq!(
      run_bytes(&store, &mut s, &resp_cmd(&sadd)).await?,
      format!(":{expected_len}\r\n").into_bytes()
    );
    assert_eq!(
      run(
        &store,
        &mut s,
        "COPY p:bigset p:bigset2\r\nSCARD p:bigset2\r\n"
      )
      .await?,
      format!(":1\r\n:{expected_len}\r\n")
    );
    assert_eq!(
      run_bytes(
        &store,
        &mut s,
        &resp_cmd(&[b"SISMEMBER", b"p:bigset2", b"z\0"])
      )
      .await?,
      b":1\r\n"
    );
    assert_eq!(
      run_bytes(
        &store,
        &mut s,
        &resp_cmd(&[b"SISMEMBER", b"p:bigset2", b"z\0\0"])
      )
      .await?,
      b":1\r\n"
    );
    assert_ne!(
      read_instance(&store, org, 1, b"p:bigset").await?,
      read_instance(&store, org, 1, b"p:bigset2").await?
    );
    TestResult::Ok(())
  })
}

#[test]
fn copy_options_replace_db_and_errors() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(OrgId::new(4), 1);

    assert_eq!(
      run(
        &store,
        &mut s,
        "SET p:a 1\r\nSET p:b 2\r\n\
         COPY p:miss p:c\r\n\
         COPY p:a p:b\r\nGET p:b\r\n\
         COPY p:a p:b REPLACE\r\nGET p:b\r\n\
         COPY p:a p:d DB 0\r\nGET p:d\r\n\
         COPY p:a p:b DB 0 REPLACE\r\n\
         COPY p:a p:b REPLACE DB 0\r\n\
         COPY p:a p:b REPLACE REPLACE\r\n"
      )
      .await?,
      "+OK\r\n+OK\r\n:0\r\n:0\r\n$1\r\n2\r\n:1\r\n$1\r\n1\r\n:1\r\n$1\r\n1\r\n:1\r\n:1\r\n:1\r\n"
    );

    // Expired destination can be copied into without REPLACE.
    let past_ms = now_ms().saturating_sub(1_000);
    assert_eq!(
      run(
        &store,
        &mut s,
        &format!(
          "SET p:old x\r\nPEXPIREAT p:old {past_ms}\r\n\
           COPY p:a p:old\r\nGET p:old\r\n"
        )
      )
      .await?,
      "+OK\r\n:1\r\n:1\r\n$1\r\n1\r\n"
    );

    // Same-key, cross-DB, negative DB, invalid syntax, and cross-prefix checks.
    assert_eq!(
      run(&store, &mut s, "COPY p:a p:a\r\n").await?,
      SAME_OBJECT_ERR
    );
    assert_eq!(
      run(&store, &mut s, "COPY p:a p:a REPLACE\r\n").await?,
      SAME_OBJECT_ERR
    );
    assert_eq!(
      run(&store, &mut s, "COPY p:a p:e DB 1\r\n").await?,
      DB_DENIED_ERR
    );
    assert_eq!(
      run(&store, &mut s, "COPY p:a p:e DB -1\r\n").await?,
      DB_RANGE_ERR
    );
    assert_eq!(
      run(&store, &mut s, "COPY p:a p:e DB abc\r\n").await?,
      INTEGER_ERR
    );
    assert_eq!(
      run(&store, &mut s, "COPY p:a p:e DB 0 DB 0\r\n").await?,
      SYNTAX_ERR
    );
    assert_eq!(
      run(&store, &mut s, "COPY p:a p:e DB\r\n").await?,
      SYNTAX_ERR
    );
    assert_eq!(
      run(&store, &mut s, "COPY p:a p:e UNKNOWN\r\n").await?,
      SYNTAX_ERR
    );
    assert_eq!(run(&store, &mut s, "COPY p:a\r\n").await?, SYNTAX_ERR);
    assert_eq!(
      run(&store, &mut s, "COPY q:src p:dst\r\n").await?,
      DENIED_ERR
    );
    assert_eq!(run(&store, &mut s, "COPY p:a q:dst\r\n").await?, DENIED_ERR);
    TestResult::Ok(())
  })
}

#[test]
fn rename_and_renamenx_semantics_overwrite_and_access() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(5);
    let mut s = session(org, 1);

    // Missing and expired sources fail with `ERR no such key`.
    let past_ms = now_ms().saturating_sub(1_000);
    assert_eq!(
      run(
        &store,
        &mut s,
        &format!(
          "RENAME p:miss p:dst\r\nRENAMENX p:miss p:dst\r\n\
           SET p:exp v\r\nPEXPIREAT p:exp {past_ms}\r\n\
           RENAME p:exp p:dst\r\nRENAMENX p:exp p:dst\r\n"
        )
      )
      .await?,
      format!("{NO_SUCH_KEY_ERR}{NO_SUCH_KEY_ERR}+OK\r\n:1\r\n{NO_SUCH_KEY_ERR}{NO_SUCH_KEY_ERR}")
    );

    // Same-key RENAME returns OK; RENAMENX returns 0; missing same-key errors.
    assert_eq!(
      run(
        &store,
        &mut s,
        "RENAME p:miss p:miss\r\nRENAMENX p:miss p:miss\r\n\
         SET p:self keep EX 120\r\nRENAME p:self p:self\r\n\
         RENAMENX p:self p:self\r\nGET p:self\r\n"
      )
      .await?,
      format!("{NO_SUCH_KEY_ERR}{NO_SUCH_KEY_ERR}+OK\r\n+OK\r\n:0\r\n$4\r\nkeep\r\n")
    );

    // RENAME overwrites existing key of another type and allocates a fresh instance id.
    let big_val = "v".repeat(600);
    assert_eq!(
      run(
        &store,
        &mut s,
        &format!("SADD p:old m1 m2\r\nHSET p:src f1 {big_val}\r\nEXPIRE p:src 120\r\n")
      )
      .await?,
      ":2\r\n:1\r\n:1\r\n"
    );
    let old_src_inst = read_instance(&store, org, 1, b"p:src").await?;
    assert_eq!(
      run(
        &store,
        &mut s,
        "RENAME p:src p:old\r\nTYPE p:src\r\nTYPE p:old\r\nHGET p:old f1\r\n"
      )
      .await?,
      format!("+OK\r\n+none\r\n+hash\r\n$600\r\n{big_val}\r\n")
    );
    let moved_inst = read_instance(&store, org, 1, b"p:old").await?;
    assert_ne!(old_src_inst, moved_inst);
    let ttl = parse_int(&run(&store, &mut s, "PTTL p:old\r\n").await?)?;
    assert!((100_000..=121_000).contains(&ttl), "ttl={ttl}");

    // RENAMENX leaves existing destination untouched, moves when absent or expired.
    assert_eq!(
      run(
        &store,
        &mut s,
        &format!(
          "SET p:d live\r\nRENAMENX p:old p:d\r\nGET p:d\r\nTYPE p:old\r\n\
           SET p:ed old\r\nPEXPIREAT p:ed {past_ms}\r\n\
           RENAMENX p:old p:ed\r\nTYPE p:old\r\nHGET p:ed f1\r\n"
        )
      )
      .await?,
      format!(
        "+OK\r\n:0\r\n$4\r\nlive\r\n+hash\r\n+OK\r\n:1\r\n:1\r\n+none\r\n$600\r\n{big_val}\r\n"
      )
    );

    // Cross-prefix, arity, and replica enforcement.
    assert_eq!(run(&store, &mut s, "RENAME p:ed\r\n").await?, SYNTAX_ERR);
    assert_eq!(
      run(&store, &mut s, "RENAME p:ed p:x extra\r\n").await?,
      SYNTAX_ERR
    );
    assert_eq!(run(&store, &mut s, "RENAME q:a p:b\r\n").await?, DENIED_ERR);
    assert_eq!(
      run(&store, &mut s, "RENAMENX p:ed q:b\r\n").await?,
      DENIED_ERR
    );
    let mut ro = replica_session(org, 1);
    assert_eq!(
      run(&store, &mut ro, "COPY p:ed p:c\r\n").await?,
      READ_ONLY_ERR
    );
    assert_eq!(
      run(&store, &mut ro, "RENAME p:ed p:c\r\n").await?,
      READ_ONLY_ERR
    );
    assert_eq!(
      run(&store, &mut ro, "RENAMENX p:ed p:c\r\n").await?,
      READ_ONLY_ERR
    );
    TestResult::Ok(())
  })
}

#[test]
fn lua_scripts_and_replica_replay_commit_atomically() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(OrgId::new(6), 1);

    let lua = "EVAL \"redis.call('SET', KEYS[1], 'v'); \
      local t1 = redis.call('TYPE', KEYS[1]).ok; \
      local c = redis.call('COPY', KEYS[1], KEYS[2]); \
      local r = redis.call('RENAMENX', KEYS[2], KEYS[3]); \
      local ok = redis.call('RENAME', KEYS[3], KEYS[2]).ok; \
      return {t1, c, r, ok, redis.call('GET', KEYS[2])}\" 3 p:k1 p:k2 p:k3\r\n";
    assert_eq!(
      run(&store, &mut s, lua).await?,
      "*5\r\n$6\r\nstring\r\n:1\r\n:1\r\n$2\r\nOK\r\n$1\r\nv\r\n"
    );

    // EVAL_RO allows TYPE but rejects COPY/RENAME.
    assert_eq!(
      run(
        &store,
        &mut s,
        "EVAL_RO \"return redis.call('TYPE', KEYS[1]).ok\" 1 p:k1\r\n"
      )
      .await?,
      "$6\r\nstring\r\n"
    );
    assert!(
      run(
        &store,
        &mut s,
        "EVAL_RO \"return redis.call('COPY', KEYS[1], KEYS[2])\" 2 p:k1 p:k4\r\n"
      )
      .await?
      .contains("NOPERM access denied")
    );

    // Replication commits COPY/RENAME/RENAMENX together with the checkpoint.
    let org = OrgId::new(7);
    let pos = ReplPos::new([b'd'; 40], 10);
    let mut rx = Receiver::open(&store, org).await?;
    rx.apply(
      vec![
        Action::FullResync(pos),
        Action::Snapshot(SnapshotEntry {
          db_id: 0,
          key: b"src".to_vec(),
          expire_at_ms: Some(4_102_444_800_000),
          value: SnapshotValue::Set(vec![b"m1".to_vec(), b"m2".to_vec()]),
        }),
        Action::Streaming,
      ],
      10,
    )
    .await?;
    rx.apply(
      vec![
        write_act(30, &[b"COPY", b"src", b"cp", b"REPLACE"]),
        write_act(50, &[b"RENAME", b"cp", b"mv"]),
        write_act(70, &[b"RENAMENX", b"src", b"nx"]),
      ],
      70,
    )
    .await?;
    let ckpt = Checkpoint::load(&store, org)
      .await?
      .ok_or("missing checkpoint")?;
    assert_eq!(ckpt.pos.offset, 70);
    let mut reader = replica_session(org, ckpt.generation);
    assert_eq!(
      run(
        &store,
        &mut reader,
        "TYPE src\r\nTYPE cp\r\nTYPE mv\r\nTYPE nx\r\n\
         SCARD mv\r\nSCARD nx\r\nPEXPIRETIME mv\r\nPEXPIRETIME nx\r\n"
      )
      .await?,
      "+none\r\n+none\r\n+set\r\n+set\r\n:2\r\n:2\r\n:4102444800000\r\n:4102444800000\r\n"
    );

    // Failing write rolls back both key rename and checkpoint atomically.
    let mut rx2 = Receiver::open(&store, org).await?;
    assert!(
      rx2
        .apply(
          vec![
            Action::Continue(None),
            write_act(90, &[b"RENAME", b"nx", b"nx_moved"]),
            write_act(110, &[b"COPY", b"mv", b"mv"]),
          ],
          110,
        )
        .await
        .is_err()
    );
    assert_eq!(Checkpoint::load(&store, org).await?, Some(ckpt));
    assert_eq!(
      run(&store, &mut reader, "TYPE nx\r\nTYPE nx_moved\r\n").await?,
      "+set\r\n+none\r\n"
    );
    TestResult::Ok(())
  })
}
