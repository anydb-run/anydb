use std::error::Error;

use anydb_base::{DatabaseId, OrgId, UserId};
use anydb_ddl::{VALKEY_SPACE_IDENTITY, ValkeyDbHead, valkey_meta_key};
use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::{KvStore, WriteCond, WriteItem, WriteOp};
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

const HLL_HDR_SIZE: usize = 16;
const HLL_DENSE_SIZE: usize = HLL_HDR_SIZE + 12_288;
const HLL_SPARSE_MAX_BYTES: usize = 3000;
const INVALID_HLL_ERR: &str = "-WRONGTYPE Key is not a valid HyperLogLog string value.\r\n";
const CORRUPTED_HLL_ERR: &str = "-INVALIDOBJ Corrupted HLL object detected\r\n";
const WRONGTYPE_ERR: &str =
  "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";

fn session(read: bool, write: bool, replica: bool) -> Session {
  Session {
    org: OrgId::new(1),
    resource: DatabaseId::new(1),
    user: UserId::new(1),
    generation: 1,
    db: 0,
    access: Access {
      prefix: b"p:".to_vec(),
      read,
      write,
      script: false,
      replica,
    },
    scripts: ScriptStore::new(),
    version: Default::default(),
  }
}

fn default_session() -> Session {
  session(true, true, false)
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
  let bytes = run_bytes(store, session, raw.as_bytes()).await?;
  Ok(String::from_utf8(bytes)?)
}

fn meta_key(raw: &[u8]) -> Vec<u8> {
  let head = ValkeyDbHead::new(OrgId::new(1), 1, VALKEY_SPACE_IDENTITY, 0);
  valkey_meta_key(head, fnv1a64(raw).to_be_bytes(), raw)
}

async fn read_raw_string(store: &MemKvStore, raw_key: &[u8]) -> Result<Vec<u8>, Box<dyn Error>> {
  let stored = store
    .get(&meta_key(raw_key), None, None)
    .await?
    .ok_or("missing key")?;
  assert_eq!(stored[8], 0);
  Ok(stored[9..].to_vec())
}

async fn write_raw_string(store: &MemKvStore, raw_key: &[u8], body: &[u8]) -> TestResult {
  let mut packed = Vec::with_capacity(9 + body.len());
  packed.extend_from_slice(&0_u64.to_le_bytes());
  packed.push(0);
  packed.extend_from_slice(body);
  let key = meta_key(raw_key);
  let fence = store.shard_fence(&key)?;
  let item = WriteItem {
    key,
    op: WriteOp::Put(packed),
    cond: WriteCond::None,
  };
  store.write_batch(&[fence], &[item], None).await?;
  Ok(())
}

fn sparse_with_body(body: &[u8], invalid_cache: bool) -> Vec<u8> {
  let mut out = vec![0_u8; HLL_HDR_SIZE + body.len()];
  out[..4].copy_from_slice(b"HYLL");
  out[4] = 1;
  if invalid_cache {
    out[15] = 0x80;
  }
  out[HLL_HDR_SIZE..].copy_from_slice(body);
  out
}

#[test]
fn pfadd_empty_duplicate_and_exact_sparse_bytes() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = default_session();
    assert_eq!(
      run(&store, &mut s, "PFADD p:h\r\nPFADD p:h\r\n").await?,
      ":1\r\n:0\r\n"
    );
    let empty = read_raw_string(&store, b"p:h").await?;
    assert_eq!(empty.len(), 18);
    assert_eq!(&empty[..4], b"HYLL");
    assert_eq!(empty[4], 1);
    assert_eq!(&empty[5..16], &[0; 11]);
    assert_eq!(&empty[16..], &[0x7f, 0xff]);
    assert_eq!(run(&store, &mut s, "PFCOUNT p:h\r\n").await?, ":0\r\n");

    assert_eq!(
      run(&store, &mut s, "PFADD p:h foo\r\nPFADD p:h foo\r\n").await?,
      ":1\r\n:0\r\n"
    );
    let one = read_raw_string(&store, b"p:h").await?;
    assert_eq!(one[4], 1);
    assert_eq!(one[15], 0x80);
    assert_eq!(&one[16..], &[0x5c, 0xb3, 0x90, 0x63, 0x4a]);

    assert_eq!(
      run(
        &store,
        &mut s,
        "PFADD p:h bar zap\r\nPFADD p:h foo bar zap\r\nPFCOUNT p:h\r\n"
      )
      .await?,
      ":1\r\n:0\r\n:3\r\n"
    );
    let three = read_raw_string(&store, b"p:h").await?;
    assert_eq!(
      &three[16..],
      &[
        0x5c, 0xb3, 0x90, 0x42, 0x07, 0x84, 0x48, 0x58, 0x80, 0x58, 0xe7
      ]
    );
    TestResult::Ok(())
  })
}

#[test]
fn pfadd_promotes_sparse_to_dense_and_matches_ertl_estimates() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = default_session();
    let mut cmd = Vec::new();
    let items: Vec<String> = (0..1669).map(|i| format!("ele:{i}")).collect();
    let mut parts: Vec<&[u8]> = vec![b"PFADD", b"p:big"];
    parts.extend(items.iter().map(String::as_bytes));
    cmd.extend_from_slice(&resp_cmd(&parts));
    assert_eq!(run_bytes(&store, &mut s, &cmd).await?, b":1\r\n");

    let still_sparse = read_raw_string(&store, b"p:big").await?;
    assert_eq!(still_sparse[4], 1);
    assert!(still_sparse.len() <= HLL_SPARSE_MAX_BYTES);

    assert_eq!(
      run(
        &store,
        &mut s,
        "PFADD p:big ele:1669\r\nPFADD p:big ele:0 ele:999\r\n"
      )
      .await?,
      ":1\r\n:0\r\n"
    );
    let promoted = read_raw_string(&store, b"p:big").await?;
    assert_eq!(promoted[4], 0);
    assert_eq!(promoted.len(), HLL_DENSE_SIZE);
    assert_eq!(promoted[15], 0x80);

    let mut more: Vec<String> = (1670..5000).map(|i| format!("ele:{i}")).collect();
    let mut more_parts: Vec<&[u8]> = vec![b"PFADD", b"p:big"];
    more_parts.extend(more.iter().map(String::as_bytes));
    assert_eq!(
      run_bytes(&store, &mut s, &resp_cmd(&more_parts)).await?,
      b":1\r\n"
    );
    assert_eq!(run(&store, &mut s, "PFCOUNT p:big\r\n").await?, ":4993\r\n");

    let mut k1000: Vec<&[u8]> = vec![b"PFADD", b"p:k1000"];
    more = (0..1000).map(|i| format!("ele:{i}")).collect();
    k1000.extend(more.iter().map(String::as_bytes));
    assert_eq!(
      run_bytes(&store, &mut s, &resp_cmd(&k1000)).await?,
      b":1\r\n"
    );
    assert_eq!(
      run(&store, &mut s, "PFCOUNT p:k1000\r\n").await?,
      ":1002\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn pfcount_missing_cached_and_multikey_do_not_overwrite_inputs() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = default_session();
    assert_eq!(
      run(
        &store,
        &mut s,
        "PFCOUNT p:miss\r\nPFCOUNT p:miss1 p:miss2\r\n"
      )
      .await?,
      ":0\r\n:0\r\n"
    );

    assert_eq!(
      run(
        &store,
        &mut s,
        "PFADD p:a foo bar\r\nPFADD p:b bar zap qux\r\n"
      )
      .await?,
      ":1\r\n:1\r\n"
    );
    let before_a = read_raw_string(&store, b"p:a").await?;
    let before_b = read_raw_string(&store, b"p:b").await?;
    assert_eq!(
      run(
        &store,
        &mut s,
        "PFCOUNT p:a p:b\r\nPFCOUNT p:a p:b p:miss\r\nPFCOUNT p:a p:a\r\n"
      )
      .await?,
      ":4\r\n:4\r\n:2\r\n"
    );
    assert_eq!(read_raw_string(&store, b"p:a").await?, before_a);
    assert_eq!(read_raw_string(&store, b"p:b").await?, before_b);

    let mut ro = session(true, false, false);
    assert_eq!(run(&store, &mut ro, "PFCOUNT p:a p:b\r\n").await?, ":4\r\n");

    let mut cached = sparse_with_body(&[0x7f, 0xff], false);
    cached[8..16].copy_from_slice(&42_u64.to_le_bytes());
    write_raw_string(&store, b"p:cached", &cached).await?;
    assert_eq!(
      run(&store, &mut s, "PFCOUNT p:cached\r\n").await?,
      ":42\r\n"
    );
    assert_eq!(read_raw_string(&store, b"p:cached").await?, cached);
    TestResult::Ok(())
  })
}

#[test]
fn pfmerge_handles_empty_overlap_duplicates_and_ttl() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = default_session();
    assert_eq!(run(&store, &mut s, "PFMERGE p:empty\r\n").await?, "+OK\r\n");
    let empty_sparse = read_raw_string(&store, b"p:empty").await?;
    assert_eq!(empty_sparse.len(), HLL_HDR_SIZE + 2);
    assert_eq!(empty_sparse[4], 1);
    assert_eq!(empty_sparse[15], 0);
    assert_eq!(run(&store, &mut s, "PFCOUNT p:empty\r\n").await?, ":0\r\n");

    assert_eq!(
      run(
        &store,
        &mut s,
        "PFADD p:a foo bar\r\nPFADD p:b bar zap\r\nPFADD p:d extra\r\n\
         PEXPIREAT p:d 9223372036854775800\r\n\
         PFMERGE p:d p:a p:b p:a p:missing\r\nPFCOUNT p:d\r\n"
      )
      .await?,
      ":1\r\n:1\r\n:1\r\n:1\r\n+OK\r\n:4\r\n"
    );
    let pttl: i64 = run(&store, &mut s, "PTTL p:d\r\n")
      .await?
      .trim()
      .trim_start_matches(':')
      .parse()?;
    assert!(pttl > 0);

    assert_eq!(
      run(&store, &mut s, "PFMERGE p:a p:a p:b\r\nPFCOUNT p:a\r\n").await?,
      "+OK\r\n:3\r\n"
    );
    assert_eq!(
      run(&store, &mut s, "PFMERGE p:dup p:b p:b\r\nPFCOUNT p:dup\r\n").await?,
      "+OK\r\n:2\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn hll_preserves_ttl_and_treats_expired_keys_as_missing() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = default_session();
    assert_eq!(
      run(
        &store,
        &mut s,
        "PFADD p:t foo\r\nPEXPIREAT p:t 9223372036854775800\r\nPFADD p:t bar\r\n"
      )
      .await?,
      ":1\r\n:1\r\n:1\r\n"
    );
    let pttl: i64 = run(&store, &mut s, "PTTL p:t\r\n")
      .await?
      .trim()
      .trim_start_matches(':')
      .parse()?;
    assert!(pttl > 0);

    assert_eq!(
      run(
        &store,
        &mut s,
        "PFADD p:exp foo\r\nPEXPIREAT p:exp 1\r\nPFCOUNT p:exp\r\nPFADD p:exp\r\nPTTL p:exp\r\n"
      )
      .await?,
      ":1\r\n:1\r\n:0\r\n:1\r\n:-1\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn hll_rejects_wrongtype_invalid_header_and_corrupted_sparse() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = default_session();
    assert_eq!(
      run(
        &store,
        &mut s,
        "HSET p:hash f v\r\nPFADD p:hash a\r\nPFCOUNT p:hash\r\nPFMERGE p:hash p:a\r\n\
         PFMERGE p:dst p:hash\r\n"
      )
      .await?,
      format!(":1\r\n{WRONGTYPE_ERR}{WRONGTYPE_ERR}{WRONGTYPE_ERR}{WRONGTYPE_ERR}")
    );

    write_raw_string(&store, b"p:str", b"hello").await?;
    write_raw_string(&store, b"p:short", b"HYLL").await?;
    let mut bad_enc = vec![0_u8; HLL_HDR_SIZE];
    bad_enc[..4].copy_from_slice(b"HYLL");
    bad_enc[4] = 2;
    write_raw_string(&store, b"p:badenc", &bad_enc).await?;
    let mut bad_dense = vec![0_u8; HLL_DENSE_SIZE - 1];
    bad_dense[..4].copy_from_slice(b"HYLL");
    write_raw_string(&store, b"p:baddense", &bad_dense).await?;
    assert_eq!(run(&store, &mut s, "PFADD p:ok foo\r\n").await?, ":1\r\n");
    let before_ok = read_raw_string(&store, b"p:ok").await?;
    for key in ["p:str", "p:short", "p:badenc", "p:baddense"] {
      assert_eq!(
        run(&store, &mut s, &format!("PFCOUNT {key}\r\n")).await?,
        INVALID_HLL_ERR
      );
      assert_eq!(
        run(&store, &mut s, &format!("PFCOUNT p:ok {key}\r\n")).await?,
        INVALID_HLL_ERR
      );
      assert_eq!(
        run(&store, &mut s, &format!("PFADD {key} a\r\n")).await?,
        INVALID_HLL_ERR
      );
      assert_eq!(
        run(&store, &mut s, &format!("PFMERGE p:ok {key}\r\n")).await?,
        INVALID_HLL_ERR
      );
      assert_eq!(
        run(&store, &mut s, &format!("PFMERGE {key} p:ok\r\n")).await?,
        INVALID_HLL_ERR
      );
    }

    write_raw_string(&store, b"p:trunc", &sparse_with_body(&[0x40], true)).await?;
    write_raw_string(
      &store,
      b"p:over",
      &sparse_with_body(&[0x7f, 0xff, 0x00], true),
    )
    .await?;
    write_raw_string(&store, b"p:under", &sparse_with_body(&[0x09], true)).await?;
    for key in ["p:trunc", "p:over", "p:under"] {
      assert_eq!(
        run(&store, &mut s, &format!("PFCOUNT {key}\r\n")).await?,
        CORRUPTED_HLL_ERR
      );
      assert_eq!(
        run(&store, &mut s, &format!("PFCOUNT p:ok {key}\r\n")).await?,
        CORRUPTED_HLL_ERR
      );
      assert_eq!(
        run(&store, &mut s, &format!("PFADD {key}\r\n")).await?,
        CORRUPTED_HLL_ERR
      );
      assert_eq!(
        run(&store, &mut s, &format!("PFMERGE p:ok {key}\r\n")).await?,
        CORRUPTED_HLL_ERR
      );
      assert_eq!(
        run(&store, &mut s, &format!("PFMERGE {key} p:ok\r\n")).await?,
        CORRUPTED_HLL_ERR
      );
    }
    assert_eq!(read_raw_string(&store, b"p:ok").await?, before_ok);
    TestResult::Ok(())
  })
}

#[test]
fn hll_access_control_syntax_and_raw_roundtrip() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = default_session();
    assert_eq!(
      run(&store, &mut s, "PFADD\r\nPFCOUNT\r\nPFMERGE\r\n").await?,
      "-ERR syntax error\r\n-ERR syntax error\r\n-ERR syntax error\r\n"
    );

    assert_eq!(
      run(&store, &mut s, "PFADD p:src foo bar zap\r\n").await?,
      ":1\r\n"
    );
    let raw = read_raw_string(&store, b"p:src").await?;
    let set_raw = resp_cmd(&[b"SET", b"p:copy", &raw]);
    assert_eq!(run_bytes(&store, &mut s, &set_raw).await?, b"+OK\r\n");
    assert_eq!(run(&store, &mut s, "PFCOUNT p:copy\r\n").await?, ":3\r\n");

    let mut replica = session(true, true, true);
    assert_eq!(
      run(
        &store,
        &mut replica,
        "PFADD p:src x\r\nPFMERGE p:dst p:src\r\n"
      )
      .await?,
      "-READONLY You can't write against a read only replica.\r\n\
       -READONLY You can't write against a read only replica.\r\n"
    );

    let mut wo = session(false, true, false);
    assert_eq!(
      run(&store, &mut wo, "PFMERGE p:dst p:src\r\n").await?,
      "-NOPERM access denied\r\n"
    );
    assert_eq!(
      run(
        &store,
        &mut s,
        "PFCOUNT p:src other:key\r\nPFMERGE p:dst other:key\r\n"
      )
      .await?,
      "-NOPERM access denied\r\n-NOPERM access denied\r\n"
    );
    TestResult::Ok(())
  })
}

fn dense_register(raw: &[u8], idx: usize) -> u8 {
  let regs = &raw[HLL_HDR_SIZE..];
  let byte = idx * 6 / 8;
  let fb = (idx * 6) & 7;
  let b0 = regs[byte];
  let b1 = if fb > 2 {
    regs[byte + 1] << (8 - fb)
  } else {
    0
  };
  ((b0 >> fb) | b1) & 0x3f
}

fn repl_write(offset: u64, cmd: &[&[u8]]) -> Action {
  Action::Write(ReplicaWrite {
    offset: Some(offset),
    arg_li: cmd.iter().map(|x| x.to_vec()).collect(),
  })
}

#[test]
fn pfadd_promotes_sparse_to_dense_when_register_exceeds_32() -> TestResult {
  // Exact 8-byte preimages of MurmurHash64A(seed=0xadc83b19):
  // idx=42, val=33 and idx=1000, val=34.
  const VAL_33: [u8; 8] = [143, 131, 98, 11, 68, 207, 149, 130];
  const VAL_34: [u8; 8] = [247, 155, 166, 186, 212, 247, 52, 207];

  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = default_session();
    assert_eq!(run(&store, &mut s, "PFADD p:hi foo\r\n").await?, ":1\r\n");
    let sparse = read_raw_string(&store, b"p:hi").await?;
    assert_eq!(sparse[4], 1);
    assert!(sparse.len() < HLL_SPARSE_MAX_BYTES);

    let add_33 = resp_cmd(&[b"PFADD", b"p:hi", &VAL_33]);
    assert_eq!(run_bytes(&store, &mut s, &add_33).await?, b":1\r\n");
    assert_eq!(run_bytes(&store, &mut s, &add_33).await?, b":0\r\n");
    let dense = read_raw_string(&store, b"p:hi").await?;
    assert_eq!(dense[4], 0);
    assert_eq!(dense.len(), HLL_DENSE_SIZE);
    assert_eq!(dense[15], 0x80);
    assert_eq!(dense_register(&dense, 42), 33);
    assert_eq!(run(&store, &mut s, "PFCOUNT p:hi\r\n").await?, ":2\r\n");

    let add_34 = resp_cmd(&[b"PFADD", b"p:hi2", &VAL_34]);
    assert_eq!(run_bytes(&store, &mut s, &add_34).await?, b":1\r\n");
    let dense2 = read_raw_string(&store, b"p:hi2").await?;
    assert_eq!(dense2[4], 0);
    assert_eq!(dense2.len(), HLL_DENSE_SIZE);
    assert_eq!(dense_register(&dense2, 1000), 34);
    assert_eq!(run(&store, &mut s, "PFCOUNT p:hi2\r\n").await?, ":1\r\n");
    assert_eq!(
      run(&store, &mut s, "PFCOUNT p:hi p:hi2\r\n").await?,
      ":3\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn hll_replica_replay_commits_and_rolls_back_atomically() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(9);
    let pos = ReplPos::new([b'b'; 40], 100);
    let mut rx = Receiver::open(&store, org).await?;
    rx.apply(
      vec![
        Action::FullResync(pos),
        Action::Snapshot(SnapshotEntry {
          db_id: 0,
          key: b"plain".to_vec(),
          expire_at_ms: None,
          value: SnapshotValue::String(b"not-hll".to_vec()),
        }),
        Action::Streaming,
      ],
      100,
    )
    .await?;
    let published = rx.checkpoint().ok_or("missing published checkpoint")?;
    let mut reader = Session {
      org,
      resource: DatabaseId::new(1),
      user: UserId::new(2),
      generation: published.generation,
      db: 0,
      access: Access {
        read: true,
        write: true,
        replica: true,
        ..Default::default()
      },
      scripts: ScriptStore::new(),
      version: Default::default(),
    };

    rx.apply(
      vec![
        repl_write(110, &[b"PFADD", b"a", b"foo", b"bar"]),
        repl_write(120, &[b"PFADD", b"b", b"bar", b"zap"]),
        repl_write(130, &[b"PFMERGE", b"m", b"a", b"b"]),
      ],
      130,
    )
    .await?;
    let committed = rx.checkpoint().ok_or("missing committed checkpoint")?;
    assert_eq!(committed.generation, published.generation);
    assert_eq!(committed.pos.offset, 130);
    assert_eq!(Checkpoint::load(&store, org).await?, Some(committed));
    assert_eq!(
      run(
        &store,
        &mut reader,
        "PFCOUNT a\r\nPFCOUNT b\r\nPFCOUNT m\r\nPFCOUNT a b\r\n"
      )
      .await?,
      ":2\r\n:2\r\n:3\r\n:3\r\n"
    );

    let mut bad = Receiver::open(&store, org).await?;
    assert!(
      bad
        .apply(
          vec![
            Action::Continue(None),
            repl_write(140, &[b"PFADD", b"c", b"new"]),
            repl_write(150, &[b"PFADD", b"plain", b"x"]),
          ],
          150,
        )
        .await
        .is_err()
    );
    assert_eq!(Checkpoint::load(&store, org).await?, Some(committed));
    assert_eq!(run(&store, &mut reader, "EXISTS c\r\n").await?, ":0\r\n");

    let mut bad_merge = Receiver::open(&store, org).await?;
    assert!(
      bad_merge
        .apply(
          vec![
            Action::Continue(None),
            repl_write(160, &[b"PFMERGE", b"m", b"plain"]),
          ],
          160,
        )
        .await
        .is_err()
    );
    assert_eq!(Checkpoint::load(&store, org).await?, Some(committed));
    assert_eq!(
      run(&store, &mut reader, "PFCOUNT m\r\nGET plain\r\n").await?,
      ":3\r\n$7\r\nnot-hll\r\n"
    );
    TestResult::Ok(())
  })
}
