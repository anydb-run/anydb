use std::{error::Error, rc::Rc, str};

use anydb_base::{DatabaseId, OrgId, UserId, now_ms};
use anydb_ddl::{VALKEY_SPACE_IDENTITY, ValkeyDbHead, valkey_meta_key};
use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::{KvStore, WriteCond, WriteItem, WriteOp};
use anydb_valkey_engine::{
  Access, Meter, Session,
  replica::{Checkpoint, Receiver},
};
use anydb_valkey_lua::ScriptStore;
use anydb_valkey_proto::RespVersion;
use anydb_valkey_repl::{
  ReplPos, ReplicaAction as Action, ReplicaApply, ReplicaWrite, SnapshotEntry, SnapshotValue,
};
use hio::MockRuntime;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;
use ihash::fnv1a64;

#[path = "hash_storage/support.rs"]
mod support;

use support::{CountingStore, TxnStats};

type TestResult = Result<(), Box<dyn Error>>;

const WRONGTYPE_ERR: &str =
  "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
const SYNTAX_ERR: &str = "-ERR syntax error\r\n";
const INTEGER_ERR: &str = "-ERR value is not an integer or out of range\r\n";
const NUMKEYS_POSITIVE_ERR: &str = "-ERR numkeys should be greater than 0\r\n";
const NUMKEYS_EXCEEDS_ERR: &str = "-ERR Number of keys can't be greater than number of args\r\n";
const LIMIT_NEGATIVE_ERR: &str = "-ERR LIMIT can't be negative\r\n";
const NOPERM_ERR: &str = "-NOPERM access denied\r\n";
const READONLY_ERR: &str = "-READONLY You can't write against a read only replica.\r\n";

fn session(prefix: &[u8], read: bool, write: bool, replica: bool) -> Session {
  Session {
    org: OrgId::new(1),
    resource: DatabaseId::new(1),
    user: UserId::new(1),
    generation: 1,
    db: 0,
    access: Access {
      prefix: prefix.to_vec(),
      read,
      write,
      script: true,
      replica,
    },
    scripts: ScriptStore::new(),
    version: RespVersion::Resp2,
  }
}

fn default_session() -> Session {
  session(b"p:", true, true, false)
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

async fn run_bytes<K: KvStore>(
  store: &K,
  sess: &mut Session,
  raw: &[u8],
) -> Result<Vec<u8>, Box<dyn Error>> {
  let (tx, _rx) = anydb_usage::channel_pair(1);
  let meter = Meter::new(tx.sink());
  let mut out = LocalBufMut::new();
  let abort = AbortSource::new();
  assert_eq!(
    sess
      .pipeline(store, &meter, raw, &mut out, &abort.token())
      .await?,
    raw.len()
  );
  Ok(out.as_slice().to_vec())
}

async fn run<K: KvStore>(
  store: &K,
  sess: &mut Session,
  raw: &str,
) -> Result<String, Box<dyn Error>> {
  let bytes = run_bytes(store, sess, raw.as_bytes()).await?;
  Ok(String::from_utf8(bytes)?)
}

type BulkList = Vec<Vec<u8>>;

fn parse_bulk_set(raw: &[u8], prefix: u8) -> Result<BulkList, Box<dyn Error>> {
  if raw.first().copied() != Some(prefix) {
    return Err(format!("expected prefix {prefix:?}, got {:?}", raw).into());
  }
  let nl = raw
    .windows(2)
    .position(|w| w == b"\r\n")
    .ok_or("missing header crlf")?;
  let count: usize = str::from_utf8(&raw[1..nl])?.parse()?;
  let mut at = nl + 2;
  let mut items = Vec::with_capacity(count);
  for _ in 0..count {
    if raw.get(at).copied() != Some(b'$') {
      return Err("expected bulk prefix".into());
    }
    let len_end = raw[at..]
      .windows(2)
      .position(|w| w == b"\r\n")
      .ok_or("missing bulk len crlf")?
      + at;
    let len: usize = str::from_utf8(&raw[at + 1..len_end])?.parse()?;
    let body_start = len_end + 2;
    let body_end = body_start + len;
    let body = raw.get(body_start..body_end).ok_or("truncated bulk")?;
    items.push(body.to_vec());
    if raw.get(body_end..body_end + 2) != Some(b"\r\n") {
      return Err("missing bulk trailing crlf".into());
    }
    at = body_end + 2;
  }
  if at != raw.len() {
    return Err("trailing bytes in reply".into());
  }
  items.sort();
  Ok(items)
}

async fn sadd_many<K: KvStore>(
  store: &K,
  sess: &mut Session,
  key: &[u8],
  members: &[Vec<u8>],
) -> TestResult {
  for chunk in members.chunks(200) {
    let mut parts = Vec::with_capacity(chunk.len() + 2);
    parts.push(b"SADD".as_slice());
    parts.push(key);
    for m in chunk {
      parts.push(m.as_slice());
    }
    let reply = run_bytes(store, sess, &resp_cmd(&parts)).await?;
    assert!(reply.starts_with(b":"));
  }
  Ok(())
}

async fn read_sorted_members<K: KvStore>(
  store: &K,
  sess: &mut Session,
  key: &[u8],
) -> Result<Vec<Vec<u8>>, Box<dyn Error>> {
  let raw = run_bytes(store, sess, &resp_cmd(&[b"SMEMBERS", key])).await?;
  parse_bulk_set(&raw, b'*')
}

async fn put_expired_value(store: &MemKvStore, raw_key: &[u8], tag: u8) -> TestResult {
  let head = ValkeyDbHead::new(OrgId::new(1), 1, VALKEY_SPACE_IDENTITY, 0);
  let db_key = valkey_meta_key(head, fnv1a64(raw_key).to_be_bytes(), raw_key);
  let expired_at = now_ms().saturating_sub(1000).max(1);
  let mut val = Vec::with_capacity(33);
  val.extend_from_slice(&expired_at.to_le_bytes());
  val.push(tag);
  if tag == 3 {
    val.extend_from_slice(&42_u128.to_le_bytes());
    val.extend_from_slice(&2_u64.to_le_bytes());
  } else {
    val.extend_from_slice(b"old");
  }
  let fence = store.shard_fence(&db_key)?;
  let item = WriteItem {
    key: db_key,
    op: WriteOp::Put(val),
    cond: WriteCond::None,
  };
  store.write_batch(&[fence], &[item], None).await?;
  Ok(())
}

fn repl_write(offset: u64, cmd: &[&[u8]]) -> Action {
  Action::Write(ReplicaWrite {
    offset: Some(offset),
    arg_li: cmd.iter().map(|x| x.to_vec()).collect(),
  })
}

fn sorted_bytes(items: &[&[u8]]) -> Vec<Vec<u8>> {
  let mut out: Vec<Vec<u8>> = items.iter().map(|b| b.to_vec()).collect();
  out.sort();
  out
}

#[test]
fn sdiff_basic_order_missing_and_duplicates() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = default_session();
    run(
      &store,
      &mut s,
      "SADD p:a 1 2 3 4\r\nSADD p:b 2 4 5\r\nSADD p:c 3 6\r\n",
    )
    .await?;

    let diff_ab = run_bytes(&store, &mut s, &resp_cmd(&[b"SDIFF", b"p:a", b"p:b"])).await?;
    assert_eq!(parse_bulk_set(&diff_ab, b'*')?, sorted_bytes(&[b"1", b"3"]));

    let diff_ba = run_bytes(&store, &mut s, &resp_cmd(&[b"SDIFF", b"p:b", b"p:a"])).await?;
    assert_eq!(parse_bulk_set(&diff_ba, b'*')?, sorted_bytes(&[b"5"]));

    let diff_abc = run_bytes(
      &store,
      &mut s,
      &resp_cmd(&[b"SDIFF", b"p:a", b"p:b", b"p:c"]),
    )
    .await?;
    assert_eq!(parse_bulk_set(&diff_abc, b'*')?, sorted_bytes(&[b"1"]));

    let diff_abb = run_bytes(
      &store,
      &mut s,
      &resp_cmd(&[b"SDIFF", b"p:a", b"p:b", b"p:b"]),
    )
    .await?;
    assert_eq!(
      parse_bulk_set(&diff_abb, b'*')?,
      sorted_bytes(&[b"1", b"3"])
    );

    let diff_single = run_bytes(&store, &mut s, &resp_cmd(&[b"SDIFF", b"p:a"])).await?;
    assert_eq!(
      parse_bulk_set(&diff_single, b'*')?,
      sorted_bytes(&[b"1", b"2", b"3", b"4"])
    );

    assert_eq!(run(&store, &mut s, "SDIFF p:a p:a\r\n").await?, "*0\r\n");
    assert_eq!(
      run(&store, &mut s, "SDIFF p:a p:b p:a\r\n").await?,
      "*0\r\n"
    );
    assert_eq!(
      run(&store, &mut s, "SDIFF p:missing p:a\r\n").await?,
      "*0\r\n"
    );
    let diff_miss = run_bytes(&store, &mut s, &resp_cmd(&[b"SDIFF", b"p:b", b"p:missing"])).await?;
    assert_eq!(
      parse_bulk_set(&diff_miss, b'*')?,
      sorted_bytes(&[b"2", b"4", b"5"])
    );

    // Embedded NUL members stay distinct during diff.
    sadd_many(
      &store,
      &mut s,
      b"p:nul1",
      &[b"x".to_vec(), b"x\0".to_vec(), b"x\0\0".to_vec()],
    )
    .await?;
    sadd_many(&store, &mut s, b"p:nul2", &[b"x\0".to_vec()]).await?;
    let diff_nul = run_bytes(&store, &mut s, &resp_cmd(&[b"SDIFF", b"p:nul1", b"p:nul2"])).await?;
    assert_eq!(
      parse_bulk_set(&diff_nul, b'*')?,
      sorted_bytes(&[b"x", b"x\0\0"])
    );
    TestResult::Ok(())
  })
}

#[test]
fn sinter_driver_selection_missing_and_duplicates() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let stats = Rc::new(TxnStats::default());
    let store = CountingStore::new(Rc::clone(&stats));
    let mut s = default_session();
    let large: Vec<Vec<u8>> = (0..60).map(|i| format!("m{i:03}").into_bytes()).collect();
    let small: Vec<Vec<u8>> = vec![b"m005".to_vec(), b"m042".to_vec()];
    sadd_many(&store, &mut s, b"p:large", &large).await?;
    sadd_many(&store, &mut s, b"p:small", &small).await?;

    stats.reset();
    let res = run_bytes(
      &store,
      &mut s,
      &resp_cmd(&[b"SINTER", b"p:large", b"p:small"]),
    )
    .await?;
    assert_eq!(
      parse_bulk_set(&res, b'*')?,
      sorted_bytes(&[b"m005", b"m042"])
    );
    let m = stats.metrics();
    assert_eq!(m.scan_cnt, 0);
    // 2 header reads (with `p:small` decoded inline) plus 2 member probes against `p:large`.
    assert_eq!(m.get_cnt, 4);

    let single = run_bytes(&store, &mut s, &resp_cmd(&[b"SINTER", b"p:small"])).await?;
    assert_eq!(
      parse_bulk_set(&single, b'*')?,
      sorted_bytes(&[b"m005", b"m042"])
    );
    let dup = run_bytes(
      &store,
      &mut s,
      &resp_cmd(&[b"SINTER", b"p:small", b"p:small"]),
    )
    .await?;
    assert_eq!(
      parse_bulk_set(&dup, b'*')?,
      sorted_bytes(&[b"m005", b"m042"])
    );
    assert_eq!(
      run(&store, &mut s, "SINTER p:small p:missing\r\n").await?,
      "*0\r\n"
    );
    assert_eq!(
      run(&store, &mut s, "SINTER p:missing p:large\r\n").await?,
      "*0\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn sintercard_branches_limit_early_stop_and_errors() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let stats = Rc::new(TxnStats::default());
    let store = CountingStore::new(Rc::clone(&stats));
    let mut s = default_session();
    let a: Vec<Vec<u8>> = (0..50).map(|i| format!("k{i:03}").into_bytes()).collect();
    let b: Vec<Vec<u8>> = (0..50).map(|i| format!("k{i:03}").into_bytes()).collect();
    sadd_many(&store, &mut s, b"p:a", &a).await?;
    sadd_many(&store, &mut s, b"p:b", &b).await?;

    // Single unique set answers from header length without scanning subkeys.
    stats.reset();
    assert_eq!(
      run(&store, &mut s, "SINTERCARD 1 p:a\r\n").await?,
      ":50\r\n"
    );
    assert_eq!(stats.metrics().scan_cnt, 0);
    assert_eq!(stats.metrics().get_cnt, 1);

    stats.reset();
    assert_eq!(
      run(&store, &mut s, "SINTERCARD 2 p:a p:a LIMIT 3\r\n").await?,
      ":3\r\n"
    );
    assert_eq!(stats.metrics().scan_cnt, 0);
    assert_eq!(stats.metrics().get_cnt, 1);

    // Early stop scans and probes only the exact LIMIT count when all match.
    stats.reset();
    assert_eq!(
      run(&store, &mut s, "SINTERCARD 2 p:a p:b LIMIT 3\r\n").await?,
      ":3\r\n"
    );
    let m = stats.metrics();
    assert_eq!(m.scan_cnt, 1);
    assert_eq!(m.get_cnt, 5);

    assert_eq!(
      run(&store, &mut s, "SINTERCARD 2 p:a p:b limit 0\r\n").await?,
      ":50\r\n"
    );
    assert_eq!(
      run(&store, &mut s, "SINTERCARD 2 p:a p:b LIMIT 99\r\n").await?,
      ":50\r\n"
    );
    assert_eq!(
      run(&store, &mut s, "SINTERCARD 2 p:a p:missing LIMIT 5\r\n").await?,
      ":0\r\n"
    );

    // Validation errors.
    assert_eq!(
      run(&store, &mut s, "SINTERCARD 0 p:a\r\n").await?,
      NUMKEYS_POSITIVE_ERR
    );
    assert_eq!(
      run(&store, &mut s, "SINTERCARD -2 p:a\r\n").await?,
      NUMKEYS_POSITIVE_ERR
    );
    assert_eq!(
      run(&store, &mut s, "SINTERCARD abc p:a\r\n").await?,
      INTEGER_ERR
    );
    assert_eq!(
      run(&store, &mut s, "SINTERCARD 3 p:a p:b\r\n").await?,
      NUMKEYS_EXCEEDS_ERR
    );
    assert_eq!(
      run(&store, &mut s, "SINTERCARD 1 p:a LIMIT -1\r\n").await?,
      LIMIT_NEGATIVE_ERR
    );
    assert_eq!(
      run(&store, &mut s, "SINTERCARD 1 p:a LIMIT xyz\r\n").await?,
      INTEGER_ERR
    );
    assert_eq!(
      run(&store, &mut s, "SINTERCARD 1 p:a LIMIT\r\n").await?,
      SYNTAX_ERR
    );
    assert_eq!(
      run(&store, &mut s, "SINTERCARD 1 p:a FOO 2\r\n").await?,
      SYNTAX_ERR
    );
    assert_eq!(
      run(&store, &mut s, "SINTERCARD 1 p:a LIMIT 2 extra\r\n").await?,
      SYNTAX_ERR
    );
    assert_eq!(
      run(&store, &mut s, "SINTERCARD 1 p:a LIMIT 2 LIMIT 1\r\n").await?,
      SYNTAX_ERR
    );
    TestResult::Ok(())
  })
}

#[test]
fn sunion_basic_missing_and_duplicates() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = default_session();
    run(
      &store,
      &mut s,
      "SADD p:a 1 2\r\nSADD p:b 2 3\r\nSADD p:c 3 4\r\n",
    )
    .await?;

    let u1 = run_bytes(&store, &mut s, &resp_cmd(&[b"SUNION", b"p:a"])).await?;
    assert_eq!(parse_bulk_set(&u1, b'*')?, sorted_bytes(&[b"1", b"2"]));

    let u2 = run_bytes(
      &store,
      &mut s,
      &resp_cmd(&[b"SUNION", b"p:a", b"p:b", b"p:c"]),
    )
    .await?;
    assert_eq!(
      parse_bulk_set(&u2, b'*')?,
      sorted_bytes(&[b"1", b"2", b"3", b"4"])
    );

    let u3 = run_bytes(
      &store,
      &mut s,
      &resp_cmd(&[b"SUNION", b"p:missing", b"p:a", b"p:a", b"p:missing"]),
    )
    .await?;
    assert_eq!(parse_bulk_set(&u3, b'*')?, sorted_bytes(&[b"1", b"2"]));

    assert_eq!(run(&store, &mut s, "SUNION p:missing\r\n").await?, "*0\r\n");
    TestResult::Ok(())
  })
}

#[test]
fn store_commands_overlap_overwrite_delete_and_expiry() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = default_session();
    run(
      &store,
      &mut s,
      "SADD p:a 1 2 3\r\nSADD p:b 2 3 4\r\nEXPIRE p:a 300\r\nSET p:str hello\r\n",
    )
    .await?;
    put_expired_value(&store, b"p:exp_set", 3).await?;
    put_expired_value(&store, b"p:exp_str", 0).await?;

    // Non-set destination is overwritten when it is not a source.
    assert_eq!(
      run(&store, &mut s, "SINTERSTORE p:str p:a p:b\r\n").await?,
      ":2\r\n"
    );
    assert_eq!(
      read_sorted_members(&store, &mut s, b"p:str").await?,
      sorted_bytes(&[b"2", b"3"])
    );

    // Overlapping `dest == source` preserves original snapshot and clears TTL.
    assert_eq!(
      run(&store, &mut s, "SUNIONSTORE p:a p:a p:b\r\n").await?,
      ":4\r\n"
    );
    assert_eq!(
      read_sorted_members(&store, &mut s, b"p:a").await?,
      sorted_bytes(&[b"1", b"2", b"3", b"4"])
    );
    assert_eq!(run(&store, &mut s, "TTL p:a\r\n").await?, ":-1\r\n");

    assert_eq!(
      run(&store, &mut s, "SDIFFSTORE p:a p:a p:b\r\n").await?,
      ":1\r\n"
    );
    assert_eq!(
      read_sorted_members(&store, &mut s, b"p:a").await?,
      sorted_bytes(&[b"1"])
    );

    assert_eq!(
      run(&store, &mut s, "SINTERSTORE p:a p:a p:exp_set\r\n").await?,
      ":0\r\n"
    );
    assert_eq!(run(&store, &mut s, "EXISTS p:a\r\n").await?, ":0\r\n");

    // Expired non-set source is treated as empty rather than WRONGTYPE.
    assert_eq!(
      run(&store, &mut s, "SDIFFSTORE p:dst p:b p:exp_str\r\n").await?,
      ":3\r\n"
    );
    assert_eq!(
      run(&store, &mut s, "SDIFFSTORE p:dst p:dst p:dst\r\n").await?,
      ":0\r\n"
    );
    assert_eq!(run(&store, &mut s, "EXISTS p:dst\r\n").await?, ":0\r\n");
    TestResult::Ok(())
  })
}

#[test]
fn wrongtype_checked_even_when_other_set_is_empty() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = default_session();
    run(&store, &mut s, "SET p:str v\r\n").await?;

    for cmd in [
      "SDIFF p:missing p:str\r\n",
      "SDIFF p:str p:str\r\n",
      "SDIFFSTORE p:dst p:missing p:str\r\n",
      "SINTER p:missing p:str\r\n",
      "SINTERCARD 2 p:missing p:str LIMIT 1\r\n",
      "SINTERSTORE p:dst p:missing p:str\r\n",
      "SUNION p:missing p:str\r\n",
      "SUNIONSTORE p:dst p:missing p:str\r\n",
    ] {
      assert_eq!(run(&store, &mut s, cmd).await?, WRONGTYPE_ERR, "{cmd}");
    }
    TestResult::Ok(())
  })
}

#[test]
fn access_control_and_replica_readonly() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut rw = default_session();
    run(&store, &mut rw, "SADD p:a 1\r\nSADD q:b 1\r\n").await?;

    assert_eq!(
      run(&store, &mut rw, "SINTERCARD 2 p:a q:b\r\n").await?,
      NOPERM_ERR
    );
    assert_eq!(
      run(&store, &mut rw, "SINTER p:a q:b\r\n").await?,
      NOPERM_ERR
    );
    assert_eq!(run(&store, &mut rw, "SDIFF p:a q:b\r\n").await?, NOPERM_ERR);
    assert_eq!(
      run(&store, &mut rw, "SUNION p:a q:b\r\n").await?,
      NOPERM_ERR
    );
    assert_eq!(
      run(&store, &mut rw, "SINTERSTORE q:dst p:a\r\n").await?,
      NOPERM_ERR
    );
    assert_eq!(
      run(&store, &mut rw, "SINTERSTORE p:dst p:a q:b\r\n").await?,
      NOPERM_ERR
    );

    let mut ro = session(b"p:", true, false, false);
    assert_eq!(
      run(&store, &mut ro, "SINTERCARD 1 p:a\r\n").await?,
      ":1\r\n"
    );
    for cmd in [
      "SDIFFSTORE p:d p:a\r\n",
      "SINTERSTORE p:d p:a\r\n",
      "SUNIONSTORE p:d p:a\r\n",
    ] {
      assert_eq!(run(&store, &mut ro, cmd).await?, NOPERM_ERR);
    }

    let mut rep = session(b"p:", true, true, true);
    // Replica sessions read the rotation space (empty here) without NOPERM.
    assert_eq!(run(&store, &mut rep, "SINTER p:a\r\n").await?, "*0\r\n");
    for cmd in [
      "SDIFFSTORE p:d p:a\r\n",
      "SINTERSTORE p:d p:a\r\n",
      "SUNIONSTORE p:d p:a\r\n",
    ] {
      assert_eq!(run(&store, &mut rep, cmd).await?, READONLY_ERR);
    }
    TestResult::Ok(())
  })
}

#[test]
fn paged_scan_with_embedded_nul_never_skips_or_duplicates() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let stats = Rc::new(TxnStats::default());
    let store = CountingStore::yielding(Rc::clone(&stats)).with_scan_max_byte(160);
    let mut s = default_session();
    let mut a = Vec::new();
    let mut b = Vec::new();
    for i in 0..40_usize {
      let base = format!("m{i:02}");
      let m0 = base.as_bytes().to_vec();
      let mut m1 = m0.clone();
      m1.push(0);
      let mut m2 = m1.clone();
      m2.push(0);
      a.push(m0.clone());
      a.push(m1.clone());
      if i % 2 == 0 {
        b.push(m1);
      }
      b.push(m2);
    }
    sadd_many(&store, &mut s, b"p:a", &a).await?;
    sadd_many(&store, &mut s, b"p:b", &b).await?;

    stats.reset();
    let inter = run_bytes(&store, &mut s, &resp_cmd(&[b"SINTER", b"p:a", b"p:b"])).await?;
    assert!(stats.metrics().scan_cnt > 1);
    assert_eq!(parse_bulk_set(&inter, b'*')?.len(), 20);
    assert_eq!(
      run(&store, &mut s, "SINTERCARD 2 p:a p:b\r\n").await?,
      ":20\r\n"
    );
    assert_eq!(
      run(&store, &mut s, "SINTERCARD 2 p:a p:b LIMIT 7\r\n").await?,
      ":7\r\n"
    );
    assert_eq!(
      run(&store, &mut s, "SDIFFSTORE p:d p:a p:b\r\n").await?,
      ":60\r\n"
    );
    assert_eq!(read_sorted_members(&store, &mut s, b"p:d").await?.len(), 60);
    assert_eq!(
      run(&store, &mut s, "SUNIONSTORE p:u p:a p:b\r\n").await?,
      ":120\r\n"
    );
    assert_eq!(
      read_sorted_members(&store, &mut s, b"p:u").await?.len(),
      120
    );
    TestResult::Ok(())
  })
}

#[test]
fn resp3_set_replies_and_replica_replay_atomicity() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = default_session();
    s.version = RespVersion::Resp3;
    run(&store, &mut s, "SADD p:a 1 2\r\nSADD p:b 2 3\r\n").await?;

    let diff = run_bytes(&store, &mut s, &resp_cmd(&[b"SDIFF", b"p:a", b"p:b"])).await?;
    assert_eq!(parse_bulk_set(&diff, b'~')?, sorted_bytes(&[b"1"]));
    let inter = run_bytes(&store, &mut s, &resp_cmd(&[b"SINTER", b"p:a", b"p:b"])).await?;
    assert_eq!(parse_bulk_set(&inter, b'~')?, sorted_bytes(&[b"2"]));
    let union = run_bytes(&store, &mut s, &resp_cmd(&[b"SUNION", b"p:a", b"p:b"])).await?;
    assert_eq!(
      parse_bulk_set(&union, b'~')?,
      sorted_bytes(&[b"1", b"2", b"3"])
    );

    let org = OrgId::new(9);
    let pos = ReplPos::new([b'a'; 40], 100);
    let mut rx = Receiver::open(&store, org).await?;
    rx.apply(
      vec![
        Action::FullResync(pos),
        Action::Snapshot(SnapshotEntry {
          db_id: 0,
          key: b"plain".to_vec(),
          expire_at_ms: None,
          value: SnapshotValue::String(b"x".to_vec()),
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
      version: RespVersion::Resp2,
    };

    rx.apply(
      vec![
        repl_write(110, &[b"SADD", b"a", b"1", b"2"]),
        repl_write(120, &[b"SADD", b"b", b"2", b"3"]),
        repl_write(130, &[b"SINTERSTORE", b"i", b"a", b"b"]),
        repl_write(140, &[b"SDIFFSTORE", b"d", b"a", b"b"]),
        repl_write(150, &[b"SUNIONSTORE", b"u", b"a", b"b"]),
      ],
      150,
    )
    .await?;
    let committed = rx.checkpoint().ok_or("missing committed checkpoint")?;
    assert_eq!(committed.pos.offset, 150);
    assert_eq!(Checkpoint::load(&store, org).await?, Some(committed));
    assert_eq!(
      read_sorted_members(&store, &mut reader, b"i").await?,
      sorted_bytes(&[b"2"])
    );
    assert_eq!(
      read_sorted_members(&store, &mut reader, b"d").await?,
      sorted_bytes(&[b"1"])
    );
    assert_eq!(
      read_sorted_members(&store, &mut reader, b"u").await?,
      sorted_bytes(&[b"1", b"2", b"3"])
    );

    // Failed replay batch must roll back both writes and checkpoint.
    let mut bad = Receiver::open(&store, org).await?;
    assert!(
      bad
        .apply(
          vec![
            Action::Continue(None),
            repl_write(160, &[b"SUNIONSTORE", b"u", b"plain"]),
          ],
          160,
        )
        .await
        .is_err()
    );
    assert_eq!(Checkpoint::load(&store, org).await?, Some(committed));
    assert_eq!(
      read_sorted_members(&store, &mut reader, b"u").await?,
      sorted_bytes(&[b"1", b"2", b"3"])
    );
    TestResult::Ok(())
  })
}
