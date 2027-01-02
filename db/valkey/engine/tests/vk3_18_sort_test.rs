//! Integration tests for `SORT` and `SORT_RO` (VK3_18).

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
type OptBulks = Vec<Option<Vec<u8>>>;

const TAG_STRING: u8 = 0;
const TAG_LIST: u8 = 2;
const TAG_SET: u8 = 3;
const TAG_ZSET: u8 = 4;
const LIST_HEAD_BASE: u64 = 1_u64 << 63;

const SYNTAX_ERR: &str = "-ERR syntax error\r\n";
const INTEGER_ERR: &str = "-ERR value is not an integer or out of range\r\n";
const WRONGTYPE_ERR: &str =
  "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
const SCORE_CONVERT_ERR: &str = "-ERR One or more scores can't be converted into double\r\n";
const LIMIT_EXCEEDED_ERR: &str = "-ERR SORT exceeds working memory limit\r\n";
const NOPERM_ERR: &str = "-NOPERM access denied\r\n";
const READONLY_ERR: &str = "-READONLY You can't write against a read only replica.\r\n";

fn session(prefix: &[u8], read: bool, write: bool, replica: bool) -> Session {
  Session {
    org: OrgId::new(1),
    resource: DatabaseId::new(1),
    user: UserId::new(if replica { 2 } else { 1 }),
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
  Ok(String::from_utf8(
    run_bytes(store, sess, raw.as_bytes()).await?,
  )?)
}

fn parse_opt_array(raw: &[u8]) -> Result<OptBulks, Box<dyn Error>> {
  if raw.first().copied() != Some(b'*') {
    return Err(format!("expected array, got {raw:?}").into());
  }
  let nl = raw
    .windows(2)
    .position(|w| w == b"\r\n")
    .ok_or("missing header crlf")?;
  let count: usize = str::from_utf8(&raw[1..nl])?.parse()?;
  let mut at = nl + 2;
  let mut out = Vec::with_capacity(count);
  for _ in 0..count {
    if raw.get(at).copied() != Some(b'$') {
      return Err(format!("expected bulk at {at}").into());
    }
    let end = raw[at..]
      .windows(2)
      .position(|w| w == b"\r\n")
      .ok_or("missing bulk len crlf")?
      + at;
    let len_str = str::from_utf8(&raw[at + 1..end])?;
    if len_str == "-1" {
      out.push(None);
      at = end + 2;
      continue;
    }
    let len: usize = len_str.parse()?;
    let body_start = end + 2;
    let body_end = body_start + len;
    let body = raw.get(body_start..body_end).ok_or("truncated bulk")?;
    if raw.get(body_end..body_end + 2) != Some(b"\r\n") {
      return Err("missing bulk trailing crlf".into());
    }
    out.push(Some(body.to_vec()));
    at = body_end + 2;
  }
  if at != raw.len() {
    return Err("trailing bytes in reply".into());
  }
  Ok(out)
}

fn arr(items: &[&str]) -> String {
  let mut out = format!("*{}\r\n", items.len());
  for item in items {
    out.push_str(&format!("${}\r\n{item}\r\n", item.len()));
  }
  out
}

fn opt_arr(items: &[Option<&str>]) -> String {
  let mut out = format!("*{}\r\n", items.len());
  for item in items {
    match item {
      Some(s) => out.push_str(&format!("${}\r\n{s}\r\n", s.len())),
      None => out.push_str("$-1\r\n"),
    }
  }
  out
}

fn meta_key(raw_key: &[u8]) -> Vec<u8> {
  let head = ValkeyDbHead::new(OrgId::new(1), 1, VALKEY_SPACE_IDENTITY, 0);
  valkey_meta_key(head, fnv1a64(raw_key).to_be_bytes(), raw_key)
}

async fn put_raw<K: KvStore>(store: &K, raw_key: &[u8], val: Vec<u8>) -> TestResult {
  let db_key = meta_key(raw_key);
  let fence = store.shard_fence(&db_key)?;
  let item = WriteItem {
    key: db_key,
    op: WriteOp::Put(val),
    cond: WriteCond::None,
  };
  store.write_batch(&[fence], &[item], None).await?;
  Ok(())
}

async fn put_expired_string<K: KvStore>(store: &K, raw_key: &[u8], body: &[u8]) -> TestResult {
  let mut val = Vec::with_capacity(9 + body.len());
  val.extend_from_slice(&now_ms().saturating_sub(1000).max(1).to_le_bytes());
  val.push(TAG_STRING);
  val.extend_from_slice(body);
  put_raw(store, raw_key, val).await
}

async fn put_forged_list_header<K: KvStore>(store: &K, raw_key: &[u8], len: u64) -> TestResult {
  let mut val = Vec::with_capacity(50);
  val.extend_from_slice(&0_u64.to_le_bytes());
  val.extend_from_slice(&[TAG_LIST, 0]);
  val.extend_from_slice(&77_u128.to_le_bytes());
  val.extend_from_slice(&len.to_le_bytes());
  val.extend_from_slice(&LIST_HEAD_BASE.to_le_bytes());
  val.extend_from_slice(&LIST_HEAD_BASE.to_le_bytes());
  put_raw(store, raw_key, val).await
}

async fn put_forged_instance_header<K: KvStore>(
  store: &K,
  raw_key: &[u8],
  tag: u8,
  len: u64,
) -> TestResult {
  let mut val = Vec::with_capacity(34);
  val.extend_from_slice(&0_u64.to_le_bytes());
  val.extend_from_slice(&[tag, 0]);
  val.extend_from_slice(&88_u128.to_le_bytes());
  val.extend_from_slice(&len.to_le_bytes());
  put_raw(store, raw_key, val).await
}

fn repl_write(offset: u64, cmd: &[&[u8]]) -> Action {
  Action::Write(ReplicaWrite {
    offset: Some(offset),
    arg_li: cmd.iter().map(|x| x.to_vec()).collect(),
  })
}

async fn assert_replies<K: KvStore>(
  store: &K,
  sess: &mut Session,
  cases: &[(&str, String)],
) -> TestResult {
  for (cmd, expected) in cases {
    let raw = format!("{cmd}\r\n");
    assert_eq!(run(store, sess, &raw).await?, *expected, "{cmd}");
  }
  Ok(())
}

#[test]
fn sort_vs_sort_ro_and_basic_syntax() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = default_session();
    run(&store, &mut s, "RPUSH p:nums 3 1 2\r\n").await?;
    run(&store, &mut s, "SET p:str hello\r\n").await?;
    run(&store, &mut s, "HSET p:hash f v\r\n").await?;

    assert_replies(
      &store,
      &mut s,
      &[
        ("SORT p:nums", arr(&["1", "2", "3"])),
        ("SORT_RO p:nums", arr(&["1", "2", "3"])),
        ("SORT_RO p:nums DESC", arr(&["3", "2", "1"])),
        ("SORT_RO p:nums STORE p:out", SYNTAX_ERR.into()),
        ("EXISTS p:out", ":0\r\n".into()),
        ("SORT p:nums BADOPT", SYNTAX_ERR.into()),
        ("SORT p:nums BY", SYNTAX_ERR.into()),
        ("SORT p:nums GET", SYNTAX_ERR.into()),
        ("SORT p:nums LIMIT 0", SYNTAX_ERR.into()),
        ("SORT p:nums LIMIT x 1", INTEGER_ERR.into()),
        ("SORT p:nums STORE", SYNTAX_ERR.into()),
        ("SORT p:str", WRONGTYPE_ERR.into()),
        ("SORT p:hash", WRONGTYPE_ERR.into()),
      ],
    )
    .await
  })
}

#[test]
fn sort_asc_desc_alpha_tie_breaking_and_errors() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = default_session();
    run(&store, &mut s, "RPUSH p:nums 10 -2.5 3.5 0 2 2\r\n").await?;
    run(&store, &mut s, "RPUSH p:words b a c a\r\n").await?;
    // Equal external weights tie-break by element value (reversed on DESC).
    run(&store, &mut s, "RPUSH p:ids c a b\r\n").await?;
    run(&store, &mut s, "MSET p:w_a 5 p:w_b 5 p:w_c 5\r\n").await?;

    assert_replies(
      &store,
      &mut s,
      &[
        (
          "SORT p:nums ASC",
          arr(&["-2.5", "0", "2", "2", "3.5", "10"]),
        ),
        (
          "SORT p:nums DESC",
          arr(&["10", "3.5", "2", "2", "0", "-2.5"]),
        ),
        ("SORT p:words", SCORE_CONVERT_ERR.into()),
        ("SORT p:words ALPHA", arr(&["a", "a", "b", "c"])),
        ("SORT p:words ALPHA DESC", arr(&["c", "b", "a", "a"])),
        ("SORT p:ids BY p:w_*", arr(&["a", "b", "c"])),
        ("SORT p:ids BY p:w_* DESC", arr(&["c", "b", "a"])),
        ("SORT p:ids BY p:w_* ALPHA", arr(&["a", "b", "c"])),
      ],
    )
    .await?;
    run(&store, &mut s, "SET p:w_b nan_str\r\n").await?;
    assert_eq!(
      run(&store, &mut s, "SORT p:ids BY p:w_*\r\n").await?,
      SCORE_CONVERT_ERR
    );
    TestResult::Ok(())
  })
}

#[test]
fn sort_by_patterns_constant_hash_and_container_order() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = default_session();
    // List insertion order is ["c", "a", "b"] (non-numeric).
    run(&store, &mut s, "RPUSH p:list c a b\r\n").await?;
    run(&store, &mut s, "MSET p:w_c 1 p:w_a 3 p:w_b 2\r\n").await?;
    run(&store, &mut s, "HSET p:h_c s 20\r\n").await?;
    run(&store, &mut s, "HSET p:h_a s 5\r\n").await?;
    run(&store, &mut s, "HSET p:h_b s 10\r\n").await?;
    // Zset score order is ["z_second", "z_third", "z_first"].
    run(
      &store,
      &mut s,
      "ZADD p:z 30 z_first 10 z_second 20 z_third\r\n",
    )
    .await?;

    assert_replies(
      &store,
      &mut s,
      &[
        ("SORT p:list BY p:w_*", arr(&["c", "b", "a"])),
        ("SORT p:list BY p:h_*->s", arr(&["a", "b", "c"])),
        // nosort, constant BY, and BY # preserve list order without float conversion.
        ("SORT p:list BY nosort", arr(&["c", "a", "b"])),
        ("SORT p:list BY foo", arr(&["c", "a", "b"])),
        ("SORT p:list BY #", arr(&["c", "a", "b"])),
        ("SORT p:list BY obj->field", arr(&["c", "a", "b"])),
        ("SORT p:list BY foo LIMIT 1 2", arr(&["a", "b"])),
        ("SORT p:list BY # LIMIT 1 1", arr(&["a"])),
        // Later BY option overrides earlier BY option.
        ("SORT p:list BY foo BY p:w_*", arr(&["c", "b", "a"])),
        ("SORT p:list BY p:w_* BY foo", arr(&["c", "a", "b"])),
        (
          "SORT p:z BY nosort",
          arr(&["z_second", "z_third", "z_first"]),
        ),
        ("SORT p:z BY foo", arr(&["z_second", "z_third", "z_first"])),
        ("SORT p:z BY #", arr(&["z_second", "z_third", "z_first"])),
        ("SORT p:z BY # LIMIT 1 2", arr(&["z_third", "z_first"])),
      ],
    )
    .await
  })
}

#[test]
fn sort_multi_get_missing_expired_and_non_string() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = default_session();
    run(&store, &mut s, "RPUSH p:id 4 1 3 2\r\n").await?;
    run(&store, &mut s, "MSET p:v_1 one p:v_2 two\r\n").await?;
    // p:v_3 is expired, p:v_4 is a list (non-string).
    put_expired_string(&store, b"p:v_3", b"stale").await?;
    run(&store, &mut s, "RPUSH p:v_4 wrong\r\n").await?;
    run(&store, &mut s, "HSET p:o_1 name alpha\r\n").await?;
    run(&store, &mut s, "HSET p:o_3 name gamma\r\n").await?;
    run(&store, &mut s, "SET p:o_4 not_a_hash\r\n").await?;

    let reply = run(
      &store,
      &mut s,
      "SORT p:id GET # GET p:v_* GET p:o_*->name GET p:const\r\n",
    )
    .await?;
    assert_eq!(
      reply,
      opt_arr(&[
        Some("1"),
        Some("one"),
        Some("alpha"),
        None,
        Some("2"),
        Some("two"),
        None,
        None,
        Some("3"),
        None,
        Some("gamma"),
        None,
        Some("4"),
        None,
        None,
        None,
      ])
    );

    // Expired/non-string external BY weights behave like missing (0.0 numeric, "" alpha).
    run(&store, &mut s, "MSET p:bw_1 10 p:bw_2 5\r\n").await?;
    put_expired_string(&store, b"p:bw_3", b"999").await?;
    run(&store, &mut s, "SADD p:bw_4 member\r\n").await?;
    assert_eq!(
      run(&store, &mut s, "SORT p:id BY p:bw_*\r\n").await?,
      arr(&["3", "4", "2", "1"])
    );
    TestResult::Ok(())
  })
}

#[test]
fn sort_limit_windows() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = default_session();
    run(&store, &mut s, "RPUSH p:n 5 4 3 2 1\r\n").await?;

    assert_replies(
      &store,
      &mut s,
      &[
        ("SORT p:n LIMIT 1 2", arr(&["2", "3"])),
        ("SORT p:n LIMIT -5 2", arr(&["1", "2"])),
        ("SORT p:n LIMIT 2 -1", arr(&["3", "4", "5"])),
        ("SORT p:n LIMIT 0 0", "*0\r\n".into()),
        ("SORT p:n LIMIT 99 5", "*0\r\n".into()),
        ("SORT p:n BY nosort LIMIT 1 3", arr(&["4", "3", "2"])),
      ],
    )
    .await
  })
}

#[test]
fn sort_store_overwrite_ttl_empty_delete_and_missing_dest_noop() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let stats = Rc::new(TxnStats::default());
    let store = CountingStore::new(Rc::clone(&stats));
    let mut s = default_session();

    run(&store, &mut s, "RPUSH p:src 3 1 2\r\n").await?;
    run(&store, &mut s, "SET p:dest old_val PX 60000\r\n").await?;
    run(&store, &mut s, "SET p:v_1 first\r\n").await?;

    // Missing GET entries are stored as empty strings, and destination TTL is cleared.
    assert_eq!(
      run(&store, &mut s, "SORT p:src GET p:v_* STORE p:dest\r\n").await?,
      ":3\r\n"
    );
    assert_eq!(run(&store, &mut s, "PTTL p:dest\r\n").await?, ":-1\r\n");
    assert_eq!(
      run(&store, &mut s, "LRANGE p:dest 0 -1\r\n").await?,
      arr(&["first", "", ""])
    );

    // Storing back into source overwrites cleanly and clears TTL.
    run(&store, &mut s, "PEXPIRE p:src 60000\r\n").await?;
    assert_eq!(
      run(&store, &mut s, "SORT p:src STORE p:src\r\n").await?,
      ":3\r\n"
    );
    assert_eq!(run(&store, &mut s, "PTTL p:src\r\n").await?, ":-1\r\n");
    assert_eq!(
      run(&store, &mut s, "LRANGE p:src 0 -1\r\n").await?,
      arr(&["1", "2", "3"])
    );

    // Empty sort on live dest deletes it and returns 0.
    assert_eq!(
      run(&store, &mut s, "SORT p:src LIMIT 0 0 STORE p:dest\r\n").await?,
      ":0\r\n"
    );
    assert_eq!(run(&store, &mut s, "EXISTS p:dest\r\n").await?, ":0\r\n");

    // Empty sort on missing dest must NOT issue any delete/put tombstone or write fence.
    stats.reset();
    assert_eq!(
      run(&store, &mut s, "SORT p:missing STORE p:never\r\n").await?,
      ":0\r\n"
    );
    assert_eq!(stats.metrics().delete_cnt, 0);
    assert_eq!(stats.metrics().put_cnt, 0);

    // Empty sort with expired dest must also be a read-only no-op.
    put_expired_string(&store, b"p:exp_dest", b"dead").await?;
    stats.reset();
    assert_eq!(
      run(&store, &mut s, "SORT p:src LIMIT 0 0 STORE p:exp_dest\r\n").await?,
      ":0\r\n"
    );
    assert_eq!(stats.metrics().delete_cnt, 0);
    assert_eq!(stats.metrics().put_cnt, 0);
    TestResult::Ok(())
  })
}

#[test]
fn sort_access_check_source_store_by_get_and_replica() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut admin = session(b"", true, true, false);
    run(&store, &mut admin, "RPUSH p:l 2 1\r\n").await?;
    run(&store, &mut admin, "RPUSH x:l 2 1\r\n").await?;
    run(&store, &mut admin, "MSET p:k_1 a p:k_2 b x:k_1 c\r\n").await?;

    let mut scoped = default_session();
    assert_replies(
      &store,
      &mut scoped,
      &[
        ("SORT x:l", NOPERM_ERR.into()),
        ("SORT p:l STORE x:out", NOPERM_ERR.into()),
        ("SORT p:l BY x:k_*", NOPERM_ERR.into()),
        ("SORT p:l GET x:k_*", NOPERM_ERR.into()),
        // Fail fast when a later GET pattern accesses a disallowed key.
        ("SORT p:l GET p:k_* GET x:k_*", NOPERM_ERR.into()),
        // Constant BY without `*` performs no external key lookup or access check.
        ("SORT p:l BY x:constant", arr(&["2", "1"])),
      ],
    )
    .await?;

    let mut ro = session(b"p:", true, false, false);
    assert_replies(
      &store,
      &mut ro,
      &[
        ("SORT p:l", arr(&["1", "2"])),
        ("SORT_RO p:l", arr(&["1", "2"])),
        ("SORT p:l STORE p:out", NOPERM_ERR.into()),
      ],
    )
    .await?;

    // Replica sessions read from VALKEY_SPACE_ROTATION, which is empty in this
    // primary-only test, so read commands return empty without NOPERM.
    let mut rep = session(b"p:", true, true, true);
    assert_replies(
      &store,
      &mut rep,
      &[
        ("SORT p:l", "*0\r\n".into()),
        ("SORT_RO p:l", "*0\r\n".into()),
        ("SORT p:l STORE p:out", READONLY_ERR.into()),
      ],
    )
    .await
  })
}

#[test]
fn sort_paged_scan_with_prefix_overlapping_members() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let stats = Rc::new(TxnStats::default());
    let store = CountingStore::yielding(Rc::clone(&stats)).with_scan_max_byte(160);
    let mut s = default_session();
    let mut members = Vec::new();
    for i in 0..30_usize {
      let m0 = format!("a{i:02}").into_bytes();
      let mut m1 = m0.clone();
      m1.push(0);
      let mut m2 = m1.clone();
      m2.push(0);
      members.push(m0);
      members.push(m1);
      members.push(m2);
    }

    for chunk in members.chunks(30) {
      let mut sadd = Vec::with_capacity(chunk.len() + 2);
      sadd.push(b"SADD".as_slice());
      sadd.push(b"p:s".as_slice());
      for m in chunk {
        sadd.push(m.as_slice());
      }
      run_bytes(&store, &mut s, &resp_cmd(&sadd)).await?;

      let mut zadd = Vec::with_capacity(chunk.len() * 2 + 2);
      zadd.push(b"ZADD".as_slice());
      zadd.push(b"p:z".as_slice());
      let scores: Vec<Vec<u8>> = (0..chunk.len())
        .map(|idx| idx.to_string().into_bytes())
        .collect();
      for (m, sc) in chunk.iter().zip(&scores) {
        zadd.push(sc.as_slice());
        zadd.push(m.as_slice());
      }
      run_bytes(&store, &mut s, &resp_cmd(&zadd)).await?;
    }

    let mut expected = members.clone();
    expected.sort();
    let expected_opt: OptBulks = expected.into_iter().map(Some).collect();

    stats.reset();
    let set_raw = run_bytes(&store, &mut s, &resp_cmd(&[b"SORT", b"p:s", b"ALPHA"])).await?;
    assert!(stats.metrics().scan_cnt > 1);
    assert_eq!(parse_opt_array(&set_raw)?, expected_opt);

    stats.reset();
    let zset_raw = run_bytes(&store, &mut s, &resp_cmd(&[b"SORT", b"p:z", b"ALPHA"])).await?;
    assert!(stats.metrics().scan_cnt > 1);
    assert_eq!(parse_opt_array(&zset_raw)?, expected_opt);
    TestResult::Ok(())
  })
}

#[test]
fn sort_item_output_and_work_byte_bounds() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let stats = Rc::new(TxnStats::default());
    let store = CountingStore::new(Rc::clone(&stats));
    let mut s = default_session();

    put_forged_list_header(&store, b"p:big_list", 100_001).await?;
    put_forged_list_header(&store, b"p:huge_list", 1_000_010).await?;
    put_forged_instance_header(&store, b"p:big_set", TAG_SET, 100_001).await?;
    put_forged_instance_header(&store, b"p:big_zset", TAG_ZSET, 100_001).await?;

    assert_eq!(
      run(&store, &mut s, "SORT p:big_list\r\n").await?,
      LIMIT_EXCEEDED_ERR
    );
    assert_eq!(
      run(&store, &mut s, "SORT p:big_set\r\n").await?,
      LIMIT_EXCEEDED_ERR
    );
    assert_eq!(
      run(&store, &mut s, "SORT p:big_zset\r\n").await?,
      LIMIT_EXCEEDED_ERR
    );

    // BY nosort LIMIT with end > SORT_MAX_ITEMS must reject before reading any chunk.
    stats.reset();
    assert_eq!(
      run(
        &store,
        &mut s,
        "SORT p:huge_list BY nosort LIMIT 1000000 10\r\n"
      )
      .await?,
      LIMIT_EXCEEDED_ERR
    );
    // sort_cmd reads the source key once and passes the body into load_sort_source; zero chunk reads.
    assert_eq!(stats.metrics().get_cnt, 1);
    assert_eq!(stats.metrics().scan_cnt, 0);

    assert_eq!(
      run(
        &store,
        &mut s,
        "SORT p:huge_list BY nosort LIMIT 100000 1\r\n"
      )
      .await?,
      LIMIT_EXCEEDED_ERR
    );

    // Output count limit: 1001 items * 100 GET # = 100_100 > SORT_MAX_OUTPUT_ITEMS.
    let elems: Vec<Vec<u8>> = (0..1001_usize)
      .map(|i| i.to_string().into_bytes())
      .collect();
    for chunk in elems.chunks(200) {
      let mut cmd = Vec::with_capacity(chunk.len() + 2);
      cmd.push(b"RPUSH".as_slice());
      cmd.push(b"p:many".as_slice());
      for e in chunk {
        cmd.push(e.as_slice());
      }
      run_bytes(&store, &mut s, &resp_cmd(&cmd)).await?;
    }
    let mut get_cmd = vec![b"SORT".as_slice(), b"p:many".as_slice()];
    for _ in 0..100 {
      get_cmd.push(b"GET".as_slice());
      get_cmd.push(b"#".as_slice());
    }
    assert_eq!(
      run_bytes(&store, &mut s, &resp_cmd(&get_cmd)).await?,
      LIMIT_EXCEEDED_ERR.as_bytes()
    );

    // Working bytes limit: 65 items referencing one 1 MiB string exceed 64 MiB on output.
    let big_val = vec![b'x'; 1024 * 1024];
    run_bytes(&store, &mut s, &resp_cmd(&[b"SET", b"p:big_1", &big_val])).await?;
    let mut refs = Vec::with_capacity(67);
    refs.push(b"RPUSH".as_slice());
    refs.push(b"p:refs".as_slice());
    for _ in 0..65 {
      refs.push(b"1".as_slice());
    }
    run_bytes(&store, &mut s, &resp_cmd(&refs)).await?;
    assert_eq!(
      run(&store, &mut s, "SORT p:refs BY nosort GET p:big_*\r\n").await?,
      LIMIT_EXCEEDED_ERR
    );
    TestResult::Ok(())
  })
}

#[test]
fn sort_replica_replay_and_rollback_atomicity() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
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
        repl_write(110, &[b"RPUSH", b"src", b"3", b"1", b"2"]),
        repl_write(120, &[b"MSET", b"w_1", b"30", b"w_2", b"10", b"w_3", b"20"]),
        repl_write(130, &[b"MSET", b"v_1", b"one", b"v_2", b"two"]),
        repl_write(
          140,
          &[
            b"SORT", b"src", b"BY", b"w_*", b"GET", b"v_*", b"STORE", b"out",
          ],
        ),
      ],
      140,
    )
    .await?;
    let committed = rx.checkpoint().ok_or("missing committed checkpoint")?;
    assert_eq!(committed.pos.offset, 140);
    assert_eq!(Checkpoint::load(&store, org).await?, Some(committed));
    assert_eq!(
      run(&store, &mut reader, "LRANGE out 0 -1\r\n").await?,
      arr(&["two", "", "one"])
    );

    // Failed replay batch must roll back both writes and checkpoint.
    let mut bad = Receiver::open(&store, org).await?;
    assert!(
      bad
        .apply(
          vec![
            Action::Continue(None),
            repl_write(150, &[b"SORT", b"plain", b"STORE", b"out"]),
          ],
          150,
        )
        .await
        .is_err()
    );
    assert_eq!(Checkpoint::load(&store, org).await?, Some(committed));
    assert_eq!(
      run(&store, &mut reader, "LRANGE out 0 -1\r\n").await?,
      arr(&["two", "", "one"])
    );
    TestResult::Ok(())
  })
}
