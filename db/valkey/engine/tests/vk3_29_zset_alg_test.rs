use std::{error::Error, rc::Rc, str};

use anydb_base::{DatabaseId, OrgId, UserId, now_ms};
use anydb_ddl::{VALKEY_SPACE_IDENTITY, ValkeyDbHead, valkey_meta_key};
use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::{KeyRange, KvBatch, KvStore, WriteCond, WriteItem, WriteOp};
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
use ihash::{HashMap, HashMapExt, fnv1a64};

#[path = "hash_storage/support.rs"]
mod support;

use support::{CountingStore, TxnStats};

type TestResult = Result<(), Box<dyn Error>>;
type Pairs = Vec<(Vec<u8>, Vec<u8>)>;
type PairCase<'a> = (&'a str, &'a [(&'a str, &'a str)]);

const HEADER_BYTES: usize = 34;
const TAG_SET: u8 = 3;
const TAG_ZSET: u8 = 4;
const ZSET_MEMBER_TAG: u8 = b'z';
const ZSET_SCORE_TAG: u8 = b'Z';
const SIGN_BIT: u64 = 1_u64 << 63;

const WRONGTYPE_ERR: &str =
  "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
const SYNTAX_ERR: &str = "-ERR syntax error\r\n";
const INTEGER_ERR: &str = "-ERR value is not an integer or out of range\r\n";
const NUMKEYS_EXCEEDS_ERR: &str = "-ERR Number of keys can't be greater than number of args\r\n";
const LIMIT_NEGATIVE_ERR: &str = "-ERR LIMIT can't be negative\r\n";
const WEIGHT_FLOAT_ERR: &str = "-ERR weight value is not a float\r\n";
const NOPERM_ERR: &str = "-NOPERM access denied\r\n";
const READONLY_ERR: &str = "-READONLY You can't write against a read only replica.\r\n";

fn default_session() -> Session {
  Session {
    org: OrgId::new(1),
    resource: DatabaseId::new(1),
    user: UserId::new(1),
    generation: 1,
    db: 0,
    access: Access {
      prefix: b"p:".to_vec(),
      read: true,
      write: true,
      script: true,
      replica: false,
    },
    scripts: ScriptStore::new(),
    version: RespVersion::Resp2,
  }
}

fn with_access(prefix: &[u8], read: bool, write: bool, replica: bool) -> Session {
  let mut s = default_session();
  s.user = UserId::new(if replica { 2 } else { 1 });
  s.access = Access {
    prefix: prefix.to_vec(),
    read,
    write,
    script: true,
    replica,
  };
  s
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

async fn run<K: KvStore>(store: &K, s: &mut Session, raw: &str) -> Result<String, Box<dyn Error>> {
  Ok(String::from_utf8(
    run_bytes(store, s, raw.as_bytes()).await?,
  )?)
}

type BulkList = Vec<Vec<u8>>;

fn parse_bulk_array(raw: &[u8]) -> Result<BulkList, Box<dyn Error>> {
  if raw.first().copied() != Some(b'*') {
    return Err(format!("expected array, got {raw:?}").into());
  }
  let nl = raw.windows(2).position(|w| w == b"\r\n").ok_or("crlf")?;
  let count: usize = str::from_utf8(&raw[1..nl])?.parse()?;
  let (mut at, mut items) = (nl + 2, Vec::with_capacity(count));
  for _ in 0..count {
    if raw.get(at).copied() != Some(b'$') {
      return Err(format!("expected bulk at {at}").into());
    }
    let end = raw[at..]
      .windows(2)
      .position(|w| w == b"\r\n")
      .ok_or("len")?
      + at;
    let len: usize = str::from_utf8(&raw[at + 1..end])?.parse()?;
    let body = raw.get(end + 2..end + 2 + len).ok_or("truncated")?;
    if raw.get(end + 2 + len..end + 4 + len) != Some(b"\r\n") {
      return Err("missing trailing crlf".into());
    }
    items.push(body.to_vec());
    at = end + 4 + len;
  }
  if at != raw.len() {
    return Err("trailing bytes".into());
  }
  Ok(items)
}

async fn run_pairs<K: KvStore>(
  store: &K,
  s: &mut Session,
  cmd: &str,
) -> Result<Pairs, Box<dyn Error>> {
  let flat = parse_bulk_array(&run_bytes(store, s, cmd.as_bytes()).await?)?;
  if !flat.len().is_multiple_of(2) {
    return Err("odd element count".into());
  }
  Ok(
    flat
      .as_chunks::<2>()
      .0
      .iter()
      .map(|c| (c[0].clone(), c[1].clone()))
      .collect(),
  )
}

fn pair_strs(items: &[(&str, &str)]) -> Pairs {
  items
    .iter()
    .map(|(m, s)| (m.as_bytes().to_vec(), s.as_bytes().to_vec()))
    .collect()
}

async fn assert_cmds<K: KvStore>(store: &K, s: &mut Session, cases: &[(&str, &str)]) -> TestResult {
  for &(cmd, want) in cases {
    assert_eq!(run(store, s, cmd).await?, want, "{cmd}");
  }
  Ok(())
}

async fn assert_pairs<K: KvStore>(
  store: &K,
  s: &mut Session,
  cases: &[PairCase<'_>],
) -> TestResult {
  for &(cmd, want) in cases {
    assert_eq!(run_pairs(store, s, cmd).await?, pair_strs(want), "{cmd}");
  }
  Ok(())
}

fn meta_key(raw_key: &[u8]) -> Vec<u8> {
  let head = ValkeyDbHead::new(OrgId::new(1), 1, VALKEY_SPACE_IDENTITY, 0);
  valkey_meta_key(head, fnv1a64(raw_key).to_be_bytes(), raw_key)
}

fn prefix_end(prefix: &[u8]) -> Vec<u8> {
  let mut out = prefix.to_vec();
  let Some(pos) = out.iter().rposition(|&b| b != u8::MAX) else {
    return Vec::new();
  };
  out[pos] += 1;
  out.truncate(pos + 1);
  out
}

fn decode_ord_be(bytes: [u8; 8]) -> f64 {
  let ord = u64::from_be_bytes(bytes);
  let bits = if ord & SIGN_BIT != 0 {
    ord ^ SIGN_BIT
  } else {
    !ord
  };
  f64::from_bits(bits)
}

fn sub_prefix(key: &[u8], tag: u8, instance: u128) -> Vec<u8> {
  let mut p = key.to_vec();
  p.push(tag);
  p.extend_from_slice(&instance.to_le_bytes());
  p
}

async fn scan_all<K: KvStore>(
  store: &K,
  mut lo: Vec<u8>,
  hi: Vec<u8>,
) -> Result<Vec<(Vec<u8>, Vec<u8>)>, Box<dyn Error>> {
  let (mut out, mut batch) = (Vec::new(), KvBatch::new());
  loop {
    let range = KeyRange::forward(lo, hi.clone(), 1024);
    let status = store.scan_into(&range, None, &mut batch, None).await?;
    for (k, v) in batch.iter() {
      out.push((k.to_vec(), v.to_vec()));
    }
    let Some((last, _)) = status
      .has_more()
      .then(|| batch.iter().next_back())
      .flatten()
    else {
      return Ok(out);
    };
    lo = [last, &[0]].concat();
    if !hi.is_empty() && lo >= hi {
      return Ok(out);
    }
  }
}

async fn assert_bijection<K: KvStore>(store: &K, raw_key: &[u8], expected_len: u64) -> TestResult {
  let key = meta_key(raw_key);
  let head = store.get(&key, None, None).await?.ok_or("missing head")?;
  let expiry = u64::from_le_bytes(head[0..8].try_into()?);
  if head.get(9).copied() == Some(1) {
    let cnt = u64::from(head[10] & 0x7f);
    assert!(expiry == 0 && head[8] == TAG_ZSET && cnt == expected_len && head.len() <= 521);
    return Ok(());
  }
  let instance = u128::from_le_bytes(head[10..26].try_into()?);
  let len = u64::from_le_bytes(head[26..34].try_into()?);
  assert!(
    (head.len(), expiry, head[8], head[9], len) == (HEADER_BYTES, 0, TAG_ZSET, 0, expected_len)
  );

  let mp = sub_prefix(&key, ZSET_MEMBER_TAG, instance);
  let m_rows = scan_all(store, mp.clone(), prefix_end(&mp)).await?;
  let mut scores: HashMap<Vec<u8>, u64> = HashMap::with_capacity(m_rows.len());
  for (subkey, val) in m_rows {
    let m = subkey.strip_prefix(mp.as_slice()).ok_or("bad mkey")?;
    let sc = f64::from_le_bytes(val.as_slice().try_into()?);
    assert!(!sc.is_nan() && !(sc == 0.0 && sc.is_sign_negative()));
    assert!(scores.insert(m.to_vec(), sc.to_bits()).is_none());
  }

  let sp = sub_prefix(&key, ZSET_SCORE_TAG, instance);
  let s_rows = scan_all(store, sp.clone(), prefix_end(&sp)).await?;
  assert_eq!(
    (scores.len() as u64, s_rows.len() as u64),
    (expected_len, expected_len)
  );
  for (subkey, val) in s_rows {
    assert!(val.is_empty());
    let rest = subkey.strip_prefix(sp.as_slice()).ok_or("bad skey")?;
    let (sb, m) = rest.split_first_chunk::<8>().ok_or("short skey")?;
    let sc = decode_ord_be(*sb);
    assert!(!sc.is_nan() && !(sc == 0.0 && sc.is_sign_negative()));
    assert_eq!(scores.get(m).copied(), Some(sc.to_bits()));
  }
  Ok(())
}

async fn put_expired_value(store: &MemKvStore, raw_key: &[u8], tag: u8) -> TestResult {
  let db_key = meta_key(raw_key);
  let mut val = Vec::with_capacity(HEADER_BYTES);
  val.extend_from_slice(&now_ms().saturating_sub(1000).max(1).to_le_bytes());
  val.push(tag);
  if tag == TAG_SET || tag == TAG_ZSET {
    val.push(0);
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

async fn zadd_many<K: KvStore>(
  store: &K,
  sess: &mut Session,
  key: &[u8],
  pairs: &[(f64, Vec<u8>)],
) -> TestResult {
  for chunk in pairs.chunks(100) {
    let mut owned = Vec::with_capacity(chunk.len() * 2 + 2);
    owned.push(b"ZADD".to_vec());
    owned.push(key.to_vec());
    for (score, member) in chunk {
      owned.push(score.to_string().into_bytes());
      owned.push(member.clone());
    }
    let refs: Vec<&[u8]> = owned.iter().map(Vec::as_slice).collect();
    assert!(
      run_bytes(store, sess, &resp_cmd(&refs))
        .await?
        .starts_with(b":")
    );
  }
  Ok(())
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
    parts.extend(chunk.iter().map(Vec::as_slice));
    assert!(
      run_bytes(store, sess, &resp_cmd(&parts))
        .await?
        .starts_with(b":")
    );
  }
  Ok(())
}

fn repl_write(offset: u64, cmd: &str) -> Action {
  Action::Write(ReplicaWrite {
    offset: Some(offset),
    arg_li: cmd
      .split_ascii_whitespace()
      .map(|p| p.as_bytes().to_vec())
      .collect(),
  })
}

#[test]
fn zdiff_and_zdiffstore_basics_sets_overlap_and_errors() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = default_session();
    let setup =
      "ZADD p:a 1 a 2 b 3 c\r\nZADD p:b 1 b 2 c 3 d\r\nSADD p:s a b e\r\nEXPIRE p:a 300\r\n";
    run(&store, &mut s, setup).await?;

    // Regular SET source has implicit score 1.0 and can also subtract from ZSET.
    assert_pairs(
      &store,
      &mut s,
      &[
        ("ZDIFF 2 p:a p:b WITHSCORES\r\n", &[("a", "1")]),
        ("ZDIFF 2 p:s p:b withscores\r\n", &[("a", "1"), ("e", "1")]),
        ("ZDIFF 2 p:a p:s WITHSCORES\r\n", &[("c", "3")]),
      ],
    )
    .await?;
    let only = run_bytes(&store, &mut s, b"ZDIFF 2 p:a p:b\r\n").await?;
    assert_eq!(parse_bulk_array(&only)?, vec![b"a".to_vec()]);
    // Overlapping dest == source preserves original snapshot and clears TTL.
    assert_cmds(
      &store,
      &mut s,
      &[
        ("ZDIFF 2 p:a p:a\r\n", "*0\r\n"),
        ("ZDIFF 3 p:a p:b p:a\r\n", "*0\r\n"),
        ("ZDIFF 2 p:missing p:a\r\n", "*0\r\n"),
        ("ZDIFFSTORE p:a 2 p:a p:b\r\n", ":1\r\n"),
        ("TTL p:a\r\n", ":-1\r\n"),
      ],
    )
    .await?;
    assert_pairs(
      &store,
      &mut s,
      &[("ZRANGE p:a 0 -1 WITHSCORES\r\n", &[("a", "1")])],
    )
    .await?;
    assert_bijection(&store, b"p:a", 1).await?;
    // Empty result deletes existing destination key; invalid options do not write.
    assert_cmds(
      &store,
      &mut s,
      &[
        ("ZDIFFSTORE p:a 2 p:a p:a\r\n", ":0\r\n"),
        ("EXISTS p:a\r\n", ":0\r\n"),
        ("ZDIFF 1 p:b WEIGHTS 2\r\n", SYNTAX_ERR),
        ("ZDIFF 1 p:b AGGREGATE MIN\r\n", SYNTAX_ERR),
        ("ZDIFFSTORE p:d 1 p:b WITHSCORES\r\n", SYNTAX_ERR),
        ("EXISTS p:d\r\n", ":0\r\n"),
      ],
    )
    .await?;
    TestResult::Ok(())
  })
}

#[test]
fn zinter_weights_aggregate_duplicates_sets_and_nan_rules() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let stats = Rc::new(TxnStats::default());
    let store = CountingStore::new(Rc::clone(&stats));
    let mut s = default_session();
    let large: Vec<(f64, Vec<u8>)> = (0..40).map(|i| (f64::from(i), format!("m{i:02}").into_bytes())).collect();
    zadd_many(&store, &mut s, b"p:large", &large).await?;
    let setup = "ZADD p:a 1 a 2 b 3 c\r\nZADD p:b 1 b 2 c 3 d\r\nSADD p:s a b c\r\nZADD p:ia inf x inf y -inf z 1 w\r\nZADD p:ib -inf x 5 y -5 z 7 w\r\n";
    run(&store, &mut s, setup).await?;

    // Smallest source is selected as driver (2 head gets with inline `p:a` + 3 member probes).
    stats.reset();
    let empty = run_bytes(&store, &mut s, b"ZINTER 2 p:large p:a\r\n").await?;
    assert_eq!(parse_bulk_array(&empty)?, Vec::<Vec<u8>>::new());
    assert_eq!((stats.metrics().scan_cnt, stats.metrics().get_cnt), (0, 5));

    assert_pairs(
      &store,
      &mut s,
      &[
        ("ZINTER 2 p:a p:b WEIGHTS 2 3 WITHSCORES\r\n", &[("b", "7"), ("c", "12")]),
        ("ZINTER 2 p:a p:b AGGREGATE MIN WEIGHTS 2 3 WITHSCORES\r\n", &[("b", "3"), ("c", "6")]),
        ("ZINTER 2 p:a p:b AGGREGATE MAX WEIGHTS 2 3 WITHSCORES\r\n", &[("b", "4"), ("c", "6")]),
        ("ZINTER 2 p:s p:b WEIGHTS 2 3 WITHSCORES\r\n", &[("b", "5"), ("c", "8")]),
        ("ZINTER 2 p:a p:a WEIGHTS 2 3 WITHSCORES\r\n", &[("a", "5"), ("b", "10"), ("c", "15")]),
        ("ZINTER 1 p:a WEIGHTS -0.0 WITHSCORES\r\n", &[("a", "0"), ("b", "0"), ("c", "0")]),
        ("ZINTER 2 p:ia p:ib WITHSCORES\r\n", &[("z", "-inf"), ("x", "0"), ("w", "8"), ("y", "inf")]),
      ],
    )
    .await?;

    // `0 * ±inf -> 0.0` in any input order and aggregate mode.
    for (agg, want) in [
      ("SUM", &[("x", "-inf"), ("z", "-5"), ("y", "5"), ("w", "7")][..]),
      ("MIN", &[("x", "-inf"), ("z", "-5"), ("w", "0"), ("y", "0")][..]),
      ("MAX", &[("x", "0"), ("z", "0"), ("y", "5"), ("w", "7")][..]),
    ] {
      let q1 = format!("ZINTER 2 p:ia p:ib WEIGHTS 0 1 AGGREGATE {agg} WITHSCORES\r\n");
      let q2 = format!("ZINTER 2 p:ib p:ia WEIGHTS 1 0 AGGREGATE {agg} WITHSCORES\r\n");
      assert_pairs(&store, &mut s, &[(&q1, want), (&q2, want)]).await?;
    }

    // Store with dest == source clears TTL and preserves dual-index bijection.
    assert_cmds(
      &store,
      &mut s,
      &[
        ("EXPIRE p:a 300\r\n", ":1\r\n"),
        ("ZINTERSTORE p:a 2 p:a p:b WEIGHTS 2 3\r\n", ":2\r\n"),
        ("TTL p:a\r\n", ":-1\r\n"),
      ],
    )
    .await?;
    assert_bijection(&store, b"p:a", 2).await?;
    assert_pairs(&store, &mut s, &[("ZRANGE p:a 0 -1 WITHSCORES\r\n", &[("b", "7"), ("c", "12")])]).await?;
    TestResult::Ok(())
  })
}

#[test]
fn zintercard_early_stop_limit_and_errors() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let stats = Rc::new(TxnStats::default());
    let store = CountingStore::new(Rc::clone(&stats));
    let mut s = default_session();
    let a: Vec<(f64, Vec<u8>)> = (0..50)
      .map(|i| (f64::from(i), format!("k{i:02}").into_bytes()))
      .collect();
    let b: Vec<Vec<u8>> = (0..50).map(|i| format!("k{i:02}").into_bytes()).collect();
    zadd_many(&store, &mut s, b"p:a", &a).await?;
    sadd_many(&store, &mut s, b"p:s", &b).await?;

    // Single source reads header only (0 scans); mixed ZSET+SET stops at LIMIT.
    for (cmd, want, exp) in [
      ("ZINTERCARD 1 p:a\r\n", ":50\r\n", (0, 1)),
      ("ZINTERCARD 2 p:a p:a LIMIT 3\r\n", ":3\r\n", (0, 1)),
      ("ZINTERCARD 2 p:a p:s LIMIT 3\r\n", ":3\r\n", (1, 5)),
    ] {
      stats.reset();
      assert_eq!(run(&store, &mut s, cmd).await?, want, "{cmd}");
      assert_eq!(
        (stats.metrics().scan_cnt, stats.metrics().get_cnt),
        exp,
        "{cmd}"
      );
    }

    assert_cmds(
      &store,
      &mut s,
      &[
        ("ZINTERCARD 2 p:a p:s LIMIT 0\r\n", ":50\r\n"),
        ("ZINTERCARD 2 p:a p:s LIMIT 99\r\n", ":50\r\n"),
        ("ZINTERCARD 2 p:a p:missing LIMIT 5\r\n", ":0\r\n"),
        ("ZINTERCARD 1 p:a LIMIT -1\r\n", LIMIT_NEGATIVE_ERR),
        ("ZINTERCARD 1 p:a LIMIT abc\r\n", INTEGER_ERR),
        ("ZINTERCARD 1 p:a LIMIT\r\n", SYNTAX_ERR),
        ("ZINTERCARD 1 p:a LIMIT 2 LIMIT 1\r\n", SYNTAX_ERR),
        ("ZINTERCARD 1 p:a FOO 2\r\n", SYNTAX_ERR),
      ],
    )
    .await?;
    TestResult::Ok(())
  })
}

#[test]
fn zunion_weights_duplicates_inf_overflow_and_store() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = default_session();
    let setup = concat!(
      "ZADD p:a 1 a 2 b\r\nZADD p:b 2 b 3 c\r\nSADD p:s a b c\r\n",
      "SET p:str v\r\nZADD p:inf inf k\r\nZADD p:one 1 k\r\nZADD p:big 1e308 z 1.5e308 a\r\n",
    );
    run(&store, &mut s, setup).await?;

    assert_pairs(
      &store,
      &mut s,
      &[
        (
          "ZUNION 2 p:s p:b WEIGHTS 2 3 WITHSCORES\r\n",
          &[("a", "2"), ("b", "8"), ("c", "11")],
        ),
        (
          "ZUNION 2 p:a p:b WITHSCORES\r\n",
          &[("a", "1"), ("c", "3"), ("b", "4")],
        ),
        (
          "ZUNION 3 p:inf p:inf p:a WEIGHTS 1 -1 5 WITHSCORES\r\n",
          &[("k", "0"), ("a", "5"), ("b", "10")],
        ),
        (
          "ZUNION 3 p:inf p:inf p:one WEIGHTS 1 -1 5 WITHSCORES\r\n",
          &[("k", "5")],
        ),
        (
          "ZUNION 1 p:big WEIGHTS 2 WITHSCORES\r\n",
          &[("a", "inf"), ("z", "inf")],
        ),
      ],
    )
    .await?;
    assert_cmds(
      &store,
      &mut s,
      &[("ZUNIONSTORE p:str 2 p:a p:b WEIGHTS 2 3\r\n", ":3\r\n")],
    )
    .await?;
    assert_bijection(&store, b"p:str", 3).await?;
    assert_cmds(
      &store,
      &mut s,
      &[
        ("ZUNIONSTORE p:str 1 p:missing\r\n", ":0\r\n"),
        ("EXISTS p:str\r\n", ":0\r\n"),
        ("ZUNIONSTORE p:a 2 p:a p:a WEIGHTS 2 3\r\n", ":2\r\n"),
      ],
    )
    .await?;
    assert_bijection(&store, b"p:a", 2).await?;
    assert_pairs(
      &store,
      &mut s,
      &[("ZRANGE p:a 0 -1 WITHSCORES\r\n", &[("a", "5"), ("b", "10")])],
    )
    .await?;
    TestResult::Ok(())
  })
}

#[test]
fn validation_wrongtype_access_and_no_write_on_error() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = default_session();
    let setup = "ZADD p:a 1 a\r\nZADD p:dst 9 keep\r\nSET p:str v\r\nZADD q:b 1 b\r\n";
    run(&store, &mut s, setup).await?;
    put_expired_value(&store, b"p:exp_str", 0).await?;

    for (cmd, name) in [
      ("ZDIFF 0 p:a\r\n", "zdiff"),
      ("ZDIFFSTORE p:dst 0 p:a\r\n", "zdiffstore"),
      ("ZINTER 0 p:a\r\n", "zinter"),
      ("ZINTER -1 p:a\r\n", "zinter"),
      ("ZINTERCARD 0 p:a\r\n", "zintercard"),
      ("ZINTERSTORE p:dst 0 p:a\r\n", "zinterstore"),
      ("ZUNION 0 p:a\r\n", "zunion"),
      ("ZUNIONSTORE p:dst 0 p:a\r\n", "zunionstore"),
    ] {
      let want = format!("-ERR at least 1 input key is needed for '{name}' command\r\n");
      assert_eq!(run(&store, &mut s, cmd).await?, want, "{cmd}");
    }
    assert_cmds(
      &store,
      &mut s,
      &[
        ("ZUNIONSTORE p:dst 2 p:a p:a WEIGHTS 1\r\n", SYNTAX_ERR),
        ("ZUNIONSTORE p:dst 2 p:a p:a WEIGHTS 1 2 3\r\n", SYNTAX_ERR),
        (
          "ZINTERSTORE p:dst 2 p:a p:a WEIGHTS nan 1\r\n",
          WEIGHT_FLOAT_ERR,
        ),
        (
          "ZUNIONSTORE p:dst 2 p:a p:a WEIGHTS 1 bad\r\n",
          WEIGHT_FLOAT_ERR,
        ),
        ("ZUNION 1 p:a AGGREGATE AVG\r\n", SYNTAX_ERR),
        ("ZUNIONSTORE p:dst 3 p:a p:a\r\n", NUMKEYS_EXCEEDS_ERR),
        ("ZINTERSTORE p:dst 1 p:a WITHSCORES\r\n", SYNTAX_ERR),
        ("ZUNIONSTORE p:dst 1 p:a WITHSCORES\r\n", SYNTAX_ERR),
        ("ZDIFF 2 p:missing p:str\r\n", WRONGTYPE_ERR),
        ("ZDIFF 2 p:str p:str\r\n", WRONGTYPE_ERR),
        ("ZDIFFSTORE p:dst 2 p:missing p:str\r\n", WRONGTYPE_ERR),
        ("ZINTER 2 p:missing p:str\r\n", WRONGTYPE_ERR),
        ("ZINTERCARD 2 p:missing p:str LIMIT 1\r\n", WRONGTYPE_ERR),
        ("ZINTERSTORE p:dst 2 p:missing p:str\r\n", WRONGTYPE_ERR),
        ("ZUNION 2 p:missing p:str\r\n", WRONGTYPE_ERR),
        ("ZUNIONSTORE p:dst 2 p:missing p:str\r\n", WRONGTYPE_ERR),
        ("ZSCORE p:dst keep\r\n", "$1\r\n9\r\n"),
        ("ZUNION 2 p:a p:exp_str\r\n", "*1\r\n$1\r\na\r\n"),
        ("ZINTER 2 p:a q:b\r\n", NOPERM_ERR),
        ("ZUNIONSTORE q:dst 1 p:a\r\n", NOPERM_ERR),
      ],
    )
    .await?;
    let mut ro = with_access(b"p:", true, false, false);
    assert_cmds(
      &store,
      &mut ro,
      &[
        ("ZINTERCARD 1 p:a\r\n", ":1\r\n"),
        ("ZUNIONSTORE p:d 1 p:a\r\n", NOPERM_ERR),
      ],
    )
    .await?;
    let mut rep = with_access(b"p:", true, true, true);
    assert_cmds(
      &store,
      &mut rep,
      &[
        // Replica sessions read the rotation space (empty here) without NOPERM.
        ("ZDIFF 1 p:a\r\n", "*0\r\n"),
        ("ZDIFFSTORE p:d 1 p:a\r\n", READONLY_ERR),
      ],
    )
    .await?;
    TestResult::Ok(())
  })
}

#[test]
fn paged_scan_embedded_nul_resp3_and_replica_replay() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let stats = Rc::new(TxnStats::default());
    let store = CountingStore::yielding(Rc::clone(&stats)).with_scan_max_byte(160);
    let mut s = default_session();
    let (mut a, mut b) = (Vec::new(), Vec::new());
    for i in 0..30_usize {
      let m0 = format!("m{i:02}").into_bytes();
      let mut m1 = m0.clone();
      m1.push(0);
      let mut m2 = m1.clone();
      m2.push(0);
      a.push((1.0, m0));
      a.push((1.0, m1.clone()));
      if i % 2 == 0 {
        b.push((2.0, m1));
      }
      b.push((2.0, m2));
    }
    zadd_many(&store, &mut s, b"p:a", &a).await?;
    zadd_many(&store, &mut s, b"p:b", &b).await?;

    stats.reset();
    let inter = run_pairs(&store, &mut s, "ZINTER 2 p:a p:b WITHSCORES\r\n").await?;
    assert!(inter.len() == 15 && stats.metrics().scan_cnt > 1);
    assert_cmds(
      &store,
      &mut s,
      &[
        ("ZINTERCARD 2 p:a p:b LIMIT 7\r\n", ":7\r\n"),
        ("ZDIFFSTORE p:d 2 p:a p:b\r\n", ":45\r\n"),
        ("ZUNIONSTORE p:u 2 p:a p:b\r\n", ":90\r\n"),
      ],
    )
    .await?;
    assert_bijection(&store, b"p:d", 45).await?;
    assert_bijection(&store, b"p:u", 90).await?;
    s.version = RespVersion::Resp3;
    run(&store, &mut s, "ZADD p:r1 1 x 2 y\r\nZADD p:r2 3 y\r\n").await?;
    let r3 = run(&store, &mut s, "ZINTER 2 p:r1 p:r2 WITHSCORES\r\n").await?;
    assert_eq!(r3, "*1\r\n*2\r\n$1\r\ny\r\n,5\r\n");

    let org = OrgId::new(9);
    let mut rx = Receiver::open(&store, org).await?;
    let snap = SnapshotEntry {
      db_id: 0,
      key: b"plain".to_vec(),
      expire_at_ms: None,
      value: SnapshotValue::String(b"x".to_vec()),
    };
    rx.apply(
      vec![
        Action::FullResync(ReplPos::new([b'a'; 40], 100)),
        Action::Snapshot(snap),
        Action::Streaming,
      ],
      100,
    )
    .await?;
    let published = rx.checkpoint().ok_or("missing checkpoint")?;
    let mut reader = with_access(b"", true, true, true);
    reader.org = org;
    reader.generation = published.generation;
    rx.apply(
      vec![
        repl_write(110, "ZADD a 1 x 2 y"),
        repl_write(120, "ZADD b 3 y 4 z"),
        repl_write(130, "ZINTERSTORE i 2 a b WEIGHTS 2 3"),
        repl_write(140, "ZDIFFSTORE d 2 a b"),
        repl_write(150, "ZUNIONSTORE u 2 a b"),
      ],
      150,
    )
    .await?;
    let committed = rx.checkpoint().ok_or("missing committed checkpoint")?;
    assert_eq!(
      (committed.pos.offset, Checkpoint::load(&store, org).await?),
      (150, Some(committed))
    );
    let want_u = &[("x", "1"), ("z", "4"), ("y", "5")][..];
    assert_pairs(
      &store,
      &mut reader,
      &[
        ("ZRANGE i 0 -1 WITHSCORES\r\n", &[("y", "13")]),
        ("ZRANGE d 0 -1 WITHSCORES\r\n", &[("x", "1")]),
        ("ZRANGE u 0 -1 WITHSCORES\r\n", want_u),
      ],
    )
    .await?;
    let mut bad = Receiver::open(&store, org).await?;
    assert!(
      bad
        .apply(
          vec![
            Action::Continue(None),
            repl_write(160, "ZUNIONSTORE u 1 plain")
          ],
          160
        )
        .await
        .is_err()
    );
    assert_eq!(Checkpoint::load(&store, org).await?, Some(committed));
    assert_eq!(
      run_pairs(&store, &mut reader, "ZRANGE u 0 -1 WITHSCORES\r\n").await?,
      pair_strs(want_u)
    );
    TestResult::Ok(())
  })
}
