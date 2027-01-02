//! Integration tests for `VK3_28`: `ZINCRBY`, `ZMPOP`, `ZMSCORE`, `ZPOPMAX`,
//! `ZPOPMIN`, `ZRANDMEMBER`, and `ZSCAN`, including bijection checks, TTL
//! preservation, prefix-overlapping `\0` cursor paging, ACL, rollback, and
//! replication replay.

use std::{error::Error, rc::Rc};

use anydb_base::{DatabaseId, OrgId, UserId, now_ms};
use anydb_ddl::{VALKEY_SPACE_IDENTITY, ValkeyDbHead, valkey_meta_key};
use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::{KeyRange, KvStore, WriteCond, WriteItem, WriteOp, push_unique_fence};
use anydb_valkey_engine::{Access, Meter, Session, replica::Receiver};
use anydb_valkey_lua::ScriptStore;
use anydb_valkey_proto::RespVersion;
use anydb_valkey_repl::{
  ReplPos, ReplicaAction as Action, ReplicaApply, ReplicaWrite, SnapshotEntry, SnapshotValue,
  ZSetItem,
};
use hio::MockRuntime;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;
use ihash::{HashMap, HashMapExt, HashSet, fnv1a64};

#[path = "hash_storage/support.rs"]
mod support;

use support::{CountingStore, TxnStats};

type TestResult = Result<(), Box<dyn Error>>;
const HEADER_BYTES: usize = 34;
const TAG_ZSET: u8 = 4;
const ZSET_MEMBER_TAG: u8 = b'z';
const ZSET_SCORE_TAG: u8 = b'Z';
const SIGN_BIT: u64 = 1_u64 << 63;

fn session(org: OrgId, generation: u64, access: Access, version: RespVersion) -> Session {
  Session {
    org,
    resource: DatabaseId::new(1),
    user: UserId::new(if access.replica { 2 } else { 1 }),
    generation,
    db: 0,
    access,
    scripts: ScriptStore::new(),
    version,
  }
}

fn p_access(write: bool, script: bool, replica: bool) -> Access {
  Access {
    prefix: b"p:".to_vec(),
    read: true,
    write,
    script,
    replica,
  }
}

fn default_session() -> Session {
  session(
    OrgId::new(1),
    1,
    p_access(true, true, false),
    RespVersion::Resp2,
  )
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

fn resp_bytes(items: &[&[u8]]) -> Vec<u8> {
  let mut out = format!("*{}\r\n", items.len()).into_bytes();
  for item in items {
    out.extend_from_slice(format!("${}\r\n", item.len()).as_bytes());
    out.extend_from_slice(item);
    out.extend_from_slice(b"\r\n");
  }
  out
}

fn meta_key(raw: &[u8]) -> Vec<u8> {
  let head = ValkeyDbHead::new(OrgId::new(1), 1, VALKEY_SPACE_IDENTITY, 0);
  valkey_meta_key(head, fnv1a64(raw).to_be_bytes(), raw)
}

fn after_key(key: &[u8]) -> Vec<u8> {
  let mut out = key.to_vec();
  let pos = out.iter().rposition(|&b| b != u8::MAX).unwrap_or(0);
  out[pos] += 1;
  out.truncate(pos + 1);
  out
}

fn norm(score: f64) -> f64 {
  if score == 0.0 { 0.0 } else { score }
}

fn ord_be(score: f64) -> [u8; 8] {
  let bits = norm(score).to_bits();
  (if bits & SIGN_BIT != 0 {
    !bits
  } else {
    bits ^ SIGN_BIT
  })
  .to_be_bytes()
}

fn subkey(main_key: &[u8], tag: u8, instance: u128, suffix: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(main_key.len() + 17 + suffix.len());
  out.extend_from_slice(main_key);
  out.push(tag);
  out.extend_from_slice(&instance.to_le_bytes());
  out.extend_from_slice(suffix);
  out
}

fn score_subkey(main_key: &[u8], instance: u128, score: f64, member: &[u8]) -> Vec<u8> {
  let mut suffix = Vec::with_capacity(8 + member.len());
  suffix.extend_from_slice(&ord_be(score));
  suffix.extend_from_slice(member);
  subkey(main_key, ZSET_SCORE_TAG, instance, &suffix)
}

async fn assert_bijection<K: KvStore>(store: &K, raw_key: &[u8]) -> TestResult {
  let mk = meta_key(raw_key);
  let Some(head_raw) = store.get(&mk, None, None).await? else {
    return Ok(());
  };
  if head_raw.get(9).copied() == Some(1) {
    assert!(head_raw[8] == TAG_ZSET && head_raw.len() <= 521);
    return Ok(());
  }
  assert_eq!(
    (head_raw.len(), head_raw[8], head_raw[9]),
    (HEADER_BYTES, TAG_ZSET, 0)
  );
  let inst = u128::from_le_bytes(head_raw[10..26].try_into()?);
  let len = u64::from_le_bytes(head_raw[26..34].try_into()?);
  let (mp, sp) = (
    subkey(&mk, ZSET_MEMBER_TAG, inst, &[]),
    subkey(&mk, ZSET_SCORE_TAG, inst, &[]),
  );
  let m_pairs = store
    .scan(
      &KeyRange::forward(mp.clone(), after_key(&mp), 10_000),
      None,
      None,
    )
    .await?;
  let s_pairs = store
    .scan(
      &KeyRange::forward(sp.clone(), after_key(&sp), 10_000),
      None,
      None,
    )
    .await?;
  assert_eq!((m_pairs.len() as u64, s_pairs.len() as u64), (len, len));
  let mut want = Vec::with_capacity(m_pairs.len());
  for pair in m_pairs {
    let score = norm(f64::from_le_bytes(pair.val.as_slice().try_into()?));
    assert!(!score.is_nan());
    want.push(score_subkey(&mk, inst, score, &pair.key[mp.len()..]));
  }
  want.sort();
  assert_eq!(s_pairs.into_iter().map(|p| p.key).collect::<Vec<_>>(), want);
  Ok(())
}

async fn seed_zset<K: KvStore>(store: &K, raw_key: &[u8], inst: u128, n: usize) -> TestResult {
  let mk = meta_key(raw_key);
  for start in (0..n).step_by(500) {
    let end = (start + 500).min(n);
    let (mut fences, mut items) = (Vec::new(), Vec::with_capacity((end - start) * 2));
    for idx in start..end {
      let mem = format!("m{idx:04}");
      let score = idx as f64;
      let mkey = subkey(&mk, ZSET_MEMBER_TAG, inst, mem.as_bytes());
      let skey = score_subkey(&mk, inst, score, mem.as_bytes());
      push_unique_fence(store, &mut fences, &mkey)?;
      push_unique_fence(store, &mut fences, &skey)?;
      let put = |key, val| WriteItem {
        key,
        op: WriteOp::Put(val),
        cond: WriteCond::None,
      };
      items.push(put(mkey, norm(score).to_le_bytes().to_vec()));
      items.push(put(skey, Vec::new()));
    }
    store.write_batch(&fences, &items, None).await?;
  }
  let fence = store.shard_fence(&mk)?;
  let mut head = Vec::with_capacity(HEADER_BYTES);
  head.extend_from_slice(&0_u64.to_le_bytes());
  head.extend_from_slice(&[TAG_ZSET, 0]);
  head.extend_from_slice(&inst.to_le_bytes());
  head.extend_from_slice(&(n as u64).to_le_bytes());
  let item = WriteItem {
    key: mk,
    op: WriteOp::Put(head),
    cond: WriteCond::None,
  };
  store.write_batch(&[fence], &[item], None).await?;
  Ok(())
}

fn parse_pttl(reply: &str) -> Result<i64, Box<dyn Error>> {
  reply
    .strip_prefix(':')
    .and_then(|v| v.strip_suffix("\r\n"))
    .and_then(|v| v.parse().ok())
    .ok_or_else(|| format!("bad pttl: {reply:?}").into())
}

fn parse_crlf(raw: &[u8], pos: &mut usize) -> Result<Vec<u8>, Box<dyn Error>> {
  let tail = raw.get(*pos..).ok_or("truncated frame")?;
  let end = tail
    .windows(2)
    .position(|w| w == b"\r\n")
    .ok_or("missing crlf")?;
  let line = tail[..end].to_vec();
  *pos += end + 2;
  Ok(line)
}

fn parse_bulk(raw: &[u8], pos: &mut usize) -> Result<Vec<u8>, Box<dyn Error>> {
  if raw.get(*pos) != Some(&b'$') {
    return Err(format!("expected bulk at {pos}").into());
  }
  *pos += 1;
  let len = str::from_utf8(&parse_crlf(raw, pos)?)?.parse::<usize>()?;
  let end = pos.checked_add(len).ok_or("bulk overflow")?;
  let body = raw.get(*pos..end).ok_or("truncated bulk")?.to_vec();
  if raw.get(end..end + 2) != Some(b"\r\n") {
    return Err("missing bulk terminator".into());
  }
  *pos = end + 2;
  Ok(body)
}

fn parse_array_len(raw: &[u8], pos: &mut usize) -> Result<usize, Box<dyn Error>> {
  if raw.get(*pos) != Some(&b'*') {
    return Err(format!("expected array at {pos}").into());
  }
  *pos += 1;
  Ok(str::from_utf8(&parse_crlf(raw, pos)?)?.parse::<usize>()?)
}

type BulkList = Vec<Vec<u8>>;
type ScanReply = (Vec<u8>, BulkList);
type BulkPairs = Vec<(Vec<u8>, Vec<u8>)>;

fn parse_scan_reply(raw: &[u8]) -> Result<ScanReply, Box<dyn Error>> {
  let mut pos = 0;
  assert_eq!(parse_array_len(raw, &mut pos)?, 2);
  let cursor = parse_bulk(raw, &mut pos)?;
  let cnt = parse_array_len(raw, &mut pos)?;
  let mut items = Vec::with_capacity(cnt);
  for _ in 0..cnt {
    items.push(parse_bulk(raw, &mut pos)?);
  }
  assert_eq!(pos, raw.len());
  Ok((cursor, items))
}

fn parse_bulk_array(raw: &[u8]) -> Result<BulkList, Box<dyn Error>> {
  let mut pos = 0;
  let cnt = parse_array_len(raw, &mut pos)?;
  let mut items = Vec::with_capacity(cnt);
  for _ in 0..cnt {
    items.push(parse_bulk(raw, &mut pos)?);
  }
  assert_eq!(pos, raw.len());
  Ok(items)
}

fn write_act(offset: u64, cmd: &[&[u8]]) -> Action {
  Action::Write(ReplicaWrite {
    offset: Some(offset),
    arg_li: cmd.iter().map(|x| x.to_vec()).collect(),
  })
}

#[test]
fn zincrby_and_zmscore_semantics_and_errors() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = default_session();
    let deadline = now_ms() + 60_000;
    let setup = format!(
      "ZINCRBY p:z 2.5 a\r\n\
       PEXPIREAT p:z {deadline}\r\n\
       ZINCRBY p:z -0.5 a\r\n\
       ZINCRBY p:z -0.0 b\r\n\
       ZINCRBY p:z 0 a\r\n\
       ZINCRBY p:z inf hi\r\n\
       ZINCRBY p:z -inf hi\r\n\
       ZINCRBY p:z nan a\r\n\
       ZINCRBY p:z NX a\r\n\
       ZINCRBY p:z INCR a\r\n\
       ZMSCORE p:z a missing b a hi b\r\n\
       ZMSCORE p:missing x y\r\n\
       SET p:str v\r\n\
       ZINCRBY p:str 1 a\r\n\
       ZMSCORE p:str a\r\n"
    );
    let got = run(&store, &mut s, &setup).await?;
    let flt = "-ERR value is not a valid float\r\n";
    let nan = "-ERR resulting score is not a number (NaN)\r\n";
    let wt = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
    let want = format!(
      "$3\r\n2.5\r\n:1\r\n$1\r\n2\r\n$1\r\n0\r\n$1\r\n2\r\n$3\r\ninf\r\n\
       {nan}{flt}{flt}{flt}\
       *6\r\n$1\r\n2\r\n$-1\r\n$1\r\n0\r\n$1\r\n2\r\n$3\r\ninf\r\n$1\r\n0\r\n\
       *2\r\n$-1\r\n$-1\r\n+OK\r\n{wt}{wt}"
    );
    assert_eq!(got, want);
    assert!((1..=60_000).contains(&parse_pttl(&run(&store, &mut s, "PTTL p:z\r\n").await?)?));
    assert_bijection(&store, b"p:z").await?;

    let mut s3 = session(
      OrgId::new(1),
      1,
      p_access(true, true, false),
      RespVersion::Resp3,
    );
    assert_eq!(
      run(&store, &mut s3, "ZMSCORE p:z a missing b\r\n").await?,
      "*3\r\n,2\r\n_\r\n,0\r\n"
    );

    // Exercise ZMSCORE across >1024 members to cover batch chunking.
    seed_zset(&store, b"p:many", 0x1122_3344_5566_7788_u128, 1100).await?;
    let mut parts: Vec<Vec<u8>> = vec![b"ZMSCORE".to_vec(), b"p:many".to_vec()];
    for idx in 0..1100 {
      parts.push(format!("m{idx:04}").into_bytes());
    }
    let refs: Vec<&[u8]> = parts.iter().map(Vec::as_slice).collect();
    let got_many = parse_bulk_array(&run_bytes(&store, &mut s, &resp_bytes(&refs)).await?)?;
    assert_eq!(got_many.len(), 1100);
    assert_eq!(got_many[0], b"0");
    assert_eq!(got_many[1099], b"1099");
    Ok(())
  })
}

#[test]
fn zpopmin_zpopmax_tie_break_ttl_and_prefix_overlap() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = default_session();
    let deadline = now_ms() + 60_000;
    let got = run(
      &store,
      &mut s,
      &format!(
        "ZADD p:p 1 b 1 a 1 c 2 d\r\nPEXPIREAT p:p {deadline}\r\n\
         ZPOPMIN p:p\r\nZPOPMAX p:p 2\r\nZPOPMIN p:p 0\r\nZPOPMIN p:p 5\r\nEXISTS p:p\r\n\
         ZPOPMIN p:missing\r\nZPOPMAX p:missing 3\r\nZPOPMIN p:p -1\r\nZPOPMAX p:p bad\r\n\
         ZPOPMIN p:p 1 2\r\nSET p:str v\r\nZPOPMIN p:str 0\r\n\
         ZADD p:ttl 1 a 2 b 3 c\r\nPEXPIREAT p:ttl {deadline}\r\nZPOPMAX p:ttl\r\n"
      ),
    )
    .await?;
    let want = concat!(
      ":4\r\n:1\r\n*2\r\n$1\r\na\r\n$1\r\n1\r\n*4\r\n$1\r\nd\r\n$1\r\n2\r\n$1\r\nc\r\n$1\r\n1\r\n",
      "*0\r\n*2\r\n$1\r\nb\r\n$1\r\n1\r\n:0\r\n*0\r\n*0\r\n",
      "-ERR value is out of range, must be positive\r\n",
      "-ERR value is not an integer or out of range\r\n-ERR syntax error\r\n",
      "+OK\r\n-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
      ":3\r\n:1\r\n*2\r\n$1\r\nc\r\n$1\r\n3\r\n",
    );
    assert_eq!(got, want);
    assert!((1..=60_000).contains(&parse_pttl(&run(&store, &mut s, "PTTL p:ttl\r\n").await?)?));
    assert_bijection(&store, b"p:ttl").await?;

    // Prefix-overlapping members under tiny scan pages must not be skipped.
    let stats = Rc::new(TxnStats::default());
    let paged = CountingStore::yielding(Rc::clone(&stats)).with_scan_max_byte(128);
    let mut ps = default_session();
    let add = resp_bytes(&[
      b"ZADD", b"p:ov", b"0", b"a", b"0", b"a\0", b"0", b"a\xff", b"0", b"a\xff\0",
    ]);
    assert_eq!(run_bytes(&paged, &mut ps, &add).await?, b":4\r\n");
    let min_out = run_bytes(&paged, &mut ps, b"ZPOPMIN p:ov 2\r\n").await?;
    assert_eq!(min_out, resp_bytes(&[b"a", b"0", b"a\0", b"0"]));
    let max_out = run_bytes(&paged, &mut ps, b"ZPOPMAX p:ov 2\r\n").await?;
    assert_eq!(max_out, resp_bytes(&[b"a\xff\0", b"0", b"a\xff", b"0"]));
    assert_eq!(run(&paged, &mut ps, "EXISTS p:ov\r\n").await?, ":0\r\n");
    Ok(())
  })
}

#[test]
fn zmpop_order_acl_errors_and_ttl() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = default_session();
    let deadline = now_ms() + 60_000;
    let got = run(
      &store,
      &mut s,
      &format!(
        "ZADD p:b 1 m2 1 m1 2 m3\r\n\
         ZADD p:c 5 x\r\n\
         ZADD p:exp 9 old\r\n\
         PEXPIREAT p:exp 1\r\n\
         PEXPIREAT p:b {deadline}\r\n\
         ZMPOP 4 p:a p:exp p:b p:c MIN COUNT 2\r\n\
         ZMPOP 2 p:b p:b MAX\r\n\
         EXISTS p:b\r\n\
         ZMPOP 2 p:a p:b MIN\r\n\
         ZMPOP 2 p:c p:str MAX\r\n\
         SET p:str v\r\n\
         ZMPOP 2 p:a p:str MIN\r\n\
         ZMPOP 0 p:c MIN\r\n\
         ZMPOP 2 p:c MIN\r\n\
         ZMPOP 1 p:c BAD\r\n\
         ZMPOP 1 p:c MIN COUNT 0\r\n\
         ZMPOP 1 p:c MIN COUNT -1\r\n\
         ZMPOP 1 p:c MIN COUNT abc\r\n\
         ZMPOP 1 p:c MIN COUNT\r\n\
         ZMPOP 1 p:c MIN COUNT 1 EXTRA\r\n"
      ),
    )
    .await?;
    let syn = "-ERR syntax error\r\n";
    let want = concat!(
      ":3\r\n:1\r\n:1\r\n:1\r\n:1\r\n",
      "*2\r\n$3\r\np:b\r\n*2\r\n*2\r\n$2\r\nm1\r\n$1\r\n1\r\n*2\r\n$2\r\nm2\r\n$1\r\n1\r\n",
      "*2\r\n$3\r\np:b\r\n*1\r\n*2\r\n$2\r\nm3\r\n$1\r\n2\r\n",
      ":0\r\n*-1\r\n",
      "*2\r\n$3\r\np:c\r\n*1\r\n*2\r\n$1\r\nx\r\n$1\r\n5\r\n",
      "+OK\r\n-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
      "-ERR numkeys should be greater than 0\r\n",
    );
    let tail = format!(
      "{syn}{syn}-ERR count should be greater than 0\r\n\
       -ERR count should be greater than 0\r\n\
       -ERR value is not an integer or out of range\r\n{syn}{syn}"
    );
    assert_eq!(got, format!("{want}{tail}"));

    // Partial ZMPOP preserves TTL on the popped key and stops before later wrongtype key.
    let partial = run(
      &store,
      &mut s,
      &format!(
        "ZADD p:k1 1 a 2 b\r\nPEXPIREAT p:k1 {deadline}\r\nZMPOP 2 p:k1 p:str MIN COUNT 1\r\n"
      ),
    )
    .await?;
    assert_eq!(
      partial,
      ":2\r\n:1\r\n*2\r\n$4\r\np:k1\r\n*1\r\n*2\r\n$1\r\na\r\n$1\r\n1\r\n"
    );
    assert!((1..=60_000).contains(&parse_pttl(&run(&store, &mut s, "PTTL p:k1\r\n").await?)?));
    assert_bijection(&store, b"p:k1").await?;

    // ACL checks every declared key, even when the first key is non-empty.
    let mut bad_prefix = session(
      OrgId::new(1),
      1,
      p_access(true, false, false),
      RespVersion::Resp2,
    );
    assert_eq!(
      run(&store, &mut bad_prefix, "ZMPOP 2 p:k1 q:k2 MIN\r\n").await?,
      "-NOPERM access denied\r\n"
    );
    let mut ro = session(
      OrgId::new(1),
      1,
      p_access(false, false, false),
      RespVersion::Resp2,
    );
    assert_eq!(
      run(&store, &mut ro, "ZMPOP 1 p:k1 MIN\r\n").await?,
      "-NOPERM access denied\r\n"
    );
    let mut rep = session(
      OrgId::new(1),
      1,
      p_access(true, false, true),
      RespVersion::Resp2,
    );
    assert_eq!(
      run(&store, &mut rep, "ZMPOP 1 p:k1 MIN\r\n").await?,
      "-READONLY You can't write against a read only replica.\r\n"
    );
    Ok(())
  })
}

#[test]
fn zrandmember_variants_and_resp3_pairs() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = default_session();
    let mut s3 = session(
      OrgId::new(1),
      1,
      p_access(true, true, false),
      RespVersion::Resp3,
    );
    let empty2 = run(
      &store,
      &mut s,
      "ZRANDMEMBER p:missing\r\nZRANDMEMBER p:missing 2\r\n\
       ZRANDMEMBER p:missing 2 WITHSCORES\r\nZADD p:rm 1 a 2 b 3 c\r\nZRANDMEMBER p:rm 0\r\n",
    )
    .await?;
    assert_eq!(empty2, "$-1\r\n*0\r\n*0\r\n:3\r\n*0\r\n");
    assert_eq!(
      run(&store, &mut s3, "ZRANDMEMBER p:missing\r\n").await?,
      "_\r\n"
    );

    let mut expected: HashMap<String, String> = HashMap::new();
    expected.insert("a".to_owned(), "1".to_owned());
    expected.insert("b".to_owned(), "2".to_owned());
    expected.insert("c".to_owned(), "3".to_owned());

    let one = parse_bulk(
      &run_bytes(&store, &mut s, b"ZRANDMEMBER p:rm\r\n").await?,
      &mut 0,
    )?;
    assert!(expected.contains_key(str::from_utf8(&one)?));

    // Positive count > len returns every member uniquely.
    let unique = parse_bulk_array(&run_bytes(&store, &mut s, b"ZRANDMEMBER p:rm 10\r\n").await?)?;
    assert_eq!(unique.len(), 3);
    let uniq_set: HashSet<String> = unique
      .into_iter()
      .map(String::from_utf8)
      .collect::<Result<_, _>>()?;
    assert_eq!(uniq_set.len(), 3);

    // Negative count allows duplicates and returns exact count.
    let dup = parse_bulk_array(&run_bytes(&store, &mut s, b"ZRANDMEMBER p:rm -8\r\n").await?)?;
    assert_eq!(dup.len(), 8);
    for item in dup {
      assert!(expected.contains_key(str::from_utf8(&item)?));
    }

    // WITHSCORES returns flat array in RESP2 and nested pairs in RESP3.
    let ws2 =
      parse_bulk_array(&run_bytes(&store, &mut s, b"ZRANDMEMBER p:rm 3 WITHSCORES\r\n").await?)?;
    assert_eq!(ws2.len(), 6);
    for pair in ws2.as_chunks::<2>().0 {
      let mem = str::from_utf8(&pair[0])?;
      let score = str::from_utf8(&pair[1])?;
      assert_eq!(expected.get(mem).map(String::as_str), Some(score));
    }
    let ws3 = run(&store, &mut s3, "ZRANDMEMBER p:rm 1 WITHSCORES\r\n").await?;
    assert!(ws3.starts_with("*1\r\n*2\r\n$1\r\n"), "{ws3:?}");
    assert!(ws3.contains("\r\n,"), "{ws3:?}");

    // Parse errors and i64::MIN overflow guard.
    let errs = run(
      &store,
      &mut s,
      "ZRANDMEMBER p:rm -9223372036854775808\r\n\
       ZRANDMEMBER p:rm WITHSCORES\r\n\
       ZRANDMEMBER p:rm 1 BAD\r\n\
       ZRANDMEMBER p:rm 1 WITHSCORES EXTRA\r\n",
    )
    .await?;
    assert_eq!(
      errs,
      "-ERR value is out of range\r\n\
       -ERR value is not an integer or out of range\r\n\
       -ERR syntax error\r\n\
       -ERR syntax error\r\n"
    );
    Ok(())
  })
}

#[test]
fn zscan_pagination_match_noscores_prefix_overlap_and_errors() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let stats = Rc::new(TxnStats::default());
    let store = CountingStore::new(Rc::clone(&stats)).with_scan_max_byte(128);
    let mut s = default_session();
    assert_eq!(
      run(&store, &mut s, "ZSCAN p:missing 0\r\n").await?,
      "*2\r\n$1\r\n0\r\n*0\r\n"
    );
    let extra_members: BulkPairs = (0..27_u8)
      .map(|i| {
        (
          format!("{}", 7 + i).into_bytes(),
          format!("z{i:02}").into_bytes(),
        )
      })
      .collect();
    let mut members: Vec<&[u8]> = vec![b"a", b"a\0", b"a\xff", b"a\xff\0", b"b", b"c"];
    let mut add_args: Vec<&[u8]> = vec![
      b"ZADD", b"p:sc", b"1", b"a", b"2", b"a\0", b"3", b"a\xff", b"4", b"a\xff\0", b"5", b"b",
      b"6", b"c",
    ];
    for (score, mem) in &extra_members {
      members.push(mem.as_slice());
      add_args.push(score.as_slice());
      add_args.push(mem.as_slice());
    }
    let add = resp_bytes(&add_args);
    assert_eq!(run_bytes(&store, &mut s, &add).await?, b":33\r\n");

    // Full scan with tiny pages and COUNT 2 visits every member with score once.
    stats.reset();
    let mut cursor = b"0".to_vec();
    let mut seen: BulkPairs = Vec::new();
    loop {
      let cmd = resp_bytes(&[b"ZSCAN", b"p:sc", &cursor, b"COUNT", b"2"]);
      let (next, items) = parse_scan_reply(&run_bytes(&store, &mut s, &cmd).await?)?;
      assert!(items.len().is_multiple_of(2));
      for pair in items.as_chunks::<2>().0 {
        seen.push((pair[0].clone(), pair[1].clone()));
      }
      cursor = next;
      if cursor == b"0" {
        break;
      }
    }
    assert!(stats.metrics().scan_cnt >= 6, "{:?}", stats.metrics());
    assert_eq!(seen.len(), 33);
    let seen_names: HashSet<Vec<u8>> = seen.iter().map(|(m, _)| m.clone()).collect();
    for mem in members {
      assert!(seen_names.contains(mem));
    }

    // MATCH + NOSCORES + COUNT in arbitrary order across all pages.
    let mut cursor = b"0".to_vec();
    let mut matched = Vec::new();
    loop {
      let cmd = resp_bytes(&[b"ZSCAN", b"p:sc", &cursor, b"NOSCORES", b"MATCH", b"a*"]);
      let (next, items) = parse_scan_reply(&run_bytes(&store, &mut s, &cmd).await?)?;
      matched.extend(items);
      cursor = next;
      if cursor == b"0" {
        break;
      }
    }
    assert_eq!(matched.len(), 4);
    for mem in [b"a".as_slice(), b"a\0", b"a\xff", b"a\xff\0"] {
      assert!(matched.iter().any(|got| got.as_slice() == mem));
    }

    // Cursor past end and invalid options.
    assert_eq!(
      run_bytes(
        &store,
        &mut s,
        &resp_bytes(&[b"ZSCAN", b"p:sc", b"c:\xff\xff"])
      )
      .await?,
      b"*2\r\n$1\r\n0\r\n*0\r\n"
    );
    let errs = run(
      &store,
      &mut s,
      "ZSCAN p:sc 999\r\n\
       ZSCAN p:sc -1\r\n\
       ZSCAN p:sc +0\r\n\
       ZSCAN p:sc 01\r\n\
       ZSCAN p:sc abc\r\n\
       ZSCAN p:sc 0 COUNT 0\r\n\
       ZSCAN p:sc 0 COUNT -1\r\n\
       ZSCAN p:sc 0 MATCH\r\n\
       ZSCAN p:sc 0 BAD\r\n",
    )
    .await?;
    let ic = "-ERR invalid cursor\r\n";
    let syn = "-ERR syntax error\r\n";
    assert_eq!(errs, format!("{ic}{ic}{ic}{ic}{ic}{syn}{syn}{syn}{syn}"));
    Ok(())
  })
}

#[test]
fn lua_rollback_and_replica_replay_commit_with_checkpoint() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = default_session();
    let boom = format!("-ERR lua error value: Str({:?})\r\n", b"boom");
    let rb = run(
      &store,
      &mut s,
      "ZADD p:rb 1 a 2 b 3 c\r\n\
       EVAL \"redis.call('ZINCRBY', KEYS[1], 10, 'a'); redis.call('ZPOPMIN', KEYS[1]); error('boom')\" 1 p:rb\r\n\
       ZRANGE p:rb 0 -1 WITHSCORES\r\n",
    )
    .await?;
    assert_eq!(
      rb,
      format!(":3\r\n{boom}*6\r\n$1\r\na\r\n$1\r\n1\r\n$1\r\nb\r\n$1\r\n2\r\n$1\r\nc\r\n$1\r\n3\r\n")
    );
    assert_bijection(&store, b"p:rb").await?;

    let org = OrgId::new(32);
    let mut rx = Receiver::open(&store, org).await?;
    let zi = |m: &[u8], s: f64| ZSetItem { member: m.to_vec(), score: s };
    let snap = vec![
      Action::FullResync(ReplPos::new([b'a'; 40], 200)),
      Action::Snapshot(SnapshotEntry { db_id: 0, key: b"z".to_vec(), expire_at_ms: None, value: SnapshotValue::ZSet(vec![zi(b"a", 1.0), zi(b"b", 2.0), zi(b"c", 3.0)]) }),
      Action::Streaming,
    ];
    rx.apply(snap, 200).await?;
    rx.apply(vec![write_act(210, &[b"ZINCRBY", b"z", b"5", b"a"]), write_act(220, &[b"ZPOPMIN", b"z", b"1"]), write_act(230, &[b"ZMPOP", b"1", b"z", b"MAX", b"COUNT", b"1"])], 230).await?;
    let cp = rx.checkpoint().ok_or("checkpoint")?;
    assert_eq!(cp.pos.offset, 230);
    let mut r = session(org, cp.generation, Access { prefix: Vec::new(), read: true, write: true, script: false, replica: true }, RespVersion::Resp2);
    assert_eq!(run(&store, &mut r, "ZRANGE z 0 -1 WITHSCORES\r\n").await?, "*2\r\n$1\r\nc\r\n$1\r\n3\r\n");
    Ok(())
  })
}
