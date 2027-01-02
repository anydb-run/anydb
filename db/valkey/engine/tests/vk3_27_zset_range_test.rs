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
use ihash::fnv1a64;

#[path = "hash_storage/support.rs"]
mod support;

use support::{CountingStore, TxnStats};

type TestResult = Result<(), Box<dyn Error>>;
const HEADER_BYTES: u64 = 34;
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

fn default_session() -> Session {
  session(
    OrgId::new(1),
    1,
    Access {
      prefix: b"p:".to_vec(),
      read: true,
      write: true,
      script: true,
      replica: false,
    },
    RespVersion::Resp2,
  )
}

async fn run_bytes<K: KvStore>(
  store: &K,
  s: &mut Session,
  raw: &[u8],
) -> Result<Vec<u8>, Box<dyn Error>> {
  let (tx, _rx) = anydb_usage::channel_pair(1);
  let meter = Meter::new(tx.sink());
  let mut out = LocalBufMut::new();
  let abort = AbortSource::new();
  assert_eq!(
    s.pipeline(store, &meter, raw, &mut out, &abort.token())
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

fn zset_head(expiry: u64, instance: u128, len: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(HEADER_BYTES as usize);
  out.extend_from_slice(&expiry.to_le_bytes());
  out.push(TAG_ZSET);
  out.push(0);
  out.extend_from_slice(&instance.to_le_bytes());
  out.extend_from_slice(&len.to_le_bytes());
  out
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

async fn seed_zset<K: KvStore>(store: &K, raw_key: &[u8], inst: u128, n: usize) -> TestResult {
  let mk = meta_key(raw_key);
  for start in (0..n).step_by(500) {
    let end = (start + 500).min(n);
    let (mut fences, mut items) = (Vec::new(), Vec::with_capacity((end - start) * 2));
    for idx in start..end {
      let mem = format!("m{idx:06}");
      let score = idx as f64;
      let mkey = subkey(&mk, ZSET_MEMBER_TAG, inst, mem.as_bytes());
      let skey = score_subkey(&mk, inst, score, mem.as_bytes());
      push_unique_fence(store, &mut fences, &mkey)?;
      push_unique_fence(store, &mut fences, &skey)?;
      items.push(WriteItem {
        key: mkey,
        op: WriteOp::Put(norm(score).to_le_bytes().to_vec()),
        cond: WriteCond::None,
      });
      items.push(WriteItem {
        key: skey,
        op: WriteOp::Put(Vec::new()),
        cond: WriteCond::None,
      });
    }
    store.write_batch(&fences, &items, None).await?;
  }
  let fence = store.shard_fence(&mk)?;
  let head = WriteItem {
    key: mk,
    op: WriteOp::Put(zset_head(0, inst, n as u64)),
    cond: WriteCond::None,
  };
  store.write_batch(&[fence], &[head], None).await?;
  Ok(())
}

async fn assert_bijection<K: KvStore>(store: &K, raw_key: &[u8]) -> TestResult {
  let mk = meta_key(raw_key);
  let Some(head_raw) = store.get(&mk, None, None).await? else {
    return Ok(());
  };
  if head_raw.get(9).copied() == Some(1) {
    assert_eq!(head_raw[8], TAG_ZSET);
    assert!(head_raw.len() <= 9 + 512);
    return Ok(());
  }
  assert_eq!(
    (head_raw.len(), head_raw[8], head_raw[9]),
    (HEADER_BYTES as usize, TAG_ZSET, 0)
  );
  let inst = u128::from_le_bytes(head_raw[10..26].try_into()?);
  let len = u64::from_le_bytes(head_raw[26..34].try_into()?);
  let mp = subkey(&mk, ZSET_MEMBER_TAG, inst, &[]);
  let sp = subkey(&mk, ZSET_SCORE_TAG, inst, &[]);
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

fn parse_pttl(reply: &str) -> Result<i64, Box<dyn Error>> {
  reply
    .strip_prefix(':')
    .and_then(|v| v.strip_suffix("\r\n"))
    .and_then(|v| v.parse().ok())
    .ok_or_else(|| format!("bad pttl: {reply:?}").into())
}

fn parse_bulks(reply: &str) -> Result<Vec<String>, Box<dyn Error>> {
  let mut lines = reply.split("\r\n");
  let count: usize = lines
    .next()
    .ok_or("hdr")?
    .strip_prefix('*')
    .ok_or("arr")?
    .parse()?;
  let mut out = Vec::with_capacity(count);
  for _ in 0..count {
    let _: usize = lines
      .next()
      .ok_or("len")?
      .strip_prefix('$')
      .ok_or("blk")?
      .parse()?;
    out.push(lines.next().ok_or("body")?.to_owned());
  }
  Ok(out)
}

fn write_act(offset: u64, cmd: &[&[u8]]) -> Action {
  Action::Write(ReplicaWrite {
    offset: Some(offset),
    arg_li: cmd.iter().map(|x| x.to_vec()).collect(),
  })
}

#[test]
fn score_range_count_rev_limit_and_infinite_bounds() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = default_session();
    let got = run(
      &store,
      &mut s,
      "ZADD p:s -inf ninf -1 a -0.0 zb 0.0 za 1 b 1 c 2 d +inf pinf\r\n\
       ZCOUNT p:s -inf +inf\r\nZCOUNT p:s (-inf (+inf\r\nZCOUNT p:s (0 1\r\n\
       ZCOUNT p:s 0 (1\r\nZCOUNT p:s 2 1\r\nZCOUNT p:s (1 1\r\n\
       ZCOUNT p:s (+inf +inf\r\nZCOUNT p:s -inf (-inf\r\nZCOUNT p:missing -inf +inf\r\n\
       ZRANGE p:s -inf +inf BYSCORE LIMIT 1 3\r\n\
       ZRANGE p:s (0 1 BYSCORE WITHSCORES\r\n\
       ZRANGE p:s +inf -inf BYSCORE REV LIMIT 1 3\r\n\
       ZRANGE p:s -inf +inf BYSCORE REV\r\n\
       ZRANGE p:s -inf +inf BYSCORE LIMIT 0 0\r\n\
       ZRANGE p:s -inf +inf BYSCORE LIMIT -1 2\r\n\
       ZRANGE p:s -inf +inf BYSCORE LIMIT 6 -1\r\n\
       ZRANGE p:s -inf +inf BYSCORE LIMIT 99 5\r\n\
       ZRANGEBYSCORE p:s 0 1 WITHSCORES LIMIT 1 2\r\n\
       ZREVRANGEBYSCORE p:s 1 (0 WITHSCORES LIMIT 0 2\r\n\
       ZRANGE p:s -9223372036854775808 -7\r\n\
       ZREVRANGE p:s 0 2\r\n\
       ZREVRANGE p:s 0 1 WITHSCORES\r\n",
    )
    .await?;
    let want = concat!(
      ":8\r\n",
      ":8\r\n:6\r\n:2\r\n:2\r\n:0\r\n:0\r\n:0\r\n:0\r\n:0\r\n",
      "*3\r\n$1\r\na\r\n$2\r\nza\r\n$2\r\nzb\r\n",
      "*4\r\n$1\r\nb\r\n$1\r\n1\r\n$1\r\nc\r\n$1\r\n1\r\n",
      "*3\r\n$1\r\nd\r\n$1\r\nc\r\n$1\r\nb\r\n",
      "*0\r\n*0\r\n*0\r\n",
      "*2\r\n$1\r\nd\r\n$4\r\npinf\r\n",
      "*0\r\n",
      "*4\r\n$2\r\nzb\r\n$1\r\n0\r\n$1\r\nb\r\n$1\r\n1\r\n",
      "*4\r\n$1\r\nc\r\n$1\r\n1\r\n$1\r\nb\r\n$1\r\n1\r\n",
      "*2\r\n$4\r\nninf\r\n$1\r\na\r\n",
      "*3\r\n$4\r\npinf\r\n$1\r\nd\r\n$1\r\nc\r\n",
      "*4\r\n$4\r\npinf\r\n$3\r\ninf\r\n$1\r\nd\r\n$1\r\n2\r\n",
    );
    assert_eq!(got, want);
    Ok(())
  })
}

#[test]
fn lex_range_count_prefix_overlap_and_mixed_score_fallback() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let stats = Rc::new(TxnStats::default());
    let store = CountingStore::yielding(Rc::clone(&stats)).with_scan_max_byte(128);
    let mut s = default_session();
    let extras: Vec<Vec<u8>> = (0..26_u8)
      .map(|i| vec![b'\xff', b'\xff', b'0' + (i / 10), b'0' + (i % 10)])
      .collect();
    let mut ordered_owned: Vec<Vec<u8>> = vec![
      b"".to_vec(),
      b"a".to_vec(),
      b"a\0".to_vec(),
      b"a\xff".to_vec(),
      b"a\xff\0".to_vec(),
      b"\xff".to_vec(),
      b"\xff\0".to_vec(),
    ];
    ordered_owned.extend(extras.iter().cloned());
    let ordered_refs: Vec<&[u8]> = ordered_owned.iter().map(Vec::as_slice).collect();
    let mut add_args: Vec<&[u8]> = vec![
      b"ZADD", b"p:lx", b"0", b"a\xff\0", b"0", b"a", b"0", b"\xff\0", b"0", b"", b"0", b"a\0",
      b"0", b"\xff", b"0", b"a\xff",
    ];
    for extra in &extras {
      add_args.push(b"0");
      add_args.push(extra.as_slice());
    }
    let add = resp_bytes(&add_args);
    assert_eq!(run_bytes(&store, &mut s, &add).await?, b":33\r\n");

    stats.reset();
    let got_all = run_bytes(&store, &mut s, b"ZRANGE p:lx - + BYLEX\r\n").await?;
    assert!(stats.metrics().scan_cnt >= 7, "{:?}", stats.metrics());
    assert_eq!(got_all, resp_bytes(&ordered_refs));

    let mut rev_refs = ordered_refs;
    rev_refs.reverse();
    let got_rev = run_bytes(&store, &mut s, b"ZRANGE p:lx + - BYLEX REV\r\n").await?;
    assert_eq!(got_rev, resp_bytes(&rev_refs));

    let exact_a = resp_bytes(&[b"ZRANGEBYLEX", b"p:lx", b"[a", b"[a"]);
    assert_eq!(
      run_bytes(&store, &mut s, &exact_a).await?,
      resp_bytes(&[b"a"])
    );
    let after_empty = resp_bytes(&[b"ZRANGEBYLEX", b"p:lx", b"(", b"[a\0"]);
    assert_eq!(
      run_bytes(&store, &mut s, &after_empty).await?,
      resp_bytes(&[b"a", b"a\0"])
    );
    let exact_empty = resp_bytes(&[b"ZLEXCOUNT", b"p:lx", b"[", b"["]);
    assert_eq!(run_bytes(&store, &mut s, &exact_empty).await?, b":1\r\n");
    let rev_lim = resp_bytes(&[
      b"ZREVRANGEBYLEX",
      b"p:lx",
      b"[\xff",
      b"(a",
      b"LIMIT",
      b"1",
      b"2",
    ]);
    assert_eq!(
      run_bytes(&store, &mut s, &rev_lim).await?,
      resp_bytes(&[b"a\xff\0", b"a\xff"])
    );

    let got_empty = run(
      &store,
      &mut s,
      "ZLEXCOUNT p:lx + +\r\nZLEXCOUNT p:lx - -\r\nZLEXCOUNT p:lx + -\r\n\
       ZLEXCOUNT p:lx (a [a\r\nZLEXCOUNT p:lx [a (a\r\nZLEXCOUNT p:missing - +\r\n\
       ZRANGE p:lx - + BYLEX REV\r\nZRANGEBYLEX p:lx [ ( \r\n",
    )
    .await?;
    assert_eq!(
      got_empty,
      ":0\r\n:0\r\n:0\r\n:0\r\n:0\r\n:0\r\n*0\r\n*0\r\n"
    );

    // Mixed-score fallback still filters members by lex interval.
    let plain = MemKvStore::new();
    let mut ps = default_session();
    let got_mix = run(
      &plain,
      &mut ps,
      "ZADD p:mix 1 b 2 a 3 c\r\n\
       ZLEXCOUNT p:mix [a [b\r\n\
       ZRANGEBYLEX p:mix [a [b\r\n\
       ZREMRANGEBYLEX p:mix [b [c\r\n\
       ZRANGE p:mix 0 -1\r\n",
    )
    .await?;
    assert_eq!(
      got_mix,
      ":3\r\n:2\r\n*2\r\n$1\r\nb\r\n$1\r\na\r\n:2\r\n*1\r\n$1\r\na\r\n"
    );
    assert_bijection(&plain, b"p:mix").await
  })
}

#[test]
fn rank_revrank_withscore_and_xx_resp2_resp3() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = default_session();
    let got = run(
      &store,
      &mut s,
      "ZADD p:r 1 a 2 b 2 c 5 d\r\n\
       ZRANK p:r a\r\nZRANK p:r b\r\nZRANK p:r c\r\nZRANK p:r d\r\n\
       ZRANK p:r missing\r\nZRANK p:missing a\r\n\
       ZRANK p:r c WITHSCORE\r\n\
       ZREVRANK p:r a\r\nZREVRANK p:r c\r\nZREVRANK p:r d\r\n\
       ZREVRANK p:r c WITHSCORE\r\nZREVRANK p:r missing WITHSCORE\r\n\
       ZRANGE p:missing 0 -1 XX\r\nZRANGE p:r 10 20 XX\r\n\
       ZREVRANGE p:missing 0 -1 XX\r\n\
       ZRANGEBYSCORE p:missing -inf +inf XX\r\n\
       ZREVRANGEBYSCORE p:missing +inf -inf XX\r\n\
       ZRANGEBYLEX p:missing - + XX\r\n\
       ZREVRANGEBYLEX p:missing + - XX\r\n",
    )
    .await?;
    let want = concat!(
      ":4\r\n",
      ":0\r\n:1\r\n:2\r\n:3\r\n$-1\r\n$-1\r\n",
      "*2\r\n:2\r\n$1\r\n2\r\n",
      ":3\r\n:1\r\n:0\r\n",
      "*2\r\n:1\r\n$1\r\n2\r\n$-1\r\n",
      "*-1\r\n*0\r\n*-1\r\n*-1\r\n*-1\r\n*-1\r\n*-1\r\n",
    );
    assert_eq!(got, want);

    let mut s3 = session(
      OrgId::new(1),
      1,
      Access {
        prefix: b"p:".to_vec(),
        read: true,
        write: true,
        script: true,
        replica: false,
      },
      RespVersion::Resp3,
    );
    let r3 = run(
      &store,
      &mut s3,
      "ZRANGE p:missing 0 -1 XX\r\nZRANK p:r c WITHSCORE\r\nZREVRANK p:r d WITHSCORE\r\n",
    )
    .await?;
    assert_eq!(r3, "_\r\n*2\r\n:2\r\n,2\r\n*2\r\n:0\r\n,5\r\n");
    Ok(())
  })
}

#[test]
fn zrangestore_self_overwrite_acl_and_remrange_ttl_rollback() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = default_session();
    let deadline = now_ms() + 60_000;
    let setup = format!(
      "ZADD p:src 1 a 2 b 3 c 4 d\r\nSET p:dst old\r\nPEXPIREAT p:dst {deadline}\r\n\
       ZRANGESTORE p:dst p:src 1 2\r\nPTTL p:dst\r\nZRANGE p:dst 0 -1 WITHSCORES\r\n\
       ZRANGESTORE p:dst p:dst 3 2 BYSCORE REV LIMIT 0 1\r\n\
       ZRANGE p:dst 0 -1 WITHSCORES\r\n\
       ZRANGESTORE p:dst p:dst 99 100 BYSCORE\r\nEXISTS p:dst\r\n\
       SET p:str hello\r\nZRANGESTORE p:keep p:str 0 -1\r\n"
    );
    let got = run(&store, &mut s, &setup).await?;
    assert_eq!(
      got,
      concat!(
        ":4\r\n+OK\r\n:1\r\n",
        ":2\r\n:-1\r\n*4\r\n$1\r\nb\r\n$1\r\n2\r\n$1\r\nc\r\n$1\r\n3\r\n",
        ":1\r\n*2\r\n$1\r\nc\r\n$1\r\n3\r\n",
        ":0\r\n:0\r\n",
        "+OK\r\n-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
      )
    );
    assert_bijection(&store, b"p:src").await?;
    assert_bijection(&store, b"p:dst").await?;

    // ACL check: read-only session cannot execute ZRANGESTORE.
    let mut ro = session(
      OrgId::new(1),
      1,
      Access {
        prefix: b"p:".to_vec(),
        read: true,
        write: false,
        script: false,
        replica: false,
      },
      RespVersion::Resp2,
    );
    assert_eq!(
      run(&store, &mut ro, "ZRANGESTORE p:d2 p:src 0 1\r\n").await?,
      "-NOPERM access denied\r\n"
    );
    let mut rep = session(
      OrgId::new(1),
      1,
      Access {
        prefix: b"p:".to_vec(),
        read: true,
        write: true,
        script: false,
        replica: true,
      },
      RespVersion::Resp2,
    );
    assert_eq!(
      run(&store, &mut rep, "ZRANGESTORE p:d2 p:src 0 1\r\n").await?,
      "-READONLY You can't write against a read only replica.\r\n"
    );

    // ZREMRANGE* preserves TTL on partial removal and deletes main key when empty.
    let pexp = format!("PEXPIREAT p:src {deadline}\r\n");
    assert_eq!(run(&store, &mut s, &pexp).await?, ":1\r\n");
    assert_eq!(
      run(&store, &mut s, "ZREMRANGEBYRANK p:src 0 0\r\n").await?,
      ":1\r\n"
    );
    assert!((1..=60_000).contains(&parse_pttl(&run(&store, &mut s, "PTTL p:src\r\n").await?)?));
    assert_eq!(
      run(&store, &mut s, "ZREMRANGEBYSCORE p:src 2 (4\r\n").await?,
      ":2\r\n"
    );
    assert_bijection(&store, b"p:src").await?;
    assert_eq!(
      run(
        &store,
        &mut s,
        "ZREMRANGEBYSCORE p:src -inf +inf\r\nEXISTS p:src\r\n"
      )
      .await?,
      ":1\r\n:0\r\n"
    );

    // Rollback inside Lua leaves both indexes intact.
    let boom = format!("-ERR lua error value: Str({:?})\r\n", b"boom");
    let rb = run(
      &store,
      &mut s,
      "ZADD p:rb 0 a 0 b 0 c\r\n\
       EVAL \"redis.call('ZREMRANGEBYLEX', KEYS[1], '[a', '[b'); error('boom')\" 1 p:rb\r\n\
       ZCARD p:rb\r\nZRANGE p:rb 0 -1\r\n",
    )
    .await?;
    assert_eq!(
      rb,
      format!(":3\r\n{boom}:3\r\n*3\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n")
    );
    assert_bijection(&store, b"p:rb").await
  })
}

#[test]
fn illegal_combinations_and_parse_errors() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = default_session();
    let got = run(
      &store,
      &mut s,
      "ZRANGE p:z 0 -1 BYSCORE BYLEX\r\n\
       ZRANGE p:z - + BYLEX WITHSCORES\r\n\
       ZRANGE p:z 0 -1 LIMIT 0 1\r\n\
       ZRANGE p:z -inf +inf BYSCORE LIMIT 0\r\n\
       ZRANGE p:z -inf +inf BYSCORE LIMIT x 1\r\n\
       ZREVRANGE p:z 0 -1 LIMIT 0 1\r\n\
       ZREVRANGE p:z 0 -1 BYSCORE\r\n\
       ZRANGEBYSCORE p:z -inf +inf REV\r\n\
       ZRANGEBYLEX p:z - + WITHSCORES\r\n\
       ZRANGESTORE p:d p:z 0 -1 WITHSCORES\r\n\
       ZRANGESTORE p:d p:z 0 -1 XX\r\n\
       ZRANGESTORE p:d p:z 0 -1 LIMIT 0 1\r\n\
       ZRANK p:z a WITHSCORES\r\n\
       ZREVRANK p:z a WITHSCORES\r\n\
       ZCOUNT p:z nan 1\r\n\
       ZCOUNT p:z ( 1\r\n\
       ZLEXCOUNT p:z a b\r\n\
       ZREMRANGEBYSCORE p:z abc 1\r\n\
       ZREMRANGEBYLEX p:z a [b\r\n",
    )
    .await?;
    let syn = "-ERR syntax error\r\n";
    let int_err = "-ERR value is not an integer or out of range\r\n";
    let lim_err =
      "-ERR syntax error, LIMIT is only supported in combination with either BYSCORE or BYLEX\r\n";
    let flt_err = "-ERR min or max is not a float\r\n";
    let lex_err = "-ERR min or max not valid string range item\r\n";
    let want = format!(
      "{syn}{syn}{lim_err}{syn}{int_err}{syn}{syn}{syn}{syn}{syn}{syn}{lim_err}{syn}{syn}\
       {flt_err}{flt_err}{lex_err}{flt_err}{lex_err}"
    );
    assert_eq!(got, want);
    Ok(())
  })
}

#[test]
fn large_rank_window_and_cross_page_scan_cost() -> TestResult {
  let stats = Rc::new(TxnStats::default());
  let store = CountingStore::new(Rc::clone(&stats));
  let mut s = default_session();
  MockRuntime::new()?.block_on(async {
    seed_zset(
      &store,
      b"p:big",
      0x5152_5354_5556_5758_6162_6364_6566_0001_u128,
      2000,
    )
    .await?;
    stats.reset();
    let tail = parse_bulks(&run(&store, &mut s, "ZREVRANGE p:big -5 -1\r\n").await?)?;
    assert_eq!(stats.metrics().scan_cnt, 1);
    assert_eq!(
      tail,
      vec!["m000004", "m000003", "m000002", "m000001", "m000000"]
    );

    stats.reset();
    let all = parse_bulks(&run(&store, &mut s, "ZRANGE p:big -inf +inf BYSCORE\r\n").await?)?;
    assert!(stats.metrics().scan_cnt >= 2);
    assert_eq!(all.len(), 2000);
    assert_eq!(all[0], "m000000");
    assert_eq!(all[1999], "m001999");
    Ok(())
  })
}

#[test]
fn replica_replay_zrangestore_and_zremrange_commit_with_checkpoint() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(31);
    let mut rx = Receiver::open(&store, org).await?;
    let snap = vec![
      Action::FullResync(ReplPos::new([b'a'; 40], 100)),
      Action::Snapshot(SnapshotEntry {
        db_id: 0,
        key: b"src".to_vec(),
        expire_at_ms: None,
        value: SnapshotValue::ZSet(vec![
          ZSetItem {
            member: b"a".to_vec(),
            score: 1.0,
          },
          ZSetItem {
            member: b"b".to_vec(),
            score: 2.0,
          },
          ZSetItem {
            member: b"c".to_vec(),
            score: 3.0,
          },
        ]),
      }),
      Action::Streaming,
    ];
    rx.apply(snap, 100).await?;
    rx.apply(
      vec![
        write_act(110, &[b"ZRANGESTORE", b"dst", b"src", b"2", b"3", b"BYSCORE"]),
        write_act(120, &[b"ZREMRANGEBYRANK", b"src", b"0", b"0"]),
      ],
      120,
    )
    .await?;
    let cp = rx.checkpoint().ok_or("checkpoint")?;
    assert_eq!(cp.pos.offset, 120);
    let mut r = session(
      org,
      cp.generation,
      Access {
        prefix: Vec::new(),
        read: true,
        write: true,
        script: false,
        replica: true,
      },
      RespVersion::Resp2,
    );
    let got = run(
      &store,
      &mut r,
      "ZRANGE dst 0 -1 WITHSCORES\r\nZRANGE src 0 -1 WITHSCORES\r\n",
    )
    .await?;
    assert_eq!(
      got,
      "*4\r\n$1\r\nb\r\n$1\r\n2\r\n$1\r\nc\r\n$1\r\n3\r\n*4\r\n$1\r\nb\r\n$1\r\n2\r\n$1\r\nc\r\n$1\r\n3\r\n"
    );
    Ok(())
  })
}
