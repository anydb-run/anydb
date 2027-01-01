use std::{collections::BTreeMap, error::Error, rc::Rc};

use anydb_base::{DatabaseId, OrgId, UserId, now_ms};
use anydb_ddl::{VALKEY_SPACE_IDENTITY, ValkeyDbHead, valkey_gen_range, valkey_meta_key};
use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::{KeyRange, KvBatch, KvStore, WriteCond, WriteItem, WriteOp, push_unique_fence};
use anydb_valkey_engine::{
  Access, Meter, Session,
  replica::{GenerationTracker, Receiver, ReclaimCfg, reclaim_generation},
};
use anydb_valkey_lua::ScriptStore;
use anydb_valkey_repl::{
  ReplPos, ReplicaAction as Action, ReplicaApply, ReplicaWrite, SnapshotEntry, SnapshotValue,
  ZSetItem,
};
use hio::MockRuntime;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;
use ihash::fnv1a64;

#[path = "support/fault_kv.rs"]
mod fault_kv;
#[path = "hash_storage/support.rs"]
mod support;

use fault_kv::FaultKv;
use support::{CountingStore, TxnStats};

type TestResult = Result<(), Box<dyn Error>>;
const HEADER_BYTES: u64 = 33;
const TAG_ZSET: u8 = 4;
const ZSET_MEMBER_TAG: u8 = b'z';
const ZSET_SCORE_TAG: u8 = b'Z';
const SIGN_BIT: u64 = 1_u64 << 63;

fn session(org: OrgId, generation: u64, replica: bool) -> Session {
  Session {
    org,
    resource: DatabaseId::new(1),
    user: UserId::new(if replica { 2 } else { 1 }),
    generation,
    db: 0,
    access: Access {
      prefix: if replica { Vec::new() } else { b"p:".to_vec() },
      read: true,
      write: true,
      script: !replica,
      replica,
    },
    scripts: ScriptStore::new(),
    version: Default::default(),
  }
}

fn default_session() -> Session {
  session(OrgId::new(1), 1, false)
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

fn resp_req<I: IntoIterator<Item = S>, S: AsRef<str>>(items: I) -> String {
  let items: Vec<_> = items.into_iter().collect();
  let mut out = format!("*{}\r\n", items.len());
  for item in &items {
    out.push_str(&format!(
      "${}\r\n{}\r\n",
      item.as_ref().len(),
      item.as_ref()
    ));
  }
  out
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

fn score_key_raw(main_key: &[u8], instance: u128, ord: [u8; 8], member: &[u8]) -> Vec<u8> {
  let mut suffix = Vec::with_capacity(8 + member.len());
  suffix.extend_from_slice(&ord);
  suffix.extend_from_slice(member);
  subkey(main_key, ZSET_SCORE_TAG, instance, &suffix)
}

fn score_subkey(main_key: &[u8], instance: u128, score: f64, member: &[u8]) -> Vec<u8> {
  score_key_raw(main_key, instance, ord_be(score), member)
}

async fn raw_put<K: KvStore>(store: &K, key: Vec<u8>, value: Vec<u8>) -> TestResult {
  let fence = store.shard_fence(&key)?;
  let item = WriteItem {
    key,
    op: WriteOp::Put(value),
    cond: WriteCond::None,
  };
  store.write_batch(&[fence], &[item], None).await?;
  TestResult::Ok(())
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
  raw_put(store, mk, zset_head(0, inst, n as u64)).await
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

async fn assert_bijection<K: KvStore>(store: &K, raw_key: &[u8]) -> TestResult {
  let mk = meta_key(raw_key);
  let Some(head_raw) = store.get(&mk, None, None).await? else {
    return TestResult::Ok(());
  };
  assert_eq!(
    (head_raw.len(), head_raw[8]),
    (HEADER_BYTES as usize, TAG_ZSET)
  );
  let inst = u128::from_le_bytes(head_raw[9..25].try_into()?);
  let len = u64::from_le_bytes(head_raw[25..33].try_into()?);
  let mp = subkey(&mk, ZSET_MEMBER_TAG, inst, &[]);
  let sp = subkey(&mk, ZSET_SCORE_TAG, inst, &[]);
  let m_pairs = scan_all(store, mp.clone(), after_key(&mp)).await?;
  let s_pairs = scan_all(store, sp.clone(), after_key(&sp)).await?;
  assert_eq!((m_pairs.len() as u64, s_pairs.len() as u64), (len, len));
  let mut want = Vec::with_capacity(m_pairs.len());
  for (m_key, m_val) in m_pairs {
    let score = norm(f64::from_le_bytes(m_val.as_slice().try_into()?));
    assert!(!score.is_nan());
    want.push(score_subkey(&mk, inst, score, &m_key[mp.len()..]));
  }
  want.sort();
  assert_eq!(
    s_pairs.into_iter().map(|(k, _)| k).collect::<Vec<_>>(),
    want
  );
  TestResult::Ok(())
}

async fn gen_keys<K: KvStore>(
  store: &K,
  org: OrgId,
  generation: u64,
) -> Result<usize, Box<dyn Error>> {
  let (start, end) = valkey_gen_range(org.get(), generation);
  Ok(
    store
      .scan(&KeyRange::forward(start, end, 1024), None, None)
      .await?
      .len(),
  )
}

fn write_act(offset: u64, cmd: &[&[u8]]) -> Action {
  Action::Write(ReplicaWrite {
    offset: Some(offset),
    arg_li: cmd.iter().map(|x| x.to_vec()).collect(),
  })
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

fn next_rand(state: &mut u64) -> u64 {
  let mut x = *state;
  x ^= x << 13;
  x ^= x >> 7;
  x ^= x << 17;
  *state = x;
  x
}

#[test]
fn zset_point_and_head_tail_range_cost_at_100k_members() -> TestResult {
  let stats = Rc::new(TxnStats::default());
  let store = CountingStore::new(Rc::clone(&stats));
  let mut s = default_session();
  MockRuntime::new()?.block_on(async {
    seed_zset(
      &store,
      b"p:huge",
      0x2030_4050_6070_8090_a0b0_c0d0_e0f0_0001_u128,
      100_000,
    )
    .await?;
    for (cmd, want, exp) in [
      (
        "ZCARD p:huge\r\n",
        ":100000\r\n",
        (0, 1, 0, 0, HEADER_BYTES),
      ),
      (
        "ZSCORE p:huge m054321\r\n",
        "$5\r\n54321\r\n",
        (0, 2, 0, 0, HEADER_BYTES + 8),
      ),
      (
        "ZSCORE p:huge missing\r\n",
        "$-1\r\n",
        (0, 2, 0, 0, HEADER_BYTES),
      ),
    ] {
      stats.reset();
      assert_eq!(run(&store, &mut s, cmd).await?, want);
      let m = stats.metrics();
      assert_eq!(
        (m.scan_cnt, m.get_cnt, m.put_cnt, m.delete_cnt, m.read_byte),
        exp,
        "{cmd}"
      );
    }
    let head: Vec<String> = (0..10).map(|i| format!("m{i:06}")).collect();
    let tail: Vec<String> = (99_990..100_000).map(|i| format!("m{i:06}")).collect();
    let rev_head: Vec<String> = tail.iter().rev().cloned().collect();
    let rev_tail: Vec<String> = head.iter().rev().cloned().collect();
    for (cmd, want) in [
      ("ZRANGE p:huge 0 9\r\n", head),
      ("ZRANGE p:huge -10 -1\r\n", tail),
      ("ZRANGE p:huge 0 9 REV\r\n", rev_head),
      ("ZRANGE p:huge -10 -1 REV\r\n", rev_tail),
    ] {
      stats.reset();
      let reply = run(&store, &mut s, cmd).await?;
      assert_eq!(
        (stats.metrics().scan_cnt, stats.metrics().get_cnt),
        (1, 1),
        "{cmd}"
      );
      assert_eq!(parse_bulks(&reply)?, want, "{cmd}");
    }
    for (cmd, want, exp) in [
      ("ZADD p:huge 42.5 extra\r\n", ":1\r\n", (0, 2, 3, 0)),
      ("ZADD p:huge 99 extra\r\n", ":0\r\n", (0, 2, 2, 1)),
      ("ZADD p:huge 99 extra\r\n", ":0\r\n", (0, 2, 0, 0)),
      ("ZREM p:huge extra\r\n", ":1\r\n", (0, 2, 1, 2)),
    ] {
      stats.reset();
      assert_eq!(run(&store, &mut s, cmd).await?, want);
      let m = stats.metrics();
      assert_eq!(
        (m.scan_cnt, m.get_cnt, m.put_cnt, m.delete_cnt),
        exp,
        "{cmd}"
      );
    }
    assert_eq!(
      run(&store, &mut s, "ZCARD p:huge\r\n").await?,
      ":100000\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn zset_score_encoding_prefix_overlap_paging_and_cross_page_scan() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = default_session();
    let got = run(
      &store,
      &mut s,
      "ZADD p:ord +inf p_inf -inf n_inf -1e308 n_big 1e308 p_big \
       -0.0 z_b 0.0 z_a -1.5 n_mid 1.5 p_mid -1e-300 n_tiny 1e-300 p_tiny\r\n\
       ZRANGE p:ord 0 -1\r\nZRANGE p:ord 0 -1 REV\r\n\
       ZADD p:ord CH -0.0 z_a\r\nZSCORE p:ord z_b\r\n\
       ZADD p:ord nan bad\r\nZADD p:ord INCR -inf p_inf\r\n\
       ZRANGE p:ord 5 2\r\nZRANGE p:missing 0 -1\r\n",
    )
    .await?;
    let asc = [
      "n_inf", "n_big", "n_mid", "n_tiny", "z_a", "z_b", "p_tiny", "p_mid", "p_big", "p_inf",
    ];
    let mut want = String::from(":10\r\n*10\r\n");
    for m in asc {
      want.push_str(&format!("${}\r\n{m}\r\n", m.len()));
    }
    want.push_str("*10\r\n");
    for m in asc.iter().rev() {
      want.push_str(&format!("${}\r\n{m}\r\n", m.len()));
    }
    want.push_str(
      ":0\r\n$1\r\n0\r\n-ERR value is not a valid float\r\n\
       -ERR resulting score is not a number (NaN)\r\n*0\r\n*0\r\n",
    );
    assert_eq!(got, want);
    assert_bijection(&store, b"p:ord").await?;

    // Same-score prefix-overlapping members (incl. +inf and trailing 0xFF) under 1-entry pages.
    let stats = Rc::new(TxnStats::default());
    let paged = CountingStore::yielding(Rc::clone(&stats)).with_scan_max_byte(128);
    let mut ps = default_session();
    let ordered: [&[u8]; 7] = [b"", b"a", b"a\0", b"a\xff", b"a\xff\0", b"\xff", b"\xff\0"];
    let add = resp_bytes(&[
      b"ZADD", b"p:pref", b"1", b"a\xff\0", b"1", b"a", b"inf", b"\xff\0", b"1", b"", b"1", b"a\0",
      b"inf", b"\xff", b"1", b"a\xff",
    ]);
    assert_eq!(run_bytes(&paged, &mut ps, &add).await?, b":7\r\n");
    stats.reset();
    let got_asc = run_bytes(&paged, &mut ps, b"ZRANGE p:pref 0 -1\r\n").await?;
    assert!(stats.metrics().scan_cnt >= 7, "{:?}", stats.metrics());
    assert_eq!(got_asc, resp_bytes(&ordered));
    stats.reset();
    let mut rev = ordered;
    rev.reverse();
    let got_rev = run_bytes(&paged, &mut ps, b"ZRANGE p:pref 0 -1 REV\r\n").await?;
    assert!(stats.metrics().scan_cnt >= 7, "{:?}", stats.metrics());
    assert_eq!(got_rev, resp_bytes(&rev));
    assert_bijection(&paged, b"p:pref").await?;

    // Cross-page scan exceeding ZRANGE_PAGE_LIMIT (1024).
    let big_stats = Rc::new(TxnStats::default());
    let big = CountingStore::new(Rc::clone(&big_stats));
    let mut bs = default_session();
    seed_zset(
      &big,
      b"p:big",
      0xaaaa_bbbb_cccc_dddd_eeee_ffff_0000_1111_u128,
      1050,
    )
    .await?;
    big_stats.reset();
    let all = parse_bulks(&run(&big, &mut bs, "ZRANGE p:big 0 -1\r\n").await?)?;
    assert!(big_stats.metrics().scan_cnt >= 2);
    assert_eq!(
      all,
      (0..1050).map(|i| format!("m{i:06}")).collect::<Vec<_>>()
    );
    TestResult::Ok(())
  })
}

#[test]
fn zadd_options_duplicates_errors_and_zrem_ttl_delete() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = default_session();
    let got = run(
      &store,
      &mut s,
      "ZADD p:o XX 1 a 2 b\r\nEXISTS p:o\r\n\
       ZADD p:o NX 1 a 2 a\r\nZSCORE p:o a\r\n\
       ZADD p:o CH 1 d 2 d\r\nZSCORE p:o d\r\n\
       ZADD p:o 1 e 2 e\r\nZADD p:o CH 2 e 1 e\r\nZSCORE p:o e\r\n\
       ZADD p:o GT 1 e 5 e\r\nZADD p:o CH GT 5 e 6 e\r\n\
       ZADD p:o LT 10 e 3 e\r\nZADD p:o CH LT 3 e 2 e\r\n\
       ZADD p:o XX 9 e 9 missing\r\n\
       ZADD p:o INCR 3 new_i\r\nZADD p:o INCR 2 new_i\r\n\
       ZADD p:o NX INCR 1 a\r\nZADD p:o XX INCR 1 nope\r\n\
       ZADD p:o GT INCR -1 a\r\nZADD p:o LT INCR 1 a\r\n\
       ZADD p:o NX XX 1 a\r\nZADD p:o GT LT 1 a\r\n\
       ZADD p:o NX GT 1 a\r\nZADD p:o NX LT 1 a\r\n\
       ZADD p:o INCR 1 a 2 b\r\n",
    )
    .await?;
    let syn = "-ERR syntax error\r\n";
    let want = format!(
      ":0\r\n:0\r\n:1\r\n$1\r\n1\r\n:2\r\n$1\r\n2\r\n:1\r\n:1\r\n$1\r\n1\r\n\
       :0\r\n:1\r\n:0\r\n:1\r\n:0\r\n$1\r\n3\r\n$1\r\n5\r\n\
       $-1\r\n$-1\r\n$-1\r\n$-1\r\n{syn}{syn}{syn}{syn}{syn}"
    );
    assert_eq!(got, want);
    assert_bijection(&store, b"p:o").await?;

    let deadline = now_ms() + 60_000;
    let pexp = format!("PEXPIREAT p:o {deadline}\r\n");
    assert_eq!(run(&store, &mut s, &pexp).await?, ":1\r\n");
    assert_eq!(run(&store, &mut s, "ZREM p:o d e\r\n").await?, ":2\r\n");
    assert!((1..=60_000).contains(&parse_pttl(&run(&store, &mut s, "PTTL p:o\r\n").await?)?));
    assert_eq!(
      run(&store, &mut s, "ZREM p:o a new_i\r\nEXISTS p:o\r\n").await?,
      ":2\r\n:0\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn zset_random_10k_ops_match_oracle_with_zero_dangling_entries() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = default_session();
    let mut oracle = BTreeMap::new();
    let mut rng = 0x9e37_79b9_7f4a_7c15_u64;
    let pool = [
      ("-inf", f64::NEG_INFINITY),
      ("-10", -10.0),
      ("-0", 0.0),
      ("0", 0.0),
      ("0.5", 0.5),
      ("1", 1.0),
      ("10", 10.0),
      ("inf", f64::INFINITY),
    ];
    for step in 0..10_000_usize {
      let member = format!("k{:02}", next_rand(&mut rng) % 48);
      if next_rand(&mut rng) % 10 < 7 {
        let (s_str, score) = pool[(next_rand(&mut rng) as usize) % pool.len()];
        let req = resp_req(["ZADD", "p:fuzz", s_str, member.as_str()]);
        let add = i32::from(oracle.insert(member, score).is_none());
        assert_eq!(run(&store, &mut s, &req).await?, format!(":{add}\r\n"));
      } else {
        let req = resp_req(["ZREM", "p:fuzz", member.as_str()]);
        let rem = i32::from(oracle.remove(&member).is_some());
        assert_eq!(run(&store, &mut s, &req).await?, format!(":{rem}\r\n"));
      }
      if step % 1_000 == 999 {
        assert_eq!(
          run(&store, &mut s, "ZCARD p:fuzz\r\n").await?,
          format!(":{}\r\n", oracle.len())
        );
        let mut order: Vec<_> = oracle.iter().map(|(m, &sc)| (m, sc)).collect();
        order.sort_by(|a, b| a.1.total_cmp(&b.1).then_with(|| a.0.cmp(b.0)));
        let want: Vec<_> = order.iter().map(|(m, _)| (*m).clone()).collect();
        let rev_want: Vec<_> = want.iter().rev().cloned().collect();
        let got = parse_bulks(&run(&store, &mut s, "ZRANGE p:fuzz 0 -1\r\n").await?)?;
        let rev = parse_bulks(&run(&store, &mut s, "ZRANGE p:fuzz 0 -1 REV\r\n").await?)?;
        assert_eq!((got, rev), (want, rev_want), "step={step}");
        assert_bijection(&store, b"p:fuzz").await?;
      }
    }
    assert_bijection(&store, b"p:fuzz").await
  })
}

#[test]
fn zset_isolation_rollback_and_corruption_detection() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = default_session();
    let r = run(
      &store,
      &mut s,
      "ZADD p:i 1 a 2 b\r\nSET p:i str\r\nDEL p:i\r\nZADD p:i 3 c\r\n\
       ZSCORE p:i a\r\nZSCORE p:i c\r\nZCARD p:i\r\nZRANGE p:i 0 -1\r\n",
    )
    .await?;
    assert_eq!(r, ":2\r\n+OK\r\n:1\r\n:1\r\n$-1\r\n$1\r\n3\r\n:1\r\n*1\r\n$1\r\nc\r\n");

    let k = meta_key(b"p:raw");
    let old_inst = 0x1111_2222_3333_4444_5555_6666_7777_8888_u128;
    raw_put(&store, k.clone(), zset_head(1, old_inst, 1)).await?;
    raw_put(&store, subkey(&k, ZSET_MEMBER_TAG, old_inst, b"stale"), 1.0_f64.to_le_bytes().to_vec()).await?;
    raw_put(&store, score_subkey(&k, old_inst, 1.0, b"stale"), Vec::new()).await?;
    let r = run(&store, &mut s, "ZADD p:raw 2 fresh\r\nZSCORE p:raw stale\r\nZCARD p:raw\r\n").await?;
    assert_eq!(r, ":1\r\n$-1\r\n:1\r\n");
    assert_bijection(&store, b"p:raw").await?;

    let boom = format!("-ERR lua error value: Str({:?})\r\n", b"boom");
    let r = run(
      &store,
      &mut s,
      "ZADD p:rb 1 a 2 b\r\nEVAL \"redis.call('ZADD', KEYS[1], 9, 'a', 3, 'c'); \
       redis.call('ZREM', KEYS[1], 'b'); error('boom')\" 1 p:rb\r\n\
       ZCARD p:rb\r\nZRANGE p:rb 0 -1 WITHSCORES\r\n",
    )
    .await?;
    assert_eq!(r, format!(":2\r\n{boom}:2\r\n*4\r\n$1\r\na\r\n$1\r\n1\r\n$1\r\nb\r\n$1\r\n2\r\n"));
    assert_bijection(&store, b"p:rb").await?;

    let r = run(
      &store,
      &mut s,
      "ZADD p:same 1 a\r\nEVAL \"redis.call('DEL', KEYS[1]); redis.call('ZADD', KEYS[1], 4, 'z'); \
       return redis.call('ZRANGE', KEYS[1], 0, -1)\" 1 p:same\r\nZSCORE p:same a\r\nZCARD p:same\r\n",
    )
    .await?;
    assert_eq!(r, ":1\r\n*1\r\n$1\r\nz\r\n$-1\r\n:1\r\n");

    // Non-canonical NEG_ZERO_ORD, NaN score subkey, and head.len mismatch must fail closed.
    for (name, bad_ord, len) in [
      (b"p:nz".as_slice(), (!SIGN_BIT).to_be_bytes(), 1_u64),
      (
        b"p:nan".as_slice(),
        (f64::NAN.to_bits() ^ SIGN_BIT).to_be_bytes(),
        1_u64,
      ),
      (b"p:cnt".as_slice(), ord_be(1.0), 2_u64),
    ] {
      let bk = meta_key(name);
      let inst = 0x3333_4444_5555_6666_7777_8888_9999_0000_u128;
      raw_put(&store, bk.clone(), zset_head(0, inst, len)).await?;
      raw_put(&store, score_key_raw(&bk, inst, bad_ord, b"x"), Vec::new()).await?;
      let q = format!("ZRANGE {} 0 -1\r\n", str::from_utf8(name)?);
      assert_eq!(run(&store, &mut s, &q).await?, "-ERR storage error\r\n", "{q}");
    }
    TestResult::Ok(())
  })
}

#[test]
fn fault_injection_commit_uncertainty_never_publishes_half_index() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = FaultKv::new();
    let fail_commit = store.fail_commit();
    assert!(store.gate().get());
    let mut s = default_session();
    assert_eq!(run(&store, &mut s, "ZADD p:f 1 a 2 b\r\n").await?, ":2\r\n");
    fail_commit.set(true);
    assert_eq!(
      run(&store, &mut s, "ZADD p:f 9 a 3 c\r\n").await?,
      "-ERR storage error\r\n"
    );
    let reply = run(
      &store,
      &mut s,
      "ZCARD p:f\r\nZRANGE p:f 0 -1 WITHSCORES\r\n",
    )
    .await?;
    assert!(
      reply == ":2\r\n*4\r\n$1\r\na\r\n$1\r\n1\r\n$1\r\nb\r\n$1\r\n2\r\n"
        || reply
          == ":3\r\n*6\r\n$1\r\nb\r\n$1\r\n2\r\n$1\r\nc\r\n$1\r\n3\r\n$1\r\na\r\n$1\r\n9\r\n",
      "partial state: {reply:?}"
    );
    assert_bijection(&store, b"p:f").await?;

    assert_eq!(
      run(&store, &mut s, "ZADD p:fe 1 a 2 b\r\n").await?,
      ":2\r\n"
    );
    fail_commit.set(true);
    assert_eq!(
      run(&store, &mut s, "ZREM p:fe a b\r\n").await?,
      "-ERR storage error\r\n"
    );
    let r = run(&store, &mut s, "EXISTS p:fe\r\nZCARD p:fe\r\n").await?;
    assert!(
      r == ":1\r\n:2\r\n" || r == ":0\r\n:0\r\n",
      "partial zrem: {r:?}"
    );
    assert_bijection(&store, b"p:fe").await
  })
}

#[test]
fn snapshot_nan_incremental_and_reclaim_generation_isolate_zsets() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let z = |m: &[u8], score: f64| ZSetItem {
      member: m.to_vec(),
      score,
    };
    let snap = |tag: u8, off: u64, key: &[u8], value: SnapshotValue| {
      vec![
        Action::FullResync(ReplPos::new([tag; 40], off)),
        Action::Snapshot(SnapshotEntry {
          db_id: 0,
          key: key.to_vec(),
          expire_at_ms: None,
          value,
        }),
        Action::Streaming,
      ]
    };
    let bad_store = MemKvStore::new();
    let mut bad_rx = Receiver::open(&bad_store, OrgId::new(20)).await?;
    let bad_val = SnapshotValue::ZSet(vec![z(b"ok", 1.0), z(b"bad", f64::NAN)]);
    let res = bad_rx.apply(snap(b'x', 100, b"zs", bad_val), 100).await;
    assert!(res.is_err());
    assert_eq!(gen_keys(&bad_store, OrgId::new(20), 1).await?, 0);

    let snap_store = MemKvStore::new();
    let org = OrgId::new(21);
    let mut rx = Receiver::open(&snap_store, org).await?;
    let v = SnapshotValue::ZSet(vec![z(b"b", -0.0), z(b"a", 0.0), z(b"b", 2.0)]);
    rx.apply(snap(b'a', 100, b"zs", v), 100).await?;
    let mut r1 = session(org, rx.checkpoint().ok_or("cp")?.generation, true);
    let q = "ZRANGE zs 0 -1 WITHSCORES\r\nZCARD zs\r\nZSCORE zs b\r\n";
    let snap_reply = run(&snap_store, &mut r1, q).await?;

    let inc_store = MemKvStore::new();
    let org = OrgId::new(22);
    let mut rx = Receiver::open(&inc_store, org).await?;
    let seed = SnapshotValue::String(b"x".to_vec());
    rx.apply(snap(b'b', 100, b"seed", seed), 100).await?;
    let mut r2 = session(org, rx.checkpoint().ok_or("cp")?.generation, true);
    rx.apply(
      vec![
        write_act(110, &[b"ZADD", b"zs", b"-0.0", b"b", b"0.0", b"a"]),
        write_act(120, &[b"ZADD", b"zs", b"2", b"b"]),
      ],
      120,
    )
    .await?;
    let inc_reply = run(&inc_store, &mut r2, q).await?;
    assert_eq!(snap_reply, inc_reply);
    assert_eq!(
      inc_reply,
      "*4\r\n$1\r\na\r\n$1\r\n0\r\n$1\r\nb\r\n$1\r\n2\r\n:2\r\n$1\r\n2\r\n"
    );

    let rc_store = MemKvStore::new();
    let org = OrgId::new(23);
    let tracker = GenerationTracker::new();
    let mut old = Receiver::open_for(&rc_store, org, 1, "a:6379").await?;
    let old_v = SnapshotValue::ZSet(vec![z(b"a", 1.0), z(b"b", 2.0)]);
    old.apply(snap(b'1', 100, b"zs", old_v), 100).await?;
    old
      .apply(
        vec![
          write_act(110, &[b"DEL", b"zs"]),
          write_act(120, &[b"ZADD", b"zs", b"3", b"c"]),
        ],
        120,
      )
      .await?;
    let retired = old.checkpoint().ok_or("retired cp")?;
    let mut cur = Receiver::open_for(&rc_store, org, 1, "a:6379").await?;
    let cur_v = SnapshotValue::ZSet(vec![z(b"d", 4.0)]);
    cur.apply(snap(b'2', 200, b"zs", cur_v), 200).await?;
    let visible = cur.checkpoint().ok_or("visible cp")?;
    assert_eq!(gen_keys(&rc_store, org, retired.generation).await?, 7);
    assert_eq!(gen_keys(&rc_store, org, visible.generation).await?, 3);
    let out = reclaim_generation(
      &rc_store,
      org,
      retired.generation,
      &tracker,
      ReclaimCfg::default(),
    )
    .await?;
    assert!(out.is_done(), "{out:?}");
    assert_eq!(gen_keys(&rc_store, org, retired.generation).await?, 0);
    let mut r3 = session(org, visible.generation, true);
    let got = run(
      &rc_store,
      &mut r3,
      "ZRANGE zs 0 -1 WITHSCORES\r\nZCARD zs\r\n",
    )
    .await?;
    assert_eq!(got, "*2\r\n$1\r\nd\r\n$1\r\n4\r\n:1\r\n");
    TestResult::Ok(())
  })
}
