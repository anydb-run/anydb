use std::{error::Error, rc::Rc};

use anydb_base::{DatabaseId, OrgId, UserId, now_ms};
use anydb_ddl::{VALKEY_SPACE_IDENTITY, ValkeyDbHead, valkey_gen_range, valkey_meta_key};
use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::{KeyRange, KvStore, WriteCond, WriteItem, WriteOp, push_unique_fence};
use anydb_valkey_engine::{
  Access, Meter, Session,
  replica::{GenerationTracker, Receiver, ReclaimCfg, reclaim_generation},
};
use anydb_valkey_lua::ScriptStore;
use anydb_valkey_repl::{
  ReplPos, ReplicaAction as Action, ReplicaApply, ReplicaWrite, SnapshotEntry, SnapshotValue,
};
use hio::MockRuntime;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;
use ihash::fnv1a64;

#[path = "hash_storage/support.rs"]
mod support;

#[path = "support/fault_kv.rs"]
mod fault_kv;

use fault_kv::FaultKv;
use support::{CountingStore, TxnStats};

type TestResult = Result<(), Box<dyn Error>>;

const HEADER_BYTES: u64 = 34;
const TAG_SET: u8 = 3;
const SET_SUBKEY_TAG: u8 = b'S';

fn session() -> Session {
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

async fn run_bytes<K: KvStore>(
  store: &K,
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

async fn run<K: KvStore>(
  store: &K,
  session: &mut Session,
  raw: &str,
) -> Result<String, Box<dyn Error>> {
  let bytes = run_bytes(store, session, raw.as_bytes()).await?;
  Ok(String::from_utf8(bytes)?)
}

fn resp_request<I, S>(items: I) -> String
where
  I: IntoIterator<Item = S>,
  S: AsRef<str>,
{
  let items = items.into_iter().collect::<Vec<_>>();
  let mut out = format!("*{}\r\n", items.len());
  for item in &items {
    let item = item.as_ref();
    out.push_str(&format!("${}\r\n{item}\r\n", item.len()));
  }
  out
}

fn resp_request_bytes(items: &[&[u8]]) -> Vec<u8> {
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

fn set_head_value(expiry: u64, instance: u128, len: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(HEADER_BYTES as usize);
  out.extend_from_slice(&expiry.to_le_bytes());
  out.extend_from_slice(&[TAG_SET, 0]);
  out.extend_from_slice(&instance.to_le_bytes());
  out.extend_from_slice(&len.to_le_bytes());
  out
}

fn set_subkey(main_key: &[u8], instance: u128, member: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(main_key.len() + 1 + 16 + member.len());
  out.extend_from_slice(main_key);
  out.push(SET_SUBKEY_TAG);
  out.extend_from_slice(&instance.to_le_bytes());
  out.extend_from_slice(member);
  out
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

async fn seed_set_raw<K: KvStore>(
  store: &K,
  raw_key: &[u8],
  instance: u128,
  members: usize,
) -> TestResult {
  let main_key = meta_key(raw_key);
  let mut start = 0_usize;
  while start < members {
    let end = (start + 1000).min(members);
    let mut fences = Vec::new();
    let mut items = Vec::with_capacity(end - start);
    for idx in start..end {
      let member = format!("m{idx:06}");
      let subkey = set_subkey(&main_key, instance, member.as_bytes());
      push_unique_fence(store, &mut fences, &subkey)?;
      items.push(WriteItem {
        key: subkey,
        op: WriteOp::Put(Vec::new()),
        cond: WriteCond::None,
      });
    }
    store.write_batch(&fences, &items, None).await?;
    start = end;
  }
  raw_put(store, main_key, set_head_value(0, instance, members as u64)).await?;
  TestResult::Ok(())
}

async fn generation_data_keys<K: KvStore>(
  store: &K,
  org: OrgId,
  generation: u64,
) -> Result<Vec<Vec<u8>>, Box<dyn Error>> {
  let (start, end) = valkey_gen_range(org.get(), generation);
  let pair_li = store
    .scan(&KeyRange::forward(start, end, 1024), None, None)
    .await?;
  Ok(pair_li.into_iter().map(|pair| pair.key).collect())
}

fn write(offset: u64, cmd: &[&[u8]]) -> Action {
  Action::Write(ReplicaWrite {
    offset: Some(offset),
    arg_li: cmd.iter().map(|x| x.to_vec()).collect(),
  })
}

fn parse_pttl(reply: &str) -> Result<i64, Box<dyn Error>> {
  reply
    .strip_prefix(':')
    .and_then(|v| v.strip_suffix("\r\n"))
    .and_then(|v| v.parse::<i64>().ok())
    .ok_or_else(|| format!("invalid pttl reply: {reply:?}").into())
}

#[test]
fn set_point_cost_is_constant_at_100k_members() -> TestResult {
  let stats = Rc::new(TxnStats::default());
  let store = CountingStore::new(Rc::clone(&stats));
  let mut s = session();
  MockRuntime::new()?.block_on(async {
    let instance = 0x1020_3040_5060_7080_90a0_b0c0_d0e0_f001_u128;
    seed_set_raw(&store, b"p:huge", instance, 100_000).await?;

    stats.reset();
    assert_eq!(
      run(&store, &mut s, "SCARD p:huge\r\n").await?,
      ":100000\r\n"
    );
    let scard = stats.metrics();
    assert_eq!(scard.scan_cnt, 0);
    assert_eq!(scard.get_cnt, 1);
    assert_eq!(scard.put_cnt, 0);
    assert_eq!(scard.read_byte, HEADER_BYTES);
    assert_eq!(scard.write_byte, 0);

    stats.reset();
    assert_eq!(
      run(&store, &mut s, "SISMEMBER p:huge m054321\r\n").await?,
      ":1\r\n"
    );
    let hit = stats.metrics();
    assert_eq!(hit.scan_cnt, 0);
    assert_eq!(hit.get_cnt, 2);
    assert_eq!(hit.put_cnt, 0);
    assert_eq!(hit.read_byte, HEADER_BYTES);
    assert_eq!(hit.write_byte, 0);

    stats.reset();
    assert_eq!(
      run(&store, &mut s, "SISMEMBER p:huge missing\r\n").await?,
      ":0\r\n"
    );
    assert_eq!(stats.metrics(), hit);

    stats.reset();
    assert_eq!(
      run(&store, &mut s, "SADD p:huge m000001 m000001 m000001\r\n").await?,
      ":0\r\n"
    );
    let sadd_dup = stats.metrics();
    assert_eq!(sadd_dup.scan_cnt, 0);
    assert_eq!(sadd_dup.get_cnt, 2);
    assert_eq!(sadd_dup.put_cnt, 0);
    assert_eq!(sadd_dup.delete_cnt, 0);

    stats.reset();
    assert_eq!(
      run(&store, &mut s, "SADD p:huge extra\r\n").await?,
      ":1\r\n"
    );
    let sadd_new = stats.metrics();
    assert_eq!(sadd_new.scan_cnt, 0);
    assert_eq!(sadd_new.get_cnt, 2);
    assert_eq!(sadd_new.put_cnt, 2);
    assert_eq!(sadd_new.delete_cnt, 0);
    assert_eq!(sadd_new.read_byte, HEADER_BYTES);
    assert_eq!(sadd_new.write_byte, HEADER_BYTES);

    stats.reset();
    assert_eq!(
      run(&store, &mut s, "SREM p:huge extra extra\r\n").await?,
      ":1\r\n"
    );
    let srem_hit = stats.metrics();
    assert_eq!(srem_hit.scan_cnt, 0);
    assert_eq!(srem_hit.get_cnt, 2);
    assert_eq!(srem_hit.put_cnt, 1);
    assert_eq!(srem_hit.delete_cnt, 1);

    stats.reset();
    assert_eq!(
      run(&store, &mut s, "SREM p:huge extra\r\n").await?,
      ":0\r\n"
    );
    let srem_miss = stats.metrics();
    assert_eq!(srem_miss.scan_cnt, 0);
    assert_eq!(srem_miss.get_cnt, 2);
    assert_eq!(srem_miss.put_cnt, 0);
    assert_eq!(srem_miss.delete_cnt, 0);
    assert_eq!(
      run(&store, &mut s, "SCARD p:huge\r\n").await?,
      ":100000\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn set_handles_duplicates_binary_members_ttl_and_rollback() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session();

    let m_empty = b"".as_slice();
    let m_nul = b"a\0b".as_slice();
    let m_nul_prefix = b"a\0".as_slice();
    let m_raw = b"\xff\xfe\r\n".as_slice();

    let add = resp_request_bytes(&[
      b"SADD",
      b"p:bin",
      m_empty,
      m_nul,
      m_nul_prefix,
      m_raw,
      m_nul,
      m_empty,
    ]);
    assert_eq!(run_bytes(&store, &mut s, &add).await?, b":4\r\n");
    assert_eq!(run(&store, &mut s, "SCARD p:bin\r\n").await?, ":4\r\n");
    assert_eq!(
      run_bytes(&store, &mut s, b"SMEMBERS p:bin\r\n").await?,
      b"*4\r\n$0\r\n\r\n$2\r\na\0\r\n$3\r\na\0b\r\n$4\r\n\xff\xfe\r\n\r\n"
    );
    for member in [m_empty, m_nul, m_nul_prefix, m_raw] {
      let cmd = resp_request_bytes(&[b"SISMEMBER", b"p:bin", member]);
      assert_eq!(run_bytes(&store, &mut s, &cmd).await?, b":1\r\n");
    }
    let rem = resp_request_bytes(&[b"SREM", b"p:bin", m_empty, m_empty, m_nul, b"missing"]);
    assert_eq!(run_bytes(&store, &mut s, &rem).await?, b":2\r\n");
    assert_eq!(run(&store, &mut s, "SCARD p:bin\r\n").await?, ":2\r\n");
    let check_empty = resp_request_bytes(&[b"SISMEMBER", b"p:bin", m_empty]);
    assert_eq!(run_bytes(&store, &mut s, &check_empty).await?, b":0\r\n");

    let deadline = now_ms() + 60_000;
    assert_eq!(
      run(&store, &mut s, &format!("PEXPIREAT p:bin {deadline}\r\n")).await?,
      ":1\r\n"
    );
    assert_eq!(run(&store, &mut s, "SADD p:bin c c\r\n").await?, ":1\r\n");
    let ttl_after_add = parse_pttl(&run(&store, &mut s, "PTTL p:bin\r\n").await?)?;
    assert!((1..=60_000).contains(&ttl_after_add));
    assert_eq!(run(&store, &mut s, "SREM p:bin c\r\n").await?, ":1\r\n");
    let ttl_after_rem = parse_pttl(&run(&store, &mut s, "PTTL p:bin\r\n").await?)?;
    assert!((1..=60_000).contains(&ttl_after_rem));

    let reply = run(
      &store,
      &mut s,
      "SADD p:rb a b\r\n\
       EVAL \"redis.call('SADD', KEYS[1], 'c', 'd'); \
       redis.call('SREM', KEYS[1], 'a'); error('boom')\" 1 p:rb\r\n\
       SCARD p:rb\r\nSMEMBERS p:rb\r\n",
    )
    .await?;
    let boom = format!("-ERR lua error value: Str({:?})\r\n", b"boom");
    assert_eq!(
      reply,
      format!(":2\r\n{boom}:2\r\n*2\r\n$1\r\na\r\n$1\r\nb\r\n")
    );
    assert_eq!(
      run(&store, &mut s, "SREM p:rb a a b\r\nEXISTS p:rb\r\n").await?,
      ":2\r\n:0\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn concurrent_sadd_and_srem_keep_cardinality_exact() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let stats = Rc::new(TxnStats::default());
    let store = CountingStore::yielding(Rc::clone(&stats));
    let mut seed = session();
    assert_eq!(run(&store, &mut seed, "SADD p:s a b\r\n").await?, ":2\r\n");

    let mut first = session();
    let mut second = session();
    let sadd = resp_request(["SADD", "p:s", "c"]);
    let srem = resp_request(["SREM", "p:s", "a"]);
    let (sadd_reply, srem_reply) = hio::join(
      run(&store, &mut first, &sadd),
      run(&store, &mut second, &srem),
    )
    .await;
    let sadd_reply = sadd_reply?;
    let srem_reply = srem_reply?;
    let conflicts = [sadd_reply.as_str(), srem_reply.as_str()]
      .iter()
      .filter(|reply| **reply == "-ERR storage error\r\n")
      .count();
    assert_eq!(conflicts, 1, "sadd={sadd_reply:?} srem={srem_reply:?}");

    let mut check = session();
    let (mid_expected, retry) = if sadd_reply == ":1\r\n" {
      (":3\r\n*3\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n", srem)
    } else {
      (":1\r\n*1\r\n$1\r\nb\r\n", sadd)
    };
    assert_eq!(
      run(&store, &mut check, "SCARD p:s\r\nSMEMBERS p:s\r\n").await?,
      mid_expected
    );
    let final_reply = run(
      &store,
      &mut check,
      &format!("{retry}SCARD p:s\r\nSMEMBERS p:s\r\n"),
    )
    .await?;
    assert_eq!(final_reply, ":1\r\n:2\r\n*2\r\n$1\r\nb\r\n$1\r\nc\r\n");

    let mut third = session();
    let mut fourth = session();
    let create_x = resp_request(["SADD", "p:new", "x"]);
    let create_y = resp_request(["SADD", "p:new", "y"]);
    let (rx, ry) = hio::join(
      run(&store, &mut third, &create_x),
      run(&store, &mut fourth, &create_y),
    )
    .await;
    let rx = rx?;
    let ry = ry?;
    let create_conflicts = [rx.as_str(), ry.as_str()]
      .iter()
      .filter(|reply| **reply == "-ERR storage error\r\n")
      .count();
    assert_eq!(create_conflicts, 1, "rx={rx:?} ry={ry:?}");
    let retry_create = if rx == ":1\r\n" { create_y } else { create_x };
    let created_final = run(
      &store,
      &mut check,
      &format!("{retry_create}SCARD p:new\r\nSMEMBERS p:new\r\n"),
    )
    .await?;
    assert_eq!(created_final, ":1\r\n:2\r\n*2\r\n$1\r\nx\r\n$1\r\ny\r\n");
    TestResult::Ok(())
  })
}

#[test]
fn overwrite_expiry_and_same_txn_recreate_isolate_old_members() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session();

    let reply = run(
      &store,
      &mut s,
      "SADD p:s a b\r\nSET p:s str\r\nDEL p:s\r\nSADD p:s c\r\n\
       SISMEMBER p:s a\r\nSISMEMBER p:s c\r\nSCARD p:s\r\n",
    )
    .await?;
    assert_eq!(reply, ":2\r\n+OK\r\n:1\r\n:1\r\n:0\r\n:1\r\n:1\r\n");

    let reply = run(
      &store,
      &mut s,
      "SADD p:e a\r\nPEXPIREAT p:e 1\r\nSADD p:e b\r\n\
       SISMEMBER p:e a\r\nSISMEMBER p:e b\r\nSCARD p:e\r\nPTTL p:e\r\n",
    )
    .await?;
    assert_eq!(reply, ":1\r\n:1\r\n:1\r\n:0\r\n:1\r\n:1\r\n:-1\r\n");

    let k = meta_key(b"p:raw");
    let old_instance = 0x1111_2222_3333_4444_5555_6666_7777_8888_u128;
    raw_put(&store, k.clone(), set_head_value(1, old_instance, 1)).await?;
    raw_put(&store, set_subkey(&k, old_instance, b"stale"), Vec::new()).await?;
    let reply = run(
      &store,
      &mut s,
      "SADD p:raw fresh\r\nSISMEMBER p:raw stale\r\nSCARD p:raw\r\nSMEMBERS p:raw\r\n",
    )
    .await?;
    assert_eq!(reply, ":1\r\n:0\r\n:1\r\n*1\r\n$5\r\nfresh\r\n");

    let reply = run(
      &store,
      &mut s,
      "SADD p:same a\r\nEVAL \"redis.call('DEL', KEYS[1]); \
       redis.call('SADD', KEYS[1], 'z'); \
       return redis.call('SMEMBERS', KEYS[1])\" 1 p:same\r\n\
       SISMEMBER p:same a\r\nSCARD p:same\r\n",
    )
    .await?;
    assert_eq!(reply, ":1\r\n*1\r\n$1\r\nz\r\n:0\r\n:1\r\n");
    TestResult::Ok(())
  })
}

#[test]
fn smembers_pages_and_detects_card_mismatch() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let stats = Rc::new(TxnStats::default());
    let store = CountingStore::new(Rc::clone(&stats)).with_scan_max_byte(192);
    let mut s = session();
    let mut args = vec!["SADD".to_owned(), "p:page".to_owned()];
    let mut expected = String::from("*5\r\n");
    for idx in 0..5_usize {
      let member = format!("member-{idx:0113}");
      args.push(member.clone());
      expected.push_str(&format!("${}\r\n{member}\r\n", member.len()));
    }
    assert_eq!(run(&store, &mut s, &resp_request(&args)).await?, ":5\r\n");
    stats.reset();
    assert_eq!(run(&store, &mut s, "SMEMBERS p:page\r\n").await?, expected);
    let metrics = stats.metrics();
    assert!(metrics.scan_cnt >= 2, "{metrics:?}");
    assert_eq!(metrics.put_cnt, 0);
    assert_eq!(metrics.delete_cnt, 0);

    let k = meta_key(b"p:page");
    let raw = store.get(&k, None, None).await?.ok_or("missing set head")?;
    let instance = u128::from_le_bytes(raw[10..26].try_into()?);
    let orphan = set_subkey(&k, instance, b"orphan");
    raw_put(&store, orphan.clone(), Vec::new()).await?;
    assert_eq!(
      run(&store, &mut s, "SMEMBERS p:page\r\n").await?,
      "-ERR storage error\r\n"
    );
    let fence = store.shard_fence(&orphan)?;
    let drop_items = [
      WriteItem {
        key: orphan,
        op: WriteOp::Delete,
        cond: WriteCond::None,
      },
      WriteItem {
        key: set_subkey(&k, instance, &format!("member-{:0113}", 0).into_bytes()),
        op: WriteOp::Delete,
        cond: WriteCond::None,
      },
    ];
    store.write_batch(&[fence], &drop_items, None).await?;
    assert_eq!(
      run(&store, &mut s, "SMEMBERS p:page\r\n").await?,
      "-ERR storage error\r\n"
    );

    let pref_stats = Rc::new(TxnStats::default());
    let pref_store = CountingStore::new(Rc::clone(&pref_stats)).with_scan_max_byte(64);
    let extras: Vec<Vec<u8>> = (0..28_u8)
      .map(|i| vec![b'\xff', b'\xff', b'0' + (i / 10), b'0' + (i % 10)])
      .collect();
    let mut pref_args: Vec<&[u8]> = vec![b"SADD", b"p:pref", b"", b"a", b"a\0", b"\xff", b"\xff\0"];
    pref_args.extend(extras.iter().map(Vec::as_slice));
    assert_eq!(
      run_bytes(&pref_store, &mut s, &resp_request_bytes(&pref_args)).await?,
      b":33\r\n"
    );
    pref_stats.reset();
    let mut want_pref =
      b"*33\r\n$0\r\n\r\n$1\r\na\r\n$2\r\na\0\r\n$1\r\n\xff\r\n$2\r\n\xff\0\r\n".to_vec();
    for extra in &extras {
      want_pref.extend_from_slice(&[b"$4\r\n", extra.as_slice(), b"\r\n"].concat());
    }
    assert_eq!(
      run_bytes(&pref_store, &mut s, b"SMEMBERS p:pref\r\n").await?,
      want_pref
    );
    assert!(pref_stats.metrics().scan_cnt >= 5);

    let page_store = MemKvStore::new();
    let instance = 0xaaaa_bbbb_cccc_dddd_eeee_ffff_0000_1111_u128;
    seed_set_raw(&page_store, b"p:multi", instance, 1050).await?;
    let reply = run(&page_store, &mut s, "SCARD p:multi\r\nSMEMBERS p:multi\r\n").await?;
    assert!(reply.starts_with(":1050\r\n*1050\r\n"));
    let mut check_s = session();
    assert_eq!(
      run(&page_store, &mut check_s, "SISMEMBER p:multi m001049\r\n").await?,
      ":1\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn fault_injection_commit_uncertainty_never_publishes_partial_set() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = FaultKv::new();
    let gate = store.gate();
    let fail_commit = store.fail_commit();
    let mut s = session();
    assert_eq!(run(&store, &mut s, "SADD p:f a\r\n").await?, ":1\r\n");

    gate.set(true);
    fail_commit.set(true);
    assert_eq!(
      run(&store, &mut s, "SADD p:f b c\r\n").await?,
      "-ERR storage error\r\n"
    );
    let reply = run(&store, &mut s, "SCARD p:f\r\nSMEMBERS p:f\r\n").await?;
    assert!(
      reply == ":1\r\n*1\r\n$1\r\na\r\n"
        || reply == ":3\r\n*3\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n",
      "partial state observed: {reply:?}"
    );
    TestResult::Ok(())
  })
}

#[test]
fn snapshot_incremental_and_reclaim_generation_isolate_sets() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let snapshot_store = MemKvStore::new();
    let org = OrgId::new(11);
    let mut rx = Receiver::open(&snapshot_store, org).await?;
    rx.apply(
      vec![
        Action::FullResync(ReplPos::new([b'a'; 40], 100)),
        Action::Snapshot(SnapshotEntry {
          db_id: 0,
          key: b"set".to_vec(),
          expire_at_ms: None,
          value: SnapshotValue::Set(vec![b"b".to_vec(), b"a".to_vec(), b"a".to_vec()]),
        }),
        Action::Snapshot(SnapshotEntry {
          db_id: 0,
          key: b"empty_set".to_vec(),
          expire_at_ms: None,
          value: SnapshotValue::Set(Vec::new()),
        }),
        Action::Streaming,
      ],
      100,
    )
    .await?;
    let snap_gen = rx.checkpoint().ok_or("missing checkpoint")?.generation;
    let mut reader = replica_session(org, snap_gen);
    assert_eq!(
      run(&snapshot_store, &mut reader, "EXISTS empty_set\r\n").await?,
      ":0\r\n"
    );
    let snap_reply = run(
      &snapshot_store,
      &mut reader,
      "SMEMBERS set\r\nSCARD set\r\nSISMEMBER set a\r\n",
    )
    .await?;

    let inc_store = MemKvStore::new();
    let org = OrgId::new(12);
    let mut rx = Receiver::open(&inc_store, org).await?;
    rx.apply(
      vec![
        Action::FullResync(ReplPos::new([b'b'; 40], 100)),
        Action::Snapshot(SnapshotEntry {
          db_id: 0,
          key: b"seed".to_vec(),
          expire_at_ms: None,
          value: SnapshotValue::String(b"x".to_vec()),
        }),
        Action::Streaming,
      ],
      100,
    )
    .await?;
    let inc_gen = rx.checkpoint().ok_or("missing checkpoint")?.generation;
    let mut reader = replica_session(org, inc_gen);
    rx.apply(
      vec![
        write(110, &[b"SADD", b"set", b"b"]),
        write(120, &[b"SADD", b"set", b"a", b"a"]),
      ],
      120,
    )
    .await?;
    let inc_reply = run(
      &inc_store,
      &mut reader,
      "SMEMBERS set\r\nSCARD set\r\nSISMEMBER set a\r\n",
    )
    .await?;
    assert_eq!(snap_reply, inc_reply);
    assert_eq!(inc_reply, "*2\r\n$1\r\na\r\n$1\r\nb\r\n:2\r\n:1\r\n");

    let snap_set = |id_ch: u8, off: u64, vals: Vec<Vec<u8>>| {
      vec![
        Action::FullResync(ReplPos::new([id_ch; 40], off)),
        Action::Snapshot(SnapshotEntry {
          db_id: 0,
          key: b"s".to_vec(),
          expire_at_ms: None,
          value: SnapshotValue::Set(vals),
        }),
        Action::Streaming,
      ]
    };
    let reclaim_store = MemKvStore::new();
    let org = OrgId::new(13);
    let tracker = GenerationTracker::new();
    let mut old = Receiver::open_for(&reclaim_store, org, 1, "a:6379").await?;
    old
      .apply(
        snap_set(b'1', 100, vec![vec![b'a'; 520], b"b".to_vec()]),
        100,
      )
      .await?;
    let big_c = vec![b'c'; 520];
    old
      .apply(
        vec![
          write(110, &[b"DEL", b"s"]),
          write(120, &[b"SADD", b"s", &big_c]),
        ],
        120,
      )
      .await?;
    let retired = old.checkpoint().ok_or("missing retired checkpoint")?;
    let mut current = Receiver::open_for(&reclaim_store, org, 1, "a:6379").await?;
    current
      .apply(snap_set(b'2', 200, vec![b"d".to_vec()]), 200)
      .await?;
    let visible = current.checkpoint().ok_or("missing visible checkpoint")?;
    let ret_len = generation_data_keys(&reclaim_store, org, retired.generation)
      .await?
      .len();
    let vis_len = generation_data_keys(&reclaim_store, org, visible.generation)
      .await?
      .len();
    assert_eq!((ret_len, vis_len), (4, 1));
    let outcome = reclaim_generation(
      &reclaim_store,
      org,
      retired.generation,
      &tracker,
      ReclaimCfg::default(),
    )
    .await?;
    assert!(outcome.is_done(), "{outcome:?}");
    let after = generation_data_keys(&reclaim_store, org, retired.generation).await?;
    assert!(after.is_empty());
    let mut reader = replica_session(org, visible.generation);
    assert_eq!(
      run(&reclaim_store, &mut reader, "SMEMBERS s\r\nSCARD s\r\n").await?,
      "*1\r\n$1\r\nd\r\n:1\r\n"
    );
    TestResult::Ok(())
  })
}
