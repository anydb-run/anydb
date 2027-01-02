//! Integration tests for `VK3_05`: bounded-chunk list storage.

use std::{error::Error, rc::Rc};

use anydb_base::{DatabaseId, OrgId, UserId};
use anydb_ddl::{VALKEY_SPACE_IDENTITY, ValkeyDbHead, valkey_gen_range, valkey_meta_key};
use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::{KeyRange, KvStore, WriteCond, WriteItem, WriteOp};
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

#[path = "support/fault_kv.rs"]
mod fault_kv;
#[path = "hash_storage/support.rs"]
mod support;

use fault_kv::FaultKv;
use support::{CountingStore, TxnStats};

type TestResult = Result<(), Box<dyn Error>>;

/// 8-byte expiry + 1-byte tag + 1-byte enc + 16-byte instance + 8-byte len + 8-byte head + 8-byte tail.
const LIST_HEAD_BYTES: u64 = 50;
const LIST_CHUNK_MAX_ITEMS: usize = 64;
const LIST_CHUNK_MAX_BYTES: usize = 16 * 1024;
const LIST_HEAD_BASE: u64 = 1_u64 << 63;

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

async fn run<K: KvStore>(
  store: &K,
  session: &mut Session,
  raw: &str,
) -> Result<String, Box<dyn Error>> {
  let (tx, _rx) = anydb_usage::channel_pair(1);
  let meter = Meter::new(tx.sink());
  let mut out = LocalBufMut::new();
  let abort = AbortSource::new();
  assert_eq!(
    session
      .pipeline(store, &meter, raw.as_bytes(), &mut out, &abort.token())
      .await?,
    raw.len()
  );
  Ok(str::from_utf8(out.as_slice())?.to_owned())
}

fn resp_request<I, S>(items: I) -> String
where
  I: IntoIterator<Item = S>,
  S: AsRef<str>,
{
  let items = items.into_iter().collect::<Vec<_>>();
  let mut out = format!("*{}\r\n", items.len());
  for item in &items {
    let s = item.as_ref();
    out.push_str(&format!("${}\r\n{s}\r\n", s.len()));
  }
  out
}

fn bulk_array(items: &[String]) -> String {
  let mut out = format!("*{}\r\n", items.len());
  for item in items {
    out.push_str(&format!("${}\r\n{item}\r\n", item.len()));
  }
  out
}

fn meta_key(raw: &[u8]) -> Vec<u8> {
  let head = ValkeyDbHead::new(OrgId::new(1), 1, VALKEY_SPACE_IDENTITY, 0);
  valkey_meta_key(head, fnv1a64(raw).to_be_bytes(), raw)
}

fn list_head_value(expiry: u64, instance: u128, len: u64, head: u64, tail: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(LIST_HEAD_BYTES as usize);
  out.extend_from_slice(&expiry.to_le_bytes());
  out.extend_from_slice(&[2, 0]);
  out.extend_from_slice(&instance.to_le_bytes());
  out.extend_from_slice(&len.to_le_bytes());
  out.extend_from_slice(&head.to_le_bytes());
  out.extend_from_slice(&tail.to_le_bytes());
  out
}

fn list_chunk_key(k: &[u8], instance: u128, idx: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(k.len() + 1 + 16 + 8);
  out.extend_from_slice(k);
  out.push(b'L');
  out.extend_from_slice(&instance.to_le_bytes());
  out.extend_from_slice(&idx.to_be_bytes());
  out
}

fn encode_chunk_raw(items: &[&[u8]]) -> Vec<u8> {
  let mut out = Vec::new();
  out.extend_from_slice(&(items.len() as u32).to_le_bytes());
  for item in items {
    out.extend_from_slice(&(item.len() as u32).to_le_bytes());
    out.extend_from_slice(item);
  }
  out
}

async fn raw_op<K: KvStore>(store: &K, key: Vec<u8>, op: WriteOp) -> TestResult {
  let fence = store.shard_fence(&key)?;
  let item = WriteItem {
    key,
    op,
    cond: WriteCond::None,
  };
  store.write_batch(&[fence], &[item], None).await?;
  TestResult::Ok(())
}

async fn seed_list<K: KvStore>(
  store: &K,
  session: &mut Session,
  key: &str,
  count: usize,
) -> TestResult {
  let mut start = 0_usize;
  while start < count {
    let end = (start + 512).min(count);
    let mut args = Vec::with_capacity(2 + (end - start));
    args.push("RPUSH".to_owned());
    args.push(key.to_owned());
    for idx in start..end {
      args.push(format!("v{idx:06}"));
    }
    assert_eq!(
      run(store, session, &resp_request(&args)).await?,
      format!(":{end}\r\n")
    );
    start = end;
  }
  TestResult::Ok(())
}

async fn generation_data_keys<K: KvStore>(
  store: &K,
  org: OrgId,
  generation: u64,
) -> Result<Vec<Vec<u8>>, Box<dyn Error>> {
  let (start, end) = valkey_gen_range(org.get(), generation);
  let mut out = Vec::new();
  let mut cursor = start;
  loop {
    let pair_li = store
      .scan(&KeyRange::forward(cursor, end.clone(), 512), None, None)
      .await?;
    if pair_li.is_empty() {
      break;
    }
    let last = pair_li.last().ok_or("missing last key")?.key.clone();
    let count = pair_li.len();
    out.extend(pair_li.into_iter().map(|pair| pair.key));
    if count < 512 {
      break;
    }
    let mut next = last;
    let pos = next.iter().rposition(|&b| b != u8::MAX).ok_or("overflow")?;
    next[pos] += 1;
    next.truncate(pos + 1);
    cursor = next;
  }
  Ok(out)
}

fn snap_actions(id: u8, offset: u64, key: &[u8], value: SnapshotValue) -> Vec<Action> {
  vec![
    Action::FullResync(ReplPos::new([id; 40], offset)),
    Action::Snapshot(SnapshotEntry {
      db_id: 0,
      key: key.to_vec(),
      expire_at_ms: None,
      value,
    }),
    Action::Streaming,
  ]
}

fn write(offset: u64, cmd: &[&[u8]]) -> Action {
  Action::Write(ReplicaWrite {
    offset: Some(offset),
    arg_li: cmd.iter().map(|x| x.to_vec()).collect(),
  })
}

fn pttl(reply: &str) -> Result<u64, Box<dyn Error>> {
  let value = reply
    .trim_end_matches("\r\n")
    .strip_prefix(':')
    .ok_or("expected integer reply")?
    .parse::<u64>()?;
  Ok(value)
}

#[test]
fn list_endpoint_cost_is_constant_from_1k_to_100k() -> TestResult {
  let mut snapshots = Vec::new();
  let max_chunk = (4 + LIST_CHUNK_MAX_ITEMS * 11) as u64;
  for len in [1_000_usize, 100_000_usize] {
    let stats = Rc::new(TxnStats::default());
    let store = CountingStore::new(Rc::clone(&stats)).with_scan_max_byte(usize::MAX);
    let mut s = session();
    MockRuntime::new()?.block_on(async {
      seed_list(&store, &mut s, "p:q", len).await?;
      stats.reset();
      assert_eq!(
        run(&store, &mut s, "LLEN p:q\r\n").await?,
        format!(":{len}\r\n")
      );
      let llen = stats.metrics();
      assert_eq!(
        (llen.scan_cnt, llen.get_cnt, llen.put_cnt, llen.delete_cnt),
        (0, 1, 0, 0)
      );
      assert_eq!((llen.read_byte, llen.write_byte), (LIST_HEAD_BYTES, 0));

      stats.reset();
      let r_ok = format!(":{}\r\n", len + 1);
      assert_eq!(run(&store, &mut s, "RPUSH p:q x\r\n").await?, r_ok);
      let rpush = stats.metrics();
      assert_eq!(
        (
          rpush.scan_cnt,
          rpush.get_cnt,
          rpush.put_cnt,
          rpush.delete_cnt
        ),
        (0, 2, 2, 0)
      );
      assert!(rpush.read_byte <= LIST_HEAD_BYTES + max_chunk, "{rpush:?}");
      assert!(
        rpush.write_byte <= LIST_HEAD_BYTES + max_chunk + 5,
        "{rpush:?}"
      );

      stats.reset();
      let l_ok = format!(":{}\r\n", len + 2);
      assert_eq!(run(&store, &mut s, "LPUSH p:q y\r\n").await?, l_ok);
      let lpush = stats.metrics();
      assert_eq!(
        (
          lpush.scan_cnt,
          lpush.get_cnt,
          lpush.put_cnt,
          lpush.delete_cnt
        ),
        (0, 2, 2, 0)
      );
      assert!(lpush.read_byte <= LIST_HEAD_BYTES + max_chunk, "{lpush:?}");
      assert!(lpush.write_byte <= LIST_HEAD_BYTES + 16, "{lpush:?}");

      stats.reset();
      assert_eq!(
        run(&store, &mut s, "LRANGE p:q 0 0\r\n").await?,
        "*1\r\n$1\r\ny\r\n"
      );
      let rh = stats.metrics();
      assert_eq!((rh.scan_cnt, rh.get_cnt, rh.put_cnt), (0, 2, 0));

      stats.reset();
      assert_eq!(
        run(&store, &mut s, "LRANGE p:q -1 -1\r\n").await?,
        "*1\r\n$1\r\nx\r\n"
      );
      let rt = stats.metrics();
      assert_eq!((rt.scan_cnt, rt.get_cnt, rt.put_cnt), (0, 2, 0));

      stats.reset();
      assert_eq!(run(&store, &mut s, "LPOP p:q\r\n").await?, "$1\r\ny\r\n");
      let lpop = stats.metrics();
      assert_eq!(
        (lpop.scan_cnt, lpop.get_cnt, lpop.put_cnt, lpop.delete_cnt),
        (0, 2, 1, 1)
      );

      stats.reset();
      assert_eq!(run(&store, &mut s, "RPOP p:q\r\n").await?, "$1\r\nx\r\n");
      let rpop = stats.metrics();
      assert_eq!(
        (rpop.scan_cnt, rpop.get_cnt, rpop.put_cnt, rpop.delete_cnt),
        (0, 2, 2, 0)
      );

      snapshots.push((
        llen,
        rpush.put_cnt,
        lpush.put_cnt,
        lpop.delete_cnt,
        rpop.put_cnt,
      ));
      TestResult::Ok(())
    })?;
  }
  assert_eq!(snapshots[0], snapshots[1]);
  TestResult::Ok(())
}

#[test]
fn oversized_element_gets_dedicated_chunk_and_preserves_order() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session();
    let big_right = "R".repeat(LIST_CHUNK_MAX_BYTES + 2048);
    let big_left = "L".repeat(LIST_CHUNK_MAX_BYTES + 1024);

    assert_eq!(
      run(
        &store,
        &mut s,
        &resp_request(["RPUSH", "p:big", "a", "", &big_right, "b"]),
      )
      .await?,
      ":4\r\n"
    );
    assert_eq!(
      run(
        &store,
        &mut s,
        &resp_request(["LPUSH", "p:big", "c", &big_left, "d"]),
      )
      .await?,
      ":7\r\n"
    );

    let keys = generation_data_keys(&store, OrgId::new(1), 1).await?;
    // Expected chunks: [d], [big_left], [c, a, ""], [big_right], [b] plus main header.
    assert_eq!(keys.len(), 6, "expected 5 chunk keys + 1 header");

    let expected = vec![
      "d".to_owned(),
      big_left,
      "c".to_owned(),
      "a".to_owned(),
      String::new(),
      big_right,
      "b".to_owned(),
    ];
    assert_eq!(
      run(&store, &mut s, "LRANGE p:big 0 -1\r\n").await?,
      bulk_array(&expected)
    );
    assert_eq!(run(&store, &mut s, "LLEN p:big\r\n").await?, ":7\r\n");
    TestResult::Ok(())
  })
}

#[test]
fn lrange_pop_across_chunk_boundaries_and_ttl_are_exact() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session();
    let mut model = Vec::new();
    let mut rargs = vec!["RPUSH".to_owned(), "p:span".to_owned()];
    for idx in 0..150_usize {
      let val = format!("r{idx:03}");
      model.push(val.clone());
      rargs.push(val);
    }
    let reply = run(&store, &mut s, &resp_request(&rargs)).await?;
    assert_eq!(reply, ":150\r\n");

    let mut largs = vec!["LPUSH".to_owned(), "p:span".to_owned()];
    for idx in 0..80_usize {
      let val = format!("l{idx:03}");
      model.insert(0, val.clone());
      largs.push(val);
    }
    assert_eq!(
      run(&store, &mut s, &resp_request(&largs)).await?,
      ":230\r\n"
    );

    // Set a far-future TTL and verify every mutating list op preserves it.
    assert_eq!(
      run(&store, &mut s, "PEXPIREAT p:span 4102444800000\r\n").await?,
      ":1\r\n"
    );
    let ttl_before = pttl(&run(&store, &mut s, "PTTL p:span\r\n").await?)?;

    for (start, stop) in [
      (0_i64, 0_i64),
      (0, 63),
      (63, 64),
      (120, 140),
      (-1, -1),
      (-70, -5),
      (-999, 5),
      (i64::MIN, 2),
      (10, 5),
      (100, i64::MIN),
      (220, i64::MAX),
    ] {
      let reply = run(&store, &mut s, &format!("LRANGE p:span {start} {stop}\r\n")).await?;
      let len_i = model.len() as i64;
      let norm = |idx: i64| {
        if idx < 0 {
          len_i.saturating_add(idx)
        } else {
          idx
        }
      };
      let lo = norm(start).max(0);
      let hi = norm(stop).min(len_i - 1);
      let expected = if lo <= hi && lo < len_i && hi >= 0 {
        bulk_array(&model[lo as usize..=hi as usize])
      } else {
        "*0\r\n".to_owned()
      };
      assert_eq!(reply, expected, "range {start}..={stop}");
    }

    assert_eq!(run(&store, &mut s, "LPOP p:span 0\r\n").await?, "*0\r\n");
    let popped_l = model.drain(0..90).collect::<Vec<_>>();
    assert_eq!(
      run(&store, &mut s, "LPOP p:span 90\r\n").await?,
      bulk_array(&popped_l)
    );
    let ttl_mid = pttl(&run(&store, &mut s, "PTTL p:span\r\n").await?)?;
    assert!(ttl_mid > 0 && ttl_before >= ttl_mid && ttl_before - ttl_mid < 5000);

    let split_at = model.len() - 80;
    let popped_r = model.drain(split_at..).rev().collect::<Vec<_>>();
    assert_eq!(
      run(&store, &mut s, "RPOP p:span 80\r\n").await?,
      bulk_array(&popped_r)
    );
    let ttl_after = pttl(&run(&store, &mut s, "PTTL p:span\r\n").await?)?;
    assert!(ttl_after > 0 && ttl_mid >= ttl_after && ttl_mid - ttl_after < 5000);

    assert_eq!(
      run(&store, &mut s, "LRANGE p:span 0 -1\r\n").await?,
      bulk_array(&model)
    );
    assert_eq!(
      run(
        &store,
        &mut s,
        &format!("RPOP p:span {}\r\n", model.len() + 10)
      )
      .await?,
      bulk_array(&model.iter().cloned().rev().collect::<Vec<_>>())
    );
    assert_eq!(run(&store, &mut s, "EXISTS p:span\r\n").await?, ":0\r\n");
    assert!(
      generation_data_keys(&store, OrgId::new(1), 1)
        .await?
        .is_empty()
    );
    TestResult::Ok(())
  })
}

#[test]
fn delete_overwrite_expiry_and_same_txn_recreate_isolate_old_chunks() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session();
    let reply = run(
      &store,
      &mut s,
      "RPUSH p:l a b\r\nSET p:l str\r\nDEL p:l\r\nRPUSH p:l c\r\n\
       LRANGE p:l 0 -1\r\nLLEN p:l\r\n",
    )
    .await?;
    assert_eq!(reply, ":2\r\n+OK\r\n:1\r\n:1\r\n*1\r\n$1\r\nc\r\n:1\r\n");

    let k = meta_key(b"p:exp");
    let old_instance = 0xaaaa_bbbb_cccc_dddd_eeee_ffff_0000_1111_u128;
    raw_op(
      &store,
      k.clone(),
      WriteOp::Put(list_head_value(
        1,
        old_instance,
        1,
        LIST_HEAD_BASE,
        LIST_HEAD_BASE,
      )),
    )
    .await?;
    raw_op(
      &store,
      list_chunk_key(&k, old_instance, LIST_HEAD_BASE),
      WriteOp::Put(encode_chunk_raw(&[b"stale"])),
    )
    .await?;
    let reply = run(
      &store,
      &mut s,
      "LLEN p:exp\r\nLRANGE p:exp 0 -1\r\nRPUSH p:exp fresh\r\n\
       LRANGE p:exp 0 -1\r\nPTTL p:exp\r\n",
    )
    .await?;
    assert_eq!(reply, ":0\r\n*0\r\n:1\r\n*1\r\n$5\r\nfresh\r\n:-1\r\n");

    let reply = run(
      &store,
      &mut s,
      "RPUSH p:same old1 old2\r\nEVAL \"redis.call('DEL', KEYS[1]); \
       redis.call('RPUSH', KEYS[1], 'new'); \
       return redis.call('LRANGE', KEYS[1], 0, -1)\" 1 p:same\r\nLLEN p:same\r\n",
    )
    .await?;
    assert_eq!(reply, ":2\r\n*1\r\n$3\r\nnew\r\n:1\r\n");
    TestResult::Ok(())
  })
}

#[test]
fn snapshot_incremental_and_reclaim_share_chunk_layout() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let items = (0..150_usize)
      .map(|i| format!("i{i:03}").into_bytes())
      .collect::<Vec<_>>();
    let expected = bulk_array(
      &items
        .iter()
        .map(|b| String::from_utf8_lossy(b).into_owned())
        .collect::<Vec<_>>(),
    );

    let org = OrgId::new(9);
    let tracker = GenerationTracker::new();
    let store = MemKvStore::new();
    let mut old = Receiver::open_for(&store, org, 1, "a:6379").await?;
    old
      .apply(
        snap_actions(b'1', 100, b"q", SnapshotValue::List(items)),
        100,
      )
      .await?;
    let cmds = vec![
      write(110, &[b"DEL", b"q"]),
      write(120, &[b"RPUSH", b"q", b"z"]),
    ];
    old.apply(cmds, 120).await?;
    let retired = old.checkpoint().ok_or("missing retired checkpoint")?;

    let mut current = Receiver::open_for(&store, org, 1, "a:6379").await?;
    let keep = SnapshotValue::List(vec![b"keep".to_vec()]);
    current
      .apply(snap_actions(b'2', 200, b"q", keep), 200)
      .await?;
    let visible = current.checkpoint().ok_or("missing visible checkpoint")?;

    // Retired generation holds old deleted chunks plus the rebuilt inline list.
    assert!(
      generation_data_keys(&store, org, retired.generation)
        .await?
        .len()
        >= 4
    );
    assert_eq!(
      generation_data_keys(&store, org, visible.generation)
        .await?
        .len(),
      1
    );

    let cfg = ReclaimCfg::default();
    let outcome = reclaim_generation(&store, org, retired.generation, &tracker, cfg).await?;
    assert!(outcome.is_done(), "{outcome:?}");
    assert!(
      generation_data_keys(&store, org, retired.generation)
        .await?
        .is_empty()
    );

    let mut reader = replica_session(org, visible.generation);
    assert_eq!(
      run(&store, &mut reader, "LLEN q\r\nLRANGE q 0 -1\r\n").await?,
      ":1\r\n*1\r\n$4\r\nkeep\r\n"
    );

    // Verify incremental push reproduces the exact multi-chunk snapshot reply.
    let inc_store = MemKvStore::new();
    let inc_org = OrgId::new(10);
    let mut rx = Receiver::open(&inc_store, inc_org).await?;
    let seed = SnapshotValue::String(b"1".to_vec());
    rx.apply(snap_actions(b'3', 100, b"seed", seed), 100)
      .await?;
    let mut cmd = vec![b"RPUSH".to_vec(), b"q".to_vec()];
    cmd.extend((0..150_usize).map(|i| format!("i{i:03}").into_bytes()));
    let push = Action::Write(ReplicaWrite {
      offset: Some(110),
      arg_li: cmd,
    });
    rx.apply(vec![push], 110).await?;
    let inc_gen = rx.checkpoint().ok_or("missing inc checkpoint")?.generation;
    let mut inc_reader = replica_session(inc_org, inc_gen);
    assert_eq!(
      run(&inc_store, &mut inc_reader, "LLEN q\r\nLRANGE q 0 -1\r\n").await?,
      format!(":150\r\n{expected}")
    );
    TestResult::Ok(())
  })
}

#[test]
fn fault_injection_and_corrupt_chunks_never_publish_partial_state() -> TestResult {
  MockRuntime::new()?.block_on(async {
    // 1. Lua error rolls back multi-chunk mutations atomically.
    let store = MemKvStore::new();
    let mut s = session();
    seed_list(&store, &mut s, "p:tx", 100).await?;
    let err_reply = run(
      &store,
      &mut s,
      "EVAL \"redis.call('LPUSH', KEYS[1], 'x', 'y'); \
       redis.call('RPOP', KEYS[1], 80); error('boom')\" 1 p:tx\r\n",
    )
    .await?;
    assert!(err_reply.starts_with("-ERR lua error"), "{err_reply}");
    assert_eq!(run(&store, &mut s, "LLEN p:tx\r\n").await?, ":100\r\n");
    assert_eq!(
      run(&store, &mut s, "LRANGE p:tx 0 0\r\nLRANGE p:tx -1 -1\r\n").await?,
      "*1\r\n$7\r\nv000000\r\n*1\r\n$7\r\nv000099\r\n"
    );

    // 2. Missing middle/tail chunk fails with storage error and does not commit partial pop.
    let k = meta_key(b"p:corrupt");
    let raw = store
      .get(&meta_key(b"p:tx"), None, None)
      .await?
      .ok_or("missing list header")?;
    let inst = u128::from_le_bytes(raw[10..26].try_into()?);
    let tail_chunk = u64::from_le_bytes(raw[42..50].try_into()?);
    raw_op(
      &store,
      list_chunk_key(&meta_key(b"p:tx"), inst, tail_chunk),
      WriteOp::Delete,
    )
    .await?;
    assert_eq!(
      run(&store, &mut s, "LPOP p:tx 100\r\n").await?,
      "-ERR storage error\r\n"
    );
    assert_eq!(run(&store, &mut s, "LLEN p:tx\r\n").await?, ":100\r\n");

    // 3. Corrupt headers (len == 0 or head > tail) return storage error.
    let zero_len = list_head_value(0, 1, 0, LIST_HEAD_BASE, LIST_HEAD_BASE);
    raw_op(&store, k.clone(), WriteOp::Put(zero_len)).await?;
    assert_eq!(
      run(&store, &mut s, "LLEN p:corrupt\r\n").await?,
      "-ERR storage error\r\n"
    );
    let inverted = list_head_value(0, 1, 1, LIST_HEAD_BASE + 1, LIST_HEAD_BASE);
    raw_op(&store, k, WriteOp::Put(inverted)).await?;
    assert_eq!(
      run(&store, &mut s, "LRANGE p:corrupt 0 -1\r\n").await?,
      "-ERR storage error\r\n"
    );

    // 4. Lost commit acknowledgement never leaves a half-written list.
    let fault = FaultKv::new();
    fault.gate().set(true);
    let mut fs = session();
    seed_list(&fault, &mut fs, "p:ack", 64).await?;
    fault.fail_commit().set(true);
    let ack_err = run(&fault, &mut fs, "RPUSH p:ack after\r\n").await?;
    assert_eq!(ack_err, "-ERR storage error\r\n");
    let len = run(&fault, &mut fs, "LLEN p:ack\r\n").await?;
    assert!(len == ":64\r\n" || len == ":65\r\n", "{len}");
    let range = run(&fault, &mut fs, "LRANGE p:ack -1 -1\r\n").await?;
    if len == ":65\r\n" {
      assert_eq!(range, "*1\r\n$5\r\nafter\r\n");
    } else {
      assert_eq!(range, "*1\r\n$7\r\nv000063\r\n");
    }
    TestResult::Ok(())
  })
}

#[test]
fn concurrent_lpush_and_rpop_keep_length_and_chunks_consistent() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let stats = Rc::new(TxnStats::default());
    let store = CountingStore::yielding(Rc::clone(&stats));
    let mut seed = session();
    assert_eq!(run(&store, &mut seed, "RPUSH p:c a b\r\n").await?, ":2\r\n");
    let mut s1 = session();
    let mut s2 = session();
    let (push_res, pop_res) = hio::join(
      run(&store, &mut s1, "LPUSH p:c z\r\n"),
      run(&store, &mut s2, "RPOP p:c\r\n"),
    )
    .await;
    let push_reply = push_res?;
    let pop_reply = pop_res?;
    let conflicts = [push_reply.as_str(), pop_reply.as_str()]
      .iter()
      .filter(|reply| **reply == "-ERR storage error\r\n")
      .count();
    assert_eq!(conflicts, 1, "push={push_reply:?} pop={pop_reply:?}");

    let mut check = session();
    let retry = if push_reply == ":3\r\n" {
      "RPOP p:c\r\n"
    } else {
      "LPUSH p:c z\r\n"
    };
    let final_reply = run(
      &store,
      &mut check,
      &format!("{retry}LLEN p:c\r\nLRANGE p:c 0 -1\r\n"),
    )
    .await?;
    assert!(
      final_reply.ends_with(":2\r\n*2\r\n$1\r\nz\r\n$1\r\na\r\n"),
      "{final_reply:?}"
    );
    TestResult::Ok(())
  })
}
