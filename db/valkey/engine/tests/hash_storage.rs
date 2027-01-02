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
  HashField, ReplPos, ReplicaAction as Action, ReplicaApply, ReplicaWrite, SnapshotEntry,
  SnapshotValue,
};
use hio::MockRuntime;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;
use ihash::fnv1a64;

type TestResult = Result<(), Box<dyn Error>>;

const HEADER_BYTES: u64 = 34;
const VALUE_BYTES: usize = 64;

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
    let item = item.as_ref();
    out.push_str(&format!("${}\r\n{item}\r\n", item.len()));
  }
  out
}

#[path = "hash_storage/support.rs"]
mod support;

use support::{CountingStore, TxnStats};

fn fixed_field(idx: usize) -> String {
  format!("f{idx:05}")
}

fn fixed_value(byte: u8) -> String {
  char::from(byte).to_string().repeat(VALUE_BYTES)
}

async fn seed_hash<K: KvStore>(
  store: &K,
  session: &mut Session,
  fields: usize,
) -> Result<(), Box<dyn Error>> {
  let value = fixed_value(b'v');
  let mut start = 0_usize;
  while start < fields {
    let end = (start + 256).min(fields);
    let mut args = Vec::with_capacity(2 + (end - start) * 2);
    args.push("HSET".to_owned());
    args.push("p:huge".to_owned());
    for idx in start..end {
      args.push(fixed_field(idx));
      args.push(value.clone());
    }
    let reply = run(store, session, &resp_request(&args)).await?;
    assert_eq!(reply, format!(":{}\r\n", end - start));
    start = end;
  }
  Ok(())
}

#[test]
fn hash_single_field_cost_does_not_grow_with_field_count() -> TestResult {
  let mut result_li = Vec::new();
  for fields in [1024_usize, 16384] {
    let stats = Rc::new(TxnStats::default());
    let store = CountingStore::new(Rc::clone(&stats));
    let mut s = session();
    MockRuntime::new()?.block_on(async {
      seed_hash(&store, &mut s, fields).await?;

      stats.reset();
      assert_eq!(
        run(&store, &mut s, "HLEN p:huge\r\n").await?,
        format!(":{fields}\r\n")
      );
      let hlen = stats.metrics();
      assert_eq!(hlen.scan_cnt, 0);
      assert_eq!(hlen.get_cnt, 1);
      assert_eq!(hlen.put_cnt, 0);
      assert_eq!(hlen.read_byte, HEADER_BYTES);
      assert_eq!(hlen.write_byte, 0);

      stats.reset();
      let expected = format!("${VALUE_BYTES}\r\n{}\r\n", fixed_value(b'v'));
      assert_eq!(
        run(&store, &mut s, "HGET p:huge f00000\r\n").await?,
        expected
      );
      let hget = stats.metrics();
      assert_eq!(hget.scan_cnt, 0);
      assert_eq!(hget.get_cnt, 2);
      assert_eq!(hget.put_cnt, 0);
      assert_eq!(hget.read_byte, HEADER_BYTES + VALUE_BYTES as u64);
      assert_eq!(hget.write_byte, 0);

      stats.reset();
      let updated = fixed_value(b'u');
      assert_eq!(
        run(
          &store,
          &mut s,
          &resp_request(["HSET", "p:huge", "f00000", updated.as_str()]),
        )
        .await?,
        ":0\r\n"
      );
      let hset_update = stats.metrics();
      assert_eq!(hset_update.scan_cnt, 0);
      assert_eq!(hset_update.get_cnt, 2);
      assert_eq!(hset_update.put_cnt, 1);
      assert_eq!(hset_update.delete_cnt, 0);
      assert_eq!(hset_update.read_byte, HEADER_BYTES + VALUE_BYTES as u64);
      assert_eq!(hset_update.write_byte, VALUE_BYTES as u64);

      stats.reset();
      assert_eq!(
        run(
          &store,
          &mut s,
          &resp_request(["HSET", "p:huge", "extra", updated.as_str()]),
        )
        .await?,
        ":1\r\n"
      );
      let hset_add = stats.metrics();
      assert_eq!(hset_add.scan_cnt, 0);
      assert_eq!(hset_add.get_cnt, 2);
      assert_eq!(hset_add.put_cnt, 2);
      assert_eq!(hset_add.delete_cnt, 0);
      assert_eq!(hset_add.read_byte, HEADER_BYTES);
      assert_eq!(hset_add.write_byte, HEADER_BYTES + VALUE_BYTES as u64);
      result_li.push((hlen, hget, hset_update, hset_add));
      TestResult::Ok(())
    })?;
  }
  assert_eq!(result_li[0], result_li[1]);
  TestResult::Ok(())
}

#[test]
fn hash_counts_duplicates_and_rolls_back_shared_header_and_fields() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session();
    let reply = run(
      &store,
      &mut s,
      "HSET p:h a 1 a 2 b 3\r\nHLEN p:h\r\nHGET p:h a\r\n\
       HDEL p:h a a missing\r\nHLEN p:h\r\n\
       EVAL \"redis.call('HSET', KEYS[1], 'c', '4'); \
       redis.call('HDEL', KEYS[1], 'b'); error('boom')\" 1 p:h\r\n\
       HGETALL p:h\r\nHLEN p:h\r\n",
    )
    .await?;
    let boom = format!("-ERR lua error value: Str({:?})\r\n", b"boom");
    assert_eq!(
      reply,
      format!(":2\r\n:2\r\n$1\r\n2\r\n:1\r\n:1\r\n{boom}*2\r\n$1\r\nb\r\n$1\r\n3\r\n:1\r\n")
    );
    TestResult::Ok(())
  })
}

#[test]
fn hash_overwrite_expiry_and_same_txn_recreate_isolate_old_fields() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session();
    let reply = run(
      &store,
      &mut s,
      "HSET p:h a 1 b 2\r\nSET p:h str\r\nDEL p:h\r\nHSET p:h c 3\r\n\
       HGET p:h a\r\nHGET p:h c\r\nHLEN p:h\r\n",
    )
    .await?;
    assert_eq!(reply, ":2\r\n+OK\r\n:1\r\n:1\r\n$-1\r\n$1\r\n3\r\n:1\r\n");
    let reply = run(
      &store,
      &mut s,
      "HSET p:e a 1\r\nPEXPIREAT p:e 1\r\nHSET p:e b 2\r\n\
       HGET p:e a\r\nHGET p:e b\r\nHLEN p:e\r\n",
    )
    .await?;
    assert_eq!(reply, ":1\r\n:1\r\n:1\r\n$-1\r\n$1\r\n2\r\n:1\r\n");
    let reply = run(
      &store,
      &mut s,
      "HSET p:s a 1\r\nEVAL \"redis.call('DEL', KEYS[1]); \
       redis.call('HSET', KEYS[1], 'z', '9'); \
       return redis.call('HGETALL', KEYS[1])\" 1 p:s\r\n\
       HGET p:s a\r\nHLEN p:s\r\n",
    )
    .await?;
    assert_eq!(reply, ":1\r\n*2\r\n$1\r\nz\r\n$1\r\n9\r\n$-1\r\n:1\r\n");
    TestResult::Ok(())
  })
}

fn hash_field(field: &[u8], value: &[u8]) -> HashField {
  HashField {
    field: field.to_vec(),
    value: value.to_vec(),
    expire_at_ms: None,
  }
}

fn write(offset: u64, cmd: &[&[u8]]) -> Action {
  Action::Write(ReplicaWrite {
    offset: Some(offset),
    arg_li: cmd.iter().map(|x| x.to_vec()).collect(),
  })
}

#[test]
fn snapshot_and_incremental_hash_writes_agree() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let snapshot_store = MemKvStore::new();
    let org = OrgId::new(7);
    let mut rx = Receiver::open(&snapshot_store, org).await?;
    rx.apply(
      vec![
        Action::FullResync(ReplPos::new([b'a'; 40], 100)),
        Action::Snapshot(SnapshotEntry {
          db_id: 0,
          key: b"h".to_vec(),
          expire_at_ms: None,
          value: SnapshotValue::Hash(vec![hash_field(b"b", b"2"), hash_field(b"a", b"1")]),
        }),
        Action::Streaming,
      ],
      100,
    )
    .await?;
    let generation = rx.checkpoint().ok_or("missing checkpoint")?.generation;
    let mut reader = replica_session(org, generation);
    let snapshot_reply = run(
      &snapshot_store,
      &mut reader,
      "HGETALL h\r\nHLEN h\r\nHGET h a\r\n",
    )
    .await?;

    let incremental_store = MemKvStore::new();
    let org = OrgId::new(8);
    let mut rx = Receiver::open(&incremental_store, org).await?;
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
    let generation = rx.checkpoint().ok_or("missing checkpoint")?.generation;
    let mut reader = replica_session(org, generation);
    rx.apply(
      vec![
        write(110, &[b"HSET", b"h", b"b", b"2"]),
        write(120, &[b"HSET", b"h", b"a", b"1"]),
      ],
      120,
    )
    .await?;
    let incremental_reply = run(
      &incremental_store,
      &mut reader,
      "HGETALL h\r\nHLEN h\r\nHGET h a\r\n",
    )
    .await?;
    assert_eq!(snapshot_reply, incremental_reply);
    assert_eq!(
      incremental_reply,
      "*4\r\n$1\r\na\r\n$1\r\n1\r\n$1\r\nb\r\n$1\r\n2\r\n:2\r\n$1\r\n1\r\n"
    );
    TestResult::Ok(())
  })
}

fn meta_key(raw: &[u8]) -> Vec<u8> {
  let head = ValkeyDbHead::new(OrgId::new(1), 1, VALKEY_SPACE_IDENTITY, 0);
  valkey_meta_key(head, fnv1a64(raw).to_be_bytes(), raw)
}

fn hash_head_value(expiry: u64, instance: u128, len: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(HEADER_BYTES as usize);
  out.extend_from_slice(&expiry.to_le_bytes());
  out.push(1);
  out.push(0);
  out.extend_from_slice(&instance.to_le_bytes());
  out.extend_from_slice(&len.to_le_bytes());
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

#[test]
fn concurrent_hset_and_hdel_keep_field_count_consistent() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let stats = Rc::new(TxnStats::default());
    let store = CountingStore::yielding(Rc::clone(&stats));
    let mut seed = session();
    assert_eq!(
      run(&store, &mut seed, "HSET p:h a 1 b 2\r\n").await?,
      ":2\r\n"
    );
    let mut first = session();
    let mut second = session();
    let hset = resp_request(["HSET", "p:h", "c", "3"]);
    let hdel = resp_request(["HDEL", "p:h", "a"]);
    let (hset_reply, hdel_reply) = hio::join(
      run(&store, &mut first, &hset),
      run(&store, &mut second, &hdel),
    )
    .await;
    let hset_reply = hset_reply?;
    let hdel_reply = hdel_reply?;
    let conflicts = [hset_reply.as_str(), hdel_reply.as_str()]
      .iter()
      .filter(|reply| **reply == "-ERR storage error\r\n")
      .count();
    assert_eq!(conflicts, 1, "hset={hset_reply:?} hdel={hdel_reply:?}");
    let mut check = session();
    let (mid_expected, retry) = if hset_reply == ":1\r\n" {
      (
        ":3\r\n*6\r\n$1\r\na\r\n$1\r\n1\r\n$1\r\nb\r\n$1\r\n2\r\n$1\r\nc\r\n$1\r\n3\r\n",
        hdel,
      )
    } else {
      (":1\r\n*2\r\n$1\r\nb\r\n$1\r\n2\r\n", hset)
    };
    assert_eq!(
      run(&store, &mut check, "HLEN p:h\r\nHGETALL p:h\r\n").await?,
      mid_expected
    );
    let final_reply = run(
      &store,
      &mut check,
      &format!("{retry}HLEN p:h\r\nHGETALL p:h\r\n"),
    )
    .await?;
    assert_eq!(
      final_reply,
      ":1\r\n:2\r\n*4\r\n$1\r\nb\r\n$1\r\n2\r\n$1\r\nc\r\n$1\r\n3\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn expired_hash_head_rebuilds_with_a_fresh_instance() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session();
    let k = meta_key(b"p:h");
    let old_instance = 0x1111_2222_3333_4444_5555_6666_7777_8888_u128;
    raw_put(&store, k.clone(), hash_head_value(1, old_instance, 1)).await?;
    let mut old_subkey = k.clone();
    old_subkey.push(b'H');
    old_subkey.extend_from_slice(&old_instance.to_le_bytes());
    old_subkey.extend_from_slice(b"a");
    raw_put(&store, old_subkey, b"old".to_vec()).await?;
    let reply = run(
      &store,
      &mut s,
      "HSET p:h a new\r\nHGET p:h a\r\nHLEN p:h\r\nPTTL p:h\r\n",
    )
    .await?;
    assert_eq!(reply, ":1\r\n$3\r\nnew\r\n:1\r\n:-1\r\n");
    let reply = run(&store, &mut s, "HGETALL p:h\r\n").await?;
    assert_eq!(reply, "*2\r\n$1\r\na\r\n$3\r\nnew\r\n");
    TestResult::Ok(())
  })
}

#[test]
fn hgetall_pages_bounded_batches_until_exhausted() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let stats = Rc::new(TxnStats::default());
    let store = CountingStore::new(Rc::clone(&stats)).with_scan_max_byte(192);
    let mut s = session();
    let mut expected = String::from("*10\r\n");
    let mut args = vec!["HSET".to_owned(), "p:h".to_owned()];
    for idx in 0..5_usize {
      let field = format!("f{idx}");
      let value = format!("value-{idx:0114}");
      args.push(field.clone());
      args.push(value.clone());
      expected.push_str(&format!(
        "${}\r\n{field}\r\n${}\r\n{value}\r\n",
        field.len(),
        value.len()
      ));
    }
    assert_eq!(run(&store, &mut s, &resp_request(&args)).await?, ":5\r\n");
    stats.reset();
    assert_eq!(run(&store, &mut s, "HGETALL p:h\r\n").await?, expected);
    let metrics = stats.metrics();
    assert!(metrics.scan_cnt >= 2, "{metrics:?}");
    assert_eq!(metrics.put_cnt, 0);
    assert_eq!(metrics.delete_cnt, 0);

    let k = meta_key(b"p:h");
    let raw = store
      .get(&k, None, None)
      .await?
      .ok_or("missing hash head")?;
    let mut extra = k.clone();
    extra.push(b'H');
    extra.extend_from_slice(&raw[10..26]);
    extra.extend_from_slice(b"extra");
    raw_put(&store, extra, b"orphan".to_vec()).await?;
    assert_eq!(
      run(&store, &mut s, "HGETALL p:h\r\n").await?,
      "-ERR storage error\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn reclaim_generation_removes_orphan_subkeys_and_keeps_new_hash() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(9);
    let tracker = GenerationTracker::new();
    let big_val_a = vec![b'1'; 300];
    let big_val_b = vec![b'2'; 300];
    let big_val_c = vec![b'3'; 600];
    let big_val_d = vec![b'4'; 600];
    let mut old = Receiver::open_for(&store, org, 1, "a:6379").await?;
    old
      .apply(
        vec![
          Action::FullResync(ReplPos::new([b'1'; 40], 100)),
          Action::Snapshot(SnapshotEntry {
            db_id: 0,
            key: b"h".to_vec(),
            expire_at_ms: None,
            value: SnapshotValue::Hash(vec![
              hash_field(b"a", &big_val_a),
              hash_field(b"b", &big_val_b),
            ]),
          }),
          Action::Streaming,
        ],
        100,
      )
      .await?;
    old
      .apply(
        vec![
          write(110, &[b"DEL", b"h"]),
          write(120, &[b"HSET", b"h", b"c", &big_val_c]),
        ],
        120,
      )
      .await?;
    let retired = old.checkpoint().ok_or("missing retired checkpoint")?;
    let mut current = Receiver::open_for(&store, org, 1, "a:6379").await?;
    current
      .apply(
        vec![
          Action::FullResync(ReplPos::new([b'2'; 40], 200)),
          Action::Snapshot(SnapshotEntry {
            db_id: 0,
            key: b"h".to_vec(),
            expire_at_ms: None,
            value: SnapshotValue::Hash(vec![hash_field(b"d", &big_val_d)]),
          }),
          Action::Streaming,
        ],
        200,
      )
      .await?;
    let visible = current.checkpoint().ok_or("missing visible checkpoint")?;
    assert!(retired.generation < visible.generation);
    let old_keys = generation_data_keys(&store, org, retired.generation).await?;
    assert_eq!(old_keys.len(), 4, "{old_keys:?}");
    let new_keys = generation_data_keys(&store, org, visible.generation).await?;
    assert_eq!(new_keys.len(), 2, "{new_keys:?}");

    let outcome = reclaim_generation(
      &store,
      org,
      retired.generation,
      &tracker,
      ReclaimCfg::default(),
    )
    .await?;
    assert!(outcome.is_done(), "{outcome:?}");
    assert!(
      generation_data_keys(&store, org, retired.generation)
        .await?
        .is_empty()
    );
    assert_eq!(
      generation_data_keys(&store, org, visible.generation)
        .await?
        .len(),
      2
    );
    let mut reader = replica_session(org, visible.generation);
    let big_str_d = str::from_utf8(&big_val_d)?;
    assert_eq!(
      run(&store, &mut reader, "HGETALL h\r\nHLEN h\r\nHGET h d\r\n").await?,
      format!("*2\r\n$1\r\nd\r\n$600\r\n{big_str_d}\r\n:1\r\n$600\r\n{big_str_d}\r\n")
    );
    TestResult::Ok(())
  })
}
