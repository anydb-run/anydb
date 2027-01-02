//! Integration tests for `VK3_20`: `HEXISTS`, `HGETDEL`, `HINCRBY`, `HINCRBYFLOAT`,
//! `HKEYS`, `HMGET`, `HMSET`, `HRANDFIELD`, `HSCAN`, `HSETNX`, `HSTRLEN`, `HVALS`.

use std::{error::Error, rc::Rc};

use anydb_base::{DatabaseId, OrgId, UserId};
use anydb_ddl::{VALKEY_SPACE_IDENTITY, ValkeyDbHead, valkey_meta_key};
use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::{KvStore, WriteCond, WriteItem, WriteOp};
use anydb_valkey_engine::{
  Access, Meter, Session,
  replica::{Checkpoint, Receiver},
};
use anydb_valkey_lua::ScriptStore;
use anydb_valkey_proto::RespVersion;
use anydb_valkey_repl::{ReplPos, ReplicaAction as Action, ReplicaApply, ReplicaWrite};
use hio::MockRuntime;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt, fnv1a64};

#[path = "hash_storage/support.rs"]
mod support;

use support::{CountingStore, TxnStats};

type TestResult = Result<(), Box<dyn Error>>;

fn session(prefix: &[u8]) -> Session {
  Session {
    org: OrgId::new(1),
    resource: DatabaseId::new(1),
    user: UserId::new(1),
    generation: 1,
    db: 0,
    access: Access {
      prefix: prefix.to_vec(),
      read: true,
      write: true,
      script: true,
      replica: false,
    },
    scripts: ScriptStore::new(),
    version: RespVersion::Resp2,
  }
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

async fn run_text<K: KvStore>(
  store: &K,
  sess: &mut Session,
  raw: &str,
) -> Result<String, Box<dyn Error>> {
  Ok(String::from_utf8(
    run_bytes(store, sess, raw.as_bytes()).await?,
  )?)
}

async fn assert_eq_cmd<K: KvStore>(
  store: &K,
  sess: &mut Session,
  cmd: &str,
  expected: &str,
) -> TestResult {
  assert_eq!(run_text(store, sess, cmd).await?, expected, "cmd={cmd:?}");
  TestResult::Ok(())
}

async fn assert_prefix_cmd<K: KvStore>(
  store: &K,
  sess: &mut Session,
  cmd: &str,
  prefix: &str,
) -> TestResult {
  let got = run_text(store, sess, cmd).await?;
  assert!(
    got.starts_with(prefix),
    "cmd={cmd:?} got={got:?} want={prefix:?}"
  );
  TestResult::Ok(())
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
  let len_bytes = parse_crlf(raw, pos)?;
  let len = str::from_utf8(&len_bytes)?.parse::<usize>()?;
  let end = pos.checked_add(len).ok_or("bulk length overflow")?;
  let body = raw.get(*pos..end).ok_or("truncated bulk body")?.to_vec();
  if raw.get(end..end + 2) != Some(b"\r\n") {
    return Err("missing bulk terminator".into());
  }
  *pos = end + 2;
  Ok(body)
}

type BulkList = Vec<Vec<u8>>;
type ScanReply = (Vec<u8>, BulkList);
type FieldPairs<'a> = Vec<(&'a [u8], &'a [u8])>;

fn parse_bulk_array(raw: &[u8], pos: &mut usize) -> Result<BulkList, Box<dyn Error>> {
  if raw.get(*pos) != Some(&b'*') {
    return Err(format!("expected array at {pos}").into());
  }
  *pos += 1;
  let count = str::from_utf8(&parse_crlf(raw, pos)?)?.parse::<usize>()?;
  let mut items = Vec::with_capacity(count);
  for _ in 0..count {
    items.push(parse_bulk(raw, pos)?);
  }
  Ok(items)
}

fn parse_scan_reply(raw: &[u8]) -> Result<ScanReply, Box<dyn Error>> {
  let mut pos = 0_usize;
  if raw.get(pos) != Some(&b'*') {
    return Err("expected outer scan array".into());
  }
  pos += 1;
  assert_eq!(parse_crlf(raw, &mut pos)?, b"2");
  let cursor = parse_bulk(raw, &mut pos)?;
  let items = parse_bulk_array(raw, &mut pos)?;
  assert_eq!(pos, raw.len());
  Ok((cursor, items))
}

fn meta_key(raw: &[u8]) -> Vec<u8> {
  let head = ValkeyDbHead::new(OrgId::new(1), 1, VALKEY_SPACE_IDENTITY, 0);
  valkey_meta_key(head, fnv1a64(raw).to_be_bytes(), raw)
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

fn write_action(offset: u64, cmd: &[&[u8]]) -> Action {
  Action::Write(ReplicaWrite {
    offset: Some(offset),
    arg_li: cmd.iter().map(|part| part.to_vec()).collect(),
  })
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
    version: RespVersion::Resp2,
  }
}

#[test]
fn hexists_hstrlen_and_hmget_batch_read_semantics() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let stats = Rc::new(TxnStats::default());
    let store = CountingStore::new(Rc::clone(&stats));
    let mut s = session(b"p:");
    let seed = [
      b"HSET".as_slice(),
      b"p:h",
      b"a",
      b"1",
      b"b",
      b"two",
      b"empty",
      b"",
      b"bin",
      b"\x00\x01\xff",
    ];
    assert_eq_cmd(&store, &mut s, "HEXISTS p:missing f\r\n", ":0\r\n").await?;
    assert_eq_cmd(&store, &mut s, "HSTRLEN p:missing f\r\n", ":0\r\n").await?;
    assert_eq_cmd(
      &store,
      &mut s,
      "HMGET p:missing a b\r\n",
      "*2\r\n$-1\r\n$-1\r\n",
    )
    .await?;
    assert_eq!(
      run_bytes(&store, &mut s, &resp_cmd(&seed)).await?,
      b":4\r\n"
    );
    for (cmd, expected) in [
      ("HEXISTS p:h empty\r\n", ":1\r\n"),
      ("HEXISTS p:h miss\r\n", ":0\r\n"),
      ("HSTRLEN p:h empty\r\n", ":0\r\n"),
      ("HSTRLEN p:h miss\r\n", ":0\r\n"),
      ("HSTRLEN p:h bin\r\n", ":3\r\n"),
    ] {
      assert_eq_cmd(&store, &mut s, cmd, expected).await?;
    }

    stats.reset();
    assert_eq_cmd(
      &store,
      &mut s,
      "HMGET p:h a b a miss\r\n",
      "*4\r\n$1\r\n1\r\n$3\r\ntwo\r\n$1\r\n1\r\n$-1\r\n",
    )
    .await?;
    let m1 = stats.metrics();
    assert_eq!((m1.scan_cnt, m1.get_cnt), (0, 1));

    stats.reset();
    assert_eq_cmd(
      &store,
      &mut s,
      "HMGET p:h miss c c b a\r\n",
      "*5\r\n$-1\r\n$-1\r\n$-1\r\n$3\r\ntwo\r\n$1\r\n1\r\n",
    )
    .await?;
    let m2 = stats.metrics();
    assert_eq!((m2.scan_cnt, m2.get_cnt), (0, 1));

    stats.reset();
    assert_eq_cmd(&store, &mut s, "HSTRLEN p:h b\r\n", ":3\r\n").await?;
    let ms = stats.metrics();
    assert_eq!((ms.scan_cnt, ms.get_cnt), (0, 1));

    assert_eq_cmd(&store, &mut s, "SET p:s val\r\n", "+OK\r\n").await?;
    for cmd in ["HEXISTS p:s a\r\n", "HSTRLEN p:s a\r\n", "HMGET p:s a\r\n"] {
      assert_prefix_cmd(&store, &mut s, cmd, "-WRONGTYPE").await?;
    }
    assert_prefix_cmd(&store, &mut s, "HEXISTS other:k a\r\n", "-NOPERM").await?;
    TestResult::Ok(())
  })
}

#[test]
fn hmset_hsetnx_and_hgetdel_preserve_ttl_and_handle_duplicates() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let stats = Rc::new(TxnStats::default());
    let store = CountingStore::new(Rc::clone(&stats));
    let mut s = session(b"p:");

    assert_eq_cmd(
      &store,
      &mut s,
      "HMSET p:h a 1 a 2 b 3\r\nHMGET p:h a b\r\nHLEN p:h\r\nPEXPIRE p:h 60000\r\n",
      "+OK\r\n*2\r\n$1\r\n2\r\n$1\r\n3\r\n:2\r\n:1\r\n",
    )
    .await?;
    assert_eq_cmd(
      &store,
      &mut s,
      "HMSET p:h b 4 c 5 c 6\r\nHMGET p:h a b c\r\n",
      "+OK\r\n*3\r\n$1\r\n2\r\n$1\r\n4\r\n$1\r\n6\r\n",
    )
    .await?;
    assert_ne!(run_text(&store, &mut s, "PTTL p:h\r\n").await?, ":-1\r\n");

    let empty_setnx = resp_cmd(&[b"HSETNX", b"p:h", b"d", b""]);
    assert_eq!(run_bytes(&store, &mut s, &empty_setnx).await?, b":1\r\n");
    assert_eq_cmd(
      &store,
      &mut s,
      "HSETNX p:h d x\r\nHGET p:h d\r\n",
      ":0\r\n$0\r\n\r\n",
    )
    .await?;
    assert_ne!(run_text(&store, &mut s, "PTTL p:h\r\n").await?, ":-1\r\n");
    assert_eq_cmd(
      &store,
      &mut s,
      "HSETNX p:new f v\r\nHGET p:new f\r\n",
      ":1\r\n$1\r\nv\r\n",
    )
    .await?;
    assert_eq_cmd(
      &store,
      &mut s,
      "HGETDEL p:missing FIELDS 2 a b\r\n",
      "*2\r\n$-1\r\n$-1\r\n",
    )
    .await?;

    stats.reset();
    assert_eq_cmd(
      &store,
      &mut s,
      "HGETDEL p:h FIELDS 4 a b a miss\r\n",
      "*4\r\n$1\r\n2\r\n$1\r\n4\r\n$-1\r\n$-1\r\n",
    )
    .await?;
    let md = stats.metrics();
    assert_eq!((md.scan_cnt, md.get_cnt, md.delete_cnt), (0, 1, 0));
    assert_ne!(run_text(&store, &mut s, "PTTL p:h\r\n").await?, ":-1\r\n");

    assert_eq_cmd(
      &store,
      &mut s,
      "HGETDEL p:h FIELDS 3 c c d\r\nEXISTS p:h\r\n",
      "*3\r\n$1\r\n6\r\n$-1\r\n$0\r\n\r\n:0\r\n",
    )
    .await?;
    for (cmd, expected) in [
      ("HGETDEL p:h BAD 1 a\r\n", "-ERR syntax error\r\n"),
      (
        "HGETDEL p:h FIELDS 0 a\r\n",
        "-ERR Parameter `numfields` should be greater than 0\r\n",
      ),
      (
        "HGETDEL p:h FIELDS -1 a\r\n",
        "-ERR Parameter `numfields` should be greater than 0\r\n",
      ),
      (
        "HGETDEL p:h FIELDS 2 a\r\n",
        "-ERR The `numfields` parameter should match the number of arguments\r\n",
      ),
      (
        "HGETDEL p:h FIELDS 1 a b\r\n",
        "-ERR The `numfields` parameter should match the number of arguments\r\n",
      ),
      ("HMSET p:h a\r\n", "-ERR syntax error\r\n"),
    ] {
      assert_eq_cmd(&store, &mut s, cmd, expected).await?;
    }
    TestResult::Ok(())
  })
}

#[test]
fn hincrby_and_hincrbyfloat_cover_formats_ttl_and_errors() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(b"p:");

    assert_eq_cmd(
      &store,
      &mut s,
      "HINCRBY p:i n 5\r\nPEXPIRE p:i 60000\r\nHINCRBY p:i n -2\r\nHINCRBY p:i m 7\r\n",
      ":5\r\n:1\r\n:3\r\n:7\r\n",
    )
    .await?;
    assert_ne!(run_text(&store, &mut s, "PTTL p:i\r\n").await?, ":-1\r\n");
    assert_eq_cmd(
      &store,
      &mut s,
      &format!("HSET p:i max {}\r\n", i64::MAX),
      ":1\r\n",
    )
    .await?;
    assert_eq_cmd(
      &store,
      &mut s,
      "HINCRBY p:i max 1\r\n",
      "-ERR increment or decrement would overflow\r\n",
    )
    .await?;
    assert_eq_cmd(&store, &mut s, "HSET p:i txt abc\r\n", ":1\r\n").await?;
    assert_eq_cmd(
      &store,
      &mut s,
      "HINCRBY p:i txt 1\r\n",
      "-ERR hash value is not an integer\r\n",
    )
    .await?;
    assert_eq_cmd(
      &store,
      &mut s,
      "HINCRBY p:i n +1\r\n",
      "-ERR value is not an integer or out of range\r\n",
    )
    .await?;

    s.version = RespVersion::Resp3;
    assert_eq_cmd(
      &store,
      &mut s,
      "HINCRBYFLOAT p:f a 5.0e3\r\nPEXPIRE p:f 60000\r\nHINCRBYFLOAT p:f a 2.0e2\r\n\
       HINCRBYFLOAT p:f z -0.0\r\nHINCRBYFLOAT p:f b 1.500\r\nHINCRBYFLOAT p:f b -1.5\r\n",
      "$4\r\n5000\r\n:1\r\n$4\r\n5200\r\n$1\r\n0\r\n$3\r\n1.5\r\n$1\r\n0\r\n",
    )
    .await?;
    assert_ne!(run_text(&store, &mut s, "PTTL p:f\r\n").await?, ":-1\r\n");

    let big_raw = run_bytes(&store, &mut s, b"HINCRBYFLOAT p:f big 1e308\r\n").await?;
    let mut pos = 0;
    let big_val = parse_bulk(&big_raw, &mut pos)?;
    assert_eq!(pos, big_raw.len());
    assert_eq!(str::from_utf8(&big_val)?.parse::<f64>()?, 1e308);
    assert_eq_cmd(&store, &mut s, "HSET p:f bad xyz\r\n", ":1\r\n").await?;
    for (cmd, expected) in [
      (
        "HINCRBYFLOAT p:f bad 1\r\n",
        "-ERR hash value is not a float\r\n",
      ),
      (
        "HINCRBYFLOAT p:f big 1e308\r\n",
        "-ERR increment would produce NaN or Infinity\r\n",
      ),
      (
        "HINCRBYFLOAT p:f a inf\r\n",
        "-ERR increment would produce NaN or Infinity\r\n",
      ),
      (
        "HINCRBYFLOAT p:f a nan\r\n",
        "-ERR value is not a valid float\r\n",
      ),
    ] {
      assert_eq_cmd(&store, &mut s, cmd, expected).await?;
    }
    for bad in [b" 1".as_slice(), b"1\0"] {
      assert_eq!(
        run_bytes(
          &store,
          &mut s,
          &resp_cmd(&[b"HINCRBYFLOAT", b"p:f", b"a", bad])
        )
        .await?,
        b"-ERR value is not a valid float\r\n"
      );
    }
    TestResult::Ok(())
  })
}

#[test]
fn hkeys_hvals_and_hscan_page_prefix_overlapping_fields() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let stats = Rc::new(TxnStats::default());
    let store = CountingStore::yielding(Rc::clone(&stats)).with_scan_max_byte(96);
    let mut s = session(b"p:");
    let extra_fields: Vec<Vec<u8>> = (0..28_u8)
      .map(|i| format!("z{i:02}").into_bytes())
      .collect();
    let mut seed: FieldPairs<'_> = vec![
      (b"a", b"va-000000"),
      (b"a\0", b"va0-00000"),
      (b"a\0\0", b"va00-0000"),
      (b"b", b"vb-000000"),
      (b"c", b"vc-000000"),
    ];
    seed.extend(extra_fields.iter().map(|f| (f.as_slice(), b"0".as_slice())));
    let mut parts: Vec<&[u8]> = vec![b"HSET", b"p:h"];
    let mut expected_map: HashMap<Vec<u8>, Vec<u8>> = HashMap::new();
    for &(field, val) in &seed {
      parts.extend_from_slice(&[field, val]);
      expected_map.insert(field.to_vec(), val.to_vec());
    }
    assert_eq!(
      run_bytes(&store, &mut s, &resp_cmd(&parts)).await?,
      b":33\r\n"
    );

    stats.reset();
    let keys_raw = run_bytes(&store, &mut s, b"HKEYS p:h\r\n").await?;
    let mut pos = 0;
    let keys = parse_bulk_array(&keys_raw, &mut pos)?;
    assert_eq!(pos, keys_raw.len());
    assert!(stats.metrics().scan_cnt >= 2);
    let expected_keys: HashSet<Vec<u8>> = seed.iter().map(|(f, _)| f.to_vec()).collect();
    assert_eq!(keys.into_iter().collect::<HashSet<_>>(), expected_keys);

    stats.reset();
    let vals_raw = run_bytes(&store, &mut s, b"HVALS p:h\r\n").await?;
    let mut pos = 0;
    let vals = parse_bulk_array(&vals_raw, &mut pos)?;
    assert_eq!(pos, vals_raw.len());
    assert!(stats.metrics().scan_cnt >= 2);
    let expected_vals: HashSet<Vec<u8>> = seed.iter().map(|(_, v)| v.to_vec()).collect();
    assert_eq!(vals.into_iter().collect::<HashSet<_>>(), expected_vals);

    let mut cursor = b"0".to_vec();
    let mut collected = HashMap::new();
    for _ in 0..40 {
      let raw = run_bytes(
        &store,
        &mut s,
        &resp_cmd(&[b"HSCAN", b"p:h", &cursor, b"COUNT", b"2"]),
      )
      .await?;
      let (next, items) = parse_scan_reply(&raw)?;
      assert!(items.len().is_multiple_of(2));
      for pair in items.as_chunks::<2>().0 {
        assert!(collected.insert(pair[0].clone(), pair[1].clone()).is_none());
      }
      if next == b"0" {
        break;
      }
      cursor = next;
    }
    assert_eq!(collected, expected_map);

    let match_req: [&[u8]; 8] = [
      b"HSCAN",
      b"p:h",
      b"0",
      b"MATCH",
      b"b*",
      b"COUNT",
      b"1",
      b"NOVALUES",
    ];
    let (next, items) = parse_scan_reply(&run_bytes(&store, &mut s, &resp_cmd(&match_req)).await?)?;
    assert_ne!(next, b"0");
    assert!(items.is_empty());

    let noval_req: [&[u8]; 8] = [
      b"HSCAN",
      b"p:h",
      b"0",
      b"NOVALUES",
      b"MATCH",
      b"a*",
      b"COUNT",
      b"100",
    ];
    let (next, items) = parse_scan_reply(&run_bytes(&store, &mut s, &resp_cmd(&noval_req)).await?)?;
    assert_eq!(next, b"0");
    assert_eq!(
      items.into_iter().collect::<HashSet<_>>(),
      [b"a".to_vec(), b"a\0".to_vec(), b"a\0\0".to_vec()]
        .into_iter()
        .collect::<HashSet<_>>()
    );
    for (cmd, expected) in [
      ("HSCAN p:h abc\r\n", "-ERR invalid cursor\r\n"),
      ("HSCAN p:h -1\r\n", "-ERR invalid cursor\r\n"),
      ("HSCAN p:h +0\r\n", "-ERR invalid cursor\r\n"),
      ("HSCAN p:h 0 COUNT 0\r\n", "-ERR syntax error\r\n"),
      ("HSCAN p:h 0 BAD\r\n", "-ERR syntax error\r\n"),
      ("HSCAN p:missing 0\r\n", "*2\r\n$1\r\n0\r\n*0\r\n"),
      ("HSCAN p:h c:zzzz\r\n", "*2\r\n$1\r\n0\r\n*0\r\n"),
    ] {
      assert_eq_cmd(&store, &mut s, cmd, expected).await?;
    }

    let k = meta_key(b"p:h");
    let raw = store.get(&k, None, None).await?.ok_or("missing head")?;
    let mut orphan = k.clone();
    orphan.push(b'H');
    orphan.extend_from_slice(&raw[10..26]);
    orphan.extend_from_slice(b"extra");
    raw_put(&store, orphan, b"bad".to_vec()).await?;
    assert_eq_cmd(&store, &mut s, "HKEYS p:h\r\n", "-ERR storage error\r\n").await?;
    assert_eq_cmd(&store, &mut s, "HVALS p:h\r\n", "-ERR storage error\r\n").await?;
    TestResult::Ok(())
  })
}

#[test]
fn hrandfield_covers_unique_replacement_resp2_and_resp3() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let stats = Rc::new(TxnStats::default());
    let store = CountingStore::new(Rc::clone(&stats)).with_scan_max_byte(96);
    let mut s = session(b"p:");
    assert_eq_cmd(&store, &mut s, "HRANDFIELD p:missing\r\n", "$-1\r\n").await?;
    assert_eq_cmd(
      &store,
      &mut s,
      "HRANDFIELD p:missing 2 WITHVALUES\r\n",
      "*0\r\n",
    )
    .await?;
    assert_eq_cmd(
      &store,
      &mut s,
      "HRANDFIELD p:missing 1 BAD\r\n",
      "-ERR syntax error\r\n",
    )
    .await?;
    assert_eq_cmd(
      &store,
      &mut s,
      "HSET p:h f1 v1 f2 v2 f3 v3 f4 v4\r\n",
      ":4\r\n",
    )
    .await?;
    let expected: HashMap<Vec<u8>, Vec<u8>> = [
      (b"f1".to_vec(), b"v1".to_vec()),
      (b"f2".to_vec(), b"v2".to_vec()),
      (b"f3".to_vec(), b"v3".to_vec()),
      (b"f4".to_vec(), b"v4".to_vec()),
    ]
    .into_iter()
    .collect();

    let single_raw = run_bytes(&store, &mut s, b"HRANDFIELD p:h\r\n").await?;
    let mut pos = 0;
    let single = parse_bulk(&single_raw, &mut pos)?;
    assert_eq!(pos, single_raw.len());
    assert!(expected.contains_key(&single));
    assert_eq_cmd(
      &store,
      &mut s,
      "HRANDFIELD p:h 0\r\nHRANDFIELD p:h 0 WITHVALUES\r\n",
      "*0\r\n*0\r\n",
    )
    .await?;

    stats.reset();
    let uniq_raw = run_bytes(&store, &mut s, b"HRANDFIELD p:h 10\r\n").await?;
    assert_eq!(stats.metrics().scan_cnt, 0);
    assert_eq!(stats.metrics().get_cnt, 1);
    let mut pos = 0;
    let uniq = parse_bulk_array(&uniq_raw, &mut pos)?;
    assert_eq!(pos, uniq_raw.len());
    assert_eq!(uniq.len(), 4);
    assert_eq!(uniq.into_iter().collect::<HashSet<_>>().len(), 4);

    let resp2_vals = run_bytes(&store, &mut s, b"HRANDFIELD p:h 3 WITHVALUES\r\n").await?;
    let mut pos = 0;
    let flat = parse_bulk_array(&resp2_vals, &mut pos)?;
    assert_eq!(pos, resp2_vals.len());
    assert_eq!(flat.len(), 6);
    let mut seen = HashSet::new();
    for pair in flat.as_chunks::<2>().0 {
      assert!(seen.insert(pair[0].clone()));
      assert_eq!(expected.get(&pair[0]), Some(&pair[1]));
    }

    s.version = RespVersion::Resp3;
    let resp3_vals = run_bytes(&store, &mut s, b"HRANDFIELD p:h -5 WITHVALUES\r\n").await?;
    let mut pos = 0;
    assert_eq!(resp3_vals.get(pos), Some(&b'*'));
    pos += 1;
    let outer = str::from_utf8(&parse_crlf(&resp3_vals, &mut pos)?)?.parse::<usize>()?;
    assert_eq!(outer, 5);
    for _ in 0..outer {
      let pair = parse_bulk_array(&resp3_vals, &mut pos)?;
      assert_eq!(pair.len(), 2);
      assert_eq!(expected.get(&pair[0]), Some(&pair[1]));
    }
    assert_eq!(pos, resp3_vals.len());
    assert_eq_cmd(
      &store,
      &mut s,
      &format!("HRANDFIELD p:h {}\r\n", i64::MIN),
      "-ERR value is out of range\r\n",
    )
    .await?;
    assert_eq_cmd(&store, &mut s, "SET p:s val\r\n", "+OK\r\n").await?;
    assert_prefix_cmd(&store, &mut s, "HRANDFIELD p:s 1\r\n", "-WRONGTYPE").await?;
    TestResult::Ok(())
  })
}

#[test]
fn replica_replay_and_lua_rollback_keep_hash_consistent() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(11);
    let mut rx = Receiver::open(&store, org).await?;
    rx.apply(
      vec![
        Action::FullResync(ReplPos::new([b'a'; 40], 100)),
        Action::Streaming,
      ],
      100,
    )
    .await?;
    let w = write_action;
    rx.apply(
      vec![
        w(110, &[b"HMSET", b"h", b"a", b"1", b"b", b"2"]),
        w(120, &[b"HSETNX", b"h", b"b", b"9"]),
        w(130, &[b"HSETNX", b"h", b"c", b"3"]),
        w(140, &[b"HINCRBY", b"h", b"a", b"4"]),
        w(150, &[b"HINCRBYFLOAT", b"h", b"f", b"1.25"]),
        w(160, &[b"HGETDEL", b"h", b"FIELDS", b"1", b"b"]),
      ],
      160,
    )
    .await?;
    let cp = rx.checkpoint().ok_or("missing checkpoint")?;
    assert_eq!(cp.pos.offset, 160);
    assert_eq!(Checkpoint::load(&store, org).await?, Some(cp));
    let mut reader = replica_session(org, cp.generation);
    let r_rep = run_text(&store, &mut reader, "HMGET h a b c f\r\nHLEN h\r\n").await?;
    assert_eq!(
      r_rep,
      "*4\r\n$1\r\n5\r\n$-1\r\n$1\r\n3\r\n$4\r\n1.25\r\n:3\r\n"
    );

    let local = MemKvStore::new();
    let mut s = session(b"p:");
    assert_eq_cmd(&local, &mut s, "HSET p:r a 1 b 2\r\n", ":2\r\n").await?;
    let err = run_text(
      &local,
      &mut s,
      "EVAL \"redis.call('HINCRBY', KEYS[1], 'a', 10); \
       redis.call('HSETNX', KEYS[1], 'c', '3'); \
       redis.call('HGETDEL', KEYS[1], 'FIELDS', 1, 'b'); \
       error('boom')\" 1 p:r\r\n",
    )
    .await?;
    assert_eq!(err, format!("-ERR lua error value: Str({:?})\r\n", b"boom"));
    let l_rep = run_text(&local, &mut s, "HMGET p:r a b c\r\nHLEN p:r\r\n").await?;
    assert_eq!(l_rep, "*3\r\n$1\r\n1\r\n$1\r\n2\r\n$-1\r\n:2\r\n");
    TestResult::Ok(())
  })
}
