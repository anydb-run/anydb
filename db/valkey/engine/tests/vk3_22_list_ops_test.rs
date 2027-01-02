//! Integration tests for `VK3_22`: list indexing and range editing commands.

use core::future::Future;
use std::error::Error;

use anydb_base::{DatabaseId, OrgId, UserId};
use anydb_ddl::{VALKEY_SPACE_IDENTITY, ValkeyDbHead, valkey_meta_key};
use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::{KeyRange, KvBatch, KvStore, KvTxn};
use anydb_valkey_engine::{Access, Meter, Session};
use anydb_valkey_lua::ScriptStore;
use hio::MockRuntime;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;
use ihash::fnv1a64;

type TestResult = Result<(), Box<dyn Error>>;

const LIST_CHUNK_MAX_ITEMS: usize = 64;
const LIST_SUBKEY_TAG: u8 = b'L';
const WRONGTYPE_ERR: &str =
  "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";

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

async fn exec<K: KvStore, I, S>(
  store: &K,
  session: &mut Session,
  items: I,
) -> Result<String, Box<dyn Error>>
where
  I: IntoIterator<Item = S>,
  S: AsRef<str>,
{
  let items = items.into_iter().collect::<Vec<_>>();
  let mut raw = format!("*{}\r\n", items.len());
  for item in &items {
    let s = item.as_ref();
    raw.push_str(&format!("${}\r\n{s}\r\n", s.len()));
  }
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

fn bulk(s: &str) -> String {
  format!("${}\r\n{s}\r\n", s.len())
}

fn int_array(nums: &[i64]) -> String {
  let mut out = format!("*{}\r\n", nums.len());
  for n in nums {
    out.push_str(&format!(":{n}\r\n"));
  }
  out
}

fn bulk_array(items: &[String]) -> String {
  let mut out = format!("*{}\r\n", items.len());
  for item in items {
    out.push_str(&bulk(item));
  }
  out
}

fn meta_key(raw: &[u8]) -> Vec<u8> {
  let head = ValkeyDbHead::new(OrgId::new(1), 1, VALKEY_SPACE_IDENTITY, 0);
  valkey_meta_key(head, fnv1a64(raw).to_be_bytes(), raw)
}

async fn count_list_chunks(store: &MemKvStore, raw_key: &[u8]) -> Result<usize, Box<dyn Error>> {
  let txn = store.begin(None).await?;
  let Some(head_raw) = txn.get(&meta_key(raw_key), None).await? else {
    txn.rollback().await?;
    return Ok(0);
  };
  let instance: [u8; 16] = head_raw[10..26].try_into()?;
  let mut prefix = meta_key(raw_key);
  prefix.push(LIST_SUBKEY_TAG);
  prefix.extend_from_slice(&instance);
  let mut end = prefix.clone();
  while end.last() == Some(&u8::MAX) {
    end.pop();
  }
  if let Some(last) = end.last_mut() {
    *last += 1;
  }
  let mut batch = KvBatch::new();
  txn
    .scan_into(&KeyRange::forward(prefix, end, 4096), &mut batch, None)
    .await?;
  let count = batch.iter().count();
  txn.rollback().await?;
  Ok(count)
}

async fn assert_has_ttl(store: &MemKvStore, s: &mut Session, key: &str) -> TestResult {
  let ttl = exec(store, s, ["TTL", key]).await?;
  assert!(ttl.starts_with(':') && ttl != ":-1\r\n" && ttl != ":-2\r\n");
  Ok(())
}

async fn lrange_all(
  store: &MemKvStore,
  s: &mut Session,
  key: &str,
) -> Result<String, Box<dyn Error>> {
  exec(store, s, ["LRANGE", key, "0", "-1"]).await
}

fn block_on<F: Future<Output = TestResult>>(f: F) -> TestResult {
  MockRuntime::new()?.block_on(f)
}

#[test]
fn lindex_and_lset_edges() -> TestResult {
  block_on(async {
    let store = MemKvStore::new();
    let mut s = session();

    assert_eq!(
      exec(&store, &mut s, ["LINDEX", "p:miss", "0"]).await?,
      "$-1\r\n"
    );
    assert_eq!(
      exec(&store, &mut s, ["LINDEX", "p:miss", "abc"]).await?,
      "$-1\r\n"
    );
    assert_eq!(
      exec(&store, &mut s, ["LSET", "p:miss", "0", "x"]).await?,
      "-ERR no such key\r\n"
    );
    assert_eq!(
      exec(&store, &mut s, ["SET", "p:str", "v"]).await?,
      "+OK\r\n"
    );
    assert_eq!(
      exec(&store, &mut s, ["LINDEX", "p:str", "0"]).await?,
      WRONGTYPE_ERR
    );
    assert_eq!(
      exec(&store, &mut s, ["LINDEX", "p:str", "abc"]).await?,
      WRONGTYPE_ERR
    );
    assert_eq!(
      exec(&store, &mut s, ["LSET", "p:str", "0", "v2"]).await?,
      WRONGTYPE_ERR
    );

    let items: Vec<String> = (0..150).map(|i| format!("v{i}")).collect();
    let mut push = vec!["RPUSH".to_owned(), "p:l".to_owned()];
    push.extend(items.iter().cloned());
    assert_eq!(exec(&store, &mut s, &push).await?, ":150\r\n");

    assert_eq!(
      exec(&store, &mut s, ["LINDEX", "p:l", "0"]).await?,
      bulk("v0")
    );
    assert_eq!(
      exec(&store, &mut s, ["LINDEX", "p:l", "63"]).await?,
      bulk("v63")
    );
    assert_eq!(
      exec(&store, &mut s, ["LINDEX", "p:l", "64"]).await?,
      bulk("v64")
    );
    assert_eq!(
      exec(&store, &mut s, ["LINDEX", "p:l", "-1"]).await?,
      bulk("v149")
    );
    assert_eq!(
      exec(&store, &mut s, ["LINDEX", "p:l", "-150"]).await?,
      bulk("v0")
    );
    assert_eq!(
      exec(&store, &mut s, ["LINDEX", "p:l", "150"]).await?,
      "$-1\r\n"
    );
    assert_eq!(
      exec(&store, &mut s, ["LINDEX", "p:l", "-151"]).await?,
      "$-1\r\n"
    );
    assert_eq!(
      exec(&store, &mut s, ["LINDEX", "p:l", "-9223372036854775808"]).await?,
      "$-1\r\n"
    );
    assert_eq!(
      exec(&store, &mut s, ["LINDEX", "p:l", "abc"]).await?,
      "-ERR value is not an integer or out of range\r\n"
    );

    assert_eq!(
      exec(&store, &mut s, ["EXPIRE", "p:l", "300"]).await?,
      ":1\r\n"
    );
    assert_eq!(
      exec(&store, &mut s, ["LSET", "p:l", "64", "mid"]).await?,
      "+OK\r\n"
    );
    assert_eq!(
      exec(&store, &mut s, ["LINDEX", "p:l", "64"]).await?,
      bulk("mid")
    );
    assert_eq!(
      exec(&store, &mut s, ["LSET", "p:l", "-1", "tail"]).await?,
      "+OK\r\n"
    );
    assert_eq!(
      exec(&store, &mut s, ["LINDEX", "p:l", "149"]).await?,
      bulk("tail")
    );
    assert_eq!(
      exec(&store, &mut s, ["LSET", "p:l", "150", "bad"]).await?,
      "-ERR index out of range\r\n"
    );
    assert_eq!(
      exec(&store, &mut s, ["LSET", "p:l", "-151", "bad"]).await?,
      "-ERR index out of range\r\n"
    );
    let big = "Z".repeat(20 * 1024);
    assert_eq!(
      exec(&store, &mut s, ["LSET", "p:l", "65", &big]).await?,
      "+OK\r\n"
    );
    assert_eq!(
      exec(&store, &mut s, ["LINDEX", "p:l", "65"]).await?,
      bulk(&big)
    );
    assert_eq!(
      exec(&store, &mut s, ["LINDEX", "p:l", "64"]).await?,
      bulk("mid")
    );
    assert_eq!(
      exec(&store, &mut s, ["LINDEX", "p:l", "66"]).await?,
      bulk("v66")
    );
    assert_has_ttl(&store, &mut s, "p:l").await
  })
}

#[test]
fn linsert_full_chunk_and_duplicates() -> TestResult {
  block_on(async {
    let store = MemKvStore::new();
    let mut s = session();

    assert_eq!(
      exec(&store, &mut s, ["LINSERT", "p:miss", "BEFORE", "a", "b"]).await?,
      ":0\r\n"
    );
    assert_eq!(
      exec(&store, &mut s, ["LINSERT", "p:miss", "MIDDLE", "a", "b"]).await?,
      "-ERR syntax error\r\n"
    );

    assert_eq!(
      exec(&store, &mut s, ["RPUSH", "p:dup", "a", "b", "b", "c"]).await?,
      ":4\r\n"
    );
    assert_eq!(
      exec(&store, &mut s, ["EXPIRE", "p:dup", "300"]).await?,
      ":1\r\n"
    );
    assert_eq!(
      exec(&store, &mut s, ["LINSERT", "p:dup", "before", "b", "x"]).await?,
      ":5\r\n"
    );
    assert_eq!(
      exec(&store, &mut s, ["LINSERT", "p:dup", "after", "b", "y"]).await?,
      ":6\r\n"
    );
    assert_eq!(
      exec(&store, &mut s, ["LINSERT", "p:dup", "BEFORE", "nope", "z"]).await?,
      ":-1\r\n"
    );
    let expected: Vec<String> = ["a", "x", "b", "y", "b", "c"]
      .into_iter()
      .map(str::to_owned)
      .collect();
    assert_eq!(
      lrange_all(&store, &mut s, "p:dup").await?,
      bulk_array(&expected)
    );
    assert_has_ttl(&store, &mut s, "p:dup").await?;

    let mut expected_full: Vec<String> = (0..LIST_CHUNK_MAX_ITEMS * 2)
      .map(|i| format!("i{i}"))
      .collect();
    let mut push = vec!["RPUSH".to_owned(), "p:full".to_owned()];
    push.extend(expected_full.iter().cloned());
    assert_eq!(exec(&store, &mut s, &push).await?, ":128\r\n");
    assert_eq!(count_list_chunks(&store, b"p:full").await?, 2);
    assert_eq!(
      exec(&store, &mut s, ["LINSERT", "p:full", "AFTER", "i30", "NEW"]).await?,
      ":129\r\n"
    );
    expected_full.insert(31, "NEW".to_owned());
    assert_eq!(count_list_chunks(&store, b"p:full").await?, 3);
    assert_eq!(
      lrange_all(&store, &mut s, "p:full").await?,
      bulk_array(&expected_full)
    );
    Ok(())
  })
}

#[test]
fn lpos_rank_count_maxlen_and_errors() -> TestResult {
  block_on(async {
    let store = MemKvStore::new();
    let mut s = session();

    assert_eq!(
      exec(&store, &mut s, ["LPOS", "p:miss", "a"]).await?,
      "$-1\r\n"
    );
    assert_eq!(
      exec(&store, &mut s, ["LPOS", "p:miss", "a", "COUNT", "0"]).await?,
      "*0\r\n"
    );
    assert_eq!(
      exec(&store, &mut s, ["LPOS", "p:miss", "a", "RANK", "0"]).await?,
      "-ERR RANK can't be zero: use 1 to start from the first match, 2 from the second ... or use negative to start from the end of the list\r\n"
    );
    assert_eq!(
      exec(
        &store,
        &mut s,
        ["LPOS", "p:miss", "a", "RANK", "-9223372036854775808"]
      )
      .await?,
      "-ERR value is out of range, value must between -9223372036854775807 and 9223372036854775807\r\n"
    );
    assert_eq!(
      exec(&store, &mut s, ["LPOS", "p:miss", "a", "COUNT", "-1"]).await?,
      "-ERR COUNT can't be negative\r\n"
    );
    assert_eq!(
      exec(&store, &mut s, ["LPOS", "p:miss", "a", "MAXLEN", "-1"]).await?,
      "-ERR MAXLEN can't be negative\r\n"
    );
    assert_eq!(
      exec(&store, &mut s, ["LPOS", "p:miss", "a", "BOGUS", "1"]).await?,
      "-ERR syntax error\r\n"
    );

    let mut push = vec!["RPUSH".to_owned(), "p:pos".to_owned()];
    push.extend((0..130).map(|i| {
      if matches!(i, 0 | 63 | 64 | 129) {
        "a".to_owned()
      } else {
        format!("x{i}")
      }
    }));
    assert_eq!(exec(&store, &mut s, &push).await?, ":130\r\n");

    assert_eq!(
      exec(&store, &mut s, ["LPOS", "p:pos", "a"]).await?,
      ":0\r\n"
    );
    assert_eq!(
      exec(&store, &mut s, ["LPOS", "p:pos", "a", "RANK", "2"]).await?,
      ":63\r\n"
    );
    assert_eq!(
      exec(&store, &mut s, ["LPOS", "p:pos", "a", "RANK", "-1"]).await?,
      ":129\r\n"
    );
    assert_eq!(
      exec(
        &store,
        &mut s,
        ["LPOS", "p:pos", "a", "RANK", "-1", "COUNT", "2"]
      )
      .await?,
      int_array(&[129, 64])
    );
    assert_eq!(
      exec(&store, &mut s, ["LPOS", "p:pos", "a", "COUNT", "0"]).await?,
      int_array(&[0, 63, 64, 129])
    );
    assert_eq!(
      exec(
        &store,
        &mut s,
        ["LPOS", "p:pos", "a", "RANK", "2", "COUNT", "0"]
      )
      .await?,
      int_array(&[63, 64, 129])
    );
    assert_eq!(
      exec(
        &store,
        &mut s,
        ["LPOS", "p:pos", "a", "MAXLEN", "63", "COUNT", "0"]
      )
      .await?,
      int_array(&[0])
    );
    assert_eq!(
      exec(
        &store,
        &mut s,
        ["LPOS", "p:pos", "a", "MAXLEN", "64", "COUNT", "0"]
      )
      .await?,
      int_array(&[0, 63])
    );
    assert_eq!(
      exec(
        &store,
        &mut s,
        [
          "LPOS", "p:pos", "a", "RANK", "-1", "MAXLEN", "66", "COUNT", "0"
        ]
      )
      .await?,
      int_array(&[129, 64])
    );
    assert_eq!(
      exec(&store, &mut s, ["LPOS", "p:pos", "a", "RANK", "5"]).await?,
      "$-1\r\n"
    );
    assert_eq!(
      exec(
        &store,
        &mut s,
        ["LPOS", "p:pos", "a", "MAXLEN", "0", "COUNT", "2"]
      )
      .await?,
      int_array(&[0, 63])
    );
    Ok(())
  })
}

#[test]
fn lpushx_rpushx_conditional_create_and_ttl() -> TestResult {
  block_on(async {
    let store = MemKvStore::new();
    let mut s = session();

    assert_eq!(
      exec(&store, &mut s, ["LPUSHX", "p:miss", "a", "b"]).await?,
      ":0\r\n"
    );
    assert_eq!(
      exec(&store, &mut s, ["RPUSHX", "p:miss", "a", "b"]).await?,
      ":0\r\n"
    );
    assert_eq!(exec(&store, &mut s, ["EXISTS", "p:miss"]).await?, ":0\r\n");

    assert_eq!(exec(&store, &mut s, ["RPUSH", "p:k", "m"]).await?, ":1\r\n");
    assert_eq!(
      exec(&store, &mut s, ["EXPIRE", "p:k", "300"]).await?,
      ":1\r\n"
    );
    assert_eq!(
      exec(&store, &mut s, ["LPUSHX", "p:k", "b", "a"]).await?,
      ":3\r\n"
    );
    assert_eq!(
      exec(&store, &mut s, ["RPUSHX", "p:k", "y", "z"]).await?,
      ":5\r\n"
    );
    let expected: Vec<String> = ["a", "b", "m", "y", "z"]
      .into_iter()
      .map(str::to_owned)
      .collect();
    assert_eq!(
      lrange_all(&store, &mut s, "p:k").await?,
      bulk_array(&expected)
    );
    assert_has_ttl(&store, &mut s, "p:k").await
  })
}

#[test]
fn lrem_forward_backward_zero_and_empty_cleanup() -> TestResult {
  block_on(async {
    let store = MemKvStore::new();
    let mut s = session();

    assert_eq!(
      exec(&store, &mut s, ["LREM", "p:miss", "0", "a"]).await?,
      ":0\r\n"
    );

    let mut push = vec!["RPUSH".to_owned(), "p:rem".to_owned()];
    for ch in ["a", "b", "c"] {
      push.extend((0..64).map(|_| ch.to_owned()));
    }
    assert_eq!(exec(&store, &mut s, &push).await?, ":192\r\n");
    assert_eq!(
      exec(&store, &mut s, ["EXPIRE", "p:rem", "300"]).await?,
      ":1\r\n"
    );
    assert_eq!(count_list_chunks(&store, b"p:rem").await?, 3);

    assert_eq!(
      exec(&store, &mut s, ["LREM", "p:rem", "0", "b"]).await?,
      ":64\r\n"
    );
    assert_eq!(count_list_chunks(&store, b"p:rem").await?, 2);
    assert_eq!(
      exec(&store, &mut s, ["LINDEX", "p:rem", "63"]).await?,
      bulk("a")
    );
    assert_eq!(
      exec(&store, &mut s, ["LINDEX", "p:rem", "64"]).await?,
      bulk("c")
    );
    assert_has_ttl(&store, &mut s, "p:rem").await?;

    assert_eq!(
      exec(&store, &mut s, ["RPUSH", "p:rem", "a"]).await?,
      ":129\r\n"
    );
    assert_eq!(
      exec(&store, &mut s, ["LREM", "p:rem", "-1", "a"]).await?,
      ":1\r\n"
    );
    assert_eq!(
      exec(&store, &mut s, ["LINDEX", "p:rem", "-1"]).await?,
      bulk("c")
    );
    assert_eq!(
      exec(&store, &mut s, ["LREM", "p:rem", "64", "a"]).await?,
      ":64\r\n"
    );
    assert_eq!(count_list_chunks(&store, b"p:rem").await?, 1);
    assert_eq!(
      exec(&store, &mut s, ["LREM", "p:rem", "0", "c"]).await?,
      ":64\r\n"
    );
    assert_eq!(exec(&store, &mut s, ["EXISTS", "p:rem"]).await?, ":0\r\n");
    assert_eq!(count_list_chunks(&store, b"p:rem").await?, 0);

    let mut mixed = vec!["RPUSH".to_owned(), "p:mix".to_owned()];
    mixed.extend((0..64).map(|i| {
      if i == 0 {
        "x".to_owned()
      } else {
        format!("m{i}")
      }
    }));
    mixed.extend((64..128).map(|i| {
      if i == 127 {
        "x".to_owned()
      } else {
        format!("m{i}")
      }
    }));
    assert_eq!(exec(&store, &mut s, &mixed).await?, ":128\r\n");
    assert_eq!(
      exec(&store, &mut s, ["LREM", "p:mix", "1", "x"]).await?,
      ":1\r\n"
    );
    assert_eq!(exec(&store, &mut s, ["LLEN", "p:mix"]).await?, ":127\r\n");
    assert_eq!(
      exec(&store, &mut s, ["LINDEX", "p:mix", "0"]).await?,
      bulk("m1")
    );
    assert_eq!(
      exec(&store, &mut s, ["LINDEX", "p:mix", "-1"]).await?,
      bulk("x")
    );
    assert_eq!(
      exec(&store, &mut s, ["LREM", "p:mix", "-1", "x"]).await?,
      ":1\r\n"
    );
    assert_eq!(exec(&store, &mut s, ["LLEN", "p:mix"]).await?, ":126\r\n");
    assert_eq!(
      exec(&store, &mut s, ["LINDEX", "p:mix", "0"]).await?,
      bulk("m1")
    );
    assert_eq!(
      exec(&store, &mut s, ["LINDEX", "p:mix", "-1"]).await?,
      bulk("m126")
    );
    Ok(())
  })
}

#[test]
fn ltrim_cross_chunk_single_chunk_and_delete() -> TestResult {
  block_on(async {
    let store = MemKvStore::new();
    let mut s = session();

    assert_eq!(
      exec(&store, &mut s, ["LTRIM", "p:miss", "0", "1"]).await?,
      "+OK\r\n"
    );

    let items: Vec<String> = (0..150).map(|i| format!("t{i}")).collect();
    let mut push = vec!["RPUSH".to_owned(), "p:tr".to_owned()];
    push.extend(items.iter().cloned());
    assert_eq!(exec(&store, &mut s, &push).await?, ":150\r\n");
    assert_eq!(
      exec(&store, &mut s, ["EXPIRE", "p:tr", "300"]).await?,
      ":1\r\n"
    );

    assert_eq!(
      exec(&store, &mut s, ["LTRIM", "p:tr", "60", "130"]).await?,
      "+OK\r\n"
    );
    assert_eq!(
      lrange_all(&store, &mut s, "p:tr").await?,
      bulk_array(&items[60..=130])
    );
    assert_has_ttl(&store, &mut s, "p:tr").await?;

    assert_eq!(
      exec(&store, &mut s, ["LTRIM", "p:tr", "6", "8"]).await?,
      "+OK\r\n"
    );
    assert_eq!(count_list_chunks(&store, b"p:tr").await?, 1);
    assert_eq!(
      lrange_all(&store, &mut s, "p:tr").await?,
      bulk_array(&items[66..=68])
    );

    assert_eq!(
      exec(&store, &mut s, ["LTRIM", "p:tr", "0", "-1"]).await?,
      "+OK\r\n"
    );
    assert_eq!(
      lrange_all(&store, &mut s, "p:tr").await?,
      bulk_array(&items[66..=68])
    );
    assert_eq!(
      exec(&store, &mut s, ["LTRIM", "p:tr", "-2", "-1"]).await?,
      "+OK\r\n"
    );
    assert_eq!(
      lrange_all(&store, &mut s, "p:tr").await?,
      bulk_array(&items[67..=68])
    );

    assert_eq!(
      exec(&store, &mut s, ["LTRIM", "p:tr", "5", "2"]).await?,
      "+OK\r\n"
    );
    assert_eq!(exec(&store, &mut s, ["EXISTS", "p:tr"]).await?, ":0\r\n");
    assert_eq!(count_list_chunks(&store, b"p:tr").await?, 0);
    Ok(())
  })
}
