mod common;

use std::collections::BTreeMap;

use anydb_base::TimeoutBudget;
use anydb_kv::{TiKvTxn, TxnCfg};
use anydb_kv_mock::MockTiKvClient;
use anydb_valkey_search::{Error, FieldValue, ParamBag};
use common::{Fixture, block_on};
use ihash::{HashMap, HashMapExt};

const INVALID_JSON: &[u8] = b"{not a json document";

fn begin(fixture: &Fixture) -> TiKvTxn<MockTiKvClient> {
  block_on(TiKvTxn::begin(
    fixture.client(),
    TxnCfg::optimistic(),
    TimeoutBudget::empty(),
  ))
  .unwrap()
}

fn create_json_index(fixture: &Fixture) {
  block_on(fixture.engine().ft_create(&[
    "jit", "ON", "JSON", "PREFIX", "1", "doc:", "SCHEMA", "$.title", "AS", "title", "TEXT",
  ]))
  .unwrap();
}

#[test]
fn json_hook_short_circuits_before_parsing_without_a_matching_index() {
  let fixture = Fixture::new();
  let engine = fixture.engine();
  block_on(async {
    // No index at all: a malformed payload is accepted without parsing. The
    // hook writes nothing, so the read-only transaction is simply dropped.
    let mut txn = begin(&fixture);
    engine
      .on_json_write(&mut txn, b"doc:1", INVALID_JSON)
      .await
      .unwrap();
    drop(txn);

    create_json_index(&fixture);

    // A matching index now requires a valid payload.
    let mut txn = begin(&fixture);
    assert!(
      engine
        .on_json_write(&mut txn, b"doc:1", INVALID_JSON)
        .await
        .is_err()
    );

    // A key outside every declared prefix still short-circuits.
    let mut txn = begin(&fixture);
    engine
      .on_json_write(&mut txn, b"other:1", INVALID_JSON)
      .await
      .unwrap();
    drop(txn);

    let mut txn = begin(&fixture);
    engine
      .on_json_write(&mut txn, b"doc:1", br#"{"title":"hello hook"}"#)
      .await
      .unwrap();
    txn.commit().await.unwrap();
    assert_eq!(
      engine
        .ft_search("jit", "hello", &[], &ParamBag::new())
        .await
        .unwrap()
        .total,
      1
    );

    // Dropping the index refreshes the generation cache; the payload is again
    // ignored before parsing.
    engine.ft_dropindex(&["jit"]).await.unwrap();
    let mut txn = begin(&fixture);
    engine
      .on_json_write(&mut txn, b"doc:2", INVALID_JSON)
      .await
      .unwrap();
    drop(txn);
  });
}

#[test]
fn sequential_hash_writes_keep_every_document() {
  let fixture = Fixture::new();
  let engine = fixture.engine();
  block_on(async {
    engine
      .ft_create(&["idx", "PREFIX", "1", "doc:", "SCHEMA", "title", "TEXT"])
      .await
      .unwrap();
    for index in 0..16_u64 {
      let key = format!("doc:{index}");
      let mut field_map: BTreeMap<Box<str>, FieldValue> = BTreeMap::new();
      field_map.insert(
        Box::from("title"),
        FieldValue::Text(Box::from("shared value")),
      );
      let mut txn = begin(&fixture);
      engine
        .on_hash_write(&mut txn, key.as_bytes(), &field_map)
        .await
        .unwrap();
      txn.commit().await.unwrap();
    }
    let index = engine.index("idx").await.unwrap();
    engine.flush_index(&index).await.unwrap();
    let reply = engine
      .ft_search("idx", "*", &["LIMIT", "0", "16"], &ParamBag::new())
      .await
      .unwrap();
    assert_eq!(reply.total, 16);
    assert_eq!(reply.hit_li.len(), 16);
    let mut doc_id_li: Vec<u64> = reply.hit_li.iter().map(|hit| hit.doc_id).collect();
    doc_id_li.sort_unstable();
    doc_id_li.dedup();
    assert_eq!(doc_id_li.len(), 16);
  });
}

#[test]
fn hook_cache_skips_the_record_scan_on_an_unchanged_generation() {
  let fixture = Fixture::new();
  let engine = fixture.engine();
  block_on(async {
    engine
      .ft_create(&["idx", "PREFIX", "1", "doc:", "SCHEMA", "title", "TEXT"])
      .await
      .unwrap();
    let mut field_map: BTreeMap<Box<str>, FieldValue> = BTreeMap::new();
    field_map.insert(Box::from("title"), FieldValue::Text(Box::from("cached")));
    let mut txn = begin(&fixture);
    engine
      .on_hash_write(&mut txn, b"other:1", &field_map)
      .await
      .unwrap();
    drop(txn);
    let scan_cnt = fixture.cluster.scan_call_cnt();
    for index in 2..8_u64 {
      let key = format!("other:{index}");
      let mut txn = begin(&fixture);
      engine
        .on_hash_write(&mut txn, key.as_bytes(), &field_map)
        .await
        .unwrap();
      drop(txn);
    }
    // The generation is unchanged, so no later hook scans the record prefix.
    assert_eq!(fixture.cluster.scan_call_cnt(), scan_cnt);
  });
}

/// Finds two document keys whose truncated `hash64` buckets collide.
fn colliding_key_pair() -> (Vec<u8>, Vec<u8>) {
  let mut seen: HashMap<u32, Vec<u8>> = HashMap::new();
  for index in 0_u32.. {
    let key = format!("doc:{index}").into_bytes();
    let bucket = ihash::hash64(&key) as u32;
    if let Some(other) = seen.get(&bucket) {
      if other != &key {
        return (other.clone(), key);
      }
    } else {
      seen.insert(bucket, key);
    }
  }
  unreachable!()
}

#[test]
fn colliding_hash_bucket_keeps_distinct_document() {
  let (left, right) = colliding_key_pair();
  assert_eq!(ihash::hash64(&left) as u32, ihash::hash64(&right) as u32);
  assert_ne!(left, right);
  let fixture = Fixture::new();
  let engine = fixture.engine();
  block_on(async {
    engine
      .ft_create(&["idx", "PREFIX", "1", "doc:", "SCHEMA", "title", "TEXT"])
      .await
      .unwrap();
    let mut field_map: BTreeMap<Box<str>, FieldValue> = BTreeMap::new();
    field_map.insert(
      Box::from("title"),
      FieldValue::Text(Box::from("collision row")),
    );
    let mut txn = begin(&fixture);
    for key in [&left, &right] {
      engine
        .on_hash_write(&mut txn, key, &field_map)
        .await
        .unwrap();
    }
    txn.commit().await.unwrap();
    let index = engine.index("idx").await.unwrap();
    engine.flush_index(&index).await.unwrap();
    let reply = engine
      .ft_search("idx", "collision", &["LIMIT", "0", "10"], &ParamBag::new())
      .await
      .unwrap();
    assert_eq!(reply.total, 2);
    let mut key_li: Vec<Vec<u8>> = reply.hit_li.iter().map(|hit| hit.key.to_vec()).collect();
    key_li.sort();
    let mut expected = vec![left, right];
    expected.sort();
    assert_eq!(key_li, expected);
  });
}

#[test]
fn hook_reports_a_corrupt_hash_mapping() {
  let fixture = Fixture::new();
  let engine = fixture.engine();
  block_on(async {
    engine
      .ft_create(&["idx", "PREFIX", "1", "doc:", "SCHEMA", "title", "TEXT"])
      .await
      .unwrap();
    let index = engine.index("idx").await.unwrap();
    let key = index
      .key()
      .by_key_key(index.index_id(), b"doc:broken")
      .unwrap();
    let mut txn = begin(&fixture);
    txn.put(&key, b"short").unwrap();
    txn.commit().await.unwrap();
    let mut field_map: BTreeMap<Box<str>, FieldValue> = BTreeMap::new();
    field_map.insert(Box::from("title"), FieldValue::Text(Box::from("broken")));
    let mut txn = begin(&fixture);
    assert!(matches!(
      engine
        .on_hash_write(&mut txn, b"doc:broken", &field_map)
        .await,
      Err(Error::Corrupt(_))
    ));
  });
}

#[test]
fn document_hook_accepts_a_repeated_hash_write() {
  let fixture = Fixture::new();
  let engine = fixture.engine();
  block_on(async {
    engine
      .ft_create(&["idx", "PREFIX", "1", "doc:", "SCHEMA", "title", "TEXT"])
      .await
      .unwrap();
    for title in ["first", "second"] {
      let mut field_map: BTreeMap<Box<str>, FieldValue> = BTreeMap::new();
      field_map.insert(Box::from("title"), FieldValue::Text(Box::from(title)));
      let mut txn = begin(&fixture);
      engine
        .on_hash_write(&mut txn, b"doc:same", &field_map)
        .await
        .unwrap();
      txn.commit().await.unwrap();
    }
    let index = engine.index("idx").await.unwrap();
    engine.flush_index(&index).await.unwrap();
    assert_eq!(engine.ft_info("idx").await.unwrap().doc_cnt, 1);
    assert_eq!(
      engine
        .ft_search("idx", "second", &[], &ParamBag::new())
        .await
        .unwrap()
        .total,
      1
    );
    assert_eq!(
      engine
        .ft_search("idx", "first", &[], &ParamBag::new())
        .await
        .unwrap()
        .total,
      0
    );
  });
}
