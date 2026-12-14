use core::{cell::Cell, future::Future};

use anydb_base::{DatabaseId, JsonbDoc, TenantId};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_store::{
  Error, GcTask, JSON_ENC_CHUNKED, JSON_ENC_INLINE, JSON_INLINE_MAX_BYTES, JSON_TYPE_NAME,
  JsonBlobStore, JsonEdit, PhysDb, STRING_CHUNK_BYTES, ValkeyKeyspace, ValkeyMeta, ValkeyStore,
  ValkeyType, chunk_key, decode_meta, encode_meta, gc_queue_end, gc_queue_prefix, meta_key,
};
use hio::MockRuntime;

thread_local! {
  static NOW_MS: Cell<u64> = const { Cell::new(1_700_000_000_000) };
}

fn now_ms() -> u64 {
  NOW_MS.with(Cell::get)
}

fn set_now(ms: u64) {
  NOW_MS.with(|cell| cell.set(ms));
}

fn block_on<F: Future>(fut: F) -> F::Output {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let out = fut.await;
    // Let spawned phase-two commits settle before the runtime is dropped.
    hio::yield_now().await;
    out
  })
}

fn tenant() -> TenantId {
  TenantId::new(1)
}

fn db() -> DatabaseId {
  DatabaseId::new(2)
}

fn phys() -> PhysDb {
  PhysDb::identity(db().get())
}

fn store() -> (ValkeyStore<MockTiKvClient>, MockCluster, ValkeyKeyspace) {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster.clone(), codec);
  let store = ValkeyStore::new(client, keyspace.clone(), tenant(), db())
    .unwrap()
    .with_clock(now_ms);
  (store, cluster, keyspace)
}

fn doc(text: &str) -> JsonbDoc {
  JsonbDoc::from_json_str(text).unwrap()
}

fn put(store: &ValkeyStore<MockTiKvClient>, key: &[u8], value: &JsonbDoc) {
  block_on(store.json_edit::<(), Error, _>(key, |_| {
    Ok(JsonEdit {
      doc: Some(value.clone()),
      value: (),
    })
  }))
  .unwrap();
}

fn remove(store: &ValkeyStore<MockTiKvClient>, key: &[u8]) {
  block_on(store.json_edit::<(), Error, _>(key, |_| {
    Ok(JsonEdit {
      doc: None,
      value: (),
    })
  }))
  .unwrap();
}

fn meta_of(cluster: &MockCluster, keyspace: &ValkeyKeyspace, key: &[u8]) -> Option<ValkeyMeta> {
  let physical = keyspace.pack(&meta_key(tenant(), phys(), key));
  cluster
    .get_value(&physical, cluster.tso_one())
    .map(|raw| decode_meta(&raw).unwrap())
}

fn chunk_value(
  cluster: &MockCluster,
  keyspace: &ValkeyKeyspace,
  version: u64,
  idx: u32,
) -> Option<Vec<u8>> {
  let physical = keyspace.pack(&chunk_key(tenant(), phys(), version, idx));
  cluster.get_value(&physical, cluster.tso_one())
}

fn gc_queued(cluster: &MockCluster, keyspace: &ValkeyKeyspace, version: u64) -> bool {
  // The queue key is time-ordered, so the task is found by scanning the
  // tenant/database queue and matching the version the value carries.
  let physical_prefix = keyspace.pack(&gc_queue_prefix(tenant(), phys()));
  let physical_end = keyspace.pack(&gc_queue_end(tenant(), phys()));
  cluster
    .scan_range(&physical_prefix, &physical_end, cluster.tso_one(), 512)
    .iter()
    .any(|(_, value)| GcTask::decode(value).is_ok_and(|task| task.version.get() == version))
}

#[test]
fn inline_document_stays_in_metadata() {
  let (store, cluster, keyspace) = store();
  let value = doc(r#"{"a":[1,2,3]}"#);
  put(&store, b"k", &value);
  let loaded = block_on(store.json_load(b"k")).unwrap().unwrap();
  assert_eq!(loaded.as_bytes(), value.as_bytes());
  let meta = meta_of(&cluster, &keyspace, b"k").unwrap();
  assert_eq!(meta.kind, ValkeyType::Json);
  assert_eq!(meta.encoding_tag(), JSON_ENC_INLINE);
  assert_eq!(meta.ext_header, value.as_bytes());
  assert!(chunk_value(&cluster, &keyspace, meta.version, 0).is_none());
  assert_eq!(meta.kind.type_name(), JSON_TYPE_NAME);
}

#[test]
fn large_document_promotes_to_chunks() {
  let (store, cluster, keyspace) = store();
  let text = format!(r#"{{"s":"{}"}}"#, "a".repeat(JSON_INLINE_MAX_BYTES + 4096));
  let value = doc(&text);
  put(&store, b"big", &value);
  let loaded = block_on(store.json_load(b"big")).unwrap().unwrap();
  assert_eq!(loaded.as_bytes(), value.as_bytes());
  let meta = meta_of(&cluster, &keyspace, b"big").unwrap();
  assert_eq!(meta.encoding_tag(), JSON_ENC_CHUNKED);
  assert!(meta.ext_header.is_empty());
  let total = value.as_bytes().len();
  assert_eq!(meta.exact_len, i64::try_from(total).unwrap());
  let chunk_cnt = total.div_ceil(STRING_CHUNK_BYTES) as u32;
  let mut rebuilt = Vec::with_capacity(total);
  for idx in 0..chunk_cnt {
    let chunk = chunk_value(&cluster, &keyspace, meta.version, idx).unwrap();
    rebuilt.extend_from_slice(&chunk);
  }
  assert_eq!(rebuilt, value.as_bytes());
}

#[test]
fn binary_safe_key_round_trips() {
  let (store, _cluster, _keyspace) = store();
  let key: &[u8] = b"json\x00\xff";
  let value = doc(r#"{"k":"v"}"#);
  put(&store, key, &value);
  assert_eq!(
    block_on(store.json_load(key)).unwrap().unwrap().as_bytes(),
    value.as_bytes()
  );
  remove(&store, key);
  assert!(block_on(store.json_load(key)).unwrap().is_none());
}

#[test]
fn replacing_a_chunked_document_queues_the_old_version() {
  let (store, cluster, keyspace) = store();
  let big = doc(&format!(
    r#"{{"s":"{}"}}"#,
    "b".repeat(JSON_INLINE_MAX_BYTES + 1)
  ));
  put(&store, b"k", &big);
  let first = meta_of(&cluster, &keyspace, b"k").unwrap().version;
  assert!(!gc_queued(&cluster, &keyspace, first));
  put(&store, b"k", &doc(r#"{"small":true}"#));
  assert!(gc_queued(&cluster, &keyspace, first));
  let second = meta_of(&cluster, &keyspace, b"k").unwrap().version;
  assert!(second > first);
  remove(&store, b"k");
  assert!(meta_of(&cluster, &keyspace, b"k").is_none());
  assert!(!gc_queued(&cluster, &keyspace, second));
  put(&store, b"k", &big);
  let third = meta_of(&cluster, &keyspace, b"k").unwrap().version;
  remove(&store, b"k");
  assert!(meta_of(&cluster, &keyspace, b"k").is_none());
  assert!(gc_queued(&cluster, &keyspace, third));
}

#[test]
fn ttl_is_preserved_and_expired_documents_disappear() {
  let (store, cluster, keyspace) = store();
  let value = doc(r#"{"a":1}"#);
  let meta = ValkeyMeta {
    kind: ValkeyType::Json,
    version: 7,
    expire_at_ms: now_ms() + 1_000,
    encoding: JSON_ENC_INLINE,
    len_mode: 0,
    exact_len: i64::try_from(value.as_bytes().len()).unwrap(),
    ext_header: value.as_bytes().to_vec(),
  };
  let physical = keyspace.pack(&meta_key(tenant(), phys(), b"ttl"));
  let start_ts = cluster.tso_one();
  let commit_ts = cluster.tso_one();
  cluster.commit_write(
    vec![(physical, Some(encode_meta(&meta).unwrap()))],
    start_ts,
    commit_ts,
    0,
  );
  assert!(block_on(store.json_load(b"ttl")).unwrap().is_some());
  put(&store, b"ttl", &doc(r#"{"a":2}"#));
  assert_eq!(
    meta_of(&cluster, &keyspace, b"ttl").unwrap().expire_at_ms,
    now_ms() + 1_000
  );
  set_now(now_ms() + 2_000);
  assert!(block_on(store.json_load(b"ttl")).unwrap().is_none());
  // The read defers cleanup; the next background drain revalidates and drops it.
  block_on(store.drain_gc(8)).unwrap();
  assert!(meta_of(&cluster, &keyspace, b"ttl").is_none());
}

#[test]
fn edit_many_writes_every_key() {
  let (store, _cluster, _keyspace) = store();
  let key_li = vec![b"a".to_vec(), b"b".to_vec()];
  block_on(store.json_edit_many::<(), Error, _>(&key_li, |doc_li| {
    let next_li = doc_li
      .iter()
      .map(|slot| match slot {
        Some(old) => Some(old.clone()),
        None => Some(doc(r#"{"n":0}"#)),
      })
      .collect();
    Ok((next_li, ()))
  }))
  .unwrap();
  assert_eq!(
    block_on(store.json_load(b"a"))
      .unwrap()
      .unwrap()
      .to_json_string(),
    r#"{"n":0}"#
  );
  assert_eq!(
    block_on(store.json_load(b"b"))
      .unwrap()
      .unwrap()
      .to_json_string(),
    r#"{"n":0}"#
  );
}

#[test]
fn wrong_type_keys_are_rejected() {
  let (store, cluster, keyspace) = store();
  let meta = ValkeyMeta::new(ValkeyType::String, 3);
  let physical = keyspace.pack(&meta_key(tenant(), phys(), b"s"));
  let start_ts = cluster.tso_one();
  let commit_ts = cluster.tso_one();
  cluster.commit_write(
    vec![(physical, Some(encode_meta(&meta).unwrap()))],
    start_ts,
    commit_ts,
    0,
  );
  let err = block_on(store.json_load(b"s")).unwrap_err();
  assert!(matches!(err, Error::WrongType));
  let err = block_on(store.json_edit::<(), Error, _>(b"s", |_| {
    Ok(JsonEdit {
      doc: Some(doc(r#"{"a":1}"#)),
      value: (),
    })
  }))
  .unwrap_err();
  assert!(matches!(err, Error::WrongType));
}
