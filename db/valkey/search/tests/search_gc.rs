mod common;

use anydb_fts_core::TsConfig;
use anydb_index::VectorMetric;
use anydb_valkey_search::{Document, IndexSchema, VectorAlgo};
use anydb_valkey_store::{GcTask, ValkeyStore, version_end, version_start};
use common::{Fixture, block_on, db, tenant};

fn schema() -> IndexSchema {
  let mut schema = IndexSchema::new("idx", TsConfig::Simple).unwrap();
  schema.prefix_li.push(Box::from(b"doc:".as_slice()));
  schema.add_text("title", 1.0).unwrap();
  schema.add_numeric("year").unwrap();
  schema
    .add_vector("vec", VectorAlgo::Hnsw, 2, VectorMetric::Cosine)
    .unwrap();
  schema
}

fn keep_schema() -> IndexSchema {
  let mut schema = IndexSchema::new("keep", TsConfig::Simple).unwrap();
  schema.prefix_li.push(Box::from(b"doc:".as_slice()));
  schema.add_text("title", 1.0).unwrap();
  schema
}

fn range_cnt(fixture: &Fixture, begin: &[u8], end: &[u8]) -> usize {
  fixture
    .cluster
    .scan_range(begin, end, fixture.cluster.tso_one(), 4_096)
    .len()
}

fn value(fixture: &Fixture, key: &[u8]) -> Option<Vec<u8>> {
  fixture.cluster.get_value(key, fixture.cluster.tso_one())
}

#[test]
fn drop_index_enqueues_one_version_task_and_drain_reclaims_it() {
  let fixture = Fixture::new();
  let engine = fixture.engine();
  block_on(async {
    engine.create_index(schema()).await.unwrap();
    engine.create_index(keep_schema()).await.unwrap();
    for doc_id in 1..=6_u64 {
      let doc = Document::new(doc_id, &format!("doc:{doc_id}"))
        .text("title", "gc row")
        .number("year", doc_id as f64)
        .vector("vec", vec![doc_id as f32, 1.0]);
      engine.add_document("idx", doc.clone()).await.unwrap();
      engine.add_document("keep", doc).await.unwrap();
    }
    let index = engine.index("idx").await.unwrap();
    let keep = engine.index("keep").await.unwrap();
    let version = index.index_version();
    let record_key = fixture.physical(&engine.key().record_key("idx"));
    let keep_record = fixture.physical(&engine.key().record_key("keep"));
    let schema_gen = fixture.physical(&engine.key().schema_gen_key());
    let drop_begin = fixture.physical(&version_start(tenant(), db(), version));
    let drop_end = fixture.physical(&version_end(tenant(), db(), version));
    let keep_begin = fixture.physical(&version_start(tenant(), db(), keep.index_version()));
    let keep_end = fixture.physical(&version_end(tenant(), db(), keep.index_version()));
    assert!(range_cnt(&fixture, &drop_begin, &drop_end) > 0);
    assert!(range_cnt(&fixture, &keep_begin, &keep_end) > 0);

    let scan_before = fixture.cluster.scan_call_cnt();
    engine.ft_dropindex(&["idx"]).await.unwrap();
    // The foreground pass only scans the alias table; it never walks the data
    // rows of the dropped index.
    assert!(fixture.cluster.scan_call_cnt().saturating_sub(scan_before) <= 2);
    assert!(engine.ft_info("idx").await.is_err());
    assert!(value(&fixture, &record_key).is_none());

    // One GC task covers the whole `[version_start, version_end)` interval.
    let task = GcTask::new(tenant(), db(), version, 0);
    let task_key = fixture.physical(&task.key());
    assert!(value(&fixture, &task_key).is_some());

    let store = ValkeyStore::new(fixture.client(), fixture.keyspace.clone(), tenant(), db())
      .unwrap()
      .with_clock(|| 0);
    let drain = block_on(store.drain_gc(8)).unwrap();
    assert!(drain.task_cnt >= 1);
    assert!(drain.key_cnt > 0);
    assert!(value(&fixture, &task_key).is_none());
    assert_eq!(range_cnt(&fixture, &drop_begin, &drop_end), 0);

    // The surviving index, the registry rows and the generation stay intact.
    assert!(range_cnt(&fixture, &keep_begin, &keep_end) > 0);
    assert!(value(&fixture, &keep_record).is_some());
    assert!(value(&fixture, &schema_gen).is_some());
    assert_eq!(engine.ft_info("keep").await.unwrap().doc_cnt, 6);
    assert_eq!(
      engine
        .ft_search("keep", "*", &[], &anydb_valkey_search::ParamBag::new())
        .await
        .unwrap()
        .total,
      6
    );
  });
}
