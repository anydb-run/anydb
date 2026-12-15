mod common;

use anydb_base::TenantId;
use anydb_fts_core::TsConfig;
use anydb_index::VectorMetric;
use anydb_valkey_search::{Document, IndexSchema, ParamBag, VectorAlgo};
use anydb_valkey_store::PhysDb;
use common::{Fixture, block_on};

fn schema() -> IndexSchema {
  let mut schema = IndexSchema::new("idx", TsConfig::Simple).unwrap();
  schema.prefix_li.push(Box::from(b"doc:".as_slice()));
  schema.add_text("title", 1.0).unwrap();
  schema
    .add_vector("vec", VectorAlgo::Hnsw, 2, VectorMetric::Cosine)
    .unwrap();
  schema
}

#[test]
fn search_indexes_isolate_across_tenant_generations() {
  let fixture = Fixture::new();
  let tid = TenantId::new(1);
  let eng_gen0 = fixture.engine_at(tid, 0, PhysDb::identity(0).with_gen(0), 1);
  let eng_gen1 = fixture.engine_at(tid, 0, PhysDb::identity(0).with_gen(1), 1);

  block_on(async {
    eng_gen0.create_index(schema()).await.unwrap();
    eng_gen1.create_index(schema()).await.unwrap();

    eng_gen0
      .add_document(
        "idx",
        Document::new(1, "doc:1")
          .text("title", "generation zero")
          .vector("vec", vec![1.0, 0.0]),
      )
      .await
      .unwrap();
    eng_gen1
      .add_document(
        "idx",
        Document::new(1, "doc:1")
          .text("title", "generation one")
          .vector("vec", vec![0.0, 1.0]),
      )
      .await
      .unwrap();

    let r0 = eng_gen0
      .ft_search("idx", "zero", &[], &ParamBag::new())
      .await
      .unwrap();
    let r1 = eng_gen1
      .ft_search("idx", "zero", &[], &ParamBag::new())
      .await
      .unwrap();
    assert_eq!(r0.total, 1);
    assert_eq!(r1.total, 0);

    eng_gen0.drop_index("idx").await.unwrap();
    assert!(eng_gen0.ft_info("idx").await.is_err());
    assert_eq!(eng_gen1.ft_info("idx").await.unwrap().doc_cnt, 1);
  });
}
