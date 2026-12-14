//! r2d2 regression tests: dense document numbers, versioned rows, direct
//! integer handles, chunk-skip intersection and generational delta cleanup.
mod support;

use std::cell::Cell;

use anydb_base::{IndexId, TimeoutBudget};
use anydb_fts::{
  Error as GinError,
  gin::{CHUNK_DOC_CNT, GinConfig, GinDocAlloc, GinDocKey, GinStore, ShardedGin, TiKvGinStore},
};
use anydb_fts_core::{TsConfig, TsQuery, TsVector};
use anydb_index::Handle;
use anydb_kv_mock::MockCluster;
use hio::MockRuntime;
use support::*;

/// Hands out a caller-chosen document number sequence so a test can place
/// documents in explicit shards without indexing 65k rows.
struct SeqAlloc(Cell<u64>);

impl SeqAlloc {
  fn new(first: u64) -> Self {
    Self(Cell::new(first))
  }
}

impl GinDocAlloc for SeqAlloc {
  async fn next_doc_id(
    &self,
    _key: GinDocKey,
    _now_ms: u64,
    _budget: TimeoutBudget,
  ) -> anydb_fts::Result<u64> {
    let id = self.0.get();
    self.0.set(id + 1);
    Ok(id)
  }
}

/// Reads one raw value through a fresh transaction.
async fn raw_get(cluster: &MockCluster, key: Vec<u8>) -> Result<Option<Vec<u8>>, TestError> {
  let mut txn = begin(cluster).await?;
  let mut store = TiKvGinStore::new(&mut txn);
  Ok(store.get(&key, TimeoutBudget::empty()).await?)
}

#[test]
fn dense_document_numbers_are_allocated_per_index() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let alloc = allocator(&cluster)?;
    let left = ShardedGin::new(GinConfig::new(1024, IndexId::new(101), None))?;
    let right = ShardedGin::new(GinConfig::new(1024, IndexId::new(102), None))?;
    let mut txn = begin(&cluster).await?;
    let mut left_li = Vec::new();
    let mut right_li = Vec::new();
    for step in 0..4 {
      left_li.push(insert_text(&left, &mut txn, &alloc, &handle(step), "dense").await?);
      right_li.push(insert_text(&right, &mut txn, &alloc, &handle(step), "dense").await?);
    }
    assert_eq!(
      left_li,
      [1, 2, 3, 4],
      "one index never inherits another index's watermark holes"
    );
    assert_eq!(right_li, [1, 2, 3, 4]);
    Ok::<(), TestError>(())
  })?;
  Ok(())
}

#[test]
fn rows_carry_a_version_and_inline_doc_len() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let gin = ShardedGin::new(GinConfig::new(1024, IndexId::new(111), None))?;
    let alloc = allocator(&cluster)?;
    let mut txn = begin(&cluster).await?;
    let vector = TsVector::from_text("alpha beta", TsConfig::Simple);
    let doc = insert_vector(&gin, &mut txn, &alloc, &handle(1), &vector).await?;
    compact(&gin, &mut txn).await?;
    txn.commit().await?;
    assert_eq!(doc, 1);

    let doc_row = raw_get(&cluster, gin.key().doc_key(doc))
      .await?
      .ok_or("missing document row")?;
    assert_eq!(doc_row.first(), Some(&1), "document row version");
    assert_eq!(&doc_row[1..5], &2_u32.to_be_bytes(), "inlined doc_len");

    let vector_row = raw_get(&cluster, gin.key().doc_vector_key(doc))
      .await?
      .ok_or("missing vector row")?;
    assert_eq!(&vector_row[..2], &[1, 0], "vector version and codec");

    let chunk_row = raw_get(&cluster, gin.key().chunk_key("alpha", 0)?)
      .await?
      .ok_or("missing posting shard")?;
    assert_eq!(&chunk_row[..2], &[1, 0], "shard version and codec");

    // The retired 0x07 statistics row must not exist for a new document.
    let mut begin_key = gin.key().prefix().to_vec();
    begin_key.push(0x07);
    let mut end_key = gin.key().prefix().to_vec();
    end_key.push(0x08);
    let mut txn = begin(&cluster).await?;
    let mut store = TiKvGinStore::new(&mut txn);
    let stale = store
      .scan(
        &begin_key,
        Some(end_key.as_slice()),
        16,
        TimeoutBudget::empty(),
      )
      .await?;
    assert!(
      stale.is_empty(),
      "0x07 DocStat rows are part of the new baseline"
    );
    Ok::<(), TestError>(())
  })?;
  Ok(())
}

#[test]
fn direct_int_doc_id_uses_the_handle_and_rejects_negatives() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let cfg = GinConfig::new(1024, IndexId::new(121), None).with_direct_int_doc_id(true);
    let gin = ShardedGin::new(cfg)?;
    let alloc = allocator(&cluster)?;
    let mut txn = begin(&cluster).await?;
    let doc = insert_text(&gin, &mut txn, &alloc, &Handle::Int(42), "alpha beta").await?;
    assert_eq!(
      doc, 42,
      "a direct index reuses the handle as the document number"
    );
    assert_eq!(
      search(&gin, &mut txn, &TsQuery::lexeme("alpha")).await?,
      [42]
    );
    assert_eq!(
      search_handle_li(&gin, &mut txn, &TsQuery::lexeme("beta")).await?,
      vec![Handle::Int(42)]
    );

    let err = insert_text(&gin, &mut txn, &alloc, &Handle::Int(-1), "gamma")
      .await
      .expect_err("a negative direct document number has no key form");
    assert!(matches!(err, GinError::DirectDocId));
    let err = insert_text(
      &gin,
      &mut txn,
      &alloc,
      &Handle::Common(vec![1, 2, 3]),
      "gamma",
    )
    .await
    .expect_err("a common handle cannot be a direct document number");
    assert!(matches!(err, GinError::DirectDocId));

    // Re-indexing the same direct handle keeps its number and drops the old
    // lexeme instead of leaving a live ghost posting.
    let again = insert_text(&gin, &mut txn, &alloc, &Handle::Int(42), "beta gamma").await?;
    assert_eq!(again, 42);
    assert!(
      search(&gin, &mut txn, &TsQuery::lexeme("alpha"))
        .await?
        .is_empty()
    );
    assert_eq!(
      search(&gin, &mut txn, &TsQuery::lexeme("gamma")).await?,
      [42]
    );
    Ok::<(), TestError>(())
  })?;
  Ok(())
}

#[test]
fn chunk_skip_intersection_skips_disjoint_shards() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let gin = ShardedGin::new(GinConfig::new(1024, IndexId::new(131), None))?;
    let mut txn = begin(&cluster).await?;
    // Document 1 lives in shard 0; document CHUNK_DOC_CNT + 1 lives in shard 1.
    let first = gin
      .insert_text(
        &mut TiKvGinStore::new(&mut txn),
        &SeqAlloc::new(1),
        write(),
        &handle(1),
        "common even",
      )
      .await?;
    let second = gin
      .insert_text(
        &mut TiKvGinStore::new(&mut txn),
        &SeqAlloc::new(CHUNK_DOC_CNT + 1),
        write(),
        &handle(2),
        "common odd",
      )
      .await?;
    assert_eq!(first, 1);
    assert_eq!(second, CHUNK_DOC_CNT + 1);
    compact(&gin, &mut txn).await?;

    let hit = search(
      &gin,
      &mut txn,
      &(TsQuery::lexeme("common") & TsQuery::lexeme("even")),
    )
    .await?;
    assert_eq!(hit, [first], "the second shard has no 'even' posting");
    let common = lexeme_doc_set(&gin, &mut txn, "common").await?;
    assert_eq!(common.len(), 2, "the driver spans both shards");
    assert_eq!(
      resolve_handle_li(&gin, &mut txn, &[first]).await?,
      vec![handle(1)]
    );
    Ok::<(), TestError>(())
  })?;
  Ok(())
}

#[test]
fn generational_compaction_removes_the_old_delta_prefix() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let gin = ShardedGin::new(GinConfig::new(1024, IndexId::new(141), None))?;
    let alloc = SeqAlloc::new(1);
    let mut txn = begin(&cluster).await?;
    gin
      .insert_text(
        &mut TiKvGinStore::new(&mut txn),
        &alloc,
        write(),
        &handle(1),
        "alpha beta",
      )
      .await?;
    gin
      .insert_text(
        &mut TiKvGinStore::new(&mut txn),
        &alloc,
        write(),
        &handle(2),
        "beta gamma",
      )
      .await?;
    delete(&gin, &mut txn, &handle(1)).await?;

    let span = gin.key().delta_range();
    let before = {
      let mut store = TiKvGinStore::new(&mut txn);
      store
        .scan(
          &span.begin,
          span.end.as_deref(),
          100,
          TimeoutBudget::empty(),
        )
        .await?
    };
    assert!(!before.is_empty(), "staged deltas exist before compaction");

    let report = compact_page_li(&gin, &mut txn, u32::MAX).await?;
    assert!(report.delta_cnt > 0);
    let after = {
      let mut store = TiKvGinStore::new(&mut txn);
      store
        .scan(
          &span.begin,
          span.end.as_deref(),
          100,
          TimeoutBudget::empty(),
        )
        .await?
    };
    assert!(
      after.is_empty(),
      "the merged generation is deleted wholesale"
    );
    assert!(
      search(&gin, &mut txn, &TsQuery::lexeme("alpha"))
        .await?
        .is_empty()
    );
    assert_eq!(
      search(&gin, &mut txn, &TsQuery::lexeme("gamma")).await?,
      [2]
    );
    assert_eq!(
      search(&gin, &mut txn, &TsQuery::lexeme("beta")).await?,
      [2],
      "a tombstoned document stays dead after the merge"
    );
    Ok::<(), TestError>(())
  })?;
  Ok(())
}
