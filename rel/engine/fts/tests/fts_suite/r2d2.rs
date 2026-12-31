//! r2d2 regression tests: dense document numbers, versioned rows, chunk-skip
//! intersection and generational delta cleanup.

use anydb_base::{IndexId, TimeoutBudget};
use anydb_fts::{
  codec::{CODEC_ROARING, CODEC_TSVECTOR, ROW_VERSION},
  gin::ShardedGin,
  key::{CHUNK_DOC_CNT, GinConfig},
  store::{GinStore, KvGinStore},
};
use anydb_mock_kv::spi::MockKvCluster;
use fts_kernel::{TsConfig, TsQuery, TsVector};
use hio::MockRuntime;

use crate::support::{seq::SeqAlloc, *};

/// Reads one raw value through a fresh transaction.
async fn raw_get(cluster: &MockKvCluster, key: Vec<u8>) -> Result<Option<Vec<u8>>, TestError> {
  let mut txn = begin(cluster).await?;
  let mut store = KvGinStore::new(&mut txn);
  Ok(store.get(&key, TimeoutBudget::empty()).await?)
}

#[test]
fn dense_document_numbers_are_allocated_per_index() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let alloc = allocator(&cluster)?;
    let left = ShardedGin::new(GinConfig::new(4096, IndexId::new(101)))?;
    let right = ShardedGin::new(GinConfig::new(4096, IndexId::new(102)))?;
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
  }))?;
  Ok(())
}

#[test]
fn rows_carry_a_version_and_inline_doc_len() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let gin = ShardedGin::new(GinConfig::new(4096, IndexId::new(111)))?;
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
    assert_eq!(doc_row.first(), Some(&ROW_VERSION), "document row version");
    assert_eq!(&doc_row[1..5], &2_u32.to_be_bytes(), "inlined doc_len");

    let vector_row = raw_get(&cluster, gin.key().doc_vector_key(doc))
      .await?
      .ok_or("missing vector row")?;
    assert_eq!(
      &vector_row[..2],
      &[ROW_VERSION, CODEC_TSVECTOR],
      "vector version and codec"
    );

    let chunk_row = raw_get(&cluster, gin.key().chunk_key("alpha", 0)?)
      .await?
      .ok_or("missing posting shard")?;
    assert_eq!(
      &chunk_row[..2],
      &[ROW_VERSION, CODEC_ROARING],
      "shard version and codec"
    );

    // The retired 0x07 statistics row must not exist for a new document.
    let mut begin_key = gin.key().prefix().to_vec();
    begin_key.push(0x07);
    let mut end_key = gin.key().prefix().to_vec();
    end_key.push(0x08);
    let mut txn = begin(&cluster).await?;
    let mut store = KvGinStore::new(&mut txn);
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
  }))?;
  Ok(())
}

#[test]
fn chunk_skip_intersection_skips_disjoint_shards() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let gin = ShardedGin::new(GinConfig::new(4096, IndexId::new(131)))?;
    let mut txn = begin(&cluster).await?;
    // Document 1 lives in shard 0; document CHUNK_DOC_CNT + 1 lives in shard 1.
    let first = gin
      .insert_text(
        &mut KvGinStore::new(&mut txn),
        &SeqAlloc::new(1),
        write(),
        &handle(1),
        "common even",
      )
      .await?;
    let second = gin
      .insert_text(
        &mut KvGinStore::new(&mut txn),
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
  }))?;
  Ok(())
}

#[test]
fn generational_compaction_removes_the_old_delta_prefix() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let gin = ShardedGin::new(GinConfig::new(4096, IndexId::new(141)))?;
    let alloc = SeqAlloc::new(1);
    let mut txn = begin(&cluster).await?;
    gin
      .insert_text(
        &mut KvGinStore::new(&mut txn),
        &alloc,
        write(),
        &handle(1),
        "alpha beta",
      )
      .await?;
    gin
      .insert_text(
        &mut KvGinStore::new(&mut txn),
        &alloc,
        write(),
        &handle(2),
        "beta gamma",
      )
      .await?;
    delete(&gin, &mut txn, &handle(1)).await?;

    let span = gin.key().delta_range();
    let before = {
      let mut store = KvGinStore::new(&mut txn);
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
      let mut store = KvGinStore::new(&mut txn);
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
  }))?;
  Ok(())
}
