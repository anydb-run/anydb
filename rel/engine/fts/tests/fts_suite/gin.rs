//! GIN shard merge, compaction and phrase-verification tests.

use anydb_base::{IndexId, TimeoutBudget};
use anydb_fts::{
  codec::encode_delta,
  gin::{ShardedGin, write::DELTA_COMPACT_CNT},
  key::{CHUNK_DOC_CNT, GinConfig},
  store::{GinStore, KvGinStore, SCAN_PAGE},
};
use anydb_mock_kv::spi::MockKvCluster;
use fts_kernel::{TsQuery, TsVector};
use hio::MockRuntime;

use crate::support::{
  scan::{delta_row_li, page_li},
  seq::SeqAlloc,
  *,
};

mod budget;
mod phrase;
mod tombstone;

#[test]
fn every_utf8_lexeme_is_indexable() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let cfg = GinConfig::new(4096, IndexId::new(11));
    let gin = ShardedGin::new(cfg)?;
    let alloc = allocator(&cluster)?;
    let mut txn = begin(&cluster).await?;
    for (offset, lexeme) in ["a b", "_lead", "x@y", "#tag", "100%"].iter().enumerate() {
      let vector = TsVector::parse(&format!("'{lexeme}':1")).expect("parse lexeme");
      insert_vector(&gin, &mut txn, &alloc, &handle(offset), &vector).await?;
      assert_eq!(
        search(&gin, &mut txn, &TsQuery::lexeme(lexeme)).await?,
        [offset as u64 + 1],
        "memcomparable escaping must keep {lexeme:?} searchable"
      );
    }
    Ok::<(), TestError>(())
  }))?;
  Ok(())
}

#[test]
fn compaction_preserves_postings_across_the_shard_boundary() -> Result<(), TestError> {
  // Populate both sides of a real shard boundary, exceeding the background
  // compaction threshold before draining the closed generation.
  const BATCH: usize = DELTA_COMPACT_CNT as usize + 2;
  const DOC_CNT: usize = BATCH * 2;
  const FIRST: u64 = CHUNK_DOC_CNT - BATCH as u64;
  const MAX_PAGE: u32 = 32;
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let cfg = GinConfig::new(4096, IndexId::new(7));
    let gin = ShardedGin::new(cfg)?;
    let alloc = SeqAlloc::new(FIRST);

    let mut txn = begin(&cluster).await?;
    for doc in 0..DOC_CNT {
      if doc != 0 && doc.is_multiple_of(BATCH) {
        txn.commit().await?;
        txn = begin(&cluster).await?;
      }
      let text = if doc.is_multiple_of(2) {
        "common even word"
      } else {
        "common odd word"
      };
      let doc_id = insert_text(&gin, &mut txn, &alloc, &handle(doc), text).await?;
      assert_eq!(doc_id, FIRST + doc as u64);
    }
    txn.commit().await?;

    let mut txn = begin(&cluster).await?;
    let even_li = search(
      &gin,
      &mut txn,
      &(TsQuery::lexeme("common") & TsQuery::lexeme("even")),
    )
    .await?;
    assert_eq!(even_li.len(), DOC_CNT / 2);
    assert!(even_li.iter().all(|doc| (doc - FIRST).is_multiple_of(2)));

    // The caller-bounded loop drains every delta row committed by the writers.
    let mut delta_cnt = 0;
    let mut chunk_cnt = 0;
    loop {
      let mut batch = begin(&cluster).await?;
      let report = compact_page_li(&gin, &mut batch, MAX_PAGE).await?;
      batch.commit().await?;
      delta_cnt += report.delta_cnt;
      chunk_cnt += report.chunk_write_cnt;
      if report.done {
        break;
      }
    }
    assert!(delta_cnt > 0 && chunk_cnt > 0);

    // Exact leftovers: the delta range drains completely and compaction leaves
    // exactly one shard row per (lexeme, shard) of the two 2^16-document shards.
    // A fresh transaction observes the committed fold.
    let mut txn = begin(&cluster).await?;
    let delta_span = gin.key().delta_range();
    let leftover_li = page_li(&mut txn, &delta_span.begin, delta_span.end.as_deref(), 1).await?;
    assert!(leftover_li.is_empty(), "a done pass drains the delta range");
    let chunk_span = gin.key().chunk_prefix_span("");
    let chunk_key_li: Vec<Vec<u8>> = page_li(
      &mut txn,
      &chunk_span.begin,
      chunk_span.end.as_deref(),
      u32::MAX,
    )
    .await?
    .into_iter()
    .map(|(key, _)| key)
    .collect();
    let key = gin.key();
    let expected_li: Vec<Vec<u8>> = ["common", "even", "odd", "word"]
      .into_iter()
      .flat_map(|lexeme| (0..2).map(move |chunk| key.chunk_key(lexeme, chunk)))
      .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(
      chunk_key_li, expected_li,
      "compaction must produce exactly one shard row per (lexeme, shard)"
    );

    let after_li = search(
      &gin,
      &mut txn,
      &(TsQuery::lexeme("common") & TsQuery::lexeme("even")),
    )
    .await?;
    assert_eq!(after_li, even_li);
    let odd_li = search(&gin, &mut txn, &TsQuery::lexeme("odd")).await?;
    assert_eq!(odd_li.len(), DOC_CNT / 2);
    assert!(odd_li.iter().all(|doc| !(doc - FIRST).is_multiple_of(2)));

    // Both shards must remain visible after compaction.
    let common_set = lexeme_doc_set(&gin, &mut txn, "common").await?;
    assert_eq!(common_set.chunk_cnt(), 2);
    assert_eq!(common_set.len(), DOC_CNT as u64);

    let empty = compact(&gin, &mut txn).await?;
    assert_eq!(empty.delta_cnt, 0);
    assert_eq!(empty.pending_cnt, 0);
    assert!(empty.done, "a drained delta range reports completion");
    Ok::<(), TestError>(())
  }))?;
  Ok(())
}

#[test]
fn compaction_cursor_reaches_a_closed_lexeme_behind_the_active_hotspot() -> Result<(), TestError> {
  const ACTIVE_GEN: u32 = 8;
  const ACTIVE_CNT: u32 = SCAN_PAGE;
  const CLOSED_CNT: u32 = 500;
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let gin = ShardedGin::new(GinConfig::new(4096, IndexId::new(14)))?;
    seed_hot_and_closed_delta(&cluster, &gin, ACTIVE_GEN, ACTIVE_CNT, CLOSED_CNT).await?;

    let cursor = {
      let mut txn = begin(&cluster).await?;
      let mut store = KvGinStore::new(&mut txn);
      let first = gin
        .compact_page_li(
          &mut store,
          generation_start(ACTIVE_GEN),
          1,
          None,
          TimeoutBudget::empty(),
        )
        .await?;
      assert_eq!(first.delta_cnt, 0);
      assert_eq!(first.pending_cnt, ACTIVE_CNT as usize);
      assert!(!first.done, "the first pass stopped at the page cap");
      let cursor = first.next_cursor.expect("a bounded pass returns a cursor");
      txn.commit().await?;
      cursor
    };

    {
      let mut txn = begin(&cluster).await?;
      let mut store = KvGinStore::new(&mut txn);
      let second = gin
        .compact_page_li(
          &mut store,
          generation_start(ACTIVE_GEN),
          1,
          Some(cursor.as_slice()),
          TimeoutBudget::empty(),
        )
        .await?;
      assert_eq!(
        second.delta_cnt, CLOSED_CNT as usize,
        "the second pass must merge only the closed lexeme"
      );
      assert_eq!(second.pending_cnt, 0);
      assert!(second.done);
      assert!(
        second.next_cursor.is_none(),
        "a drained pass clears the cursor"
      );
      txn.commit().await?;
    }

    let mut txn = begin(&cluster).await?;
    assert!(
      delta_row_li(&gin, &mut txn, "z", CLOSED_CNT)
        .await?
        .is_empty(),
      "the closed lexeme deltas must be cleared"
    );
    assert_eq!(
      delta_row_li(&gin, &mut txn, "a", ACTIVE_CNT + 1)
        .await?
        .len(),
      ACTIVE_CNT as usize,
      "the active lexeme rows stay pending"
    );
    Ok::<(), TestError>(())
  }))?;
  Ok(())
}

#[test]
fn compaction_schedule_advances_one_bounded_tick_at_a_time() -> Result<(), TestError> {
  const ACTIVE_GEN: u32 = 8;
  const ACTIVE_CNT: u32 = SCAN_PAGE;
  const CLOSED_CNT: u32 = 500;
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let gin = ShardedGin::new(GinConfig::new(4096, IndexId::new(15)))?;
    seed_hot_and_closed_delta(&cluster, &gin, ACTIVE_GEN, ACTIVE_CNT, CLOSED_CNT).await?;
    let mut cursor = None;

    {
      let mut txn = begin(&cluster).await?;
      let mut store = KvGinStore::new(&mut txn);
      let first = gin
        .compact_scheduled(
          &mut store,
          generation_start(ACTIVE_GEN),
          1,
          &mut cursor,
          TimeoutBudget::empty(),
        )
        .await?;
      assert_eq!(first.delta_cnt, 0);
      assert!(!first.done);
      let delta_span = gin.key().delta_range();
      assert!(
        cursor.as_deref().is_some_and(|key| {
          key >= delta_span.begin.as_slice()
            && delta_span.end.as_deref().is_none_or(|end| key < end)
        }),
        "the schedule keeps the continuation cursor inside the delta range: {cursor:?}"
      );
      txn.commit().await?;
    }

    {
      let mut txn = begin(&cluster).await?;
      let mut store = KvGinStore::new(&mut txn);
      let second = gin
        .compact_scheduled(
          &mut store,
          generation_start(ACTIVE_GEN),
          1,
          &mut cursor,
          TimeoutBudget::empty(),
        )
        .await?;
      assert_eq!(second.delta_cnt, CLOSED_CNT as usize);
      assert!(second.done);
      assert!(
        cursor.is_none(),
        "a drained tick resets the schedule for the next cycle"
      );
      txn.commit().await?;
    }
    Ok::<(), TestError>(())
  }))?;
  Ok(())
}

/// Seeds one active-generation hotspot and one closed lexeme behind it.
async fn seed_hot_and_closed_delta(
  cluster: &MockKvCluster,
  gin: &ShardedGin,
  active_gen: u32,
  active_cnt: u32,
  closed_cnt: u32,
) -> Result<(), TestError> {
  let live = encode_delta(1);
  let mut txn = begin(cluster).await?;
  {
    let mut store = KvGinStore::new(&mut txn);
    for offset in 0..active_cnt {
      let key = gin.key().delta_key(active_gen, "a", 0, offset)?;
      store.put(&key, &live, TimeoutBudget::empty()).await?;
    }
    for offset in 0..closed_cnt {
      let key = gin.key().delta_key(active_gen - 1, "z", 0, offset)?;
      store.put(&key, &live, TimeoutBudget::empty()).await?;
    }
  }
  txn.commit().await?;
  Ok(())
}
