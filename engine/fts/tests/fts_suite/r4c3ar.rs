//! r4c3ar regressions: write-path opportunistic compaction, streaming prefix
//! scans, one caller-supplied clock, delta-offset bounds and tag-clamped spans.

use anydb_base::{IndexId, TimeoutBudget};
use anydb_fts::{
  Error as GinError,
  gin::{
    CHUNK_DOC_CNT, DELTA_CANDIDATE_CNT, DELTA_COMPACT_CNT, GinConfig, GinStore, ShardedGin,
    TiKvGinStore, generation_of,
  },
};
use anydb_fts_core::TsQuery;
use anydb_index::Handle;
use anydb_kv_mock::MockCluster;

use crate::support::{
  TestError, allocator, begin, compact, delete, generation_start, handle, insert_text,
  lexeme_doc_set, run, scan::delta_row_li, search, write_at,
};

#[test]
fn write_path_compaction_bounds_hot_lexeme_delta_row() -> Result<(), TestError> {
  run(async || {
    const DOC_CNT: usize = 2_000;
    const STRIDE: u64 = 128;
    // One sampling window adds at most one row per stride to a lexeme, so two
    // thresholds cover the residual of the last window with slack.
    const BOUND: usize = 2 * DELTA_COMPACT_CNT as usize;
    let cluster = MockCluster::new();
    let gin = ShardedGin::new(GinConfig::new(5001, IndexId::new(71), None))?;
    let alloc = allocator(&cluster)?;
    let mut txn = begin(&cluster).await?;
    for idx in 0..DOC_CNT {
      insert_text(&gin, &mut txn, &alloc, &handle(idx), "hot word").await?;
      let doc_id = idx as u64 + 1;
      if doc_id.is_multiple_of(STRIDE) {
        let row_li = delta_row_li(&gin, &mut txn, "hot", BOUND as u32 + 1).await?;
        assert!(
          row_li.len() <= BOUND,
          "pending rows of a hot lexeme must stay bounded, got {} after {doc_id} documents",
          row_li.len()
        );
      }
    }
    txn.commit().await?;

    let mut txn = begin(&cluster).await?;
    let hot = lexeme_doc_set(&gin, &mut txn, "hot").await?;
    assert_eq!(hot.len(), DOC_CNT as u64);
    let chunk_key = gin.key().chunk_key("hot", 0)?;
    let mut store = TiKvGinStore::new(&mut txn);
    assert!(
      store
        .get(&chunk_key, TimeoutBudget::empty())
        .await?
        .is_some(),
      "the insert path itself must fold the sampled lexeme without a background pass"
    );
    let row_li = delta_row_li(&gin, &mut txn, "hot", BOUND as u32 + 1).await?;
    assert!(row_li.len() <= BOUND);
    Ok(())
  })
}

#[test]
fn one_generation_reuses_one_delta_key_for_live_and_dead() -> Result<(), TestError> {
  run(async || {
    let cluster = MockCluster::new();
    let cfg = GinConfig::new(5002, IndexId::new(72), None).with_direct_int_doc_id(true);
    let gin = ShardedGin::new(cfg)?;
    let alloc = allocator(&cluster)?;
    let handle = Handle::Int(5);
    let now_ms = generation_start(3);
    let mut txn = begin(&cluster).await?;
    {
      let mut store = TiKvGinStore::new(&mut txn);
      gin
        .insert_text(
          &mut store,
          &alloc,
          write_at(now_ms, TimeoutBudget::empty()),
          &handle,
          "alpha beta",
        )
        .await?;
    }
    assert_eq!(
      search(&gin, &mut txn, &TsQuery::lexeme("alpha")).await?,
      [5]
    );
    {
      let mut store = TiKvGinStore::new(&mut txn);
      let removed = gin
        .delete_at(&mut store, &handle, now_ms, TimeoutBudget::empty())
        .await?;
      assert_eq!(removed, Some(5));
    }
    assert!(
      search(&gin, &mut txn, &TsQuery::lexeme("alpha"))
        .await?
        .is_empty(),
      "a tombstone of the same generation overwrites the live row in place"
    );

    let report = compact(&gin, &mut txn).await?;
    assert_eq!(
      report.delta_cnt, 2,
      "one delta row per lexeme serves both the live and the dead posting"
    );
    assert_eq!(report.chunk_write_cnt, 0);
    assert_eq!(report.chunk_delete_cnt, 0);
    assert!(report.done);

    {
      let mut store = TiKvGinStore::new(&mut txn);
      gin
        .insert_text(
          &mut store,
          &alloc,
          write_at(now_ms, TimeoutBudget::empty()),
          &handle,
          "alpha beta",
        )
        .await?;
    }
    assert_eq!(
      search(&gin, &mut txn, &TsQuery::lexeme("alpha")).await?,
      [5],
      "a live row of the same generation overwrites the tombstone in place"
    );
    let report = compact(&gin, &mut txn).await?;
    assert_eq!(report.delta_cnt, 2);
    assert_eq!(report.chunk_write_cnt, 2);
    assert!(report.done);
    let alpha_key = gin.key().chunk_key("alpha", 0)?;
    let mut store = TiKvGinStore::new(&mut txn);
    assert!(
      store
        .get(&alpha_key, TimeoutBudget::empty())
        .await?
        .is_some()
    );
    Ok(())
  })
}

#[test]
fn prefix_query_keeps_live_lexeme_of_a_partially_tombstoned_prefix() -> Result<(), TestError> {
  run(async || {
    let cluster = MockCluster::new();
    let gin = ShardedGin::new(GinConfig::new(5003, IndexId::new(73), None))?;
    let alloc = allocator(&cluster)?;
    let mut txn = begin(&cluster).await?;
    insert_text(&gin, &mut txn, &alloc, &handle(0), "alpha").await?;
    insert_text(&gin, &mut txn, &alloc, &handle(1), "alpine").await?;
    insert_text(&gin, &mut txn, &alloc, &handle(2), "albatross").await?;
    let _ = compact(&gin, &mut txn).await?;

    // The dead lexeme keeps its offset in the compressed shard, so only the
    // delta overlay can retire it.
    assert_eq!(delete(&gin, &mut txn, &handle(0)).await?, Some(1));
    // This document lives only in the un-compacted delta of the same prefix.
    insert_text(&gin, &mut txn, &alloc, &handle(3), "alto").await?;

    let mut hit_li = search(&gin, &mut txn, &TsQuery::prefix("al")).await?;
    hit_li.sort_unstable();
    assert_eq!(
      hit_li,
      [2, 3, 4],
      "a tombstoned lexeme must not remove its siblings under the same prefix"
    );
    assert_eq!(search(&gin, &mut txn, &TsQuery::prefix("alt")).await?, [4]);
    assert_eq!(search(&gin, &mut txn, &TsQuery::prefix("alp")).await?, [2]);
    assert!(
      lexeme_doc_set(&gin, &mut txn, "alpha").await?.is_empty(),
      "the retired lexeme stays empty"
    );

    // The same answer survives folding the delta-only lexeme into a shard.
    let _ = compact(&gin, &mut txn).await?;
    let mut hit_li = search(&gin, &mut txn, &TsQuery::prefix("al")).await?;
    hit_li.sort_unstable();
    assert_eq!(hit_li, [2, 3, 4]);
    Ok(())
  })
}

#[test]
fn pending_eviction_keeps_high_count_lexeme() -> Result<(), TestError> {
  run(async || {
    const HOT_CNT: usize = 128;
    const REMAIN_CNT: usize = DELTA_COMPACT_CNT as usize - HOT_CNT + 1;
    let cluster = MockCluster::new();
    let gin = ShardedGin::new(GinConfig::new(5008, IndexId::new(78), None))?;
    let alloc = allocator(&cluster)?;
    let mut txn = begin(&cluster).await?;
    for idx in 0..HOT_CNT {
      insert_text(&gin, &mut txn, &alloc, &handle(idx), "aab").await?;
    }
    // Fill the candidate table past its cap with one-off lexemes that sort
    // after the hot lexeme. Lexicographic eviction would drop "aab" here;
    // minimum-count eviction drops one-off lexemes instead.
    for idx in 0..DELTA_CANDIDATE_CNT {
      let text = format!("zz{idx:04}");
      insert_text(&gin, &mut txn, &alloc, &handle(HOT_CNT + idx), &text).await?;
    }
    for idx in 0..REMAIN_CNT {
      insert_text(
        &gin,
        &mut txn,
        &alloc,
        &handle(HOT_CNT + DELTA_CANDIDATE_CNT + idx),
        "aab",
      )
      .await?;
    }
    let delta_li = delta_row_li(&gin, &mut txn, "aab", DELTA_COMPACT_CNT + 1).await?;
    assert!(
      delta_li.is_empty(),
      "the retained high-count lexeme must fold once its combined count crosses the threshold"
    );
    let chunk_key = gin.key().chunk_key("aab", 0)?;
    let mut store = TiKvGinStore::new(&mut txn);
    assert!(
      store
        .get(&chunk_key, TimeoutBudget::empty())
        .await?
        .is_some(),
      "folding the retained lexeme writes its compressed shard"
    );
    let doc_set = lexeme_doc_set(&gin, &mut txn, "aab").await?;
    assert_eq!(doc_set.len(), (HOT_CNT + REMAIN_CNT) as u64);
    Ok(())
  })
}

#[test]
fn tso_delete_after_insert_never_resurrects_under_stale_compaction_bound() -> Result<(), TestError>
{
  run(async || {
    let cluster = MockCluster::new();
    let gin = ShardedGin::new(GinConfig::new(5009, IndexId::new(79), None))?;
    let alloc = allocator(&cluster)?;
    let key_handle = handle(1);
    let insert_ms = generation_start(3);
    let delete_ms = generation_start(5);
    let mut txn = begin(&cluster).await?;
    let doc_id = {
      let mut store = TiKvGinStore::new(&mut txn);
      gin
        .insert_text(
          &mut store,
          &alloc,
          write_at(insert_ms, TimeoutBudget::empty()),
          &key_handle,
          "alpha beta",
        )
        .await?
    };
    {
      let mut store = TiKvGinStore::new(&mut txn);
      let removed = gin
        .delete_at(&mut store, &key_handle, delete_ms, TimeoutBudget::empty())
        .await?;
      assert_eq!(removed, Some(doc_id));
    }
    assert!(
      search(&gin, &mut txn, &TsQuery::lexeme("alpha"))
        .await?
        .is_empty()
    );
    {
      let mut store = TiKvGinStore::new(&mut txn);
      let stale = gin
        .compact_at(
          &mut store,
          generation_of(insert_ms),
          u32::MAX,
          TimeoutBudget::empty(),
        )
        .await?;
      assert_eq!(stale.delta_cnt, 2);
      assert_eq!(stale.pending_cnt, 2);
      assert!(stale.done);
    }
    assert!(
      search(&gin, &mut txn, &TsQuery::lexeme("alpha"))
        .await?
        .is_empty(),
      "compacting at the old insert generation must not resurrect the tombstoned document"
    );
    {
      let mut store = TiKvGinStore::new(&mut txn);
      let full = gin
        .compact_at(
          &mut store,
          generation_of(delete_ms),
          u32::MAX,
          TimeoutBudget::empty(),
        )
        .await?;
      assert_eq!(full.delta_cnt, 2);
      assert_eq!(full.pending_cnt, 0);
    }
    assert!(
      search(&gin, &mut txn, &TsQuery::lexeme("alpha"))
        .await?
        .is_empty()
    );
    assert!(lexeme_doc_set(&gin, &mut txn, "alpha").await?.is_empty());
    Ok(())
  })
}

#[test]
fn delta_key_rejects_an_offset_outside_the_shard() -> Result<(), TestError> {
  let gin = ShardedGin::new(GinConfig::new(5004, IndexId::new(74), None))?;
  let over = CHUNK_DOC_CNT as u32;
  let err = gin
    .key()
    .delta_key(0, "alpha", 0, over)
    .expect_err("an offset at the shard size must be rejected");
  assert!(matches!(err, GinError::DeltaOffset(seen) if seen == over));

  let last = CHUNK_DOC_CNT as u32 - 1;
  let key = gin.key().delta_key(0, "alpha", 0, last)?;
  let (_, escaped, chunk, offset) = gin
    .key()
    .parse_delta(&key)
    .map_err(|err| format!("a well-formed delta key must parse: {err}"))?;
  assert_eq!(escaped, "alpha".as_bytes());
  assert_eq!(chunk, 0);
  assert_eq!(offset, last);
  Ok(())
}

#[test]
fn span_stays_inside_its_own_tag_range() -> Result<(), TestError> {
  let gin = ShardedGin::new(GinConfig::new(5005, IndexId::new(75), None))?;
  let mut chunk_end = gin.key().chunk_prefix();
  *chunk_end.last_mut().ok_or("empty chunk prefix")? += 1;
  // An escaped lexeme built from arbitrary bytes may end in 0xFF, so its
  // successor is missing or lands past the owning tag. The span must still be
  // bounded and stay inside the chunk range instead of reaching the doc rows.
  let chunk_span = gin.key().chunk_escaped_span(&[u8::MAX, u8::MAX]);
  assert!(chunk_span.begin.starts_with(&gin.key().chunk_prefix()));
  let chunk_limit = chunk_span.end.as_deref().ok_or("chunk span has no bound")?;
  assert!(chunk_limit <= chunk_end.as_slice());
  assert!(chunk_span.begin.as_slice() < chunk_limit);

  let delta_span = gin.key().delta_escaped_span(&[u8::MAX]);
  let delta_end = gin.key().delta_range().end;
  let delta_limit = delta_span.end.as_deref().ok_or("delta span has no bound")?;
  assert!(Some(delta_limit) <= delta_end.as_deref());
  assert!(
    gin.key().delta_prefix_span("alpha").end.is_some(),
    "every delta prefix keeps a finite bound"
  );
  Ok(())
}

#[test]
fn newer_generation_row_is_reported_pending() -> Result<(), TestError> {
  run(async || {
    let cluster = MockCluster::new();
    let gin = ShardedGin::new(GinConfig::new(5006, IndexId::new(76), None))?;
    let alloc = allocator(&cluster)?;
    let mut txn = begin(&cluster).await?;
    {
      let mut store = TiKvGinStore::new(&mut txn);
      gin
        .insert_text(
          &mut store,
          &alloc,
          write_at(generation_start(5), TimeoutBudget::empty()),
          &handle(1),
          "alpha",
        )
        .await?;
    }
    let mut store = TiKvGinStore::new(&mut txn);
    let older = gin
      .compact_at(&mut store, 4, u32::MAX, TimeoutBudget::empty())
      .await?;
    assert_eq!(older.delta_cnt, 0);
    assert_eq!(older.pending_cnt, 1);
    assert!(
      older.done,
      "done only reports the range end; the skipped row stays pending"
    );
    let current = gin
      .compact_at(&mut store, 5, u32::MAX, TimeoutBudget::empty())
      .await?;
    assert_eq!(current.delta_cnt, 1);
    assert_eq!(current.pending_cnt, 0);
    assert!(current.done);
    Ok(())
  })
}

#[test]
fn wide_prefix_scan_streams_one_lexeme_run_at_a_time() -> Result<(), TestError> {
  run(async || {
    const DOC_CNT: usize = 1_300;
    const TAIL_CNT: usize = 40;
    let cluster = MockCluster::new();
    let gin = ShardedGin::new(GinConfig::new(5007, IndexId::new(77), None))?;
    let alloc = allocator(&cluster)?;
    let mut txn = begin(&cluster).await?;
    for idx in 0..DOC_CNT {
      let text = format!("tok{idx:04}");
      insert_text(&gin, &mut txn, &alloc, &handle(idx), &text).await?;
    }
    let _ = compact(&gin, &mut txn).await?;
    // The tail documents only exist as deltas, so the streaming scan must add
    // them after the chunk walk instead of dropping them.
    for idx in DOC_CNT..DOC_CNT + TAIL_CNT {
      let text = format!("tokx{idx:04}");
      insert_text(&gin, &mut txn, &alloc, &handle(idx), &text).await?;
    }
    let mut hit_li = search(&gin, &mut txn, &TsQuery::prefix("tok")).await?;
    hit_li.sort_unstable();
    let expected_li: Vec<u64> = (1..=DOC_CNT as u64 + TAIL_CNT as u64).collect();
    assert_eq!(
      hit_li, expected_li,
      "every lexeme run of a wide prefix is streamed exactly once"
    );
    assert_eq!(
      search(&gin, &mut txn, &TsQuery::prefix("tokx"))
        .await?
        .len(),
      TAIL_CNT
    );
    Ok(())
  })
}
