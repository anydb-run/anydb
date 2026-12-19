//! GIN shard merge, compaction and phrase-verification tests.

use std::time::{Duration, Instant};

use anydb_base::{IndexId, PrefixRange, TimeoutBudget, TimeoutKind};
use anydb_fts::{
  Error as GinError,
  codec::encode_delta,
  gin::{
    CHUNK_DOC_CNT, DELTA_COMPACT_CNT, GinConfig, GinStore, SCAN_PAGE, ShardedGin, TiKvGinStore,
  },
};
use anydb_fts_core::{TsConfig, TsQuery, TsVector, WeightMask};
use anydb_index::Handle;
use anydb_kv_mock::MockCluster;
use hio::MockRuntime;

use crate::support::{
  scan::{delta_row_li, page_li},
  seq::SeqAlloc,
  *,
};

#[test]
fn every_utf8_lexeme_is_indexable() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let cfg = GinConfig::new(1024, IndexId::new(11), None);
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
  })?;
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
  rt.block_on(async {
    let cluster = MockCluster::new();
    let cfg = GinConfig::new(1024, IndexId::new(7), None);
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
  })?;
  Ok(())
}

#[test]
fn compaction_cursor_reaches_a_closed_lexeme_behind_the_active_hotspot() -> Result<(), TestError> {
  const ACTIVE_GEN: u32 = 8;
  const ACTIVE_CNT: u32 = SCAN_PAGE;
  const CLOSED_CNT: u32 = 500;
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let gin = ShardedGin::new(GinConfig::new(1024, IndexId::new(14), None))?;
    seed_hot_and_closed_delta(&cluster, &gin, ACTIVE_GEN, ACTIVE_CNT, CLOSED_CNT).await?;

    let cursor = {
      let mut txn = begin(&cluster).await?;
      let mut store = TiKvGinStore::new(&mut txn);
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
      let mut store = TiKvGinStore::new(&mut txn);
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
      delta_row_li(&gin, &mut txn, "z", CLOSED_CNT).await?.is_empty(),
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
  })?;
  Ok(())
}

#[test]
fn compaction_schedule_advances_one_bounded_tick_at_a_time() -> Result<(), TestError> {
  const ACTIVE_GEN: u32 = 8;
  const ACTIVE_CNT: u32 = SCAN_PAGE;
  const CLOSED_CNT: u32 = 500;
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let gin = ShardedGin::new(GinConfig::new(1024, IndexId::new(15), None))?;
    seed_hot_and_closed_delta(&cluster, &gin, ACTIVE_GEN, ACTIVE_CNT, CLOSED_CNT).await?;
    let mut cursor = None;

    {
      let mut txn = begin(&cluster).await?;
      let mut store = TiKvGinStore::new(&mut txn);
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
      assert!(cursor.is_some(), "the schedule keeps the continuation cursor");
      txn.commit().await?;
    }

    {
      let mut txn = begin(&cluster).await?;
      let mut store = TiKvGinStore::new(&mut txn);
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
  })?;
  Ok(())
}

/// Seeds one active-generation hotspot and one closed lexeme behind it.
async fn seed_hot_and_closed_delta(
  cluster: &MockCluster,
  gin: &ShardedGin,
  active_gen: u32,
  active_cnt: u32,
  closed_cnt: u32,
) -> Result<(), TestError> {
  let live = encode_delta(1);
  let mut txn = begin(cluster).await?;
  {
    let mut store = TiKvGinStore::new(&mut txn);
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

#[test]
fn phrase_search_verifies_stored_vectors_after_compaction() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let cfg = GinConfig::new(1024, IndexId::new(8), None);
    let gin = ShardedGin::new(cfg)?;
    let alloc = allocator(&cluster)?;
    let mut txn = begin(&cluster).await?;
    let first = insert_text(&gin, &mut txn, &alloc, &handle(1), "quick brown fox").await?;
    let second = insert_text(&gin, &mut txn, &alloc, &handle(2), "quick red fox").await?;
    insert_text(&gin, &mut txn, &alloc, &handle(3), "brown quick fox").await?;

    let exact = TsQuery::parse("'quick' <-> 'brown'").expect("parse");
    let mut hit_li = search(&gin, &mut txn, &exact).await?;
    hit_li.sort_unstable();
    assert_eq!(hit_li, [first]);

    let distance = TsQuery::parse("'quick' <2> 'fox'").expect("parse distance");
    let mut hit_li = search(&gin, &mut txn, &distance).await?;
    hit_li.sort_unstable();
    assert_eq!(hit_li, [first, second]);

    let _ = compact(&gin, &mut txn).await?;
    let mut hit_li = search(&gin, &mut txn, &exact).await?;
    hit_li.sort_unstable();
    assert_eq!(
      hit_li,
      [first],
      "compaction must not change phrase semantics"
    );
    Ok::<(), TestError>(())
  })?;
  Ok(())
}

#[test]
fn negated_phrase_rechecks_documents_with_reordered_terms() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let cfg = GinConfig::new(1024, IndexId::new(12), None);
    let gin = ShardedGin::new(cfg)?;
    let alloc = allocator(&cluster)?;
    let mut txn = begin(&cluster).await?;
    let reordered = insert_text(&gin, &mut txn, &alloc, &handle(1), "brown quick").await?;
    let in_order = insert_text(&gin, &mut txn, &alloc, &handle(2), "quick brown").await?;
    let unrelated = insert_text(&gin, &mut txn, &alloc, &handle(3), "quick red").await?;

    let query = TsQuery::parse("!('quick' <-> 'brown')").expect("parse negated phrase");
    let mut hit_li = search(&gin, &mut txn, &query).await?;
    hit_li.sort_unstable();
    assert_eq!(
      hit_li,
      [reordered, unrelated],
      "a reordered phrase must not be subtracted as if it matched"
    );

    let _ = compact(&gin, &mut txn).await?;
    let mut hit_li = search(&gin, &mut txn, &query).await?;
    hit_li.sort_unstable();
    assert_eq!(
      hit_li,
      [reordered, unrelated],
      "compaction must preserve negated phrase semantics"
    );
    assert!(!hit_li.contains(&in_order));
    Ok::<(), TestError>(())
  })?;
  Ok(())
}

#[test]
fn not_inside_phrase_keeps_position_level_candidates() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let cfg = GinConfig::new(1030, IndexId::new(13), None);
    let gin = ShardedGin::new(cfg)?;
    let alloc = allocator(&cluster)?;
    let mut txn = begin(&cluster).await?;
    let doc_li = [(handle(1), "a c b"), (handle(2), "a b"), (handle(3), "c b")];
    let mut indexed_li = Vec::new();
    for (handle, text) in doc_li {
      let doc_id = insert_text(&gin, &mut txn, &alloc, &handle, text).await?;
      indexed_li.push((doc_id, TsVector::from_text(text, TsConfig::Simple)));
    }

    let query_li = [
      TsQuery::Phrase(vec![
        (TsQuery::Not(Box::new(TsQuery::lexeme("a"))), 0),
        (TsQuery::lexeme("b"), 1),
      ]),
      TsQuery::Phrase(vec![
        (TsQuery::lexeme("a"), 0),
        (TsQuery::Not(Box::new(TsQuery::lexeme("b"))), 1),
      ]),
      TsQuery::Weighted {
        query: Box::new(TsQuery::Not(Box::new(TsQuery::lexeme("a")))),
        weight_mask: WeightMask::A,
      },
    ];
    for query in query_li {
      let mut expected_li: Vec<u64> = indexed_li
        .iter()
        .filter(|(_, vector)| query.matches(vector))
        .map(|(doc_id, _)| *doc_id)
        .collect();
      expected_li.sort_unstable();
      let mut hit_li = search(&gin, &mut txn, &query).await?;
      hit_li.sort_unstable();
      assert_eq!(
        hit_li, expected_li,
        "candidate evaluation must never drop a document the exact recheck matches"
      );
    }
    Ok::<(), TestError>(())
  })?;
  Ok(())
}

#[test]
fn delete_and_reinsert_apply_tombstones() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let cfg = GinConfig::new(1024, IndexId::new(9), None);
    let gin = ShardedGin::new(cfg)?;
    let alloc = allocator(&cluster)?;
    let mut txn = begin(&cluster).await?;
    let first = insert_text(&gin, &mut txn, &alloc, &handle(7), "alpha beta").await?;
    assert_eq!(
      search(&gin, &mut txn, &TsQuery::lexeme("alpha")).await?,
      [first]
    );

    assert_eq!(delete(&gin, &mut txn, &handle(7)).await?, Some(first));
    assert!(
      search(&gin, &mut txn, &TsQuery::lexeme("alpha"))
        .await?
        .is_empty()
    );
    let _ = compact(&gin, &mut txn).await?;
    assert!(
      search(&gin, &mut txn, &TsQuery::lexeme("alpha"))
        .await?
        .is_empty()
    );

    let second = insert_text(&gin, &mut txn, &alloc, &handle(7), "alpha gamma").await?;
    assert_ne!(first, second);
    assert_eq!(
      search(&gin, &mut txn, &TsQuery::lexeme("alpha")).await?,
      [second]
    );
    assert!(
      search(&gin, &mut txn, &TsQuery::lexeme("beta"))
        .await?
        .is_empty()
    );
    Ok::<(), TestError>(())
  })?;
  Ok(())
}

#[test]
fn stateless_reopen_continues_the_shared_document_sequence() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let cfg = GinConfig::new(1024, IndexId::new(10), None);
    let alloc = allocator(&cluster)?;
    let first = {
      let gin = ShardedGin::new(cfg).expect("open");
      let mut txn = begin(&cluster).await?;
      let doc_id = insert_text(&gin, &mut txn, &alloc, &handle(1), "one").await?;
      txn.commit().await?;
      doc_id
    };
    // A second operator over the same key space shares no in-memory watermark:
    // the globally unique allocator keeps document numbers monotonic.
    let gin = ShardedGin::new(cfg).expect("reopen");
    let second = {
      let mut txn = begin(&cluster).await?;
      let doc_id = insert_text(&gin, &mut txn, &alloc, &handle(2), "two").await?;
      txn.commit().await?;
      doc_id
    };
    assert!(second > first, "document numbers never move backwards");
    let mut txn = begin(&cluster).await?;
    let mut hit_li = search(&gin, &mut txn, &TsQuery::lexeme("two")).await?;
    hit_li.sort_unstable();
    assert_eq!(hit_li, [second]);
    let mut all_li = search(&gin, &mut txn, &TsQuery::lexeme("one")).await?;
    all_li.sort_unstable();
    assert_eq!(all_li, [first]);
    Ok::<(), TestError>(())
  })?;
  Ok(())
}

#[test]
fn gin_supports_multilingual_prefix_compound_and_tombstone() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let cfg = GinConfig::new(4096, IndexId::new(9), None).with_tokenizer(TsConfig::Auto);
    let gin = ShardedGin::new(cfg)?;
    let alloc = allocator(&cluster)?;
    let mut txn = begin(&cluster).await?;

    let h1 = Handle::Int(1);
    let h2 = Handle::Int(2);
    let h3 = Handle::Int(3);

    let d1 = insert_text(
      &gin,
      &mut txn,
      &alloc,
      &h1,
      "Cutting state-of-the-art 數據庫 architecture for 1,000.50 users",
    )
    .await?;
    let d2 = insert_text(
      &gin,
      &mut txn,
      &alloc,
      &h2,
      "Customized 数据库 benchmark with カタカナ support and серверов",
    )
    .await?;
    let d3 = insert_text(&gin, &mut txn, &alloc, &h3, "Customer deleted record").await?;

    assert_eq!(search(&gin, &mut txn, &TsQuery::prefix("cut")).await?, [d1]);
    assert_eq!(
      search(&gin, &mut txn, &TsQuery::prefix("cust")).await?,
      [d2, d3]
    );

    assert!(
      search(&gin, &mut txn, &TsQuery::And(Vec::new()))
        .await?
        .is_empty()
    );
    assert!(
      search(&gin, &mut txn, &TsQuery::prefix(""))
        .await?
        .is_empty()
    );

    assert_eq!(
      search(&gin, &mut txn, &TsQuery::lexeme("state-of-the-art")).await?,
      [d1]
    );
    assert_eq!(
      search(&gin, &mut txn, &TsQuery::lexeme("1000.5")).await?,
      [d1]
    );
    assert_eq!(
      search(&gin, &mut txn, &TsQuery::lexeme("数据库")).await?,
      [d1, d2]
    );
    assert_eq!(
      search(&gin, &mut txn, &TsQuery::lexeme("かたかな")).await?,
      [d2]
    );
    assert_eq!(
      search(&gin, &mut txn, &TsQuery::lexeme("сервер")).await?,
      [d2]
    );

    compact(&gin, &mut txn).await?;
    delete(&gin, &mut txn, &h3).await?;
    assert_eq!(
      search(&gin, &mut txn, &TsQuery::prefix("cust")).await?,
      [d2]
    );
    assert_eq!(search(&gin, &mut txn, &TsQuery::prefix("cut")).await?, [d1]);
    assert_eq!(
      search(&gin, &mut txn, &TsQuery::lexeme("数据库")).await?,
      [d1, d2]
    );
    Ok::<(), TestError>(())
  })?;
  Ok(())
}

#[test]
fn gin_search_handle_li_sparse_negative_common_and_prefix_after_compact() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let cfg = GinConfig::new(2042, IndexId::new(11), None).with_tokenizer(TsConfig::English);
    let gin = ShardedGin::new(cfg)?;
    let alloc = allocator(&cluster)?;
    let mut txn = begin(&cluster).await?;

    let h_neg = Handle::Int(-42);
    let h_sparse = Handle::Int(1_000_000);
    let h_common_8 = Handle::Common(vec![1, 2, 3, 4, 5, 6, 7, 8]);
    let h_text = Handle::Common(b"org-alpha:doc-99".to_vec());

    let d_neg = insert_text(
      &gin,
      &mut txn,
      &alloc,
      &h_neg,
      "rust database quick brown fox",
    )
    .await?;
    insert_text(&gin, &mut txn, &alloc, &h_sparse, "sparse database brown").await?;
    insert_text(
      &gin,
      &mut txn,
      &alloc,
      &h_common_8,
      "composite handle quick fox",
    )
    .await?;
    let d_text = insert_text(
      &gin,
      &mut txn,
      &alloc,
      &h_text,
      "text primary key rust search",
    )
    .await?;

    let q_phrase = TsQuery::Phrase(vec![
      (TsQuery::lexeme("quick"), 0),
      (TsQuery::lexeme("brown"), 1),
    ]);
    assert_eq!(
      search_handle_li(&gin, &mut txn, &q_phrase).await?,
      vec![h_neg.clone()]
    );

    let q_and_not = TsQuery::And(vec![
      TsQuery::lexeme("rust"),
      TsQuery::Not(Box::new(TsQuery::lexeme("search"))),
    ]);
    assert_eq!(
      search_handle_li(&gin, &mut txn, &q_and_not).await?,
      vec![h_neg.clone()]
    );
    assert_eq!(
      resolve_handle_li(&gin, &mut txn, &[d_neg, d_text]).await?,
      vec![h_neg.clone(), h_text.clone()]
    );

    let q_empty = TsQuery::And(vec![
      TsQuery::lexeme("nonexistent_lexeme"),
      TsQuery::Not(Box::new(TsQuery::lexeme("rust"))),
    ]);
    assert!(search_handle_li(&gin, &mut txn, &q_empty).await?.is_empty());

    compact(&gin, &mut txn).await?;
    delete(&gin, &mut txn, &h_neg).await?;

    let fox_handle_li = search_handle_li(&gin, &mut txn, &TsQuery::lexeme("fox")).await?;
    assert_eq!(fox_handle_li, vec![h_common_8.clone()]);

    let prefix_handle_li = search_handle_li(&gin, &mut txn, &TsQuery::prefix("spars")).await?;
    assert_eq!(prefix_handle_li, vec![h_sparse]);

    let key_handle_li = search_handle_li(&gin, &mut txn, &TsQuery::lexeme("search")).await?;
    assert_eq!(key_handle_li, vec![h_text]);
    Ok::<(), TestError>(())
  })?;
  Ok(())
}

#[test]
fn gin_candidate_set_matches_expression_vector_exactly() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let doc_li = [
      "PostgreSQL full text search",
      "数据库 查询 优化 引擎",
      "Cutting sharp tools rapidly",
      "数据库 benchmark with カタカナ support and серверов",
      "quick brown fox jumps",
    ];
    let query_li = [
      TsQuery::and_li(vec![
        TsQuery::lexeme("postgresql"),
        TsQuery::lexeme("search"),
      ]),
      TsQuery::lexeme("数据库"),
      TsQuery::lexeme("quick").followed_by(TsQuery::lexeme("brown"), 1),
      TsQuery::prefix("серв"),
      TsQuery::parse("'数据库' <-> '查询'").expect("parse phrase"),
    ];
    for cfg in [TsConfig::Simple, TsConfig::Auto] {
      let cluster = MockCluster::new();
      let gin = ShardedGin::new(GinConfig::new(2077, IndexId::new(3), None).with_tokenizer(cfg))?;
      let alloc = allocator(&cluster)?;
      let mut txn = begin(&cluster).await?;
      let mut vec_li = Vec::new();
      for (idx, text) in doc_li.iter().enumerate() {
        let handle = handle(idx);
        insert_text(&gin, &mut txn, &alloc, &handle, text).await?;
        vec_li.push((handle, TsVector::from_text(text, cfg)));
      }
      for query in &query_li {
        let handle_li = search_handle_li(&gin, &mut txn, query).await?;
        for (handle, vector) in &vec_li {
          let in_index = handle_li.contains(handle);
          assert_eq!(
            in_index,
            query.matches(vector),
            "config {cfg:?} must index {handle:?} exactly for {query:?}"
          );
        }
      }
    }
    Ok::<(), TestError>(())
  })?;
  Ok(())
}

#[test]
fn injectable_prefix_isolates_posting_and_report_row() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let alloc = allocator(&cluster)?;
    let cfg = GinConfig::new(1031, IndexId::new(31), None);
    let left = ShardedGin::with_prefix(cfg, b"v1V1".as_slice())?;
    let right = ShardedGin::with_prefix(cfg, b"v2V1".as_slice())?;
    let mut txn = begin(&cluster).await?;
    let doc_id = insert_text(&left, &mut txn, &alloc, &handle(1), "alpha beta").await?;
    let lexical = search(&right, &mut txn, &TsQuery::lexeme("alpha")).await?;
    assert!(lexical.is_empty(), "logical prefixes must not share rows");
    let hit_li = search(&left, &mut txn, &TsQuery::lexeme("alpha")).await?;
    assert_eq!(hit_li, vec![doc_id]);

    let mut store = TiKvGinStore::new(&mut txn);
    let doc_len = left
      .doc_len(&mut store, doc_id, TimeoutBudget::empty())
      .await?
      .ok_or("missing inlined document length")?;
    assert_eq!(doc_len, 2);
    assert!(
      right
        .doc_len(&mut store, doc_id, TimeoutBudget::empty())
        .await?
        .is_none(),
      "logical prefixes must not share document rows"
    );
    Ok::<(), TestError>(())
  })?;
  Ok(())
}

#[test]
fn not_query_streams_the_complement_without_the_universe() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let gin = ShardedGin::new(GinConfig::new(1032, IndexId::new(32), None))?;
    let alloc = allocator(&cluster)?;
    let mut txn = begin(&cluster).await?;
    let mut indexed_li = Vec::new();
    for (idx, text) in [(1, "alpha beta"), (2, "beta gamma"), (3, "gamma")].into_iter() {
      let doc_id = insert_text(&gin, &mut txn, &alloc, &handle(idx), text).await?;
      indexed_li.push((doc_id, TsVector::from_text(text, TsConfig::Simple)));
    }
    let query_li = [
      TsQuery::Not(Box::new(TsQuery::lexeme("alpha"))),
      TsQuery::And(vec![
        TsQuery::Not(Box::new(TsQuery::lexeme("alpha"))),
        TsQuery::Not(Box::new(TsQuery::lexeme("gamma"))),
      ]),
    ];
    for query in &query_li {
      let mut expected_li: Vec<u64> = indexed_li
        .iter()
        .filter(|(_, vector)| query.matches(vector))
        .map(|(doc_id, _)| *doc_id)
        .collect();
      expected_li.sort_unstable();
      let mut hit_li = search(&gin, &mut txn, query).await?;
      hit_li.sort_unstable();
      assert_eq!(hit_li, expected_li, "streamed complement lost a document");
    }
    // The complement streams document rows, so a tombstoned document must no
    // longer appear even though its posting deltas only mark it dead.
    let removed = delete(&gin, &mut txn, &handle(2)).await?;
    assert!(removed.is_some());
    let hit_li = search(
      &gin,
      &mut txn,
      &TsQuery::Not(Box::new(TsQuery::lexeme("alpha"))),
    )
    .await?;
    assert!(!hit_li.contains(&removed.ok_or("missing removed doc")?));
    Ok::<(), TestError>(())
  })?;
  Ok(())
}

#[test]
fn empty_intersection_consumes_every_stacked_operand() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let gin = ShardedGin::new(
      GinConfig::new(1033, IndexId::new(33), None).with_tokenizer(TsConfig::Simple),
    )?;
    let alloc = allocator(&cluster)?;
    let mut txn = begin(&cluster).await?;
    for (idx, text) in [
      (1, "xterm"),
      (2, "aterm"),
      (3, "bterm"),
      (4, "cterm"),
      (5, "dterm"),
    ] {
      insert_text(&gin, &mut txn, &alloc, &handle(idx), text).await?;
    }
    // The three lexemes live in different documents, so their intersection is
    // empty before the last operand is consumed.
    let empty_and = || {
      TsQuery::And(vec![
        TsQuery::lexeme("aterm"),
        TsQuery::lexeme("bterm"),
        TsQuery::lexeme("cterm"),
      ])
    };
    let case_li = [
      (
        TsQuery::And(vec![
          TsQuery::lexeme("xterm"),
          TsQuery::Not(Box::new(empty_and())),
        ]),
        vec![handle(1)],
      ),
      (
        TsQuery::Or(vec![TsQuery::lexeme("dterm"), empty_and()]),
        vec![handle(5)],
      ),
      (
        TsQuery::Phrase(vec![(TsQuery::lexeme("dterm"), 0), (empty_and(), 1)]),
        Vec::new(),
      ),
    ];
    for (query, expected) in case_li {
      assert_eq!(
        search_handle_li(&gin, &mut txn, &query).await?,
        expected,
        "an empty intersection must not leave operands on the evaluation stack"
      );
    }
    Ok::<(), TestError>(())
  })?;
  Ok(())
}

#[test]
fn prefix_range_at_the_keyspace_edge_has_no_upper_bound() {
  let edge = [u8::MAX; 3];
  let range = PrefixRange::new(&edge);
  assert_eq!(range.begin(), edge.as_slice());
  assert!(
    range.end().is_none(),
    "an all-0xFF prefix has no finite successor"
  );

  let finite = PrefixRange::new(&[0x01, 0xFF, 0xFF]);
  assert_eq!(finite.end(), Some([0x02].as_slice()));
}

#[test]
fn all_doc_set_pages_across_prefix_range_pages() -> Result<(), TestError> {
  let doc_cnt = SCAN_PAGE as usize + 3;
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let gin = ShardedGin::new(GinConfig::new(1041, IndexId::new(41), None))?;
    let alloc = allocator(&cluster)?;
    let mut txn = begin(&cluster).await?;
    for index in 0..doc_cnt {
      insert_text(&gin, &mut txn, &alloc, &handle(index), "page range").await?;
    }
    let mut store = TiKvGinStore::new(&mut txn);
    let all = gin.all_doc_set(&mut store, TimeoutBudget::empty()).await?;
    assert_eq!(
      all.len(),
      doc_cnt as u64,
      "every page of the document prefix range is scanned exactly once"
    );
    Ok::<(), TestError>(())
  })?;
  Ok(())
}

#[test]
fn expired_budget_is_rejected_before_a_prefix_scan() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let gin = ShardedGin::new(GinConfig::new(1042, IndexId::new(42), None))?;
    let alloc = allocator(&cluster)?;
    let mut txn = begin(&cluster).await?;
    insert_text(&gin, &mut txn, &alloc, &handle(1), "alpha").await?;
    let deadline = Instant::now()
      .checked_sub(Duration::from_secs(1))
      .expect("a past instant");
    let budget = TimeoutBudget::new(Some(deadline), None, None);
    let mut store = TiKvGinStore::new(&mut txn);
    let err = gin
      .all_doc_set(&mut store, budget)
      .await
      .expect_err("an expired statement budget must stop the document scan");
    assert!(matches!(err, GinError::Timeout(TimeoutKind::Statement)));
    Ok::<(), TestError>(())
  })?;
  Ok(())
}

#[test]
fn expired_budget_is_rejected_before_a_lexeme_scan() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let gin = ShardedGin::new(GinConfig::new(1043, IndexId::new(43), None))?;
    let alloc = allocator(&cluster)?;
    let mut txn = begin(&cluster).await?;
    insert_text(&gin, &mut txn, &alloc, &handle(1), "alpha beta").await?;
    let deadline = Instant::now()
      .checked_sub(Duration::from_secs(1))
      .expect("a past instant");
    let budget = TimeoutBudget::new(None, Some(deadline), None);
    let mut store = TiKvGinStore::new(&mut txn);
    let err = gin
      .search(&mut store, &TsQuery::lexeme("alpha"), budget)
      .await
      .expect_err("an expired transaction budget must stop the lexeme scan");
    assert!(matches!(err, GinError::Timeout(TimeoutKind::Transaction)));
    Ok::<(), TestError>(())
  })?;
  Ok(())
}
