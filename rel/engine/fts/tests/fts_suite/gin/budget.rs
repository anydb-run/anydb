//! Complement streaming, range boundaries, pagination and timeout budget abort tests.

use std::time::{Duration, Instant};

use anydb_base::{IndexId, PrefixRange, TimeoutBudget, TimeoutKind};
use anydb_fts::{
  error::Error as GinError,
  gin::ShardedGin,
  key::GinConfig,
  store::{KvGinStore, SCAN_PAGE},
};
use anydb_mock_kv::spi::MockKvCluster;
use fts_kernel::{TsConfig, TsQuery, TsVector};
use hio::MockRuntime;

use crate::support::*;

#[test]
fn not_query_streams_the_complement_without_the_universe() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let gin = ShardedGin::new(GinConfig::new(4104, IndexId::new(32)))?;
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
    let removed_doc = indexed_li[1].0;
    let removed = delete(&gin, &mut txn, &handle(2)).await?;
    assert_eq!(removed, Some(removed_doc));
    let hit_li = search(
      &gin,
      &mut txn,
      &TsQuery::Not(Box::new(TsQuery::lexeme("alpha"))),
    )
    .await?;
    assert!(!hit_li.contains(&removed_doc));
    Ok::<(), TestError>(())
  }))?;
  Ok(())
}

#[test]
fn empty_intersection_consumes_every_stacked_operand() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let gin =
      ShardedGin::new(GinConfig::new(4105, IndexId::new(33)).with_tokenizer(TsConfig::Simple))?;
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
  }))?;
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
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let gin = ShardedGin::new(GinConfig::new(4113, IndexId::new(41)))?;
    let alloc = allocator(&cluster)?;
    let mut txn = begin(&cluster).await?;
    for index in 0..doc_cnt {
      insert_text(&gin, &mut txn, &alloc, &handle(index), "page range").await?;
    }
    let mut store = KvGinStore::new(&mut txn);
    let all = gin.all_doc_set(&mut store, TimeoutBudget::empty()).await?;
    assert_eq!(
      all.len(),
      doc_cnt as u64,
      "every page of the document prefix range is scanned exactly once"
    );
    Ok::<(), TestError>(())
  }))?;
  Ok(())
}

#[test]
fn expired_budget_is_rejected_before_a_prefix_scan() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let gin = ShardedGin::new(GinConfig::new(4114, IndexId::new(42)))?;
    let alloc = allocator(&cluster)?;
    let mut txn = begin(&cluster).await?;
    insert_text(&gin, &mut txn, &alloc, &handle(1), "alpha").await?;
    let deadline = Instant::now()
      .checked_sub(Duration::from_secs(1))
      .expect("a past instant");
    let budget = TimeoutBudget::new(Some(deadline), None, None);
    let mut store = KvGinStore::new(&mut txn);
    let err = gin
      .all_doc_set(&mut store, budget)
      .await
      .expect_err("an expired statement budget must stop the document scan");
    assert!(matches!(err, GinError::Timeout(TimeoutKind::Statement)));
    Ok::<(), TestError>(())
  }))?;
  Ok(())
}

#[test]
fn expired_budget_is_rejected_before_a_lexeme_scan() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let gin = ShardedGin::new(GinConfig::new(4115, IndexId::new(43)))?;
    let alloc = allocator(&cluster)?;
    let mut txn = begin(&cluster).await?;
    insert_text(&gin, &mut txn, &alloc, &handle(1), "alpha beta").await?;
    let deadline = Instant::now()
      .checked_sub(Duration::from_secs(1))
      .expect("a past instant");
    let budget = TimeoutBudget::new(None, Some(deadline), None);
    let mut store = KvGinStore::new(&mut txn);
    let err = gin
      .search(&mut store, &TsQuery::lexeme("alpha"), budget)
      .await
      .expect_err("an expired transaction budget must stop the lexeme scan");
    assert!(matches!(err, GinError::Timeout(TimeoutKind::Transaction)));
    Ok::<(), TestError>(())
  }))?;
  Ok(())
}
