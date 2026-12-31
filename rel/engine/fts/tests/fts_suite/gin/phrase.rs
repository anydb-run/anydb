//! Phrase search and negated phrase verification tests.

use anydb_base::IndexId;
use anydb_fts::{gin::ShardedGin, key::GinConfig};
use anydb_mock_kv::spi::MockKvCluster;
use fts_kernel::{TsConfig, TsQuery, TsVector, WeightMask};
use hio::MockRuntime;

use crate::support::*;

#[test]
fn phrase_search_verifies_stored_vectors_after_compaction() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let cfg = GinConfig::new(4096, IndexId::new(8));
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
  }))?;
  Ok(())
}

#[test]
fn negated_phrase_rechecks_documents_with_reordered_terms() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let cfg = GinConfig::new(4096, IndexId::new(12));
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
  }))?;
  Ok(())
}

#[test]
fn not_inside_phrase_keeps_position_level_candidates() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let cfg = GinConfig::new(4102, IndexId::new(13));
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
  }))?;
  Ok(())
}
