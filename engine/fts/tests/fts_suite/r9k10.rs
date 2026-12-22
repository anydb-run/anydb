//! r9k10 regressions: user DML never compacts shared postings and compaction
//! only folds closed generations.

use anydb_base::{IndexId, TimeoutBudget};
use anydb_fts::{
  gin::{ShardedGin, write::DELTA_COMPACT_CNT},
  key::GinConfig,
  store::{GinStore, KvGinStore},
};
use anydb_fts_core::TsQuery;
use anydb_mock_kv::spi::MockKvCluster;

use crate::support::{
  TestError, allocator, begin, generation_start, handle, insert_text, run, scan::delta_row_li,
  search, search_int_handle_li, write_at,
};

/// Concurrent transactions writing one hot lexeme above the compaction
/// threshold append private delta rows and never contend on a shard row.
#[test]
fn concurrent_hot_lexeme_beyond_threshold_has_no_compaction_conflict() -> Result<(), TestError> {
  run(async || {
    const PER_TXN: usize = DELTA_COMPACT_CNT as usize + 44;
    const RIGHT_BASE: usize = 10_000;
    const LEXEME_PER_DOC: usize = 2;
    let cluster = MockKvCluster::new();
    let gin =
      ShardedGin::new(GinConfig::new(6001, IndexId::new(101)))?;
    let alloc = allocator(&cluster)?;

    let mut left = begin(&cluster).await?;
    let mut right = begin(&cluster).await?;
    for idx in 0..PER_TXN {
      insert_text(&gin, &mut left, &alloc, &handle(idx), "hot word").await?;
      insert_text(
        &gin,
        &mut right,
        &alloc,
        &handle(RIGHT_BASE + idx),
        "hot word",
      )
      .await?;
    }
    left.commit().await?;
    right.commit().await?;

    let mut txn = begin(&cluster).await?;
    let hot_delta_li = delta_row_li(&gin, &mut txn, "hot", (PER_TXN * 2 + 1) as u32).await?;
    assert_eq!(
      hot_delta_li.len(),
      2 * PER_TXN,
      "both transactions must keep their own pending hot delta rows"
    );
    let hot_chunk_key = gin.key().chunk_key("hot", 0)?;
    assert!(
      KvGinStore::new(&mut txn)
        .get(&hot_chunk_key, TimeoutBudget::empty())
        .await?
        .is_none(),
      "user DML must not rewrite a shared hot shard"
    );

    let mut hit_li = search_int_handle_li(&gin, &mut txn, &TsQuery::lexeme("hot")).await?;
    hit_li.sort_unstable();
    let mut expected_li: Vec<i64> = (0..PER_TXN as i64)
      .chain(RIGHT_BASE as i64..RIGHT_BASE as i64 + PER_TXN as i64)
      .collect();
    expected_li.sort_unstable();
    assert_eq!(hit_li, expected_li);

    let total_delta_cnt = 2 * PER_TXN * LEXEME_PER_DOC;
    let active = gin
      .compact_at(
        &mut KvGinStore::new(&mut txn),
        0,
        u32::MAX,
        None,
        TimeoutBudget::empty(),
      )
      .await?;
    assert_eq!(active.delta_cnt, 0, "the active generation is not closed");
    assert_eq!(active.pending_cnt, total_delta_cnt);
    assert!(active.done);

    let closed = gin
      .compact_at(
        &mut KvGinStore::new(&mut txn),
        1,
        u32::MAX,
        None,
        TimeoutBudget::empty(),
      )
      .await?;
    assert_eq!(closed.delta_cnt, total_delta_cnt);
    assert_eq!(closed.pending_cnt, 0);
    assert!(closed.done);
    assert_eq!(
      search(&gin, &mut txn, &TsQuery::lexeme("hot")).await?.len(),
      2 * PER_TXN
    );
    Ok(())
  })
}

/// A generation is closed only once the active counter advances past it.
#[test]
fn compaction_skips_the_active_generation() -> Result<(), TestError> {
  run(async || {
    let cluster = MockKvCluster::new();
    let gin = ShardedGin::new(GinConfig::new(6002, IndexId::new(102)))?;
    let alloc = allocator(&cluster)?;
    let mut txn = begin(&cluster).await?;
    gin
      .insert_text(
        &mut KvGinStore::new(&mut txn),
        &alloc,
        write_at(generation_start(7), TimeoutBudget::empty()),
        &handle(1),
        "alpha",
      )
      .await?;

    let active = gin
      .compact_at(
        &mut KvGinStore::new(&mut txn),
        7,
        u32::MAX,
        None,
        TimeoutBudget::empty(),
      )
      .await?;
    assert_eq!(active.delta_cnt, 0);
    assert_eq!(active.pending_cnt, 1);
    assert!(active.done);

    let closed = gin
      .compact_at(
        &mut KvGinStore::new(&mut txn),
        8,
        u32::MAX,
        None,
        TimeoutBudget::empty(),
      )
      .await?;
    assert_eq!(closed.delta_cnt, 1);
    assert_eq!(closed.pending_cnt, 0);
    assert!(closed.done);
    Ok(())
  })
}
