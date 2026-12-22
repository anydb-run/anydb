//! r9k10b regressions: compact one-byte delta row values and generation-ordered
//! offset recovery from the delta key.

use anydb_base::{IndexId, TimeoutBudget};
use anydb_fts::{
  codec::{DELTA_DELETE, DELTA_INSERT, decode_delta},
  error::Error as GinError,
  gin::ShardedGin,
  key::GinConfig,
  store::{GinStore, KvGinStore},
};
use anydb_fts_core::TsQuery;
use anydb_index::Handle;
use anydb_mock_kv::spi::MockKvCluster;

use crate::support::{
  TestError, allocator, begin, compact, generation_start, run, scan::page_li, search,
  search_int_handle_li, write_at,
};

fn test_gin(phys: i64, index: u64) -> Result<ShardedGin, TestError> {
  Ok(ShardedGin::new(
    GinConfig::new(phys, IndexId::new(index)),
  )?)
}

#[test]
fn r9k10b_delta_row_value_is_one_byte() -> Result<(), TestError> {
  run(async || {
    let cluster = MockKvCluster::new();
    let gin = test_gin(6201, 121)?;
    let alloc = allocator(&cluster)?;
    let key_handle = Handle::Int(42);
    let mut txn = begin(&cluster).await?;
    let doc_id = {
      let mut store = KvGinStore::new(&mut txn);
      gin
        .insert_text(
          &mut store,
          &alloc,
          write_at(generation_start(3), TimeoutBudget::empty()),
          &key_handle,
          "alpha beta",
        )
        .await?
    };
    let alpha_live_key = gin.key().delta_key(3, "alpha", 0, u32::try_from(doc_id)?)?;
    let beta_live_key = gin.key().delta_key(3, "beta", 0, u32::try_from(doc_id)?)?;
    {
      let mut store = KvGinStore::new(&mut txn);
      assert_eq!(
        store
          .get(&alpha_live_key, TimeoutBudget::empty())
          .await?
          .ok_or("missing live alpha delta")?,
        [DELTA_INSERT]
      );
      assert_eq!(
        store
          .get(&beta_live_key, TimeoutBudget::empty())
          .await?
          .ok_or("missing live beta delta")?,
        [DELTA_INSERT]
      );
    }
    {
      let mut store = KvGinStore::new(&mut txn);
      let removed = gin
        .delete_at(
          &mut store,
          &key_handle,
          generation_start(4),
          TimeoutBudget::empty(),
        )
        .await?;
      assert_eq!(removed, Some(doc_id));
    }
    let alpha_dead_key = gin.key().delta_key(4, "alpha", 0, u32::try_from(doc_id)?)?;
    {
      let mut store = KvGinStore::new(&mut txn);
      assert_eq!(
        store
          .get(&alpha_dead_key, TimeoutBudget::empty())
          .await?
          .ok_or("missing dead alpha delta")?,
        [DELTA_DELETE]
      );
    }
    let span = gin.key().delta_range();
    let row_li = page_li(&mut txn, &span.begin, span.end.as_deref(), 16).await?;
    assert_eq!(row_li.len(), 4, "two live and two dead delta rows survive");
    assert!(
      row_li.iter().all(|(_, value)| value.len() == 1),
      "every delta row value must be exactly one operation byte"
    );
    Ok(())
  })
}

#[test]
fn r9k10b_delta_ops_match_chunk_results_across_compact() -> Result<(), TestError> {
  run(async || {
    let cluster = MockKvCluster::new();
    let gin = test_gin(6202, 122)?;
    let alloc = allocator(&cluster)?;
    let mut txn = begin(&cluster).await?;
    let first = [1, 2, 3, 65_536, 65_538];
    for &doc_id in &first {
      let mut store = KvGinStore::new(&mut txn);
      gin
        .insert_text(
          &mut store,
          &alloc,
          write_at(generation_start(3), TimeoutBudget::empty()),
          &Handle::Int(doc_id as i64),
          "alpha beta",
        )
        .await?;
    }
    let expected_before = [1_i64, 2, 3, 65_536, 65_538];
    let mut hit_li = search_int_handle_li(&gin, &mut txn, &TsQuery::lexeme("alpha")).await?;
    hit_li.sort_unstable();
    assert_eq!(hit_li, expected_before);
    let mut prefix_li = search_int_handle_li(&gin, &mut txn, &TsQuery::prefix("alp")).await?;
    prefix_li.sort_unstable();
    assert_eq!(prefix_li, expected_before);

    // Delete one offset and re-insert another at a newer generation: the
    // tombstone and the resurrection must resolve by generation order.
    {
      let mut store = KvGinStore::new(&mut txn);
      gin
        .delete_at(
          &mut store,
          &Handle::Int(2),
          generation_start(4),
          TimeoutBudget::empty(),
        )
        .await?;
    }
    {
      let mut store = KvGinStore::new(&mut txn);
      gin
        .insert_text(
          &mut store,
          &alloc,
          write_at(generation_start(5), TimeoutBudget::empty()),
          &Handle::Int(1),
          "alpha",
        )
        .await?;
    }
    let expected_after = [1_i64, 3, 65_536, 65_538];
    let mut hit_li = search_int_handle_li(&gin, &mut txn, &TsQuery::lexeme("alpha")).await?;
    hit_li.sort_unstable();
    assert_eq!(hit_li, expected_after);
    assert_eq!(
      search_int_handle_li(
        &gin,
        &mut txn,
        &TsQuery::And(vec![TsQuery::lexeme("alpha"), TsQuery::lexeme("beta")])
      )
      .await?,
      [3, 65_536, 65_538],
      "the intersection over per-lexeme deltas keeps matching chunk rows"
    );

    let report = compact(&gin, &mut txn).await?;
    assert_eq!(report.pending_cnt, 0);
    assert!(report.done);
    let mut hit_li = search_int_handle_li(&gin, &mut txn, &TsQuery::lexeme("alpha")).await?;
    hit_li.sort_unstable();
    assert_eq!(
      hit_li, expected_after,
      "compaction must match the pre-compaction delta answer"
    );
    let mut prefix_li = search_int_handle_li(&gin, &mut txn, &TsQuery::prefix("alp")).await?;
    prefix_li.sort_unstable();
    assert_eq!(prefix_li, expected_after);
    assert_eq!(
      search_int_handle_li(
        &gin,
        &mut txn,
        &TsQuery::And(vec![TsQuery::lexeme("alpha"), TsQuery::lexeme("beta")])
      )
      .await?,
      [3, 65_536, 65_538]
    );
    Ok(())
  })
}

#[test]
fn r9k10b_same_generation_same_shard_multi_offset_merge() -> Result<(), TestError> {
  run(async || {
    let cluster = MockKvCluster::new();
    let gin = test_gin(6203, 123)?;
    let alloc = allocator(&cluster)?;
    let mut txn = begin(&cluster).await?;
    for doc_id in [10_i64, 11, 12] {
      let mut store = KvGinStore::new(&mut txn);
      gin
        .insert_text(
          &mut store,
          &alloc,
          write_at(generation_start(3), TimeoutBudget::empty()),
          &Handle::Int(doc_id),
          "merge",
        )
        .await?;
    }
    let report = compact(&gin, &mut txn).await?;
    assert_eq!(report.delta_cnt, 3);
    assert_eq!(
      report.chunk_write_cnt, 1,
      "three same-generation offsets of one shard merge into one chunk write"
    );
    assert_eq!(
      search_int_handle_li(&gin, &mut txn, &TsQuery::lexeme("merge")).await?,
      [10, 11, 12]
    );

    // Same generation overwrites the same key with a tombstone.
    {
      let mut store = KvGinStore::new(&mut txn);
      gin
        .delete_at(
          &mut store,
          &Handle::Int(11),
          generation_start(3),
          TimeoutBudget::empty(),
        )
        .await?;
    }
    assert_eq!(
      search_int_handle_li(&gin, &mut txn, &TsQuery::lexeme("merge")).await?,
      [10, 12]
    );
    let report = compact(&gin, &mut txn).await?;
    assert_eq!(report.delta_cnt, 1);
    assert_eq!(report.chunk_write_cnt, 1);
    assert_eq!(
      search_int_handle_li(&gin, &mut txn, &TsQuery::lexeme("merge")).await?,
      [10, 12]
    );
    Ok(())
  })
}

#[test]
fn r9k10b_invalid_delta_value_is_rejected() -> Result<(), TestError> {
  assert!(decode_delta(&[DELTA_INSERT]).expect("live value"));
  assert!(!decode_delta(&[DELTA_DELETE]).expect("dead value"));
  for raw in [&[][..], &[DELTA_INSERT, DELTA_DELETE][..]] {
    assert!(matches!(
      decode_delta(raw),
      Err(GinError::CorruptRow("delta value length"))
    ));
  }
  assert!(matches!(
    decode_delta(&[0x02]),
    Err(GinError::CorruptRow("delta operation"))
  ));

  run(async || {
    let cluster = MockKvCluster::new();
    let gin = test_gin(6204, 124)?;
    let mut txn = begin(&cluster).await?;
    let key = gin.key().delta_key(0, "alpha", 0, 1)?;
    {
      let mut store = KvGinStore::new(&mut txn);
      store.put(&key, &[0x02], TimeoutBudget::empty()).await?;
    }
    assert!(matches!(
      search(&gin, &mut txn, &TsQuery::lexeme("alpha")).await,
      Err(GinError::CorruptRow("delta operation"))
    ));
    Ok(())
  })
}
