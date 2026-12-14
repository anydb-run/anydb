//! r4c3ar2 regressions: deterministic write-path folding, budget-derived skip,
//! range-end reporting with newer generations, and delta key versioning.

#[path = "support/scan.rs"]
mod scan_page;

use std::{
  error::Error as StdError,
  time::{Duration, Instant},
};

use anydb_autoid::{AutoIdCfg, BoundedAutoIdCache, TiKvAutoIdStore};
use anydb_base::{DatabaseId, IndexId, TenantId, TimeoutBudget};
use anydb_fts::{
  Error as GinError,
  gin::{
    CompactReport, DELTA_COMPACT_CNT, DELTA_GEN_BITS, GinConfig, GinDocKey, GinStore, GinWriteKey,
    ShardedGin, TiKvGinStore,
  },
};
use anydb_index::Handle;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_store::{SqlTxn, SqlTxnCfg};
use hio::MockRuntime;
use scan_page::page_li;

type TestError = Box<dyn StdError>;
type Alloc = BoundedAutoIdCache<TiKvAutoIdStore<MockTiKvClient>>;

fn allocator(cluster: &MockCluster) -> Result<Alloc, TestError> {
  let keyspace = cluster.codec("anydb")?;
  let client = MockTiKvClient::new(cluster.clone(), keyspace);
  Ok(BoundedAutoIdCache::new(
    TiKvAutoIdStore::new(client),
    AutoIdCfg::default(),
  )?)
}

async fn begin(cluster: &MockCluster) -> Result<SqlTxn<MockTiKvClient>, TestError> {
  let codec = cluster.codec("anydb")?;
  let backend = MockTiKvClient::new(cluster.clone(), codec);
  Ok(SqlTxn::begin(backend, SqlTxnCfg::new()).await?)
}

fn handle(index: usize) -> Handle {
  Handle::Int(index as i64)
}

fn write_at(now_ms: u64, budget: TimeoutBudget) -> GinWriteKey {
  GinWriteKey::new(GinDocKey::new(TenantId(1), DatabaseId(1)), now_ms, budget)
}

fn generation_start(generation: u32) -> u64 {
  u64::from(generation) << DELTA_GEN_BITS
}

/// Pending delta rows of one lexeme, capped at `max`.
async fn delta_row_li(
  gin: &ShardedGin,
  txn: &mut SqlTxn<MockTiKvClient>,
  lexeme: &str,
  max: u32,
) -> Result<Vec<Vec<u8>>, TestError> {
  let span = gin.key().delta_lexeme_span(lexeme);
  let pair_li = page_li(txn, &span.begin, span.end.as_deref(), max).await?;
  Ok(pair_li.into_iter().map(|(key, _)| key).collect())
}

fn run(body: impl AsyncFnOnce() -> Result<(), TestError>) -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(body())
}

/// Every write checks the lexemes it touched, so the pending rows of a hot
/// lexeme never exceed the threshold plus the one row this write added.
#[test]
fn every_touched_lexeme_is_folded_below_the_threshold() -> Result<(), TestError> {
  run(async || {
    const DOC_CNT: usize = 600;
    const BOUND: usize = DELTA_COMPACT_CNT as usize + 1;
    let cluster = MockCluster::new();
    let gin = ShardedGin::new(GinConfig::new(5002, IndexId::new(72), None))?;
    let alloc = allocator(&cluster)?;
    let mut txn = begin(&cluster).await?;
    for idx in 0..DOC_CNT {
      let mut store = TiKvGinStore::new(&mut txn);
      gin
        .insert_text(
          &mut store,
          &alloc,
          write_at(0, TimeoutBudget::empty()),
          &handle(idx),
          "hot word",
        )
        .await?;
      let row_li = delta_row_li(&gin, &mut txn, "hot", BOUND as u32 + 1).await?;
      assert!(
        row_li.len() <= BOUND,
        "pending rows of a hot lexeme must stay at or below {BOUND}, got {} after {} documents",
        row_li.len(),
        idx + 1
      );
    }
    txn.commit().await?;
    Ok(())
  })
}

/// A budget with less than one page of remaining time skips the fold instead
/// of failing the user write.
#[test]
fn short_remaining_budget_skips_folding_without_failing_the_insert() -> Result<(), TestError> {
  run(async || {
    let cluster = MockCluster::new();
    let gin = ShardedGin::new(GinConfig::new(5003, IndexId::new(73), None))?;
    let alloc = allocator(&cluster)?;
    // 190ms is below the 200ms page cost, so the fold allowance is zero while
    // the write itself still has time to run.
    let budget = TimeoutBudget::new(
      Some(Instant::now() + Duration::from_millis(190)),
      None,
      None,
    );
    let mut txn = begin(&cluster).await?;
    let mut store = TiKvGinStore::new(&mut txn);
    gin
      .insert_text(
        &mut store,
        &alloc,
        write_at(0, budget),
        &handle(0),
        "hot word",
      )
      .await?;
    let row_li = delta_row_li(&gin, &mut txn, "hot", DELTA_COMPACT_CNT).await?;
    assert_eq!(
      row_li.len(),
      1,
      "the skipped fold must leave exactly the row this write appended"
    );
    let chunk_key = gin.key().chunk_key("hot", 0)?;
    let chunk = TiKvGinStore::new(&mut txn)
      .get(&chunk_key, TimeoutBudget::empty())
      .await?;
    assert!(
      chunk.is_none(),
      "a zero-page allowance must not write any compressed shard"
    );
    txn.commit().await?;
    Ok(())
  })
}

/// The version byte right after the delta tag is the only accepted layout.
#[test]
fn unknown_delta_key_version_is_rejected() -> Result<(), TestError> {
  run(async || {
    let cluster = MockCluster::new();
    let gin = ShardedGin::new(GinConfig::new(5004, IndexId::new(74), None))?;
    let mut key = gin.key().delta_key(7, "hot", 0, 1)?;
    // Layout after the version byte: escaped lexeme (3) + separator (1) + the
    // fixed 14-byte suffix.
    let version_idx = key.len() - 1 - (14 + "hot".len() + 1);
    key[version_idx] = 2;
    match gin.key().parse_delta(&key) {
      Err(GinError::DeltaKeyVersion(2)) => {}
      other => panic!("expected DeltaKeyVersion(2), got {other:?}"),
    }
    let _ = cluster;
    Ok(())
  })
}

/// `done` reports the range end even when every row is of a newer generation;
/// the skipped rows stay visible as `pending_cnt` and are never deleted.
#[test]
fn range_end_reports_newer_rows_as_pending() -> Result<(), TestError> {
  run(async || {
    let cluster = MockCluster::new();
    let gin = ShardedGin::new(GinConfig::new(5005, IndexId::new(75), None))?;
    let alloc = allocator(&cluster)?;
    let mut txn = begin(&cluster).await?;
    let mut store = TiKvGinStore::new(&mut txn);
    gin
      .insert_text(
        &mut store,
        &alloc,
        write_at(generation_start(10), TimeoutBudget::empty()),
        &handle(0),
        "hot word",
      )
      .await?;
    let older = gin
      .compact_at(
        &mut TiKvGinStore::new(&mut txn),
        u32::try_from(generation_start(9) >> DELTA_GEN_BITS).unwrap(),
        4,
        TimeoutBudget::empty(),
      )
      .await?;
    assert_eq!(
      older.delta_cnt, 0,
      "no row may be merged under an older bound"
    );
    assert!(
      older.pending_cnt >= 1,
      "newer rows must be reported as pending, got {:?}",
      older
    );
    assert!(
      older.done,
      "a pass that scanned the whole range reports done"
    );
    let newer = gin
      .compact_at(
        &mut TiKvGinStore::new(&mut txn),
        u32::try_from(generation_start(10) >> DELTA_GEN_BITS).unwrap(),
        4,
        TimeoutBudget::empty(),
      )
      .await?;
    assert!(
      newer.delta_cnt >= 1,
      "the newer row folds once the bound covers it, got {:?}",
      newer
    );
    assert_eq!(newer.pending_cnt, 0);
    let row_li = delta_row_li(&gin, &mut txn, "hot", 4).await?;
    assert!(row_li.is_empty(), "the folded row must be deleted");
    txn.commit().await?;
    Ok(())
  })
}

/// Compaction reports always carry the range-end flag after a full pass.
#[test]
fn full_pass_reports_done_after_draining() -> Result<(), TestError> {
  run(async || {
    let cluster = MockCluster::new();
    let gin = ShardedGin::new(GinConfig::new(5006, IndexId::new(76), None))?;
    let mut txn = begin(&cluster).await?;
    let report: CompactReport = gin
      .compact_at(
        &mut TiKvGinStore::new(&mut txn),
        u32::try_from(generation_start(1) >> DELTA_GEN_BITS).unwrap(),
        4,
        TimeoutBudget::empty(),
      )
      .await?;
    assert!(report.done, "an empty range still reports the end");
    assert_eq!(report.delta_cnt, 0);
    assert_eq!(report.pending_cnt, 0);
    txn.commit().await?;
    Ok(())
  })
}
