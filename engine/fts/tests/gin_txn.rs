//! Multi-transaction, savepoint and cross-session GIN semantics over the mock cluster.
use std::{
  error::Error as StdError,
  time::{Duration, Instant},
};

use anydb_autoid::{AutoIdCfg, BoundedAutoIdCache, TiKvAutoIdStore};
use anydb_base::{DatabaseId, IndexId, TenantId, TimeoutBudget, TimeoutKind};
use anydb_fts::{
  Error as GinError, Result as GinResult,
  gin::{GinConfig, GinDocKey, GinKeySpace, GinStore, GinWriteKey, ShardedGin, TiKvGinStore},
};
use anydb_fts_core::TsQuery;
use anydb_index::Handle;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_store::{SqlTxn, SqlTxnCfg};
use hio::MockRuntime;

type TestError = Box<dyn StdError>;
type Alloc = BoundedAutoIdCache<TiKvAutoIdStore<MockTiKvClient>>;

/// Builds one shared document-number sequence over the mock cluster.
fn allocator(cluster: &MockCluster) -> Result<Alloc, TestError> {
  let keyspace = cluster.codec("anydb")?;
  let client = MockTiKvClient::new(cluster.clone(), keyspace);
  Ok(BoundedAutoIdCache::new(
    TiKvAutoIdStore::new(client),
    AutoIdCfg::default(),
  )?)
}

/// Opens one mock transaction over `cluster`.
async fn begin(cluster: &MockCluster) -> Result<SqlTxn<MockTiKvClient>, TestError> {
  let codec = cluster.codec("anydb")?;
  let backend = MockTiKvClient::new(cluster.clone(), codec);
  Ok(SqlTxn::begin(backend, SqlTxnCfg::new()).await?)
}

/// Document-number context shared by every test write.
fn write() -> GinWriteKey {
  GinWriteKey::new(
    GinDocKey::new(TenantId(1), DatabaseId(1)),
    0,
    TimeoutBudget::empty(),
  )
}

fn handle(index: usize) -> Handle {
  Handle::Int(index as i64)
}

async fn insert_text(
  gin: &ShardedGin,
  txn: &mut SqlTxn<MockTiKvClient>,
  alloc: &Alloc,
  handle: &Handle,
  text: &str,
) -> GinResult<u64> {
  let mut store = TiKvGinStore::new(txn);
  gin
    .insert_text(&mut store, alloc, write(), handle, text)
    .await
}

async fn search(
  gin: &ShardedGin,
  txn: &mut SqlTxn<MockTiKvClient>,
  query: &TsQuery,
) -> GinResult<Vec<u64>> {
  let mut store = TiKvGinStore::new(txn);
  gin.search(&mut store, query, TimeoutBudget::empty()).await
}

#[test]
fn multi_transaction_write_conflict_rejects_the_loser() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let gin = ShardedGin::new(GinConfig::new(1024, IndexId::new(21), None))?;
    let alloc = allocator(&cluster)?;
    let shared = handle(1);
    let mut winner = begin(&cluster).await?;
    let mut loser = begin(&cluster).await?;
    let winner_doc = insert_text(&gin, &mut winner, &alloc, &shared, "alpha").await?;
    insert_text(&gin, &mut loser, &alloc, &shared, "beta").await?;
    winner.commit().await?;
    let err = loser
      .commit()
      .await
      .expect_err("the second writer of the same handle must lose");
    assert_eq!(
      err.sqlstate(),
      "40001",
      "a conflicting handle row is a serialization failure"
    );

    let mut txn = begin(&cluster).await?;
    assert_eq!(
      search(&gin, &mut txn, &TsQuery::lexeme("alpha")).await?,
      [winner_doc],
      "the winning document survives the rejected concurrent writer"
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
fn savepoint_rollback_drops_the_inner_document() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let gin = ShardedGin::new(GinConfig::new(1024, IndexId::new(22), None))?;
    let alloc = allocator(&cluster)?;
    let mut txn = begin(&cluster).await?;
    let kept = insert_text(&gin, &mut txn, &alloc, &handle(1), "alpha").await?;
    txn.savepoint("inner")?;
    insert_text(&gin, &mut txn, &alloc, &handle(2), "beta").await?;
    txn.rollback_to_savepoint("inner").await?;
    txn.commit().await?;

    let mut txn = begin(&cluster).await?;
    assert_eq!(
      search(&gin, &mut txn, &TsQuery::lexeme("alpha")).await?,
      [kept],
      "writes before the savepoint survive"
    );
    assert!(
      search(&gin, &mut txn, &TsQuery::lexeme("beta"))
        .await?
        .is_empty(),
      "writes rolled back to the savepoint never reach the index"
    );
    Ok::<(), TestError>(())
  })?;
  Ok(())
}

#[test]
fn cross_session_search_reads_the_committed_index() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let gin = ShardedGin::new(GinConfig::new(1024, IndexId::new(23), None))?;
    let alloc = allocator(&cluster)?;
    // The reader pins its snapshot before the writer commits.
    let mut reader = begin(&cluster).await?;
    let doc = {
      let mut writer = begin(&cluster).await?;
      let doc_id = insert_text(&gin, &mut writer, &alloc, &handle(1), "alpha").await?;
      writer.commit().await?;
      doc_id
    };
    assert!(
      search(&gin, &mut reader, &TsQuery::lexeme("alpha"))
        .await?
        .is_empty(),
      "a repeatable-read snapshot must not see a later commit"
    );
    let mut fresh = begin(&cluster).await?;
    assert_eq!(
      search(&gin, &mut fresh, &TsQuery::lexeme("alpha")).await?,
      [doc],
      "a new session reads the committed inverted index"
    );
    Ok::<(), TestError>(())
  })?;
  Ok(())
}

#[test]
fn tombstone_without_vector_clears_the_handle_row() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let gin = ShardedGin::new(GinConfig::new(1024, IndexId::new(24), None))?;
    let alloc = allocator(&cluster)?;
    let shared = handle(1);
    let first = {
      let mut txn = begin(&cluster).await?;
      let doc_id = insert_text(&gin, &mut txn, &alloc, &shared, "alpha").await?;
      txn.commit().await?;
      doc_id
    };
    // Simulate a lost vector row while the document handle row is still live.
    {
      let mut txn = begin(&cluster).await?;
      let mut store = TiKvGinStore::new(&mut txn);
      store
        .delete(&gin.key().doc_vector_key(first), TimeoutBudget::empty())
        .await?;
      txn.commit().await?;
    }
    let second = {
      let mut txn = begin(&cluster).await?;
      let doc_id = insert_text(&gin, &mut txn, &alloc, &shared, "beta").await?;
      txn.commit().await?;
      doc_id
    };
    let mut txn = begin(&cluster).await?;
    let mut store = TiKvGinStore::new(&mut txn);
    let all = gin.all_doc_set(&mut store, TimeoutBudget::empty()).await?;
    assert_eq!(all.len(), 1, "the vector-less ghost handle row is removed");
    assert!(all.contains(second));
    assert!(!all.contains(first));
    Ok::<(), TestError>(())
  })?;
  Ok(())
}

#[test]
fn search_rejects_an_expired_budget_before_a_batch_read() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let gin = ShardedGin::new(GinConfig::new(1024, IndexId::new(25), None))?;
    let alloc = allocator(&cluster)?;
    let mut txn = begin(&cluster).await?;
    insert_text(&gin, &mut txn, &alloc, &handle(1), "quick brown fox").await?;
    let phrase = TsQuery::parse("'quick' <-> 'brown'").expect("parse phrase");
    let deadline = Instant::now()
      .checked_sub(Duration::from_secs(1))
      .expect("a past instant");
    let budget = TimeoutBudget::new(Some(deadline), None, None);
    let mut store = TiKvGinStore::new(&mut txn);
    let err = gin
      .search(&mut store, &phrase, budget)
      .await
      .expect_err("an expired statement budget must reject the recheck batch");
    assert!(matches!(err, GinError::Timeout(TimeoutKind::Statement)));
    Ok::<(), TestError>(())
  })?;
  Ok(())
}

#[test]
fn chunk_key_rejects_an_out_of_range_shard() -> Result<(), TestError> {
  let key = GinKeySpace::new(GinConfig::new(1024, IndexId::new(26), None)).expect("key space");
  assert!(matches!(
    key.chunk_key("alpha", 1 << 48),
    Err(GinError::ShardId(_))
  ));
  Ok(())
}

#[test]
fn resolve_handle_rejects_a_short_integer_suffix() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let gin = ShardedGin::new(GinConfig::new(1024, IndexId::new(27), None))?;
    let alloc = allocator(&cluster)?;
    let doc = {
      let mut txn = begin(&cluster).await?;
      let doc_id = insert_text(&gin, &mut txn, &alloc, &handle(1), "alpha").await?;
      txn.commit().await?;
      doc_id
    };
    {
      let mut txn = begin(&cluster).await?;
      let mut store = TiKvGinStore::new(&mut txn);
      store
        .put(
          &gin.key().doc_handle_key(doc),
          &[0, 1, 2, 3],
          TimeoutBudget::empty(),
        )
        .await?;
      txn.commit().await?;
    }
    let mut txn = begin(&cluster).await?;
    let mut store = TiKvGinStore::new(&mut txn);
    let err = gin
      .resolve_handle_li(&mut store, &[doc], TimeoutBudget::empty())
      .await
      .expect_err("a truncated integer handle must be rejected");
    assert!(matches!(err, GinError::CorruptRow(_)));
    Ok::<(), TestError>(())
  })?;
  Ok(())
}
