//! Multi-transaction, savepoint and cross-session GIN semantics over the mock cluster.
use std::time::{Duration, Instant};

use anydb_base::{IndexId, TimeoutBudget, TimeoutKind};
use anydb_fts::{
  error::Error as GinError,
  gin::ShardedGin,
  key::{GinConfig, GinKeySpace},
  store::{GinStore, KvGinStore},
};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_spi_kv::WriteCond;
use fts_kernel::TsQuery;
use hio::MockRuntime;

use crate::support::*;

#[test]
fn multi_transaction_write_conflict_rejects_the_loser() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let gin = ShardedGin::new(GinConfig::new(4096, IndexId::new(21)))?;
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
  }))?;
  Ok(())
}

#[test]
fn savepoint_rollback_drops_the_inner_document() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let gin = ShardedGin::new(GinConfig::new(4096, IndexId::new(22)))?;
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
  }))?;
  Ok(())
}

#[test]
fn cross_session_search_reads_the_committed_index() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let gin = ShardedGin::new(GinConfig::new(4096, IndexId::new(23)))?;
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
  }))?;
  Ok(())
}

#[test]
fn tombstone_without_vector_clears_the_handle_row() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let gin = ShardedGin::new(GinConfig::new(4096, IndexId::new(24)))?;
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
      let mut store = KvGinStore::new(&mut txn);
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
    let mut store = KvGinStore::new(&mut txn);
    let all = gin.all_doc_set(&mut store, TimeoutBudget::empty()).await?;
    assert_eq!(all.len(), 1, "the vector-less ghost handle row is removed");
    assert!(all.contains(second));
    assert!(!all.contains(first));
    Ok::<(), TestError>(())
  }))?;
  Ok(())
}

#[test]
fn search_rejects_an_expired_budget_before_a_batch_read() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let gin = ShardedGin::new(GinConfig::new(4096, IndexId::new(25)))?;
    let alloc = allocator(&cluster)?;
    let mut txn = begin(&cluster).await?;
    insert_text(&gin, &mut txn, &alloc, &handle(1), "quick brown fox").await?;
    let phrase = TsQuery::parse("'quick' <-> 'brown'").expect("parse phrase");
    let deadline = Instant::now()
      .checked_sub(Duration::from_secs(1))
      .expect("a past instant");
    let budget = TimeoutBudget::new(Some(deadline), None, None);
    let mut store = KvGinStore::new(&mut txn);
    let err = gin
      .search(&mut store, &phrase, budget)
      .await
      .expect_err("an expired statement budget must reject the recheck batch");
    assert!(matches!(err, GinError::Timeout(TimeoutKind::Statement)));
    Ok::<(), TestError>(())
  }))?;
  Ok(())
}

#[test]
fn chunk_key_rejects_an_out_of_range_shard() -> Result<(), TestError> {
  let key = GinKeySpace::new(GinConfig::new(4096, IndexId::new(26))).expect("key space");
  assert!(matches!(
    key.chunk_key("alpha", 1 << 48),
    Err(GinError::ShardId(_))
  ));
  Ok(())
}

#[test]
fn resolve_handle_rejects_a_short_integer_suffix() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let gin = ShardedGin::new(GinConfig::new(4096, IndexId::new(27)))?;
    let alloc = allocator(&cluster)?;
    let doc = {
      let mut txn = begin(&cluster).await?;
      let doc_id = insert_text(&gin, &mut txn, &alloc, &handle(1), "alpha").await?;
      txn.commit().await?;
      doc_id
    };
    {
      let mut txn = begin(&cluster).await?;
      let mut store = KvGinStore::new(&mut txn);
      store
        .put(
          &gin.key().doc_key(doc),
          &[0, 1, 2, 3],
          TimeoutBudget::empty(),
        )
        .await?;
      txn.commit().await?;
    }
    let mut txn = begin(&cluster).await?;
    let mut store = KvGinStore::new(&mut txn);
    let err = gin
      .resolve_handle_li(&mut store, &[doc], TimeoutBudget::empty())
      .await
      .expect_err("a truncated integer handle must be rejected");
    assert!(matches!(err, GinError::CorruptRow(_)));
    Ok::<(), TestError>(())
  }))?;
  Ok(())
}

#[test]
fn kv_gin_store_cross_txn_overwrite_and_delete_balance_sidecar_bytes() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let gin = ShardedGin::new(GinConfig::new(4096, IndexId::new(28)))?;
    let key_over = gin.key().doc_key(101);
    let key_del = gin.key().doc_key(102);

    let delta_1 = {
      let mut txn = begin(&cluster).await?;
      let mut store = KvGinStore::new(&mut txn);
      store
        .put(&key_over, b"initial-value", TimeoutBudget::empty())
        .await?;
      store
        .put_with_cond(
          &key_del,
          b"delete-me",
          WriteCond::IfAbsent,
          TimeoutBudget::empty(),
        )
        .await?;
      txn.commit().await?.usage.storage_byte_delta
    };
    let delta_2 = {
      let mut txn = begin(&cluster).await?;
      let mut store = KvGinStore::new(&mut txn);
      // Overwrite and delete without an explicit prior `store.get` inside this transaction.
      store
        .put(
          &key_over,
          b"longer-replacement-value",
          TimeoutBudget::empty(),
        )
        .await?;
      store.delete(&key_del, TimeoutBudget::empty()).await?;
      txn.commit().await?.usage.storage_byte_delta
    };
    let delta_3 = {
      let mut txn = begin(&cluster).await?;
      let mut store = KvGinStore::new(&mut txn);
      store
        .delete_with_cond(&key_over, WriteCond::IfPresent, TimeoutBudget::empty())
        .await?;
      txn.commit().await?.usage.storage_byte_delta
    };
    assert_eq!(
      delta_1 + delta_2 + delta_3,
      0,
      "cross-txn overwrite and delete must leave zero net sidecar bytes"
    );
    Ok::<(), TestError>(())
  }))?;
  Ok(())
}

#[test]
fn gv10_09_fresh_500_lexeme_insert_issues_no_per_key_txn_get() -> Result<(), TestError> {
  use core::cell::Cell;
  use std::rc::Rc;

  use anydb_mock_kv::spi::{ScopedMemKvStore, ScopedMemKvTxn};
  use anydb_spi_kv::{
    CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
    ScanStatus, ShardFence, VersionedVal, WriteItem,
  };
  use anydb_spi_type::{DeadlineMs, Epoch};
  use anydb_store::{SqlTxn, SqlTxnCfg};
  use fts_kernel::TsVector;
  use hlc_clock::HlcTs;

  #[derive(Clone)]
  struct CountingKvStore {
    inner: ScopedMemKvStore,
    txn_get_cnt: Rc<Cell<usize>>,
  }

  struct CountingKvTxn {
    inner: ScopedMemKvTxn,
    txn_get_cnt: Rc<Cell<usize>>,
  }

  impl KvTxn for CountingKvTxn {
    fn start_ts(&self) -> HlcTs {
      self.inner.start_ts()
    }

    async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
      self.txn_get_cnt.set(self.txn_get_cnt.get() + 1);
      self.inner.get(key, deadline).await
    }

    async fn batch_get(
      &self,
      key_li: &[&[u8]],
      deadline: Option<DeadlineMs>,
    ) -> KvResult<Vec<Option<Vec<u8>>>> {
      self.inner.batch_get(key_li, deadline).await
    }

    async fn scan_into(
      &self,
      range: &KeyRange,
      out: &mut KvBatch,
      deadline: Option<DeadlineMs>,
    ) -> KvResult<ScanStatus> {
      self.inner.scan_into(range, out, deadline).await
    }

    fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
      self.inner.put(key, val)
    }

    fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
      self.inner.put_cond(key, val, cond)
    }

    fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
      self.inner.delete(key)
    }

    fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
      self.inner.delete_cond(key, cond)
    }

    fn set_txn_source(&mut self, txn_source: u64) {
      self.inner.set_txn_source(txn_source);
    }

    async fn lock_keys(
      &mut self,
      key_li: &[&[u8]],
      mode: LockMode,
      wait: LockWaitPolicy,
      deadline: Option<DeadlineMs>,
    ) -> KvResult<()> {
      self.inner.lock_keys(key_li, mode, wait, deadline).await
    }

    async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
      self.inner.unlock_keys(key_li).await
    }

    async fn commit(
      self,
      fence_li: &[ShardFence],
      deadline: Option<DeadlineMs>,
    ) -> KvResult<CommitRes> {
      self.inner.commit(fence_li, deadline).await
    }

    async fn rollback(self) -> KvResult<()> {
      self.inner.rollback().await
    }
  }

  impl KvStore for CountingKvStore {
    type Txn = CountingKvTxn;

    fn epoch(&self) -> Epoch {
      self.inner.epoch()
    }

    fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
      self.inner.shard_fence(key)
    }

    async fn get(
      &self,
      key: &[u8],
      read_ts: Option<HlcTs>,
      deadline: Option<DeadlineMs>,
    ) -> KvResult<Option<Vec<u8>>> {
      self.inner.get(key, read_ts, deadline).await
    }

    async fn get_versioned(
      &self,
      key: &[u8],
      read_ts: Option<HlcTs>,
      deadline: Option<DeadlineMs>,
    ) -> KvResult<Option<VersionedVal>> {
      self.inner.get_versioned(key, read_ts, deadline).await
    }

    async fn batch_get(
      &self,
      key_li: &[&[u8]],
      read_ts: Option<HlcTs>,
      deadline: Option<DeadlineMs>,
    ) -> KvResult<Vec<Option<Vec<u8>>>> {
      self.inner.batch_get(key_li, read_ts, deadline).await
    }

    async fn scan(
      &self,
      range: &KeyRange,
      read_ts: Option<HlcTs>,
      deadline: Option<DeadlineMs>,
    ) -> KvResult<Vec<KvPair>> {
      self.inner.scan(range, read_ts, deadline).await
    }

    async fn scan_into(
      &self,
      range: &KeyRange,
      read_ts: Option<HlcTs>,
      out: &mut KvBatch,
      deadline: Option<DeadlineMs>,
    ) -> KvResult<ScanStatus> {
      self.inner.scan_into(range, read_ts, out, deadline).await
    }

    async fn write_batch(
      &self,
      fence_li: &[ShardFence],
      item_li: &[WriteItem],
      deadline: Option<DeadlineMs>,
    ) -> KvResult<HlcTs> {
      self.inner.write_batch(fence_li, item_li, deadline).await
    }

    async fn delete_range(
      &self,
      fence_li: &[ShardFence],
      start: &[u8],
      end: &[u8],
      deadline: Option<DeadlineMs>,
    ) -> KvResult<u64> {
      self
        .inner
        .delete_range(fence_li, start, end, deadline)
        .await
    }

    async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
      Ok(CountingKvTxn {
        inner: self.inner.begin(deadline).await?,
        txn_get_cnt: Rc::clone(&self.txn_get_cnt),
      })
    }
  }

  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let gin = ShardedGin::new(GinConfig::new(4096, IndexId::new(99)))?;
    let alloc = allocator(&cluster)?;

    let raw_vector = (0..500_usize)
      .map(|i| format!("'term_{i:04}':1"))
      .collect::<Vec<_>>()
      .join(" ");
    let vec = TsVector::parse(&raw_vector)?;

    let txn_get_cnt = Rc::new(Cell::new(0_usize));
    let counting = CountingKvStore {
      inner: cluster.scoped_by_name("anydb")?,
      txn_get_cnt: Rc::clone(&txn_get_cnt),
    };
    let mut txn = SqlTxn::begin(counting, SqlTxnCfg::new()).await?;
    let mut store = KvGinStore::new(&mut txn);
    let doc_id = gin
      .insert(&mut store, &alloc, write(), &handle(77), &vec)
      .await?;
    // Only 2 txn.get calls at most (handle_key lookup + handle_key before_width),
    // never 502 serial reads for doc_key, doc_vector_key, and 500 delta_keys.
    assert!(
      txn_get_cnt.get() <= 2,
      "fresh 500-lexeme insert issued {} txn.get calls (expected <= 2)",
      txn_get_cnt.get()
    );
    let insert_delta = txn.commit().await?.usage.storage_byte_delta;
    assert!(insert_delta > 0);

    // Deleting and compacting the same document balances sidecar storage bytes back to zero.
    let mut del_txn = begin(&cluster).await?;
    let mut del_store = KvGinStore::new(&mut del_txn);
    let deleted = gin
      .delete_at(&mut del_store, &handle(77), 10, TimeoutBudget::empty())
      .await?;
    assert_eq!(deleted, Some(doc_id));
    let del_delta = del_txn.commit().await?.usage.storage_byte_delta;
    let mut compact_txn = begin(&cluster).await?;
    let mut compact_store = KvGinStore::new(&mut compact_txn);
    let report = gin
      .compact_at(
        &mut compact_store,
        1,
        u32::MAX,
        None,
        TimeoutBudget::empty(),
      )
      .await?;
    assert!(report.done);
    let compact_delta = compact_txn.commit().await?.usage.storage_byte_delta;
    assert_eq!(insert_delta + del_delta + compact_delta, 0);
    Ok::<(), TestError>(())
  }))?;
  Ok(())
}
