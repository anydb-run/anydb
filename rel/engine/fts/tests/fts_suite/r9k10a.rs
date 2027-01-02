//! r9k10a regressions: a non-direct handle row carries its observed existence
//! assertion and a concurrent update leaves no unreferenced document behind.

use std::{cell::RefCell, rc::Rc};

use anydb_base::{IndexId, TimeoutBudget};
use anydb_fts::{
  KvPair,
  error::Result as GinResult,
  gin::ShardedGin,
  key::GinConfig,
  store::{GinStore, KvGinStore},
};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_kv::WriteCond;
use anydb_store::SqlTxn;
use fts_kernel::TsQuery;

use crate::support::{
  TestError, allocator, begin, compact, handle, insert_text, run, search, write,
};

/// Shared condition probe list.
type CondProbe = Rc<RefCell<Vec<(Vec<u8>, WriteCond)>>>;

/// One [`GinStore`] that records conditional writes before delegating.
struct CondProbeStore<'a> {
  /// Wrapped transaction store.
  inner: KvGinStore<'a, ScopedMemKvStore>,
  /// Conditions observed on puts.
  put_li: CondProbe,
  /// Conditions observed on deletes.
  delete_li: CondProbe,
}

impl<'a> CondProbeStore<'a> {
  fn new(txn: &'a mut SqlTxn<ScopedMemKvStore>, put_li: CondProbe, delete_li: CondProbe) -> Self {
    Self {
      inner: KvGinStore::new(txn),
      put_li,
      delete_li,
    }
  }
}

impl GinStore for CondProbeStore<'_> {
  async fn get(&mut self, key: &[u8], budget: TimeoutBudget) -> GinResult<Option<Vec<u8>>> {
    self.inner.get(key, budget).await
  }

  async fn batch_get(
    &mut self,
    key_li: &[Vec<u8>],
    budget: TimeoutBudget,
  ) -> GinResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, budget).await
  }

  async fn put(&mut self, key: &[u8], value: &[u8], budget: TimeoutBudget) -> GinResult<()> {
    self.inner.put(key, value, budget).await
  }

  async fn put_fresh(&mut self, key: &[u8], value: &[u8], budget: TimeoutBudget) -> GinResult<()> {
    self.inner.put_fresh(key, value, budget).await
  }

  async fn prewarm_before_put(
    &mut self,
    key_li: &[Vec<u8>],
    budget: TimeoutBudget,
  ) -> GinResult<()> {
    self.inner.prewarm_before_put(key_li, budget).await
  }

  async fn put_with_cond(
    &mut self,
    key: &[u8],
    value: &[u8],
    cond: WriteCond,
    budget: TimeoutBudget,
  ) -> GinResult<()> {
    self.put_li.borrow_mut().push((key.to_vec(), cond));
    self.inner.put_with_cond(key, value, cond, budget).await
  }

  async fn delete(&mut self, key: &[u8], budget: TimeoutBudget) -> GinResult<()> {
    self.inner.delete(key, budget).await
  }

  async fn delete_with_cond(
    &mut self,
    key: &[u8],
    cond: WriteCond,
    budget: TimeoutBudget,
  ) -> GinResult<()> {
    self.delete_li.borrow_mut().push((key.to_vec(), cond));
    self.inner.delete_with_cond(key, cond, budget).await
  }

  async fn scan(
    &mut self,
    begin: &[u8],
    end: Option<&[u8]>,
    limit: u32,
    budget: TimeoutBudget,
  ) -> GinResult<Vec<KvPair>> {
    self.inner.scan(begin, end, limit, budget).await
  }
}

#[test]
fn concurrent_non_direct_handle_update_clears_old_document() -> Result<(), TestError> {
  run(async || {
    let cluster = MockKvCluster::new();
    let gin = ShardedGin::new(GinConfig::new(6101, IndexId::new(111)))?;
    let alloc = allocator(&cluster)?;
    let shared = handle(7);
    let old_doc = {
      let mut txn = begin(&cluster).await?;
      let doc_id = insert_text(&gin, &mut txn, &alloc, &shared, "alpha old").await?;
      txn.commit().await?;
      doc_id
    };

    let mut first = begin(&cluster).await?;
    let mut second = begin(&cluster).await?;
    let first_doc = insert_text(&gin, &mut first, &alloc, &shared, "beta fresh").await?;
    let second_doc = insert_text(&gin, &mut second, &alloc, &shared, "gamma stale").await?;
    assert_ne!(first_doc, second_doc);
    first.commit().await?;
    let err = second
      .commit()
      .await
      .expect_err("the concurrent handle update must lose the write conflict");
    assert_eq!(err.sqlstate(), "40001");

    let mut txn = begin(&cluster).await?;
    let handle_key = gin.key().handle_key(&shared);
    {
      let mut store = KvGinStore::new(&mut txn);
      assert_eq!(
        store.get(&handle_key, TimeoutBudget::empty()).await?,
        Some(first_doc.to_be_bytes().to_vec()),
        "the handle row must point to the surviving document"
      );
      for doc_id in [old_doc, second_doc] {
        assert!(
          store
            .get(&gin.key().doc_key(doc_id), TimeoutBudget::empty())
            .await?
            .is_none(),
          "an unreferenced document row must not survive"
        );
        assert!(
          store
            .get(&gin.key().doc_vector_key(doc_id), TimeoutBudget::empty())
            .await?
            .is_none(),
          "an unreferenced document vector must not survive"
        );
      }
    }
    assert_eq!(
      search(&gin, &mut txn, &TsQuery::lexeme("alpha")).await?,
      Vec::<u64>::new()
    );
    assert_eq!(
      search(&gin, &mut txn, &TsQuery::lexeme("beta")).await?,
      [first_doc]
    );
    assert_eq!(
      search(&gin, &mut txn, &TsQuery::lexeme("gamma")).await?,
      Vec::<u64>::new()
    );
    assert_eq!(
      search(&gin, &mut txn, &TsQuery::lexeme("alpha"))
        .await?
        .len()
        + search(&gin, &mut txn, &TsQuery::lexeme("beta"))
          .await?
          .len()
        + search(&gin, &mut txn, &TsQuery::lexeme("gamma"))
          .await?
          .len(),
      1,
      "only the surviving document has live postings"
    );
    assert_eq!(
      gin
        .search_handle_li(
          &mut KvGinStore::new(&mut txn),
          &TsQuery::lexeme("beta"),
          TimeoutBudget::empty()
        )
        .await?,
      [shared]
    );
    let all = gin
      .all_doc_set(&mut KvGinStore::new(&mut txn), TimeoutBudget::empty())
      .await?;
    assert_eq!(all.len(), 1);
    assert!(all.contains(first_doc));

    let _ = compact(&gin, &mut txn).await?;
    assert_eq!(
      search(&gin, &mut txn, &TsQuery::lexeme("alpha")).await?,
      Vec::<u64>::new()
    );
    assert_eq!(
      search(&gin, &mut txn, &TsQuery::lexeme("beta")).await?,
      [first_doc]
    );
    assert_eq!(
      search(&gin, &mut txn, &TsQuery::lexeme("gamma")).await?,
      Vec::<u64>::new()
    );
    Ok(())
  })
}

#[test]
fn non_direct_handle_writes_carry_existence_assertion() -> Result<(), TestError> {
  run(async || {
    let cluster = MockKvCluster::new();
    let gin = ShardedGin::new(GinConfig::new(6102, IndexId::new(112)))?;
    let alloc = allocator(&cluster)?;
    let shared = handle(9);
    let handle_key = gin.key().handle_key(&shared);
    let put_li = Rc::new(RefCell::new(Vec::new()));
    let delete_li = Rc::new(RefCell::new(Vec::new()));

    let mut txn = begin(&cluster).await?;
    let expected_doc = {
      let mut store = CondProbeStore::new(&mut txn, Rc::clone(&put_li), Rc::clone(&delete_li));
      gin
        .insert_text(&mut store, &alloc, write(), &shared, "alpha")
        .await?
    };
    txn.commit().await?;
    assert_eq!(
      put_li.borrow().as_slice(),
      [(handle_key.clone(), WriteCond::IfAbsent)],
      "creating a handle row must assert the row was absent"
    );

    let mut txn = begin(&cluster).await?;
    let replaced_doc = {
      let mut store = CondProbeStore::new(&mut txn, Rc::clone(&put_li), Rc::clone(&delete_li));
      gin
        .insert_text(&mut store, &alloc, write(), &shared, "beta")
        .await?
    };
    assert_ne!(replaced_doc, expected_doc);
    txn.commit().await?;
    assert_eq!(
      put_li.borrow().last(),
      Some(&(handle_key.clone(), WriteCond::IfPresent)),
      "replacing a handle row must assert the row existed"
    );

    let mut txn = begin(&cluster).await?;
    {
      let mut store = CondProbeStore::new(&mut txn, Rc::clone(&put_li), Rc::clone(&delete_li));
      let removed = gin
        .delete_at(&mut store, &shared, 0, TimeoutBudget::empty())
        .await?;
      assert_eq!(removed, Some(replaced_doc));
    }
    txn.commit().await?;
    assert_eq!(
      delete_li.borrow().as_slice(),
      [(handle_key, WriteCond::IfPresent)],
      "deleting a handle row must assert the row existed"
    );
    Ok(())
  })
}

#[test]
fn sequential_update_stays_unchanged() -> Result<(), TestError> {
  run(async || {
    let cluster = MockKvCluster::new();
    let alloc = allocator(&cluster)?;
    let gin = ShardedGin::new(GinConfig::new(6103, IndexId::new(113)))?;
    let shared = handle(11);
    let mut txn = begin(&cluster).await?;
    let first = insert_text(&gin, &mut txn, &alloc, &shared, "alpha").await?;
    let second = insert_text(&gin, &mut txn, &alloc, &shared, "beta").await?;
    assert_ne!(first, second);
    assert_eq!(
      search(&gin, &mut txn, &TsQuery::lexeme("alpha")).await?,
      Vec::<u64>::new()
    );
    assert_eq!(
      search(&gin, &mut txn, &TsQuery::lexeme("beta")).await?,
      [second]
    );
    txn.commit().await?;
    Ok(())
  })
}
