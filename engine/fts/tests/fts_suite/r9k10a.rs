//! r9k10a regressions: a non-direct handle row carries its observed existence
//! assertion and a concurrent update leaves no unreferenced document behind.

use std::{cell::RefCell, rc::Rc};

use anydb_base::{IndexId, TimeoutBudget};
use anydb_fts::{
  KvPair,
  gin::{GinConfig, GinStore, ShardedGin, TiKvGinStore},
};
use anydb_fts_core::TsQuery;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_store::{Assertion, SqlTxn};

use crate::support::{
  TestError, allocator, begin, compact, handle, insert_text, run, search, write,
};

/// One [`GinStore`] that records assertion-carrying writes before delegating.
struct AssertProbeStore<'a> {
  /// Wrapped transaction store.
  inner: TiKvGinStore<'a, MockTiKvClient>,
  /// Assertions observed on puts.
  put_li: Rc<RefCell<Vec<(Vec<u8>, Assertion)>>>,
  /// Assertions observed on deletes.
  delete_li: Rc<RefCell<Vec<(Vec<u8>, Assertion)>>>,
}

impl<'a> AssertProbeStore<'a> {
  fn new(
    txn: &'a mut SqlTxn<MockTiKvClient>,
    put_li: Rc<RefCell<Vec<(Vec<u8>, Assertion)>>>,
    delete_li: Rc<RefCell<Vec<(Vec<u8>, Assertion)>>>,
  ) -> Self {
    Self {
      inner: TiKvGinStore::new(txn),
      put_li,
      delete_li,
    }
  }
}

impl GinStore for AssertProbeStore<'_> {
  async fn get(&mut self, key: &[u8], budget: TimeoutBudget) -> anydb_fts::Result<Option<Vec<u8>>> {
    self.inner.get(key, budget).await
  }

  async fn batch_get(
    &mut self,
    key_li: &[Vec<u8>],
    budget: TimeoutBudget,
  ) -> anydb_fts::Result<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, budget).await
  }

  async fn put(
    &mut self,
    key: &[u8],
    value: &[u8],
    budget: TimeoutBudget,
  ) -> anydb_fts::Result<()> {
    self.inner.put(key, value, budget).await
  }

  async fn put_with_assertion(
    &mut self,
    key: &[u8],
    value: &[u8],
    assertion: Assertion,
    budget: TimeoutBudget,
  ) -> anydb_fts::Result<()> {
    self.put_li.borrow_mut().push((key.to_vec(), assertion));
    self
      .inner
      .put_with_assertion(key, value, assertion, budget)
      .await
  }

  async fn delete(&mut self, key: &[u8], budget: TimeoutBudget) -> anydb_fts::Result<()> {
    self.inner.delete(key, budget).await
  }

  async fn delete_with_assertion(
    &mut self,
    key: &[u8],
    assertion: Assertion,
    budget: TimeoutBudget,
  ) -> anydb_fts::Result<()> {
    self.delete_li.borrow_mut().push((key.to_vec(), assertion));
    self
      .inner
      .delete_with_assertion(key, assertion, budget)
      .await
  }

  async fn scan(
    &mut self,
    begin: &[u8],
    end: Option<&[u8]>,
    limit: u32,
    budget: TimeoutBudget,
  ) -> anydb_fts::Result<Vec<KvPair>> {
    self.inner.scan(begin, end, limit, budget).await
  }
}

#[test]
fn concurrent_non_direct_handle_update_clears_old_document() -> Result<(), TestError> {
  run(async || {
    let cluster = MockCluster::new();
    let gin = ShardedGin::new(GinConfig::new(6101, IndexId::new(111), None))?;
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
      let mut store = TiKvGinStore::new(&mut txn);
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
          &mut TiKvGinStore::new(&mut txn),
          &TsQuery::lexeme("beta"),
          TimeoutBudget::empty()
        )
        .await?,
      [shared.clone()]
    );
    let all = gin
      .all_doc_set(&mut TiKvGinStore::new(&mut txn), TimeoutBudget::empty())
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
    let cluster = MockCluster::new();
    let gin = ShardedGin::new(GinConfig::new(6102, IndexId::new(112), None))?;
    let alloc = allocator(&cluster)?;
    let shared = handle(9);
    let handle_key = gin.key().handle_key(&shared);
    let put_li = Rc::new(RefCell::new(Vec::new()));
    let delete_li = Rc::new(RefCell::new(Vec::new()));

    let mut txn = begin(&cluster).await?;
    {
      let mut store = AssertProbeStore::new(&mut txn, Rc::clone(&put_li), Rc::clone(&delete_li));
      gin
        .insert_text(&mut store, &alloc, write(), &shared, "alpha")
        .await?;
    }
    txn.commit().await?;
    assert_eq!(
      put_li.borrow().as_slice(),
      [(handle_key.clone(), Assertion::NotExist)],
      "creating a handle row must assert the row was absent"
    );

    let mut txn = begin(&cluster).await?;
    {
      let mut store = AssertProbeStore::new(&mut txn, Rc::clone(&put_li), Rc::clone(&delete_li));
      gin
        .insert_text(&mut store, &alloc, write(), &shared, "beta")
        .await?;
    }
    txn.commit().await?;
    assert_eq!(
      put_li.borrow().last(),
      Some(&(handle_key.clone(), Assertion::Exist)),
      "replacing a handle row must assert the row existed"
    );

    let mut txn = begin(&cluster).await?;
    {
      let mut store = AssertProbeStore::new(&mut txn, Rc::clone(&put_li), Rc::clone(&delete_li));
      let removed = gin
        .delete_at(&mut store, &shared, 0, TimeoutBudget::empty())
        .await?;
      assert!(removed.is_some());
    }
    txn.commit().await?;
    assert_eq!(
      delete_li.borrow().as_slice(),
      [(handle_key, Assertion::Exist)],
      "deleting a handle row must assert the row existed"
    );
    Ok(())
  })
}

#[test]
fn sequential_update_and_direct_path_stay_unchanged() -> Result<(), TestError> {
  run(async || {
    let cluster = MockCluster::new();
    let alloc = allocator(&cluster)?;
    let non_direct = ShardedGin::new(GinConfig::new(6103, IndexId::new(113), None))?;
    let shared = handle(11);
    let mut txn = begin(&cluster).await?;
    let first = insert_text(&non_direct, &mut txn, &alloc, &shared, "alpha").await?;
    let second = insert_text(&non_direct, &mut txn, &alloc, &shared, "beta").await?;
    assert_ne!(first, second);
    assert_eq!(
      search(&non_direct, &mut txn, &TsQuery::lexeme("alpha")).await?,
      Vec::<u64>::new()
    );
    assert_eq!(
      search(&non_direct, &mut txn, &TsQuery::lexeme("beta")).await?,
      [second]
    );
    txn.commit().await?;

    let direct =
      ShardedGin::new(GinConfig::new(6104, IndexId::new(114), None).with_direct_int_doc_id(true))?;
    let mut txn = begin(&cluster).await?;
    let direct_first = insert_text(&direct, &mut txn, &alloc, &shared, "alpha").await?;
    let direct_second = insert_text(&direct, &mut txn, &alloc, &shared, "beta").await?;
    assert_eq!(direct_first, direct_second);
    assert_eq!(
      search(&direct, &mut txn, &TsQuery::lexeme("alpha")).await?,
      Vec::<u64>::new()
    );
    assert_eq!(
      search(&direct, &mut txn, &TsQuery::lexeme("beta")).await?,
      [direct_second]
    );
    Ok(())
  })
}
