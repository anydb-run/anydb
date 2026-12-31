//! Test store wrapper and multi-key runtime filter budget fallback tests.

use core::future::Future;
use std::{cell::RefCell, error, rc::Rc};

use anydb_base::{ColId, OwnedDatum, TimeoutBudget};
use anydb_catalog::{ColumnMeta, FIRST_NORMAL_TXID};
use anydb_exec::{
  DataRow, Error, ExecContext, HashJoinExec, JoinKind, PhysExec, ScalarExpr, ScanExec,
  TableScanExec, ValuesExec,
};
use anydb_index::Handle;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch, SqlType};
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_store::{SqlTxn, SqlTxnCfg, SqlTxnOwner, TableStore};
use hio::MockRuntime;
use hlc_clock::HlcTs;

use super::{TestResult, table_meta};

pub(super) struct CountingScanTxn {
  inner: ScopedMemKvTxn,
  scan_cnt: Rc<RefCell<usize>>,
}

impl KvTxn for CountingScanTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  fn get(
    &self,
    key: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Option<Vec<u8>>>> {
    self.inner.get(key, deadline)
  }

  fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Vec<Option<Vec<u8>>>>> {
    self.inner.batch_get(key_li, deadline)
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    *self.scan_cnt.borrow_mut() += 1;
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    *self.scan_cnt.borrow_mut() += 1;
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

  fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<()>> {
    self.inner.lock_keys(key_li, mode, wait, deadline)
  }

  fn unlock_keys(&mut self, key_li: &[&[u8]]) -> impl Future<Output = KvResult<()>> {
    self.inner.unlock_keys(key_li)
  }

  fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<CommitRes>> {
    self.inner.commit(fence_li, deadline)
  }

  fn rollback(self) -> impl Future<Output = KvResult<()>> {
    self.inner.rollback()
  }
}

#[derive(Clone)]
pub(super) struct CountingScanStore {
  inner: ScopedMemKvStore,
  pub(super) scan_cnt: Rc<RefCell<usize>>,
}

impl CountingScanStore {
  pub(super) fn new(inner: ScopedMemKvStore) -> Self {
    Self {
      inner,
      scan_cnt: Rc::new(RefCell::new(0)),
    }
  }
}

impl KvStore for CountingScanStore {
  type Txn = CountingScanTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Option<Vec<u8>>>> {
    self.inner.get(key, read_ts, deadline)
  }

  fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Option<VersionedVal>>> {
    self.inner.get_versioned(key, read_ts, deadline)
  }

  fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Vec<Option<Vec<u8>>>>> {
    self.inner.batch_get(key_li, read_ts, deadline)
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    *self.scan_cnt.borrow_mut() += 1;
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    *self.scan_cnt.borrow_mut() += 1;
    self.inner.scan_into(range, read_ts, out, deadline).await
  }

  fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<HlcTs>> {
    self.inner.write_batch(fence_li, item_li, deadline)
  }

  fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<u64>> {
    self.inner.delete_range(fence_li, start, end, deadline)
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    let inner = self.inner.begin(deadline).await?;
    Ok(CountingScanTxn {
      inner,
      scan_cnt: Rc::clone(&self.scan_cnt),
    })
  }
}

#[test]
fn runtime_filter_two_key_budget_preserves_exact_join_results() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let seed_table = |phys_id: i64, ty1: SqlType, val1: OwnedDatum| {
      let cluster = cluster.clone();
      async move {
        let meta = table_meta(
          "rf_t",
          phys_id,
          vec![
            ColumnMeta::new(ColId::new(1), "k0", SqlType::Int8),
            ColumnMeta::new(ColId::new(2), "k1", ty1),
          ],
          vec![ColId::new(1)],
        );
        let store = TableStore::new(meta, ColId::new(1))?;
        let mut txn = SqlTxn::begin(cluster.scoped_by_name("anydb")?, SqlTxnCfg::new()).await?;
        txn.set_write_xid(FIRST_NORMAL_TXID)?;
        store.insert(
          &mut txn,
          &Handle::Int(1),
          &[(ColId::new(1), OwnedDatum::Int8(1)), (ColId::new(2), val1)],
        )?;
        txn.commit().await?;
        Ok::<_, Box<dyn error::Error>>(store)
      }
    };

    let int_store = seed_table(5001, SqlType::Int8, OwnedDatum::Int8(10)).await?;
    let date_store = seed_table(5002, SqlType::Date, OwnedDatum::Date(101)).await?;

    let run = |store: TableStore, ty1: SqlType, build_rows: Vec<DataRow>| {
      let cluster = cluster.clone();
      async move {
        let client = CountingScanStore::new(cluster.scoped_by_name("anydb").map_err(Error::from)?);
        let txn = SqlTxnOwner::new(
          SqlTxn::begin(client, SqlTxnCfg::new())
            .await
            .map_err(Error::from)?,
        );
        let probe = Box::new(PhysExec::Scan(Box::new(ScanExec::Table(
          TableScanExec::new(
            store,
            txn.handle(),
            vec![ColId::new(1), ColId::new(2)],
            vec![SqlType::Int8, ty1],
          ),
        ))));
        let build = Box::new(PhysExec::Values(ValuesExec::new(
          vec![SqlType::Int8, ty1],
          build_rows,
        )));
        let mut join = PhysExec::HashJoin(Box::new(HashJoinExec::new(
          build,
          probe,
          vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
          vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
          JoinKind::Inner,
          vec![SqlType::Int8, ty1, SqlType::Int8, ty1],
        )));
        let mut exec_ctx =
          ExecContext::<PgDialect, NoSysView, CountingScanStore>::new_in(TimeoutBudget::empty());
        let mut out = Vec::new();
        while let Some(chunk) = join.next_chunk(&mut exec_ctx).await? {
          out.extend(chunk.row_iter());
        }
        Ok::<_, Error>(out)
      }
    };

    // 200 int keys fit within budget and match `(1, 10)` at `i = 1`.
    let int_rows: Vec<DataRow> = (1..=200_i64)
      .map(|i| vec![OwnedDatum::Int8(i), OwnedDatum::Int8(i + 9)])
      .collect();
    assert_eq!(
      run(
        TableStore::new(int_store.meta().clone(), ColId::new(1))?,
        SqlType::Int8,
        int_rows
      )
      .await?
      .len(),
      1
    );

    // Date col1 matches `(1, Date(101))`.
    let date_rows: Vec<DataRow> = (1..=200_i32)
      .map(|i| vec![OwnedDatum::Int8(i64::from(i)), OwnedDatum::Date(100 + i)])
      .collect();
    assert_eq!(run(date_store, SqlType::Date, date_rows).await?.len(), 1);

    // Wide span on col1 skips range fallback without dropping match.
    let wide_rows: Vec<DataRow> = (1..=200_i64)
      .map(|i| vec![OwnedDatum::Int8(i), OwnedDatum::Int8(i * 100)])
      .collect();
    assert!(run(int_store, SqlType::Int8, wide_rows).await?.is_empty());
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
