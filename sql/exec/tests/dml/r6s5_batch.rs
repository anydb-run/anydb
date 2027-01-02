mod r6s5_batch_test {
  use core::future::Future;

  use anydb_mock_kv::spi::{MemKvStore, ScopedMemKvTxn};
  use anydb_spi_kv::{
    CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
    ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
  };
  use anydb_spi_type::{DeadlineMs, Epoch};
  use hlc_clock::HlcTs;

  use super::*;

  #[derive(Clone, Debug, Default)]
  struct ProbeStat {
    get_round_cnt: u64,
    lock_round_cnt: u64,
    latest_round_cnt: u64,
    versioned_read_cnt: u64,
    max_batch_key_cnt: usize,
    max_batch_key_byte: usize,
  }

  fn record_batch(stat_cell: &Rc<RefCell<ProbeStat>>, key_li: &[&[u8]], is_lock: bool) {
    let byte_cnt: usize = key_li.iter().map(|key| key.len()).sum();
    let mut stat = stat_cell.borrow_mut();
    if is_lock {
      stat.lock_round_cnt = stat.lock_round_cnt.saturating_add(1);
    } else {
      stat.get_round_cnt = stat.get_round_cnt.saturating_add(1);
    }
    stat.max_batch_key_cnt = stat.max_batch_key_cnt.max(key_li.len());
    stat.max_batch_key_byte = stat.max_batch_key_byte.max(byte_cnt);
  }

  struct ProbeCountTxn {
    inner: ScopedMemKvTxn,
    stat: Rc<RefCell<ProbeStat>>,
  }

  impl KvTxn for ProbeCountTxn {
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

    async fn batch_get(
      &self,
      key_li: &[&[u8]],
      deadline: Option<DeadlineMs>,
    ) -> KvResult<Vec<Option<Vec<u8>>>> {
      record_batch(&self.stat, key_li, false);
      self.inner.batch_get(key_li, deadline).await
    }

    fn scan(
      &self,
      range: &KeyRange,
      deadline: Option<DeadlineMs>,
    ) -> impl Future<Output = KvResult<Vec<KvPair>>> {
      self.inner.scan(range, deadline)
    }

    fn scan_into(
      &self,
      range: &KeyRange,
      out: &mut KvBatch,
      deadline: Option<DeadlineMs>,
    ) -> impl Future<Output = KvResult<ScanStatus>> {
      self.inner.scan_into(range, out, deadline)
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

    async fn lock_keys(
      &mut self,
      key_li: &[&[u8]],
      mode: LockMode,
      wait: LockWaitPolicy,
      deadline: Option<DeadlineMs>,
    ) -> KvResult<()> {
      record_batch(&self.stat, key_li, true);
      self.inner.lock_keys(key_li, mode, wait, deadline).await
    }

    fn unlock_keys(&mut self, key_li: &[&[u8]]) -> impl Future<Output = KvResult<()>> {
      self.inner.unlock_keys(key_li)
    }

    fn set_txn_source(&mut self, txn_source: u64) {
      self.inner.set_txn_source(txn_source);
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
  struct ProbeCountStore {
    inner: ScopedMemKvStore,
    stat: Rc<RefCell<ProbeStat>>,
  }

  impl ProbeCountStore {
    fn new(inner: ScopedMemKvStore) -> Self {
      Self {
        inner,
        stat: Rc::new(RefCell::new(ProbeStat::default())),
      }
    }

    fn stat(&self) -> ProbeStat {
      self.stat.borrow().clone()
    }

    fn reset_stat(&self) {
      *self.stat.borrow_mut() = ProbeStat::default();
    }
  }

  impl KvStore for ProbeCountStore {
    type Txn = ProbeCountTxn;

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
      let mut stat = self.stat.borrow_mut();
      stat.versioned_read_cnt = stat.versioned_read_cnt.saturating_add(1);
      drop(stat);
      self.inner.get_versioned(key, read_ts, deadline)
    }

    fn batch_get(
      &self,
      key_li: &[&[u8]],
      read_ts: Option<HlcTs>,
      deadline: Option<DeadlineMs>,
    ) -> impl Future<Output = KvResult<Vec<Option<Vec<u8>>>>> {
      if read_ts.is_none() {
        self.stat.borrow_mut().latest_round_cnt += 1;
      }
      self.inner.batch_get(key_li, read_ts, deadline)
    }

    fn scan(
      &self,
      range: &KeyRange,
      read_ts: Option<HlcTs>,
      deadline: Option<DeadlineMs>,
    ) -> impl Future<Output = KvResult<Vec<KvPair>>> {
      self.inner.scan(range, read_ts, deadline)
    }

    fn scan_into(
      &self,
      range: &KeyRange,
      read_ts: Option<HlcTs>,
      out: &mut KvBatch,
      deadline: Option<DeadlineMs>,
    ) -> impl Future<Output = KvResult<ScanStatus>> {
      self.inner.scan_into(range, read_ts, out, deadline)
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
      Ok(ProbeCountTxn {
        inner,
        stat: Rc::clone(&self.stat),
      })
    }
  }

  fn two_unique_meta() -> TableMeta {
    let mut uq_one = IndexMeta::new(
      IndexId::new(1),
      "uq_u1",
      FIRST_USER_OID + 1,
      vec![ColId::new(2)],
    );
    uq_one.unique = true;
    let mut uq_two = IndexMeta::new(
      IndexId::new(2),
      "uq_u2",
      FIRST_USER_OID + 2,
      vec![ColId::new(3)],
    );
    uq_two.unique = true;
    let mut meta = table_meta();
    meta.column_li = vec![
      ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "u1", SqlType::Text),
      ColumnMeta::new(ColId::new(3), "u2", SqlType::Int8),
    ];
    meta.index_li = vec![uq_one, uq_two];
    meta
  }

  fn three_col_cfg() -> InsertCfg {
    InsertCfg {
      col_li: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      table_col_li: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      pk_col_li: vec![ColId::new(1)],
      where_pred: None,
      out_ty: Vec::new(),
    }
  }

  fn narrow_row_li(cnt: usize, base: i64) -> Vec<DataRow> {
    (0..cnt)
      .map(|offset| {
        let id = base.saturating_add(i64::try_from(offset).unwrap_or(0));
        vec![
          int(id),
          text(&format!("u1-{id:06}")),
          int(id.saturating_mul(10)),
        ]
      })
      .collect()
  }

  async fn run_probe_case(
    row_cnt: usize,
    pessimistic: bool,
  ) -> Result<ProbeStat, Box<dyn error::Error>> {
    let cluster = MockKvCluster::new();
    let meta = two_unique_meta();
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let client = ProbeCountStore::new(cluster.scoped_by_name("anydb")?);
    let txn_cfg = if pessimistic {
      SqlTxnCfg::new().pessimistic()
    } else {
      SqlTxnCfg::new()
    };
    let mut raw_txn = SqlTxn::begin(client.clone(), txn_cfg).await?;
    raw_txn.set_write_xid(FIRST_NORMAL_TXID)?;
    let txn = SqlTxnOwner::new(raw_txn);
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      narrow_row_li(row_cnt, 1),
    )));
    let mut exec = InsertExec::new(store, txn.handle(), input, three_col_cfg())?;
    let mut host = BaseHost::<ProbeCountStore>::new(meta);
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ProbeCountStore>::new_in(TimeoutBudget::empty());
    client.reset_stat();
    while exec
      .next_chunk_with_host(&mut ctx, &mut host)
      .await?
      .is_some()
    {}
    assert_eq!(exec.inserted_cnt(), row_cnt);
    let stat = client.stat();
    txn.commit().await?;
    Ok(stat)
  }

  #[test]
  fn r6s5_batch_counts_optimistic_and_pessimistic() -> TestResult {
    let rt = MockRuntime::new()?;
    rt.block_on(Box::pin(async {
      for pessimistic in [false, true] {
        for (rows, rounds) in [(1, 0), (2, 1), (1024, 8), (10_000, 79)] {
          let stat = run_probe_case(rows, pessimistic).await?;
          // Optimistic probes read the transaction snapshot in batches; pessimistic
          // probes lock and read latest in batches, then check key versions directly.
          let snapshot_reads = if pessimistic { 0 } else { rounds };
          let locked = if pessimistic { rounds } else { 0 };
          assert_eq!(
            stat.get_round_cnt, snapshot_reads,
            "snapshot reads for {rows} rows"
          );
          assert_eq!(stat.lock_round_cnt, locked, "lock calls for {rows} rows");
          assert_eq!(
            stat.latest_round_cnt, locked,
            "latest reads for {rows} rows"
          );
          assert_eq!(
            stat.versioned_read_cnt > 0,
            pessimistic && rounds > 0,
            "versioned conflict checks for {rows} rows"
          );
          assert!(stat.max_batch_key_cnt <= 128 * 3);
        }
      }
      Ok::<(), Box<dyn error::Error>>(())
    }))?;
    Ok(())
  }

  #[test]
  fn r6s5_byte_cap_splits_wide_rows_before_row_cap() -> TestResult {
    let rt = MockRuntime::new()?;
    rt.block_on(Box::pin(async {
      // Exercise the executor byte cap independently of the mock's 4 KiB key limit.
      let cluster = MockKvCluster::with_store(MemKvStore::new().with_max_key_len(128 * 1024));
      let meta = two_unique_meta();
      let store = TableStore::new(meta.clone(), ColId::new(1))?;
      let client = ProbeCountStore::new(cluster.scoped_by_name("anydb")?);
      let mut raw_txn = SqlTxn::begin(client.clone(), SqlTxnCfg::new()).await?;
      raw_txn.set_write_xid(FIRST_NORMAL_TXID)?;
      let txn = SqlTxnOwner::new(raw_txn);
      let wide_payload = "x".repeat(64 * 1024);
      let row_li: Vec<DataRow> = (1_i64..=16)
        .map(|id| vec![int(id), text(&format!("{id:04}-{wide_payload}")), int(id)])
        .collect();
      let input = Box::new(PhysExec::Values(ValuesExec::new(
        vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
        row_li,
      )));
      let mut exec = InsertExec::new(store, txn.handle(), input, three_col_cfg())?;
      let mut host = BaseHost::<ProbeCountStore>::new(meta);
      let mut ctx =
        ExecContext::<PgDialect, NoSysView, ProbeCountStore>::new_in(TimeoutBudget::empty());
      client.reset_stat();
      while exec
        .next_chunk_with_host(&mut ctx, &mut host)
        .await?
        .is_some()
      {}
      assert_eq!(exec.inserted_cnt(), 16);
      let stat = client.stat();
      assert!(
        stat.get_round_cnt >= 4,
        "16 rows with 64 KiB unique keys must split into multiple batches by byte cap, got {}",
        stat.get_round_cnt
      );
      assert!(stat.max_batch_key_byte <= 262_144);
      txn.commit().await?;
      Ok::<(), Box<dyn error::Error>>(())
    }))?;
    Ok(())
  }

  #[test]
  fn r6s5_batch_order_self_duplicate_and_cross_batch_duplicate() -> TestResult {
    let rt = MockRuntime::new()?;
    rt.block_on(Box::pin(async {
      for conflict_idx in [0_usize, 127, 130] {
        let cluster = MockKvCluster::new();
        let meta = two_unique_meta();
        let store = TableStore::new(meta.clone(), ColId::new(1))?;
        let mut seed = begin(&cluster, SqlTxnCfg::new()).await?;
        let conflict_id = i64::try_from(conflict_idx + 1).unwrap_or(1);
        store.insert(
          &mut seed,
          &Handle::Int(99_000),
          &[
            (ColId::new(1), int(99_000)),
            (ColId::new(2), text(&format!("u1-{conflict_id:06}"))),
            (ColId::new(3), int(99_000)),
          ],
        )?;
        seed.commit().await?;

        let txn = SqlTxnOwner::new(begin(&cluster, SqlTxnCfg::new()).await?);
        let input = Box::new(PhysExec::Values(ValuesExec::new(
          vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
          narrow_row_li(200, 1),
        )));
        let mut exec = InsertExec::new(
          TableStore::new(meta.clone(), ColId::new(1))?,
          txn.handle(),
          input,
          three_col_cfg(),
        )?;
        let mut host = BaseHost::new(meta);
        let mut ctx =
          ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
        let err = exec
          .next_chunk_with_host(&mut ctx, &mut host)
          .await
          .expect_err("must hit 23505 at conflict_idx");
        assert_eq!(err.sqlstate(), "23505");
        assert_eq!(exec.inserted_cnt(), conflict_idx);
        let mut guard = txn.lease()?;
        if conflict_idx > 0 {
          assert!(
            store
              .get(&mut guard, &Handle::Int(conflict_id - 1), &[ColId::new(1)])
              .await?
              .is_some()
          );
        }
        assert!(
          store
            .get(&mut guard, &Handle::Int(conflict_id), &[ColId::new(1)])
            .await?
            .is_none()
        );
      }

      for (dup_a, dup_b, same_pk) in [(0_usize, 127_usize, false), (5, 130, true)] {
        let cluster = MockKvCluster::new();
        let meta = two_unique_meta();
        let txn = SqlTxnOwner::new(begin(&cluster, SqlTxnCfg::new()).await?);
        let mut row_li = narrow_row_li(150, 1);
        if same_pk {
          row_li[dup_b][0] = row_li[dup_a][0].clone();
          row_li[dup_b][1] = text("distinct-u1");
          row_li[dup_b][2] = int(888_888);
        } else {
          row_li[dup_b][1] = row_li[dup_a][1].clone();
        }
        let input = Box::new(PhysExec::Values(ValuesExec::new(
          vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
          row_li,
        )));
        let mut exec = InsertExec::new(
          TableStore::new(meta.clone(), ColId::new(1))?,
          txn.handle(),
          input,
          three_col_cfg(),
        )?;
        let mut host = BaseHost::new(meta);
        let mut ctx =
          ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
        let err = exec
          .next_chunk_with_host(&mut ctx, &mut host)
          .await
          .expect_err("self/cross-batch duplicate must fail");
        assert_eq!(err.sqlstate(), "23505");
        assert_eq!(exec.inserted_cnt(), dup_b);
      }
      Ok::<(), Box<dyn error::Error>>(())
    }))?;
    Ok(())
  }
}
