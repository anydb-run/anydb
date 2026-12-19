mod r6s5_batch_test {
  use anydb_index::{IndexKeyBuf, IndexSpec, Row, index_prefix_into};
  use ihash::{HashSet, HashSetExt};

  use super::*;

  const REGION_WINDOW_CONCURRENCY: usize = 8;

  #[derive(Clone, Debug, Default)]
  struct ProbeStat {
    get_round_cnt: u64,
    lock_round_cnt: u64,
    region_req_cnt: u64,
    window_round_cnt: u64,
    max_batch_key_cnt: usize,
    max_batch_key_byte: usize,
  }

  #[derive(Clone)]
  struct ProbeCountClient {
    inner: MockTiKvClient,
    stat: Rc<RefCell<ProbeStat>>,
  }

  impl ProbeCountClient {
    fn new(inner: MockTiKvClient) -> Self {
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

    fn record_batch(&self, key_li: &[Vec<u8>], is_lock: bool) {
      let region_cnt = self.distinct_region_cnt(key_li);
      let byte_cnt: usize = key_li.iter().map(Vec::len).sum();
      let mut stat = self.stat.borrow_mut();
      if is_lock {
        stat.lock_round_cnt = stat.lock_round_cnt.saturating_add(1);
      } else {
        stat.get_round_cnt = stat.get_round_cnt.saturating_add(1);
      }
      stat.region_req_cnt = stat
        .region_req_cnt
        .saturating_add(u64::try_from(region_cnt).unwrap_or(u64::MAX));
      let win = region_cnt.div_ceil(REGION_WINDOW_CONCURRENCY).max(1);
      stat.window_round_cnt = stat
        .window_round_cnt
        .saturating_add(u64::try_from(win).unwrap_or(u64::MAX));
      stat.max_batch_key_cnt = stat.max_batch_key_cnt.max(key_li.len());
      stat.max_batch_key_byte = stat.max_batch_key_byte.max(byte_cnt);
    }

    fn distinct_region_cnt(&self, key_li: &[Vec<u8>]) -> usize {
      let region_li = self.inner.cluster().region_li();
      let mut id_set = HashSet::with_capacity(key_li.len());
      for key in key_li {
        let physical = self.inner.keyspace().pack_key(key);
        if let Some(region) = region_li.iter().find(|region| {
          region.start_key.as_slice() <= physical.as_slice()
            && (region.end_key.is_empty() || physical.as_slice() < region.end_key.as_slice())
        }) {
          id_set.insert(region.id);
        }
      }
      id_set.len().max(1)
    }
  }

  impl KvIdentity for ProbeCountClient {
    fn keyspace(&self) -> &KeyspaceCodec {
      self.inner.keyspace()
    }

    fn cluster_id(&self) -> u64 {
      self.inner.cluster_id()
    }
  }

  impl KvTxnRpc for ProbeCountClient {
    async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
      self.inner.prewrite(req).await
    }

    async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
      self.inner.commit(req).await
    }

    async fn rollback(&self, req: RollbackReq) -> KvResult<()> {
      self.inner.rollback(req).await
    }

    async fn pessimistic_lock(&self, req: PessimisticReq) -> KvResult<PessimisticResp> {
      self.record_batch(&req.key_li, true);
      self.inner.pessimistic_lock(req).await
    }

    async fn pessimistic_rollback(&self, req: RollbackReq) -> KvResult<()> {
      self.inner.pessimistic_rollback(req).await
    }

    async fn check_secondary_lock(&self, req: CheckSecondaryReq) -> KvResult<CheckSecondaryResp> {
      self.inner.check_secondary_lock(req).await
    }

    async fn check_txn_status(&self, req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
      self.inner.check_txn_status(req).await
    }

    async fn resolve_lock(&self, req: ResolveLockReq) -> KvResult<()> {
      self.inner.resolve_lock(req).await
    }

    async fn heartbeat(&self, req: HeartbeatReq) -> KvResult<u64> {
      self.inner.heartbeat(req).await
    }

    async fn flush(&self, req: FlushReq) -> KvResult<()> {
      self.inner.flush(req).await
    }

    async fn buffer_get(&self, req: BufferGetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
      self.inner.buffer_get(req).await
    }
  }

  impl KvClient for ProbeCountClient {
    async fn tso(&self) -> KvResult<u64> {
      self.inner.tso().await
    }

    async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
      self.record_batch(&req.key_li, false);
      self.inner.get(req).await
    }

    async fn scan(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
      self.inner.scan(req).await
    }

    async fn scan_reverse(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
      self.inner.scan_reverse(req).await
    }

    async fn get_store_safe_ts(
      &self,
      store_id: u64,
      start: &[u8],
      end: &[u8],
      budget: TimeoutBudget,
      now: Instant,
    ) -> KvResult<u64> {
      self
        .inner
        .get_store_safe_ts(store_id, start, end, budget, now)
        .await
    }

    async fn coprocessor(&self, req: CoprReq) -> KvResult<CoprBatch> {
      self.inner.coprocessor(req).await
    }

    async fn destroy_range(&self, req: DestroyReq) -> KvResult<()> {
      self.inner.destroy_range(req).await
    }

    fn route(&self, start: &[u8], end: &[u8]) -> Vec<Route> {
      self.inner.route(start, end)
    }

    fn route_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> Vec<Route> {
      self.inner.route_prefix(start, end, max_region)
    }

    fn route_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> Vec<Route> {
      self.inner.route_suffix(lower, upper, max_region)
    }

    fn window(&self, store_id: u64) -> Rc<AdaptiveWindow> {
      self.inner.window(store_id)
    }

    async fn warm_prefix(&self, start: &[u8], end: &[u8], max_region: usize, budget: TimeoutBudget) -> KvResult<()> {
      self.inner.warm_prefix(start, end, max_region, budget).await
    }

    async fn warm_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize, budget: TimeoutBudget) -> KvResult<()> {
      self.inner.warm_suffix(lower, upper, max_region, budget).await
    }

    fn region_cnt(&self, key_li: &[&[u8]]) -> Option<usize> {
      self.inner.region_cnt(key_li)
    }

    async fn warm_region_cnt(&self, key_li: &[&[u8]]) -> KvResult<usize> {
      self.inner.warm_region_cnt(key_li).await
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

  fn split_fixed_three_region(
    cluster: &MockCluster,
    codec: &KeyspaceCodec,
    store: &TableStore,
  ) -> Result<(), Box<dyn error::Error>> {
    let meta = store.meta();
    let mut idx_one = IndexKeyBuf::new();
    index_prefix_into(
      meta.phys_table_id,
      IndexId::new(1),
      meta.scope_id,
      &mut idx_one,
    )?;
    let mut idx_two = IndexKeyBuf::new();
    index_prefix_into(
      meta.phys_table_id,
      IndexId::new(2),
      meta.scope_id,
      &mut idx_two,
    )?;
    let mut bound_li = vec![
      idx_one.to_vec(),
      idx_two.to_vec(),
      store.row_key(&Handle::Int(i64::MIN)),
    ];
    bound_li.sort();
    for bound in bound_li.into_iter().skip(1) {
      let packed = codec.pack_key(&bound);
      let _ = cluster.split_region(&packed);
    }
    Ok(())
  }

  fn split_random_multi_region(
    cluster: &MockCluster,
    codec: &KeyspaceCodec,
    store: &TableStore,
    row_cnt: usize,
  ) -> Result<(), Box<dyn error::Error>> {
    split_fixed_three_region(cluster, codec, store)?;
    let meta = store.meta();
    let spec_one = IndexSpec::from_meta(
      meta.org_id,
      meta.phys_table_id,
      meta.scope_id,
      &meta.index_li[0],
      None,
      None,
    )?;
    let spec_two = IndexSpec::from_meta(
      meta.org_id,
      meta.phys_table_id,
      meta.scope_id,
      &meta.index_li[1],
      None,
      None,
    )?;
    let step = (row_cnt / 7).max(1);
    for idx in (1..row_cnt).step_by(step) {
      let id = i64::try_from(idx).unwrap_or(i64::MAX);
      let row_key = codec.pack_key(&store.row_key(&Handle::Int(id)));
      let _ = cluster.split_region(&row_key);
      let tag = format!("u1-{idx:06}");
      let mut idx_row = Row::new()
        .with_field(ColId::new(1), int(id))
        .with_field(ColId::new(2), text(&tag))
        .with_field(ColId::new(3), int(id.saturating_mul(10)));
      if let Some(entry) = spec_one.entry(&idx_row, &Handle::Int(id))? {
        let _ = cluster.split_region(&codec.pack_key(&entry.key));
      }
      if let Some(entry) = spec_two.entry(&idx_row, &Handle::Int(id))? {
        let _ = cluster.split_region(&codec.pack_key(&entry.key));
      }
      let _ = &mut idx_row;
    }
    Ok(())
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
    multi_region: bool,
    cache_cap: usize,
  ) -> Result<ProbeStat, Box<dyn error::Error>> {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let meta = two_unique_meta();
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    if multi_region {
      split_random_multi_region(&cluster, &codec, &store, row_cnt.max(16))?;
    } else {
      split_fixed_three_region(&cluster, &codec, &store)?;
    }
    let inner = MockTiKvClient::with_capacity(cluster, codec, cache_cap);
    let client = ProbeCountClient::new(inner);
    let txn_cfg = if pessimistic {
      SqlTxnCfg::new().pessimistic()
    } else {
      SqlTxnCfg::new()
    };
    let mut raw_txn = SqlTxn::begin(client.clone(), txn_cfg).await?;
    raw_txn.set_write_xid(FIRST_NORMAL_TXID)?;
    let txn = Rc::new(Mutex::new(raw_txn));
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      narrow_row_li(row_cnt, 1),
    )));
    let mut exec = InsertExec::new(store, Rc::clone(&txn), input, three_col_cfg())?;
    let mut host = BaseHost::<ProbeCountClient>::new(meta);
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ProbeCountClient>::new_in(TimeoutBudget::empty());
    client.reset_stat();
    while exec
      .next_chunk_with_host(&mut ctx, &mut host)
      .await?
      .is_some()
    {}
    assert_eq!(exec.inserted_cnt(), row_cnt);
    let stat = client.stat();
    txn.lock().await.commit().await?;
    Ok(stat)
  }

  #[test]
  fn r6s5_fixed_three_regions_batch_counts_optimistic_and_pessimistic() -> TestResult {
    let rt = MockRuntime::new()?;
    rt.block_on(async {
      for pessimistic in [false, true] {
        let s1 = run_probe_case(1, pessimistic, false, 16_384).await?;
        assert_eq!(s1.get_round_cnt, 0);
        assert_eq!(s1.lock_round_cnt, 0);
        assert_eq!(s1.region_req_cnt, 0);

        let s2 = run_probe_case(2, pessimistic, false, 16_384).await?;
        if pessimistic {
          assert_eq!(s2.lock_round_cnt, 1);
          assert_eq!(s2.get_round_cnt, 0);
        } else {
          assert_eq!(s2.get_round_cnt, 1);
          assert_eq!(s2.lock_round_cnt, 0);
        }
        assert_eq!(s2.region_req_cnt, 3);

        let s1024 = run_probe_case(1024, pessimistic, false, 16_384).await?;
        let round_1024 = if pessimistic {
          assert_eq!(s1024.get_round_cnt, 0);
          s1024.lock_round_cnt
        } else {
          assert_eq!(s1024.lock_round_cnt, 0);
          s1024.get_round_cnt
        };
        assert_eq!(
          round_1024, 8,
          "1024 rows with B=128 must use 8 probe rounds"
        );
        assert_eq!(s1024.region_req_cnt, 24);
        assert_eq!(s1024.window_round_cnt, 8);
        assert!(s1024.max_batch_key_cnt <= 128 * 3);

        let s10000 = run_probe_case(10_000, pessimistic, false, 16_384).await?;
        let round_10000 = if pessimistic {
          s10000.lock_round_cnt
        } else {
          s10000.get_round_cnt
        };
        assert_eq!(
          round_10000, 79,
          "10000 rows with B=128 must use ceil(10000/128)=79 rounds"
        );
        assert_eq!(s10000.region_req_cnt, 79 * 3);
      }
      Ok::<(), Box<dyn error::Error>>(())
    })?;
    Ok(())
  }

  #[test]
  fn r6s5_random_multi_region_and_small_route_cache() -> TestResult {
    let rt = MockRuntime::new()?;
    rt.block_on(async {
      for (cnt, expected_round) in [(1, 0_u64), (2, 1), (1024, 8), (10_000, 79)] {
        let stat = run_probe_case(cnt, false, true, 2).await?;
        assert_eq!(stat.get_round_cnt, expected_round);
        if cnt > 1 {
          assert!(stat.region_req_cnt >= expected_round * 3);
          assert!(stat.window_round_cnt >= expected_round);
        }
      }
      let pess = run_probe_case(1024, true, true, 2).await?;
      assert_eq!(pess.lock_round_cnt, 8);
      assert!(pess.region_req_cnt >= 24);
      Ok::<(), Box<dyn error::Error>>(())
    })?;
    Ok(())
  }

  #[test]
  fn r6s5_byte_cap_splits_wide_rows_before_row_cap() -> TestResult {
    let rt = MockRuntime::new()?;
    rt.block_on(async {
      let cluster = MockCluster::new();
      let codec = cluster.codec("anydb")?;
      let meta = two_unique_meta();
      let store = TableStore::new(meta.clone(), ColId::new(1))?;
      split_fixed_three_region(&cluster, &codec, &store)?;
      let client = ProbeCountClient::new(MockTiKvClient::new(cluster, codec));
      let mut raw_txn = SqlTxn::begin(client.clone(), SqlTxnCfg::new()).await?;
      raw_txn.set_write_xid(FIRST_NORMAL_TXID)?;
      let txn = Rc::new(Mutex::new(raw_txn));
      let wide_payload = "x".repeat(64 * 1024);
      let row_li: Vec<DataRow> = (1_i64..=16)
        .map(|id| vec![int(id), text(&format!("{id:04}-{wide_payload}")), int(id)])
        .collect();
      let input = Box::new(PhysExec::Values(ValuesExec::new(
        vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
        row_li,
      )));
      let mut exec = InsertExec::new(store, Rc::clone(&txn), input, three_col_cfg())?;
      let mut host = BaseHost::<ProbeCountClient>::new(meta);
      let mut ctx =
        ExecContext::<PgDialect, NoSysView, ProbeCountClient>::new_in(TimeoutBudget::empty());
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
      txn.lock().await.commit().await?;
      Ok::<(), Box<dyn error::Error>>(())
    })?;
    Ok(())
  }

  #[test]
  fn r6s5_batch_order_self_duplicate_and_cross_batch_duplicate() -> TestResult {
    let rt = MockRuntime::new()?;
    rt.block_on(async {
      // Head conflict (row 0), tail conflict (row 127), and cross-batch conflict (row 130).
      for conflict_idx in [0_usize, 127, 130] {
        let cluster = MockCluster::new();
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

        let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
        let input = Box::new(PhysExec::Values(ValuesExec::new(
          vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
          narrow_row_li(200, 1),
        )));
        let mut exec = InsertExec::new(
          TableStore::new(meta.clone(), ColId::new(1))?,
          Rc::clone(&txn),
          input,
          three_col_cfg(),
        )?;
        let mut host = BaseHost::new(meta);
        let mut ctx =
          ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty());
        let err = exec
          .next_chunk_with_host(&mut ctx, &mut host)
          .await
          .expect_err("must hit 23505 at conflict_idx");
        assert_eq!(err.sqlstate(), "23505");
        assert_eq!(exec.inserted_cnt(), conflict_idx);
        let mut guard = txn.lock().await;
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

      // Intra-batch self-duplicate and cross-batch duplicate on PK and secondary unique index.
      for (dup_a, dup_b, same_pk) in [(0_usize, 127_usize, false), (5, 130, true)] {
        let cluster = MockCluster::new();
        let meta = two_unique_meta();
        let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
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
          Rc::clone(&txn),
          input,
          three_col_cfg(),
        )?;
        let mut host = BaseHost::new(meta);
        let mut ctx =
          ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty());
        let err = exec
          .next_chunk_with_host(&mut ctx, &mut host)
          .await
          .expect_err("self/cross-batch duplicate must fail");
        assert_eq!(err.sqlstate(), "23505");
        assert_eq!(exec.inserted_cnt(), dup_b);
      }
      Ok::<(), Box<dyn error::Error>>(())
    })?;
    Ok(())
  }
}
