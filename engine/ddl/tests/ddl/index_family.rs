//! Index-family dispatch: HNSW, GIN and definition fencing.
use std::{
  thread,
  time::{Duration, Instant},
};

use anydb_autoid::{AutoIdCfg, BoundedAutoIdCache, TiKvAutoIdStore};
use anydb_base::{
  ColId, DatabaseId, IndexId, OrgId, OwnedDatum, SqlType, TimeoutBudget, TimeoutKind,
  tso_physical_ms,
};
use anydb_catalog::{ColumnMeta, FIRST_USER_OID, IndexKind, IndexMeta, IndexState};
use anydb_ddl::{
  DEFAULT_DDL_SHARD_CNT, DdlCall, DdlExecutor, DdlJobState, Error as DdlError, GinBackfillHost,
  GinPage, IndexBuildReq, Result as DdlResult, table_lock_key,
};
use anydb_fts::{GinConfig, GinDocAlloc, GinDocKey, GinWriteKey, ShardedGin, TiKvGinStore};
use anydb_fts_core::TsQuery;
use anydb_index::{Handle, KvHnsw, KvHnswIndex, VectorMetric};
use anydb_kv::{GetReq, KvClient, ReadMode};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_store::{RowKeyAad, SqlTxn, TableStore};
use hio::MockRuntime;
use hio_sync::AbortToken;

use super::common::{
  DB_ID, RecordingPd, SCHEMA_ID, TestResult, abort_token, backend, begin, call, pd_req, row_a,
  row_n, seed_parent, table_meta,
};

/// Test-only GIN host that accumulates one build in the caller's transaction.
///
/// The production executor no longer exports a buffered host: a real build uses
/// the PG engine host, which commits every page. This fixture keeps the
/// single-transaction shape only to assert the built postings in one snapshot.
struct TxnGinHost<'a, A: GinDocAlloc, B: KvClient> {
  gin: ShardedGin,
  store: TiKvGinStore<'a, B>,
  alloc: &'a A,
  org_id: u64,
  db_id: u64,
  col_id: ColId,
}

impl<'a, A: GinDocAlloc, B: KvClient> TxnGinHost<'a, A, B> {
  fn new(
    gin: ShardedGin,
    txn: &'a mut SqlTxn<B>,
    alloc: &'a A,
    org_id: u64,
    db_id: u64,
    col_id: ColId,
  ) -> Self {
    Self {
      gin,
      store: TiKvGinStore::new(txn),
      alloc,
      org_id,
      db_id,
      col_id,
    }
  }
}

impl<A: GinDocAlloc, B: KvClient> GinBackfillHost for TxnGinHost<'_, A, B> {
  async fn apply_page(
    &mut self,
    page: GinPage<'_>,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> DdlResult<usize> {
    if abort.is_aborted() {
      return Err(DdlError::Timeout(TimeoutKind::Statement));
    }
    let write = GinWriteKey::new(
      GinDocKey::new(OrgId::new(self.org_id), DatabaseId::new(self.db_id)),
      tso_physical_ms(self.store.txn().start_ts()),
      budget,
    );
    let mut applied = 0;
    for (key, value) in page.row_li {
      let handle = page.store.decode_row_handle(key)?;
      let value_li = page.store.decode_projected(
        value,
        &[self.col_id],
        RowKeyAad::new(self.store.txn().keyspace_id(), key),
      )?;
      if let Some(OwnedDatum::Text(text)) = value_li.first() {
        self
          .gin
          .insert_text(&mut self.store, self.alloc, write, &handle, text.as_str())
          .await?;
      }
      applied += 1;
    }
    Ok(applied)
  }
}

#[test]
fn index_definition_mismatch_rejects_a_different_family() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let pd = RecordingPd::new(&cluster);
    seed_parent(&cluster, 1).await?;
    let index_id = IndexId::new(31);
    let mut existing = IndexMeta::new(
      index_id,
      "idx_family",
      FIRST_USER_OID + 61,
      vec![ColId::new(2)],
    );
    existing.state = IndexState::WriteReorg;
    let mut meta = table_meta(1, 31, 31744, None);
    meta.index_li.push(existing);
    let abort = abort_token();
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let requested = IndexMeta::new(
      index_id,
      "idx_family",
      FIRST_USER_OID + 61,
      vec![ColId::new(2)],
    )
    .with_kind(IndexKind::Hnsw { raw: Vec::new() });
    let err = executor
      .create_index(
        &meta,
        requested,
        ColId::new(1),
        8,
        pd_req(&pd, call(&abort)),
      )
      .await
      .expect_err("a family change must not resume the B-tree build");
    assert!(matches!(err, DdlError::InvalidTable(_)));
    Ok(())
  })
}

#[test]
fn hnsw_build_writes_vector_rows_and_no_btree_keys() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let pd = RecordingPd::new(&cluster);
    seed_parent(&cluster, 1).await?;
    let mut meta = table_meta(1, 32, 32768, None);
    meta
      .column_li
      .push(ColumnMeta::new(ColId::new(3), "embedding", SqlType::Vector));
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut writer = begin(&cluster).await?;
    for handle in 1..=2_i64 {
      store.insert(
        &mut writer,
        &Handle::Int(handle),
        &[
          (ColId::new(1), OwnedDatum::Int8(handle)),
          (ColId::new(2), OwnedDatum::Text("row".into())),
          (ColId::new(3), OwnedDatum::Vector(vec![handle as f32, 0.0])),
        ],
      )?;
    }
    writer.commit().await?;
    let abort = abort_token();
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let index_id = IndexId::new(32);
    let index = IndexMeta::new(
      index_id,
      "idx_embedding",
      FIRST_USER_OID + 62,
      vec![ColId::new(3)],
    )
    .with_kind(IndexKind::Hnsw { raw: Vec::new() });
    let report = executor
      .create_index(&meta, index, ColId::new(1), 8, pd_req(&pd, call(&abort)))
      .await?;
    assert_eq!(report.backfilled_n, 2);
    assert_eq!(
      report.meta.index(index_id).map(|index| index.state),
      Some(IndexState::Public)
    );

    let read_store = TableStore::new(report.meta.clone(), ColId::new(1))?;
    let index_meta = report
      .meta
      .index(index_id)
      .ok_or("index is missing")?
      .clone();
    let index_start = read_store
      .index_range(&index_meta)?
      .begin
      .as_key()
      .map(<[u8]>::to_vec)
      .ok_or("missing index start")?;
    let mut reader = begin(&cluster).await?;
    let pair_li = read_store
      .scan_index(&mut reader, &index_meta, (None, None), 100, false)
      .await?;
    reader.rollback().await?;
    assert!(!pair_li.is_empty(), "the vector index wrote graph rows");
    for (key, _) in &pair_li {
      let tag = key
        .get(index_start.len())
        .copied()
        .ok_or("index row has no family tag")?;
      assert!(
        matches!(tag, b'a' | b'v' | b'm' | b'd' | b'q' | b's' | b'h' | b'r'),
        "unexpected B-tree key tag {tag}"
      );
    }

    let spec = KvHnsw {
      phys_table_id: report.meta.phys_table_id,
      index_id,
      scope_id: report.meta.scope_id,
    };
    let vector_index = KvHnswIndex::new(backend(&cluster)?, spec, VectorMetric::L2, 16)?;
    let found = vector_index
      .search(&[0.0, 0.0], 1, 8, TimeoutBudget::empty())
      .await?;
    assert_eq!(found.first().map(|item| item.0), Some(1));
    // The build binds every row handle, so a later DML write of the same row
    // resolves the identical node through the persisted mapping.
    for handle in 1..=2_i64 {
      assert_eq!(
        vector_index
          .node_of_handle(&Handle::Int(handle), TimeoutBudget::empty())
          .await?,
        Some(handle as u64)
      );
    }
    Ok(())
  })
}

#[test]
fn hnsw_build_skips_null_vectors() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let pd = RecordingPd::new(&cluster);
    seed_parent(&cluster, 1).await?;
    let mut meta = table_meta(1, 34, 34816, None);
    meta
      .column_li
      .push(ColumnMeta::new(ColId::new(3), "embedding", SqlType::Vector));
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut writer = begin(&cluster).await?;
    for (offset, vector) in [Some(vec![1.0, 0.0]), None, Some(vec![3.0, 0.0])]
      .into_iter()
      .enumerate()
    {
      let handle = offset as i64 + 1;
      store.insert(
        &mut writer,
        &Handle::Int(handle),
        &[
          (ColId::new(1), OwnedDatum::Int8(handle)),
          (ColId::new(2), OwnedDatum::Text("row".into())),
          (
            ColId::new(3),
            vector.map_or(OwnedDatum::Null, OwnedDatum::Vector),
          ),
        ],
      )?;
    }
    writer.commit().await?;
    let abort = abort_token();
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let index_id = IndexId::new(34);
    let index = IndexMeta::new(
      index_id,
      "idx_embedding",
      FIRST_USER_OID + 64,
      vec![ColId::new(3)],
    )
    .with_kind(IndexKind::Hnsw { raw: Vec::new() });
    let report = executor
      .create_index(&meta, index, ColId::new(1), 8, pd_req(&pd, call(&abort)))
      .await?;
    assert_eq!(
      report.backfilled_n, 3,
      "NULL rows are skipped but still advance the scan"
    );
    assert_eq!(
      report.meta.index(index_id).map(|index| index.state),
      Some(IndexState::Public)
    );

    let spec = KvHnsw {
      phys_table_id: report.meta.phys_table_id,
      index_id,
      scope_id: report.meta.scope_id,
    };
    let vector_index = KvHnswIndex::new(backend(&cluster)?, spec, VectorMetric::L2, 16)?;
    let found = vector_index
      .search(&[0.0, 0.0], 2, 8, TimeoutBudget::empty())
      .await?;
    let node_li: Vec<u64> = found.into_iter().map(|item| item.0).collect();
    assert_eq!(
      node_li.len(),
      2,
      "only the non-NULL vectors entered the graph"
    );
    assert!(node_li.contains(&1) && node_li.contains(&3));
    assert!(!node_li.contains(&2), "a NULL vector has no graph node");
    Ok(())
  })
}

#[test]
fn gin_build_without_a_host_is_rejected_without_btree_keys() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let pd = RecordingPd::new(&cluster);
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 33, 33792, None);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut writer = begin(&cluster).await?;
    store.insert(&mut writer, &Handle::Int(1), &row_a())?;
    store.insert(&mut writer, &Handle::Int(2), &row_n(2, "beta"))?;
    writer.commit().await?;
    let abort = abort_token();
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let index_id = IndexId::new(33);
    let index = IndexMeta::new(
      index_id,
      "idx_gin",
      FIRST_USER_OID + 63,
      vec![ColId::new(2)],
    )
    .with_kind(IndexKind::Gin { raw: Vec::new() });
    let err = executor
      .create_index(
        &meta,
        index.clone(),
        ColId::new(1),
        8,
        pd_req(&pd, call(&abort)),
      )
      .await
      .expect_err("GIN needs a text-search host");
    assert!(matches!(err, DdlError::Unsupported(_)));

    let read_store = TableStore::new(meta, ColId::new(1))?;
    let mut reader = begin(&cluster).await?;
    let pair_li = read_store
      .scan_index(&mut reader, &index, (None, None), 100, false)
      .await?;
    reader.rollback().await?;
    assert!(
      pair_li.is_empty(),
      "a rejected GIN build must not write B-tree keys"
    );
    Ok(())
  })
}

#[test]
fn gin_build_with_sharded_host_indexes_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let pd = RecordingPd::new(&cluster);
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 35, 35840, None);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut writer = begin(&cluster).await?;
    store.insert(&mut writer, &Handle::Int(1), &row_a())?;
    store.insert(&mut writer, &Handle::Int(2), &row_n(2, "beta"))?;
    writer.commit().await?;
    let abort = abort_token();
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let index_id = IndexId::new(35);
    let index = IndexMeta::new(
      index_id,
      "idx_gin_host",
      FIRST_USER_OID + 65,
      vec![ColId::new(2)],
    )
    .with_kind(IndexKind::Gin { raw: Vec::new() });
    let alloc = BoundedAutoIdCache::new(
      TiKvAutoIdStore::new(MockTiKvClient::new(
        cluster.clone(),
        cluster.codec("anydb")?,
      )),
      AutoIdCfg::default(),
    )
    .map_err(|err| err.to_string())?;
    let gin = ShardedGin::new(GinConfig::new(meta.phys_table_id, index_id, meta.scope_id))
      .map_err(|err| err.to_string())?;
    let mut txn = begin(&cluster).await?;
    let mut host = TxnGinHost::new(
      gin,
      &mut txn,
      &alloc,
      meta.org_id.get(),
      meta.db_id.get(),
      ColId::new(2),
    );
    let report = executor
      .create_index_with_gin(
        &meta,
        index,
        ColId::new(1),
        8,
        pd_req(
          &pd,
          IndexBuildReq {
            call: call(&abort),
            gin: &mut host,
          },
        ),
      )
      .await?;
    assert_eq!(report.backfilled_n, 2);
    txn.commit().await?;

    let query_gin = ShardedGin::new(GinConfig::new(meta.phys_table_id, index_id, meta.scope_id))
      .map_err(|err| err.to_string())?;
    let mut reader = begin(&cluster).await?;
    let mut gin_store = TiKvGinStore::new(&mut reader);
    let found = query_gin
      .search_handle_li(
        &mut gin_store,
        &TsQuery::lexeme("alpha"),
        TimeoutBudget::empty(),
      )
      .await
      .map_err(|err| err.to_string())?;
    reader.rollback().await?;
    assert!(found.contains(&Handle::Int(1)));
    Ok(())
  })
}

/// Host that outlives the statement budget and then fails the build.
struct SlowFailGin;

impl GinBackfillHost for SlowFailGin {
  async fn apply_page(
    &mut self,
    _page: GinPage<'_>,
    _budget: TimeoutBudget,
    _abort: &AbortToken,
  ) -> DdlResult<usize> {
    thread::sleep(Duration::from_millis(60));
    Err(DdlError::Host("slow host failure"))
  }
}

#[test]
fn a_timed_out_build_still_rolls_back_on_a_fresh_cleanup_budget() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let pd = RecordingPd::new(&cluster);
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 36, 36_864, None);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut writer = begin(&cluster).await?;
    store.insert(&mut writer, &Handle::Int(1), &row_a())?;
    writer.commit().await?;
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let index = IndexMeta::new(
      IndexId::new(36),
      "idx_gin_cleanup",
      FIRST_USER_OID + 66,
      vec![ColId::new(2)],
    )
    .with_kind(IndexKind::Gin { raw: Vec::new() });
    let abort = abort_token();
    // The statement expires while the host is still writing.
    let budget = TimeoutBudget::new(Some(Instant::now() + Duration::from_millis(50)), None, None);
    let err = executor
      .create_index_with_gin(
        &meta,
        index,
        ColId::new(1),
        8,
        pd_req(
          &pd,
          IndexBuildReq {
            call: DdlCall {
              budget,
              abort: &abort,
            },
            gin: &mut SlowFailGin,
          },
        ),
      )
      .await
      .err()
      .ok_or("the failing build must report its own error")?;
    assert!(matches!(err, DdlError::Host(_)));
    // The rollback and the archive ran on the internal cleanup budget, so the
    // half-built index is gone and the job is terminal.
    let loaded = anydb_ddl::load_table(
      &backend(&cluster)?,
      1,
      DB_ID,
      SCHEMA_ID,
      36,
      TimeoutBudget::empty(),
    )
    .await?
    .ok_or("missing table")?;
    assert!(loaded.index(IndexId::new(36)).is_none());
    let history = executor
      .queue()
      .history(executor.queue().shard_of(1), TimeoutBudget::empty())
      .await?;
    assert!(
      history.iter().any(|job| job.state == DdlJobState::Failed),
      "the failed job must be archived"
    );
    // The release ran on a fresh cleanup budget after the statement expired, so
    // the lock row is gone instead of waiting for its TTL.
    let kv = backend(&cluster)?;
    let ts = kv.tso().await?;
    let lock = kv
      .get(GetReq {
        key_li: vec![table_lock_key(1, DB_ID, 36)],
        ts,
        mode: ReadMode::Leader,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      })
      .await?
      .into_iter()
      .next()
      .flatten();
    assert!(
      lock.is_none(),
      "the timed-out build must delete its table lock"
    );
    Ok(())
  })
}
