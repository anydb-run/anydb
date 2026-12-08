//! Index-family dispatch: HNSW, GIN and definition fencing.

mod common;

use std::rc::Rc;

use anydb_autoid::{AutoIdCfg, BoundedAutoIdCache, TiKvAutoIdStore};
use anydb_base::{ColId, IndexId, OwnedDatum, SqlType, TimeoutBudget};
use anydb_catalog::{ColumnMeta, FIRST_USER_OID, IndexKind, IndexMeta, IndexState};
use anydb_ddl::{
  DEFAULT_DDL_SHARD_CNT, DdlCall, DdlExecutor, Error as DdlError, IndexBuildReq, ShardedGinHost,
};
use anydb_fts::{GinConfig, ShardedGin, TiKvGinStore};
use anydb_fts_core::TsQuery;
use anydb_index::{Handle, KvHnsw, KvHnswIndex, VectorMetric};
use anydb_kv::{MockCluster, MockTiKvClient};
use anydb_store::TableStore;
use common::{TestResult, abort_token, backend, begin, row_a, row_n, seed_parent, table_meta};
use hio::MockRuntime;
use hio_sync::AbortToken;

fn call(abort: &AbortToken) -> DdlCall<'_> {
  DdlCall {
    budget: TimeoutBudget::empty(),
    abort,
  }
}

#[test]
fn index_definition_mismatch_rejects_a_different_family() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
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
      .create_index(&meta, requested, ColId::new(1), 8, call(&abort))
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
      .create_index(&meta, index, ColId::new(1), 8, call(&abort))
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
        matches!(tag, b'a' | b'v' | b'm' | b'd' | b'q' | b's'),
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
    Ok(())
  })
}

#[test]
fn hnsw_build_skips_null_vectors() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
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
      .create_index(&meta, index, ColId::new(1), 8, call(&abort))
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
      .create_index(&meta, index.clone(), ColId::new(1), 8, call(&abort))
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
      TiKvAutoIdStore::new(Rc::new(MockTiKvClient::new(
        cluster.clone(),
        cluster.codec("anydb")?,
      ))),
      AutoIdCfg::default(),
    )
    .map_err(|err| err.to_string())?;
    let gin = ShardedGin::new(GinConfig::new(meta.phys_table_id, index_id, meta.scope_id))
      .map_err(|err| err.to_string())?;
    let mut txn = begin(&cluster).await?;
    let mut host = ShardedGinHost::new(
      gin,
      &mut txn,
      &alloc,
      meta.tenant_id.get(),
      meta.db_id.get(),
      ColId::new(2),
    );
    let report = executor
      .create_index_with_gin(
        &meta,
        index,
        ColId::new(1),
        8,
        IndexBuildReq {
          call: call(&abort),
          gin: &mut host,
        },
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
