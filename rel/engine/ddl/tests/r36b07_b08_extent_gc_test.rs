//! Regression tests for `r36b07` (separate keyspace `TRUNCATE` reads engine
//! catalog plane instead of `sys_backend`) and `r36b08` (`GcPrefix::SqlExtent`
//! non-grid extents and `GcPrefix::Sql` secondary index sub-ranges).

use core::error;
use std::time::Instant;

use anydb_autoid::{AutoIdCfg, KvAutoIdStore, SysIdAllocator};
use anydb_base::{
  ColId, DatabaseId, IndexId, NodeId, OrgId, PhysExtent, RoleId, SchemaId, TableId, TierPolicy,
  TimeoutBudget,
};
use anydb_catalog::{
  Catalog, CatalogMutation, ColumnMeta, DatabaseMeta, FIRST_USER_OID, FIRST_USER_PHYS_TABLE_ID,
  GcLease, IndexMeta, ReplicaIdentity, TableMeta, advisory_owner_raw, commit_mutation_li, db_key,
  gc_lease_key, schema_key,
};
use anydb_cdc::hlc_to_tso;
use anydb_ddl::{
  DEFAULT_DDL_SHARD_CNT, DdlExecutor, Error as DdlError, GC_LIFE_TIME_MS, GcAdvance, GcBound,
  GcDrain, GcLeaseStamp, GcQueue, GcRoute, GcTask, SafePointPlane, SafePointSet, validate_range,
};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_spi_type::{EngineId, KeyspaceSlot, SqlType, TypeErr};
use anydb_store::index_range;
use hio::MockRuntime;
use hio_sync::AbortSource;
use hipstr::LocalHipStr;
use hlc_clock::HlcTs;

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

const ORG_ID: OrgId = OrgId::new(1);
const DB_ID: DatabaseId = DatabaseId::new(2);
const SCHEMA_ID: SchemaId = SchemaId::new(3);
const BASE_CLOCK_MS: u64 = 1_000_000;

fn user_table(table_id: u64, phys_table_id: i64) -> TableMeta {
  TableMeta {
    org_id: ORG_ID,
    db_id: DB_ID,
    schema_id: SCHEMA_ID,
    table_id: TableId::new(table_id),
    name: LocalHipStr::from(format!("t_{table_id}")),
    pg_oid: FIRST_USER_OID + table_id as u32,
    phys_table_id,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![ColumnMeta::new(ColId::new(1), "id", SqlType::Int8)],
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: vec![IndexMeta::new(
      IndexId::new(7),
      "idx_id",
      FIRST_USER_OID + 100 + table_id as u32,
      vec![ColId::new(1)],
    )],
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

async fn tso_at(store: &ScopedMemKvStore, offset_ms: u64) -> TestResult<u64> {
  let txn = store.begin(None).await?;
  let ts = txn.start_ts();
  let _ = txn.rollback().await;
  let shifted = HlcTs::new(ts.physical_ms.saturating_add(offset_ms), ts.logical);
  Ok(hlc_to_tso(shifted)?.get())
}

async fn install_lease(
  client: &ScopedMemKvStore,
  budget: TimeoutBudget,
) -> Result<GcLeaseStamp, Box<dyn error::Error>> {
  let node_id = NodeId::new(1).ok_or("invalid node id")?;
  let owner = advisory_owner_raw(node_id, 0);
  let keyspace_id = client.codec().id().get();
  let key = gc_lease_key(keyspace_id);
  let lease = GcLease {
    owner_id: owner,
    lease_epoch: 1,
    expire_ts_ms: u64::MAX,
  };
  commit_mutation_li(
    client,
    vec![CatalogMutation::put(&key, &lease.encode())],
    budget,
  )
  .await?;
  Ok(GcLeaseStamp {
    keyspace_id,
    owner_id: owner.get(),
    lease_epoch: lease.lease_epoch,
  })
}

#[test]
fn r36b07_truncate_uses_engine_backend_not_sys_backend_on_split_keyspaces() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let sys_codec = cluster.codec("anydb")?;
    let data_codec = cluster.register_keyspace("anydb_pg")?;
    let sys_client = cluster.scoped(sys_codec.clone());
    let data_client = cluster.scoped(data_codec.clone());
    let budget = TimeoutBudget::empty();

    let data_catalog = Catalog::new(data_client.clone())?;
    let mut db_meta = DatabaseMeta {
      pg_oid: 16_384,
      db_id: DB_ID,
      owner_role_id: RoleId::new(1),
      name: LocalHipStr::from("split_db"),
      datlocale: LocalHipStr::from("C"),
      datlocprovider: 'c',
      encoding: 6,
      collate: LocalHipStr::from("C"),
      ctype: LocalHipStr::from("C"),
      ..DatabaseMeta::default()
    };
    assert!(db_meta.append_phys_extent(PhysExtent::new(
      FIRST_USER_PHYS_TABLE_ID,
      FIRST_USER_PHYS_TABLE_ID + 64,
    )?));
    let first_phys = db_meta.take_phys_table_id().ok_or("missing phys id")?;
    // Database descriptor lives only in the engine keyspace (`anydb_pg`).
    data_catalog
      .register_database(ORG_ID, &db_meta, None, budget)
      .await?;
    data_catalog
      .put_raw(
        &schema_key(ORG_ID.get(), DB_ID.get(), SCHEMA_ID.get()),
        b"s",
        budget,
      )
      .await?;
    let sys_catalog = Catalog::new(sys_client.clone())?;
    assert!(
      sys_catalog
        .get_raw(&db_key(ORG_ID.get(), DB_ID.get()), budget)
        .await?
        .is_none()
    );

    let meta = user_table(10, first_phys);
    let executor = DdlExecutor::new(data_client.clone(), DEFAULT_DDL_SHARD_CNT, 1)?
      .with_keyspace(data_codec)
      .with_sys_backend(sys_client.clone())?
      .with_sys_keyspace(sys_codec)
      .with_keyspace_slot(KeyspaceSlot::Engine(EngineId::PG));
    executor.create_table(&meta, budget).await?;
    let outcome = executor.truncate_table(&meta, budget).await?;
    assert_ne!(outcome.new_phys_table_id, Some(meta.phys_table_id));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn r36b08_drop_index_subrange_and_offset_phys_extents_drain_cleanly() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let codec = cluster.codec("anydb")?;
    let client = cluster.scoped(codec.clone());
    let safe_points = SafePointSet::new();
    safe_points.register(codec.id().get());
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new();

    // Verify 19-byte secondary index range `t{phys}_i{idx}` passes `validate_task`
    // and drains without being quarantined.
    let phys_id = FIRST_USER_PHYS_TABLE_ID + 5;
    let idx_range = index_range(phys_id, 7).to_kv_bounds();
    let mut idx_task = GcTask::new(100, ORG_ID.get(), 1, phys_id, vec![idx_range]);
    idx_task.drop_ts = tso_at(&client, BASE_CLOCK_MS).await?;
    idx_task.stamp_keyspace(&codec, KeyspaceSlot::Sys);
    let queue = GcQueue::new();
    queue.persist(&codec, &client, &idx_task, budget).await?;

    // Verify concurrent / alternating `next_phys_extent` calls produce legal
    // extents even when offset from any fixed modulo grid, and `enqueue_phys_extent_li`
    // queues `GcPrefix::SqlExtent` tasks that pass `validate_range`,
    // `KeyspaceCodec::validate_physical_range`, and `drain`.
    let alloc_a = SysIdAllocator::new(KvAutoIdStore::new(client.clone()), AutoIdCfg::default())?;
    let alloc_b = SysIdAllocator::new(KvAutoIdStore::new(client.clone()), AutoIdCfg::default())?;
    let ext1 = alloc_a.next_phys_extent(0, budget).await?;
    let ext2 = alloc_b.next_phys_extent(0, budget).await?;
    let ext3 = alloc_a.next_phys_extent(0, budget).await?;
    assert_eq!(ext1.len(), 64);
    assert_eq!(ext2.len(), 256);
    assert_eq!(ext3.len(), 1_024);

    // Explicitly verify a non-grid-aligned extent of valid size 256 passes both
    // `validate_range` and `validate_physical_range`.
    let shifted = PhysExtent::new(
      FIRST_USER_PHYS_TABLE_ID + 13,
      FIRST_USER_PHYS_TABLE_ID + 13 + 256,
    )?;
    let (s, e) = anydb_ddl::extent_range(shifted.start_phys_id, shifted.end_phys_id);
    validate_range(&s, &e, FIRST_USER_PHYS_TABLE_ID)?;
    let (ps, pe) = codec.pack_range(&s, &e);
    codec.validate_physical_range(&ps, &pe)?;

    // Invalid extent lengths and out-of-keyspace bounds must still be rejected.
    let (bad_s, bad_e) =
      anydb_ddl::extent_range(FIRST_USER_PHYS_TABLE_ID, FIRST_USER_PHYS_TABLE_ID + 100);
    assert!(matches!(
      validate_range(&bad_s, &bad_e, FIRST_USER_PHYS_TABLE_ID),
      Err(DdlError::UnsafeRange(_))
    ));
    let (bad_ps, bad_pe) = codec.pack_range(&bad_s, &bad_e);
    assert!(matches!(
      codec.validate_physical_range(codec.end_key(), &bad_pe),
      Err(TypeErr::InvalidValue(_))
    ));
    assert!(matches!(
      codec.validate_physical_range(&bad_ps, &bad_ps),
      Err(TypeErr::InvalidValue(_))
    ));

    let mut executor = DdlExecutor::new(client.clone(), DEFAULT_DDL_SHARD_CNT, 1)?;
    let queued = executor
      .enqueue_phys_extent_li(ORG_ID, &[ext1, ext2, ext3, shifted], budget)
      .await?;
    assert_eq!(queued.len(), 4);

    let stamp = install_lease(&client, budget).await?;
    let now_ts = tso_at(&client, BASE_CLOCK_MS + GC_LIFE_TIME_MS + 5_000).await?;
    let adv = GcAdvance {
      stamp,
      candidate: now_ts,
      ttl: 600,
    };
    let target = adv.safe_point(now_ts, None);
    let now = Instant::now();
    let txn_safe_point = safe_points.advance_txn_safe_point(codec.id().get(), target, now)?;
    let gc_safe_point = safe_points.advance_gc_safe_point(codec.id().get(), txn_safe_point, now)?;
    let bound = GcBound {
      txn_safe_point,
      gc_safe_point,
    };
    let gc = executor.gc_mut();
    let drained = gc
      .drain_routed(
        GcRoute {
          target_li: &[],
          safe_point: &safe_points,
        },
        &codec,
        &client,
        bound,
        GcDrain {
          stamp,
          budget,
          abort: &abort.token(),
        },
      )
      .await?;
    assert!(drained >= 4);
    assert!(
      gc.pending_li(&client, budget).await?.is_empty(),
      "neither DROP INDEX nor non-grid extent tasks may enter quarantine"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
