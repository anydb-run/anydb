//! Regression tests for R14 static/R03 table `SERIALIZABLE` predicate SSI tracking.

use std::error::Error;

use anydb_base::{
  ColId as BaseColId, DatabaseId as BaseDatabaseId, OrgId as BaseOrgId,
  OwnedDatum as BaseOwnedDatum, RoleId as BaseRoleId, SchemaId as BaseSchemaId,
  TableId as BaseTableId, TierPolicy,
};
use anydb_catalog::{
  ColumnMeta as CatalogColumnMeta, FIRST_NORMAL_TXID, FIRST_USER_OID, ReplicaIdentity,
  TableMeta as CatalogTableMeta,
};
use anydb_index::Handle as BaseHandle;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_rel::{
  ColumnMeta, Handle, HandleLayout, IndexMeta, PutMode, RelTable, RowBytes, RowKeyAad, ShardKey,
  TableKind, TableMeta, encode_spi_row_with_aad, non_unique_key_prefix, static_row_aad_key,
  table_prefix, try_encode_spi_key_col,
};
use anydb_spi_type::{
  ColId, DatabaseId, Datum, IndexId, KeyspaceId, OrgId, OwnedDatum, SchemaId, SchemaVer, SqlType,
  TableId,
};
use anydb_store::{
  Error as StoreError, IsolationLevel, KvRelTable, SSI_TAG, ScanScope, SqlTxn, SqlTxnCfg,
  SsiRelScanReq, TableStore, rel_table_range,
};
use hio::MockRuntime;
use ordkey::prefix_end;

type TestResult = Result<(), Box<dyn Error>>;

const COLOC_TABLE_ID: TableId = TableId::new(15);
const GLOBAL_TABLE_ID: TableId = TableId::new(1);
const IDX_NAME: IndexId = IndexId::new(1);

fn coloc_static_meta() -> TableMeta {
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(0),
    schema_id: SchemaId::new(0),
    table_id: COLOC_TABLE_ID,
    name: "grant".into(),
    kind: TableKind::Static,
    version: SchemaVer::new(1),
    handle: HandleLayout::IntPk(ColId::new(2)),
    shard_by: vec![ColId::new(1)],
    column_li: vec![
      ColumnMeta::new(ColId::new(1), "tenant_id", SqlType::Uint8),
      ColumnMeta::new(ColId::new(2), "id", SqlType::Int8),
      ColumnMeta::new(ColId::new(3), "name", SqlType::Text),
    ],
    index_li: vec![IndexMeta::new(IDX_NAME, "idx_name", vec![ColId::new(3)])],
    partition: None,
    rls: false,
    force_rls: false,
  }
}

fn global_static_meta() -> TableMeta {
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(0),
    schema_id: SchemaId::new(0),
    table_id: GLOBAL_TABLE_ID,
    name: "tenant".into(),
    kind: TableKind::Static,
    version: SchemaVer::new(1),
    handle: HandleLayout::IntPk(ColId::new(1)),
    shard_by: Vec::new(),
    column_li: vec![
      ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "name", SqlType::Text),
    ],
    index_li: Vec::new(),
    partition: None,
    rls: false,
    force_rls: false,
  }
}

fn user_table_meta() -> CatalogTableMeta {
  CatalogTableMeta {
    org_id: BaseOrgId::new(1),
    db_id: BaseDatabaseId::new(2),
    schema_id: BaseSchemaId::new(3),
    table_id: BaseTableId::new(4),
    name: "u".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: 4096,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![
      CatalogColumnMeta::new(BaseColId::new(1), "id", SqlType::Int8),
      CatalogColumnMeta::new(BaseColId::new(2), "name", SqlType::Text),
    ],
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: BaseRoleId::new(1),
  }
}

fn encode_static_row(
  table: TableId,
  shard: &ShardKey,
  handle: &Handle,
  col_li: &[(ColId, OwnedDatum)],
) -> Result<Vec<u8>, Box<dyn Error>> {
  let kv_key = static_row_aad_key(table, shard.as_slice(), handle.as_slice())?;
  let aad = RowKeyAad::new(KeyspaceId::default(), &kv_key);
  Ok(encode_spi_row_with_aad(col_li, aad)?)
}

fn encode_coloc_row(tenant_id: u64, id: i64, name: &str) -> Result<Vec<u8>, Box<dyn Error>> {
  let shard = ShardKey::from_u64(tenant_id);
  let handle = Handle::from_i64(id);
  encode_static_row(
    COLOC_TABLE_ID,
    &shard,
    &handle,
    &[
      (ColId::new(1), OwnedDatum::Uint8(tenant_id)),
      (ColId::new(2), OwnedDatum::Int8(id)),
      (ColId::new(3), OwnedDatum::Text(name.into())),
    ],
  )
}

fn encode_global_row(id: i64, name: &str) -> Result<Vec<u8>, Box<dyn Error>> {
  let shard = ShardKey::empty();
  let handle = Handle::from_i64(id);
  encode_static_row(
    GLOBAL_TABLE_ID,
    &shard,
    &handle,
    &[
      (ColId::new(1), OwnedDatum::Int8(id)),
      (ColId::new(2), OwnedDatum::Text(name.into())),
    ],
  )
}

async fn begin_scoped(
  store: &ScopedMemKvStore,
  isolation: IsolationLevel,
) -> Result<SqlTxn<ScopedMemKvStore>, Box<dyn Error>> {
  let cfg = SqlTxnCfg::new()
    .optimistic()
    .with_isolation(isolation)
    .with_keyspace_id(store.codec().id());
  let mut txn = SqlTxn::begin(store.clone(), cfg).await?;
  txn.set_write_xid(FIRST_NORMAL_TXID)?;
  Ok(txn)
}

#[test]
fn colocated_static_table_scan_sql_detects_phantoms_and_isolates_shards() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = cluster.scoped_by_name("sys")?;
    let mut table = KvRelTable::new(coloc_static_meta());
    let shard_1 = ShardKey::from_u64(1);
    let shard_2 = ShardKey::from_u64(2);

    // 1. ScanScope::Table still rejects table IDs < 4096.
    let mut check_txn = begin_scoped(&store, IsolationLevel::Serializable).await?;
    let err = check_txn
      .scan_in_scope(
        ScanScope::Table {
          phys_table_id: 15_i64,
        },
        (b"t", b"u"),
        16,
        false,
      )
      .await
      .expect_err("ScanScope::Table must keep rejecting < 4096");
    assert!(matches!(err, StoreError::Unsupported(_)));
    check_txn.rollback().await?;

    // 2. Bounds escaping the target (colocated, shard, table) are rejected.
    let mut escape_txn = begin_scoped(&store, IsolationLevel::Serializable).await?;
    let other_range = table.row_range(&shard_2)?;
    let err = escape_txn
      .scan_rel_scoped(SsiRelScanReq {
        colocated: true,
        shard: shard_1.as_slice(),
        table_id: COLOC_TABLE_ID,
        range: (&other_range.start, &other_range.end),
        limit: 16,
        reverse: false,
      })
      .await
      .expect_err("scan_rel_scoped must reject foreign shard bounds");
    assert!(matches!(err, StoreError::Unsupported(_)));
    escape_txn.rollback().await?;

    // 3. Internal SqlTxn::scan stays untracked and never raises false SSI conflicts.
    let range_1 = table.row_range(&shard_1)?;
    let mut internal_reader = begin_scoped(&store, IsolationLevel::Serializable).await?;
    assert!(
      internal_reader
        .scan(&range_1.start, &range_1.end, 16)
        .await?
        .is_empty()
    );
    assert!(internal_reader.range_epoch_li().is_empty());

    // 4. Concurrent SERIALIZABLE reader using KvRelTable::scan_sql on empty shard 1.
    let mut sql_reader = begin_scoped(&store, IsolationLevel::Serializable).await?;
    let mut cursor = Vec::new();
    assert!(
      table
        .scan_sql(&mut sql_reader, &shard_1, &mut cursor, 64)
        .await?
        .is_empty()
    );
    assert!(!sql_reader.range_epoch_li().is_empty());

    // Writing to disjoint shard 2 must not conflict with shard 1 reader.
    let mut shard2_writer = begin_scoped(&store, IsolationLevel::Serializable).await?;
    let h2 = Handle::from_i64(10);
    let r2 = encode_coloc_row(2, 10, "tenant2")?;
    table
      .put_sql(
        &mut shard2_writer,
        &shard_2,
        RowBytes::new(h2.as_slice(), &r2),
        PutMode::Insert,
      )
      .await?;
    shard2_writer.commit().await?;

    // Re-open shard 1 reader after confirming shard 2 write left it conflict-free.
    let mut shard1_disjoint_reader = begin_scoped(&store, IsolationLevel::Serializable).await?;
    cursor.clear();
    assert!(
      table
        .scan_sql(&mut shard1_disjoint_reader, &shard_1, &mut cursor, 64)
        .await?
        .is_empty()
    );
    let mut shard2_writer2 = begin_scoped(&store, IsolationLevel::Serializable).await?;
    let h2_next = Handle::from_i64(11);
    let r2_next = encode_coloc_row(2, 11, "tenant2-b")?;
    table
      .put_sql(
        &mut shard2_writer2,
        &shard_2,
        RowBytes::new(h2_next.as_slice(), &r2_next),
        PutMode::Insert,
      )
      .await?;
    shard2_writer2.commit().await?;
    shard1_disjoint_reader.commit().await?;

    // Writing into shard 1 triggers 40001 on sql_reader while internal_reader commits cleanly.
    let mut shard1_writer = begin_scoped(&store, IsolationLevel::Serializable).await?;
    let h1 = Handle::from_i64(5);
    let r1 = encode_coloc_row(1, 5, "alpha")?;
    table
      .put_sql(
        &mut shard1_writer,
        &shard_1,
        RowBytes::new(h1.as_slice(), &r1),
        PutMode::Insert,
      )
      .await?;

    // Verify epoch keys stay under `<table_prefix> || b's' || 0x00` inside the shard's range.
    let (tbl_lo, tbl_hi) = rel_table_range(true, shard_1.as_slice(), COLOC_TABLE_ID)?;
    let mut ssi_pfx = table_prefix(true, shard_1.as_slice(), COLOC_TABLE_ID)?;
    ssi_pfx.push(SSI_TAG);
    ssi_pfx.push(0x00);
    let epoch_keys: Vec<Vec<u8>> = shard1_writer
      .epoch_write_key_li()
      .map(|k| k.to_vec())
      .collect();
    assert_eq!(epoch_keys.len(), 2);
    for key in &epoch_keys {
      assert!(key.as_slice() >= tbl_lo.as_slice() && key.as_slice() < tbl_hi.as_slice());
      assert!(key.starts_with(&ssi_pfx));
    }
    shard1_writer.commit().await?;

    internal_reader.commit().await?;
    let err = sql_reader
      .commit()
      .await
      .expect_err("empty static scan must abort with 40001 on concurrent put_sql");
    assert_eq!(err.sqlstate(), "40001");
    Ok(())
  }))
}

#[test]
fn static_partial_range_and_index_scans_detect_put_and_delete_sql_40001() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = cluster.scoped_by_name("sys")?;
    let mut table = KvRelTable::new(coloc_static_meta());
    let shard = ShardKey::from_u64(7);

    let mut setup = begin_scoped(&store, IsolationLevel::Serializable).await?;
    for (id, name) in [(1_i64, "a-row"), (100_i64, "z-row")] {
      let h = Handle::from_i64(id);
      let r = encode_coloc_row(7, id, name)?;
      table
        .put_sql(
          &mut setup,
          &shard,
          RowBytes::new(h.as_slice(), &r),
          PutMode::Insert,
        )
        .await?;
    }
    setup.commit().await?;

    let prefix = table.row_range(&shard)?.start;
    let mut lo = prefix.clone();
    lo.extend_from_slice(Handle::from_i64(10).as_slice());
    let mut hi = prefix;
    hi.extend_from_slice(Handle::from_i64(20).as_slice());

    // Disjoint insert outside [10, 20) must commit cleanly.
    let mut reader_ok = begin_scoped(&store, IsolationLevel::Serializable).await?;
    assert!(
      reader_ok
        .scan_rel_scoped(SsiRelScanReq {
          colocated: true,
          shard: shard.as_slice(),
          table_id: COLOC_TABLE_ID,
          range: (&lo, &hi),
          limit: 16,
          reverse: false,
        })
        .await?
        .is_empty()
    );
    let mut writer_far = begin_scoped(&store, IsolationLevel::Serializable).await?;
    let h_far = Handle::from_i64(50);
    let r_far = encode_coloc_row(7, 50, "mid")?;
    table
      .put_sql(
        &mut writer_far,
        &shard,
        RowBytes::new(h_far.as_slice(), &r_far),
        PutMode::Insert,
      )
      .await?;
    writer_far.commit().await?;
    reader_ok.commit().await?;

    // Secondary index range scan detects concurrent delete_sql in the same index interval.
    let mut m_bytes = Vec::new();
    try_encode_spi_key_col(&[Datum::Text("m")], &mut m_bytes)?;
    let mut n_bytes = Vec::new();
    try_encode_spi_key_col(&[Datum::Text("n")], &mut n_bytes)?;
    let idx_lo = non_unique_key_prefix(
      true,
      shard.as_slice(),
      COLOC_TABLE_ID,
      IDX_NAME,
      true,
      &m_bytes,
    )?;
    let idx_hi = non_unique_key_prefix(
      true,
      shard.as_slice(),
      COLOC_TABLE_ID,
      IDX_NAME,
      true,
      &n_bytes,
    )?;

    let mut idx_reader = begin_scoped(&store, IsolationLevel::Serializable).await?;
    let idx_rows = idx_reader
      .scan_rel_scoped(SsiRelScanReq {
        colocated: true,
        shard: shard.as_slice(),
        table_id: COLOC_TABLE_ID,
        range: (&idx_lo, &idx_hi),
        limit: 16,
        reverse: false,
      })
      .await?;
    assert_eq!(idx_rows.len(), 1);

    let mut del_writer = begin_scoped(&store, IsolationLevel::Serializable).await?;
    table
      .delete_sql(&mut del_writer, &shard, h_far.as_slice())
      .await?;
    del_writer.commit().await?;

    let err = idx_reader
      .commit()
      .await
      .expect_err("index range scan must conflict on delete_sql");
    assert_eq!(err.sqlstate(), "40001");

    // Inside [10, 20) row insert must conflict on commit.
    let mut reader_hit = begin_scoped(&store, IsolationLevel::Serializable).await?;
    assert!(
      reader_hit
        .scan_rel_scoped(SsiRelScanReq {
          colocated: true,
          shard: shard.as_slice(),
          table_id: COLOC_TABLE_ID,
          range: (&lo, &hi),
          limit: 16,
          reverse: false,
        })
        .await?
        .is_empty()
    );
    let mut writer_hit = begin_scoped(&store, IsolationLevel::Serializable).await?;
    let h_in = Handle::from_i64(15);
    let r_in = encode_coloc_row(7, 15, "inside")?;
    table
      .put_sql(
        &mut writer_hit,
        &shard,
        RowBytes::new(h_in.as_slice(), &r_in),
        PutMode::Insert,
      )
      .await?;
    writer_hit.commit().await?;

    let err = reader_hit
      .commit()
      .await
      .expect_err("partial row range scan must conflict with inside put_sql");
    assert_eq!(err.sqlstate(), "40001");
    Ok(())
  }))
}

#[test]
fn non_colocated_static_table_write_skew_and_primary_scan_aborts_40001() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = cluster.scoped_by_name("sys")?;
    let mut table = KvRelTable::new(global_static_meta());
    let shard = ShardKey::empty();

    let mut t1 = begin_scoped(&store, IsolationLevel::Serializable).await?;
    let mut t2 = begin_scoped(&store, IsolationLevel::Serializable).await?;

    let mut c1 = Vec::new();
    let mut c2 = Vec::new();
    assert!(
      table
        .scan_sql(&mut t1, &shard, &mut c1, 32)
        .await?
        .is_empty()
    );
    assert!(
      table
        .scan_sql(&mut t2, &shard, &mut c2, 32)
        .await?
        .is_empty()
    );

    let h1 = Handle::from_i64(101);
    let r1 = encode_global_row(101, "t1")?;
    table
      .put_sql(
        &mut t1,
        &shard,
        RowBytes::new(h1.as_slice(), &r1),
        PutMode::Insert,
      )
      .await?;

    let h2 = Handle::from_i64(102);
    let r2 = encode_global_row(102, "t2")?;
    table
      .put_sql(
        &mut t2,
        &shard,
        RowBytes::new(h2.as_slice(), &r2),
        PutMode::Insert,
      )
      .await?;

    t1.commit().await?;
    let err = t2
      .commit()
      .await
      .expect_err("write skew over non-colocated static table must abort 40001");
    assert_eq!(err.sqlstate(), "40001");

    // scan_sql_primary also tracks SSI epochs directly on the primary transaction.
    let mut primary_reader = begin_scoped(&store, IsolationLevel::Serializable).await?;
    let mut cur = Vec::new();
    let rows = table
      .scan_sql_primary(&mut primary_reader, &shard, &mut cur, 32)
      .await?;
    assert_eq!(rows.len(), 1);
    let prefix = table.row_range(&shard)?.start;
    let hi = prefix_end(&prefix).ok_or("missing primary upper bound")?;
    assert!(hi > prefix);

    let mut del_txn = begin_scoped(&store, IsolationLevel::Serializable).await?;
    table
      .delete_sql(&mut del_txn, &shard, h1.as_slice())
      .await?;
    del_txn.commit().await?;

    let err = primary_reader
      .commit()
      .await
      .expect_err("scan_sql_primary must abort 40001 when deleted row matched scanned range");
    assert_eq!(err.sqlstate(), "40001");
    Ok(())
  }))
}

#[test]
fn split_system_read_static_write_user_catches_concurrent_static_write_in_commit_split()
-> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let data_store = cluster.scoped_by_name("data")?;
    let sys_store = cluster.scoped_by_name("sys")?;

    let mut sys_table = KvRelTable::new(coloc_static_meta());
    let user_table = TableStore::new(user_table_meta(), BaseColId::new(1))?;
    let shard = ShardKey::from_u64(42);

    // Split transaction reads static table via open_system_snapshot + scan_sql
    // and writes only a regular user table on data_store (`commit_split` read-only reader).
    let mut split_txn = begin_scoped(&data_store, IsolationLevel::Serializable).await?;
    split_txn.open_system_snapshot(&sys_store).await?;
    let mut cursor = Vec::new();
    assert!(
      sys_table
        .scan_sql(&mut split_txn, &shard, &mut cursor, 64)
        .await?
        .is_empty()
    );
    let user_row = vec![
      (BaseColId::new(1), BaseOwnedDatum::Int8(7)),
      (
        BaseColId::new(2),
        BaseOwnedDatum::Text("pending-user".into()),
      ),
    ];
    user_table.insert(&mut split_txn, &BaseHandle::Int(7), &user_row)?;

    // Concurrent transaction mutates the static table on sys_store.
    let mut sys_writer = begin_scoped(&data_store, IsolationLevel::Serializable).await?;
    sys_writer.open_system_snapshot(&sys_store).await?;
    let h = Handle::from_i64(9);
    let r = encode_coloc_row(42, 9, "new-grant")?;
    sys_table
      .put_sql(
        &mut sys_writer,
        &shard,
        RowBytes::new(h.as_slice(), &r),
        PutMode::Insert,
      )
      .await?;
    sys_writer.commit().await?;

    let err = split_txn.commit().await.expect_err(
      "commit_split must validate read-only system SSI range epochs before committing data",
    );
    assert_eq!(err.sqlstate(), "40001");

    // Verify user-table write did not commit to data_store.
    let mut verify = begin_scoped(&data_store, IsolationLevel::Serializable).await?;
    assert!(
      user_table
        .get(
          &mut verify,
          &BaseHandle::Int(7),
          &user_table.full_projection()
        )
        .await?
        .is_none()
    );
    verify.commit().await?;
    Ok(())
  }))
}

#[test]
fn split_system_rollback_to_savepoint_clears_epoch_writes_for_user_write() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let data_store = cluster.scoped_by_name("data")?;
    let sys_store = cluster.scoped_by_name("sys")?;

    let mut sys_table = KvRelTable::new(coloc_static_meta());
    let user_table = TableStore::new(user_table_meta(), BaseColId::new(1))?;
    let shard = ShardKey::from_u64(88);

    // Concurrent reader watches shard 88 on sys_store: must commit cleanly once
    // the savepointed write on shard 88 is rolled back before commit.
    let mut reader = begin_scoped(&sys_store, IsolationLevel::Serializable).await?;
    let mut cursor = Vec::new();
    assert!(
      sys_table
        .scan_sql(&mut reader, &shard, &mut cursor, 64)
        .await?
        .is_empty()
    );

    let mut txn = begin_scoped(&data_store, IsolationLevel::Serializable).await?;
    txn.open_system_snapshot(&sys_store).await?;
    txn.savepoint("sp_static")?;
    let h = Handle::from_i64(1);
    let r = encode_coloc_row(88, 1, "rolled-back")?;
    sys_table
      .put_sql(
        &mut txn,
        &shard,
        RowBytes::new(h.as_slice(), &r),
        PutMode::Insert,
      )
      .await?;
    let report = txn.rollback_to_savepoint("sp_static").await?;
    assert!(report.removed_write_n > 0);
    assert!(!txn.conflicts_with_write(false));

    // Subsequent user-table write on data_store must succeed and commit cleanly.
    let user_row = vec![
      (BaseColId::new(1), BaseOwnedDatum::Int8(11)),
      (
        BaseColId::new(2),
        BaseOwnedDatum::Text("committed-user".into()),
      ),
    ];
    user_table.insert(&mut txn, &BaseHandle::Int(11), &user_row)?;
    txn.commit().await?;

    // Rolled-back static write must neither exist nor trigger 40001 on `reader`.
    reader.commit().await?;

    let mut verify_user = begin_scoped(&data_store, IsolationLevel::Serializable).await?;
    assert!(
      user_table
        .get(
          &mut verify_user,
          &BaseHandle::Int(11),
          &user_table.full_projection()
        )
        .await?
        .is_some()
    );
    verify_user.commit().await?;
    Ok(())
  }))
}
