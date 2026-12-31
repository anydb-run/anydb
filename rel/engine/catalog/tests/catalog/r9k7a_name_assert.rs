//! r9k7a: catalog name keys are unique and move/rename never leaves dirty rows.

use std::error;

use anydb_base::{
  ColId, DatabaseId, OrgId, RoleId, SchemaId, TableId, TierPolicy, TimeoutBudget, TimeoutCeiling,
};
use anydb_catalog::{
  Catalog, CatalogNameKind, ColumnMeta, DatabaseMeta, Error, FIRST_USER_OID, MetaKind, MetaObject,
  ReplicaIdentity, TableExtList, TableMeta, is_cas_conflict, meta_name_key,
  meta_name_schema_prefix,
};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_kv::{KeyRange, KvErr, KvStore};
use anydb_spi_type::SqlType;
use hio::MockRuntime;
use ordkey::prefix_end;

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

fn catalog(cluster: &MockKvCluster) -> TestResult<Catalog<ScopedMemKvStore>> {
  Ok(Catalog::new(cluster.scoped_by_name("anydb")?)?)
}

fn database_meta() -> DatabaseMeta {
  DatabaseMeta {
    pg_oid: FIRST_USER_OID,
    db_id: DatabaseId::new(2),
    owner_role_id: RoleId::new(1),
    name: "app".into(),
    datlocale: "C".into(),
    datlocprovider: 'c',
    encoding: 6,
    collate: "C".into(),
    ctype: "C".into(),
    timeout_ceiling: TimeoutCeiling::default(),
    max_conn: 0,
    is_template: false,
    allow_connections: true,
    phys_extent_li: Vec::new(),
    phys_alloc_cursor: 0,
  }
}

fn schema(org_id: OrgId, db_id: DatabaseId, schema_id: SchemaId, name: &str) -> MetaObject {
  MetaObject {
    org_id,
    db_id,
    schema_id,
    object_id: schema_id.get(),
    name: name.into(),
    pg_oid: 0,
    version: 1,
    payload: vec![1],
  }
}

fn table_meta(
  schema_id: SchemaId,
  table_id: u64,
  name: &str,
  pg_oid: u32,
  phys_table_id: i64,
) -> TableMeta {
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id,
    table_id: TableId::new(table_id),
    name: name.into(),
    pg_oid,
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
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

fn view(object_id: u64, name: &str) -> MetaObject {
  MetaObject {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    object_id,
    name: name.into(),
    pg_oid: 0,
    version: 1,
    payload: vec![object_id as u8],
  }
}

async fn name_rows(
  backend: &ScopedMemKvStore,
  schema_id: SchemaId,
  _budget: TimeoutBudget,
) -> TestResult<Vec<(Vec<u8>, Vec<u8>)>> {
  let begin = meta_name_schema_prefix(1, 2, schema_id.get());
  let end = prefix_end(&begin).ok_or("name prefix overflow")?;
  let pair_li = backend
    .scan(&KeyRange::forward(begin, end, 64), None, None)
    .await?;
  Ok(
    pair_li
      .into_iter()
      .map(|pair| (pair.key, pair.val))
      .collect(),
  )
}

#[test]
fn r9k7a_move_rename_keeps_source_name_range_clean_and_rejects_collision() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let catalog = catalog(&cluster)?;
    let backend = cluster.scoped_by_name("anydb")?;
    let budget = TimeoutBudget::empty();
    let org_id = OrgId::new(1);
    let db_id = DatabaseId::new(2);
    let src_schema = SchemaId::new(3);
    let dst_schema = SchemaId::new(8);

    catalog
      .register_database(org_id, &database_meta(), None, budget)
      .await?;
    catalog
      .put_schema(&schema(org_id, db_id, src_schema, "src"), budget)
      .await?;
    catalog
      .put_schema(&schema(org_id, db_id, dst_schema, "dst"), budget)
      .await?;

    let orders = table_meta(src_schema, 4, "orders", FIRST_USER_OID + 1, 5120);
    let taken = table_meta(dst_schema, 5, "taken", FIRST_USER_OID + 2, 5121);
    catalog.register_table(&orders, 1, budget).await?;
    catalog.register_table(&taken, 1, budget).await?;

    // Moving onto an existing destination name must fail without touching either side.
    let mut conflict = orders.clone();
    conflict.schema_id = dst_schema;
    conflict.name = "taken".into();
    assert!(
      matches!(
        catalog
          .move_table_with_ext(src_schema, &conflict, 2, &TableExtList::default(), budget)
          .await,
        Err(Error::Kv(KvErr::AlreadyExists))
      ),
      "destination name collision must fail"
    );
    assert_eq!(
      catalog
        .get_table_by_name(org_id, db_id, src_schema, "orders", budget)
        .await?
        .map(|(meta, _)| meta.table_id),
      Some(TableId::new(4))
    );
    assert_eq!(
      catalog
        .get_table_by_name(org_id, db_id, dst_schema, "taken", budget)
        .await?
        .map(|(meta, _)| meta.table_id),
      Some(TableId::new(5))
    );
    let rows = name_rows(&backend, src_schema, budget).await?;
    assert_eq!(rows.len(), 1, "source schema must keep no dirty name keys");
    assert_eq!(
      rows[0].0,
      meta_name_key(
        org_id.get(),
        db_id.get(),
        src_schema.get(),
        CatalogNameKind::Table,
        "orders",
      )
    );

    // A clean move to the destination schema drops the old key and adds the new one.
    let mut moved = orders.clone();
    moved.schema_id = dst_schema;
    moved.name = "orders_v2".into();
    catalog
      .move_table_with_ext(src_schema, &moved, 3, &TableExtList::default(), budget)
      .await?;
    assert!(
      name_rows(&backend, src_schema, budget).await?.is_empty(),
      "source schema name range must be empty after the move"
    );
    assert!(
      !catalog
        .table_exists_by_name(org_id, db_id, src_schema, "orders", budget)
        .await?
    );
    assert_eq!(
      catalog
        .get_table_by_name(org_id, db_id, dst_schema, "orders_v2", budget)
        .await?
        .map(|(meta, _)| meta.table_id),
      Some(TableId::new(4))
    );
    assert_eq!(
      catalog
        .get_table_by_name(org_id, db_id, dst_schema, "taken", budget)
        .await?
        .map(|(meta, _)| meta.table_id),
      Some(TableId::new(5))
    );
    Ok(())
  }))
}

#[test]
fn r9k7a_meta_object_name_writes_reject_collision_without_overwrite() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let catalog = catalog(&cluster)?;
    let budget = TimeoutBudget::empty();
    let org_id = OrgId::new(1);
    let db_id = DatabaseId::new(2);
    let schema_id = SchemaId::new(3);

    catalog
      .register_database(org_id, &database_meta(), None, budget)
      .await?;
    catalog
      .put_schema(&schema(org_id, db_id, schema_id, "public"), budget)
      .await?;

    catalog.put_view(&view(7, "v1"), budget).await?;
    assert!(
      matches!(
        catalog
          .register_meta_object(MetaKind::View, &view(8, "v1"), budget)
          .await,
        Err(Error::Kv(KvErr::AlreadyExists))
      ),
      "duplicate object name must fail"
    );
    assert_eq!(
      catalog
        .get_raw(
          &meta_name_key(
            org_id.get(),
            db_id.get(),
            schema_id.get(),
            CatalogNameKind::View,
            "v1",
          ),
          budget,
        )
        .await?,
      Some(7_u64.to_be_bytes().to_vec())
    );

    catalog.put_view(&view(9, "v2"), budget).await?;
    assert!(
      matches!(
        catalog.put_view(&view(9, "v1"), budget).await,
        Err(Error::Kv(KvErr::AlreadyExists))
      ),
      "rename onto an existing name must fail"
    );
    assert_eq!(
      catalog
        .get_view(org_id, db_id, schema_id, 9, budget)
        .await?
        .map(|meta| meta.name),
      Some("v2".into())
    );
    assert_eq!(
      catalog
        .get_raw(
          &meta_name_key(
            org_id.get(),
            db_id.get(),
            schema_id.get(),
            CatalogNameKind::View,
            "v1",
          ),
          budget,
        )
        .await?,
      Some(7_u64.to_be_bytes().to_vec())
    );

    // Same-name upsert keeps the existing row and skips a second name write.
    catalog.put_view(&view(7, "V1"), budget).await?;
    assert_eq!(
      catalog
        .get_view(org_id, db_id, schema_id, 7, budget)
        .await?
        .map(|meta| meta.name),
      Some("V1".into())
    );

    // A free rename moves the name key atomically.
    catalog.put_view(&view(9, "v3"), budget).await?;
    assert!(
      catalog
        .get_raw(
          &meta_name_key(
            org_id.get(),
            db_id.get(),
            schema_id.get(),
            CatalogNameKind::View,
            "v2",
          ),
          budget,
        )
        .await?
        .is_none()
    );
    assert_eq!(
      catalog
        .get_raw(
          &meta_name_key(
            org_id.get(),
            db_id.get(),
            schema_id.get(),
            CatalogNameKind::View,
            "v3",
          ),
          budget,
        )
        .await?,
      Some(9_u64.to_be_bytes().to_vec())
    );
    Ok(())
  }))
}

#[test]
fn r9k7a_concurrent_register_same_table_name_has_one_winner() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let cat_a = catalog(&cluster)?;
    let cat_b = catalog(&cluster)?;
    let budget = TimeoutBudget::empty();
    let org_id = OrgId::new(1);
    let db_id = DatabaseId::new(2);
    let schema_id = SchemaId::new(3);

    cat_a
      .register_database(org_id, &database_meta(), None, budget)
      .await?;
    cat_a
      .put_schema(&schema(org_id, db_id, schema_id, "public"), budget)
      .await?;

    let meta_a = table_meta(schema_id, 4, "orders", FIRST_USER_OID + 1, 5120);
    let meta_b = table_meta(schema_id, 5, "orders", FIRST_USER_OID + 2, 5121);
    let (res_a, res_b) = hio::join(
      cat_a.register_table(&meta_a, 1, budget),
      cat_b.register_table(&meta_b, 1, budget),
    )
    .await;
    let winner_id = match (res_a, res_b) {
      (Ok(()), Err(Error::Kv(err))) if is_cas_conflict(&err) => 4_u64,
      (Err(Error::Kv(err)), Ok(())) if is_cas_conflict(&err) => 5_u64,
      (left, right) => {
        return Err(
          format!("expected one winner and one CAS loser, got {left:?} / {right:?}").into(),
        );
      }
    };

    assert_eq!(
      cat_a
        .get_raw(
          &meta_name_key(
            org_id.get(),
            db_id.get(),
            schema_id.get(),
            CatalogNameKind::Table,
            "orders",
          ),
          budget,
        )
        .await?,
      Some(winner_id.to_be_bytes().to_vec())
    );
    assert_eq!(
      cat_a.list_table_li(org_id, db_id, budget).await?.len(),
      1,
      "the losing create must not publish a descriptor"
    );
    assert_eq!(
      cat_a
        .get_table_by_name(org_id, db_id, schema_id, "orders", budget)
        .await?
        .map(|(meta, _)| meta.table_id.get()),
      Some(winner_id)
    );
    Ok(())
  }))
}
