//! Table bundle move and delete with dependent metadata rows.
use std::error;

use anydb_base::{
  ColId, DatabaseId, OrgId, RoleId, SchemaId, ScopeId, SqlType, TableId, TierPolicy, TimeoutBudget,
  TimeoutCeiling,
};
use anydb_catalog::{
  Catalog, ColumnMeta, DatabaseMeta, FIRST_USER_OID, MetaKind, MetaObject, ReplicaIdentity,
  TableExtList, TableKey, TableMeta,
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;
type TestResult2<T> = Result<T, Box<dyn error::Error>>;

fn catalog(cluster: &MockCluster) -> TestResult2<Catalog<MockTiKvClient>> {
  Ok(Catalog::new(MockTiKvClient::new(
    cluster.clone(),
    cluster.codec("anydb")?,
  ))?)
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

fn table_meta(pg_oid: u32) -> TableMeta {
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: "t".into(),
    pg_oid,
    phys_table_id: 2048,
    scope_id: Some(ScopeId::new(9)),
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

#[test]
fn table_bundle_move_and_delete_carry_dependent_meta_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let catalog = catalog(&cluster)?;
    let budget = TimeoutBudget::empty();
    let org_id = OrgId::new(1);
    let db_id = DatabaseId::new(2);
    let src_schema = SchemaId::new(3);
    let dst_schema = SchemaId::new(8);
    catalog
      .register_database(org_id, &database_meta(), None, budget)
      .await?;
    for (sid, sname) in [(src_schema, "s_src"), (dst_schema, "s_dst")] {
      catalog
        .put_schema(
          &MetaObject {
            org_id,
            db_id,
            schema_id: sid,
            object_id: sid.get(),
            name: sname.into(),
            pg_oid: 0,
            version: 1,
            payload: vec![1],
          },
          budget,
        )
        .await?;
    }

    let meta = table_meta(FIRST_USER_OID + 20);
    catalog.register_table(&meta, 1, budget).await?;
    let policy = MetaObject {
      org_id,
      db_id,
      schema_id: src_schema,
      object_id: 201,
      name: "p".into(),
      pg_oid: 0,
      version: 1,
      payload: vec![7],
    };
    let trigger = MetaObject {
      org_id,
      db_id,
      schema_id: src_schema,
      object_id: 202,
      name: "trg".into(),
      pg_oid: 0,
      version: 1,
      payload: vec![8],
    };
    catalog.put_policy(&policy, budget).await?;
    catalog.put_trigger(&trigger, budget).await?;

    let moved_policy = MetaObject {
      schema_id: dst_schema,
      ..policy.clone()
    };
    let moved_trigger = MetaObject {
      schema_id: dst_schema,
      ..trigger.clone()
    };
    let mut moved_meta = meta.clone();
    moved_meta.schema_id = dst_schema;
    catalog
      .move_table_bundle(
        (src_schema, 2),
        &moved_meta,
        &TableExtList::default(),
        &[
          (MetaKind::Policy, moved_policy),
          (MetaKind::Trigger, moved_trigger.clone()),
        ],
        budget,
      )
      .await?;
    assert!(
      catalog
        .list_policy_li(org_id, db_id, src_schema, budget)
        .await?
        .is_empty()
    );
    assert_eq!(
      catalog
        .list_policy_li(org_id, db_id, dst_schema, budget)
        .await?
        .len(),
      1
    );
    assert_eq!(
      catalog
        .list_trigger_li(org_id, db_id, dst_schema, budget)
        .await?
        .len(),
      1
    );

    let third = MetaObject {
      org_id,
      db_id,
      schema_id: dst_schema,
      object_id: 203,
      name: "trg2".into(),
      pg_oid: 0,
      version: 1,
      payload: vec![9],
    };
    catalog
      .put_trigger(
        &MetaObject {
          schema_id: src_schema,
          ..third.clone()
        },
        budget,
      )
      .await?;
    catalog
      .move_meta_object(MetaKind::Trigger, src_schema, &third, budget)
      .await?;
    assert!(
      catalog
        .get_trigger(org_id, db_id, src_schema, 203, budget)
        .await?
        .is_none()
    );
    assert!(
      catalog
        .get_trigger(org_id, db_id, dst_schema, 203, budget)
        .await?
        .is_some()
    );

    catalog
      .delete_table_bundle(
        TableKey::new(org_id, db_id, dst_schema, moved_meta.table_id),
        moved_meta.pg_oid,
        &[
          (MetaKind::Policy, 201),
          (MetaKind::Trigger, 202),
          (MetaKind::Trigger, 203),
        ],
        budget,
      )
      .await?;
    assert!(
      catalog
        .get_table_rc(org_id, db_id, dst_schema, moved_meta.table_id, budget)
        .await?
        .is_none()
    );
    assert!(
      catalog
        .lookup_oid(org_id.get(), db_id.get(), moved_meta.pg_oid, budget)
        .await?
        .is_none()
    );
    assert!(
      catalog
        .get_policy(org_id, db_id, dst_schema, 201, budget)
        .await?
        .is_none()
    );
    assert!(
      catalog
        .get_trigger(org_id, db_id, dst_schema, 203, budget)
        .await?
        .is_none()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
