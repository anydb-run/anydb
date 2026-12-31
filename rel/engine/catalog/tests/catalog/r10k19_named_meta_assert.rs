//! r10k19: catalog named and schema metadata writes must fence name keys and
//! reject stale moves instead of silently overwriting or resurrecting rows.

use std::error;

use anydb_base::{DatabaseId, OrgId, RoleId, SchemaId, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::{
  Catalog, CatalogNameKind, DatabaseMeta, Error, FIRST_USER_OID, MetaKind, MetaObject,
  MetaObjectKey, db_name_key, is_cas_conflict, meta_name_key,
};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_kv::KvErr;
use hio::MockRuntime;

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

fn catalog(cluster: &MockKvCluster) -> TestResult<Catalog<ScopedMemKvStore>> {
  Ok(Catalog::new(cluster.scoped_by_name("anydb")?)?)
}

fn database_meta(db_id: DatabaseId, name: &str) -> DatabaseMeta {
  DatabaseMeta {
    pg_oid: FIRST_USER_OID,
    db_id,
    owner_role_id: RoleId::new(1),
    name: name.into(),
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

fn schema_meta(org_id: OrgId, db_id: DatabaseId, schema_id: SchemaId, name: &str) -> MetaObject {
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

fn object_meta(
  org_id: OrgId,
  db_id: DatabaseId,
  schema_id: SchemaId,
  object_id: u64,
  name: &str,
) -> MetaObject {
  MetaObject {
    org_id,
    db_id,
    schema_id,
    object_id,
    name: name.into(),
    pg_oid: 0,
    version: 1,
    payload: vec![object_id as u8],
  }
}

async fn prepare_schema(
  catalog: &Catalog<ScopedMemKvStore>,
  org_id: OrgId,
  db_id: DatabaseId,
  schema_id: SchemaId,
  name: &str,
  budget: TimeoutBudget,
) -> TestResult {
  catalog
    .register_database(org_id, &database_meta(db_id, "app"), None, budget)
    .await?;
  catalog
    .put_schema(&schema_meta(org_id, db_id, schema_id, name), budget)
    .await?;
  Ok(())
}

#[test]
fn r10k19_concurrent_database_create_same_name_has_one_winner() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let cat_a = catalog(&cluster)?;
    let cat_b = catalog(&cluster)?;
    let budget = TimeoutBudget::empty();
    let org_id = OrgId::new(1);
    let meta_a = database_meta(DatabaseId::new(2), "app");
    let meta_b = database_meta(DatabaseId::new(3), "app");

    let (res_a, res_b) = hio::join(
      cat_a.register_database(org_id, &meta_a, None, budget),
      cat_b.register_database(org_id, &meta_b, None, budget),
    )
    .await;
    let winner_id = match (res_a, res_b) {
      (Ok(()), Err(Error::DatabaseExists { .. })) => 2_u64,
      (Err(Error::DatabaseExists { .. }), Ok(())) => 3_u64,
      (left, right) => {
        return Err(
          format!(
            "expected one database winner and DatabaseExists loser, got {left:?} / {right:?}"
          )
          .into(),
        );
      }
    };
    assert_eq!(
      cat_a
        .get_raw(&db_name_key(org_id.get(), "app"), budget)
        .await?,
      Some(winner_id.to_be_bytes().to_vec())
    );
    assert_eq!(cat_a.list_database_li(org_id, budget).await?.len(), 1);
    Ok(())
  }))
}

#[test]
fn r10k19_seeded_database_public_name_key_resists_duplicate_schema() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let cat_a = catalog(&cluster)?;
    let cat_b = catalog(&cluster)?;
    let budget = TimeoutBudget::empty();
    let org_id = OrgId::new(1);
    let db_id = DatabaseId::new(2);
    let meta = database_meta(db_id, "app");
    let public = schema_meta(org_id, db_id, SchemaId::new(1), "public");
    let marker = object_meta(org_id, db_id, SchemaId::new(1), 99, "acl:strict");

    cat_a
      .register_database_seeded(org_id, &meta, &public, &marker, budget)
      .await?;
    assert_eq!(
      cat_a
        .get_raw(
          &meta_name_key(
            org_id.get(),
            db_id.get(),
            0,
            CatalogNameKind::Schema,
            "public",
          ),
          budget,
        )
        .await?,
      Some(1_u64.to_be_bytes().to_vec())
    );
    let (res_a, res_b) = hio::join(
      cat_a.register_schema(
        &schema_meta(org_id, db_id, SchemaId::new(3), "public"),
        budget,
      ),
      cat_b.register_schema(
        &schema_meta(org_id, db_id, SchemaId::new(4), "public"),
        budget,
      ),
    )
    .await;
    assert!(
      matches!(
        (&res_a, &res_b),
        (
          Err(Error::Kv(KvErr::AlreadyExists)),
          Err(Error::Kv(KvErr::AlreadyExists))
        )
      ),
      "seeded public schema name must reject every concurrent duplicate: {res_a:?} / {res_b:?}"
    );
    assert_eq!(
      cat_a
        .get_raw(
          &meta_name_key(
            org_id.get(),
            db_id.get(),
            0,
            CatalogNameKind::Schema,
            "public",
          ),
          budget,
        )
        .await?,
      Some(1_u64.to_be_bytes().to_vec())
    );
    let schema_li = cat_a.list_schema_li(org_id, db_id, budget).await?;
    assert_eq!(schema_li.len(), 1);
    assert_eq!(schema_li[0].schema_id, SchemaId::new(1));
    Ok(())
  }))
}

#[test]
fn r10k19_concurrent_schema_create_same_name_has_one_winner() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let cat_a = catalog(&cluster)?;
    let cat_b = catalog(&cluster)?;
    let budget = TimeoutBudget::empty();
    let org_id = OrgId::new(1);
    let db_id = DatabaseId::new(2);
    cat_a
      .register_database(org_id, &database_meta(db_id, "app"), None, budget)
      .await?;

    let schema_a = schema_meta(org_id, db_id, SchemaId::new(3), "foo");
    let schema_b = schema_meta(org_id, db_id, SchemaId::new(4), "foo");
    let (res_a, res_b) = hio::join(
      cat_a.register_schema(&schema_a, budget),
      cat_b.register_schema(&schema_b, budget),
    )
    .await;
    let winner_id = match (res_a, res_b) {
      (Ok(()), Err(Error::Kv(err))) if is_cas_conflict(&err) => 3_u64,
      (Err(Error::Kv(err)), Ok(())) if is_cas_conflict(&err) => 4_u64,
      (left, right) => {
        return Err(
          format!("expected one schema creator winner and one CAS loser, got {left:?} / {right:?}")
            .into(),
        );
      }
    };
    let loser_id = if winner_id == 3 { 4_u64 } else { 3_u64 };
    assert_eq!(
      cat_a
        .get_raw(
          &meta_name_key(org_id.get(), db_id.get(), 0, CatalogNameKind::Schema, "foo",),
          budget,
        )
        .await?,
      Some(winner_id.to_be_bytes().to_vec())
    );
    assert_eq!(
      cat_a.list_schema_li(org_id, db_id, budget).await?.len(),
      1,
      "the losing schema must not publish a descriptor"
    );
    assert_eq!(
      cat_a
        .get_schema_by_name(org_id, db_id, "foo", budget)
        .await?
        .map(|meta| meta.schema_id.get()),
      Some(winner_id)
    );
    assert!(
      cat_a
        .get_schema(org_id, db_id, SchemaId::new(loser_id), budget)
        .await?
        .is_none()
    );
    Ok(())
  }))
}

#[test]
fn r10k19_concurrent_schema_rename_same_target_has_one_winner() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let cat_a = catalog(&cluster)?;
    let cat_b = catalog(&cluster)?;
    let budget = TimeoutBudget::empty();
    let org_id = OrgId::new(1);
    let db_id = DatabaseId::new(2);
    cat_a
      .register_database(org_id, &database_meta(db_id, "app"), None, budget)
      .await?;
    cat_a
      .put_schema(&schema_meta(org_id, db_id, SchemaId::new(3), "s1"), budget)
      .await?;
    cat_a
      .put_schema(&schema_meta(org_id, db_id, SchemaId::new(4), "s2"), budget)
      .await?;

    let rename_a = schema_meta(org_id, db_id, SchemaId::new(3), "target");
    let rename_b = schema_meta(org_id, db_id, SchemaId::new(4), "target");
    let (res_a, res_b) = hio::join(
      cat_a.update_schema(&rename_a, budget),
      cat_b.update_schema(&rename_b, budget),
    )
    .await;
    let (winner_id, winner_old, loser_id, loser_old) = match (res_a, res_b) {
      (Ok(()), Err(Error::Kv(err))) if is_cas_conflict(&err) => (3_u64, "s1", 4_u64, "s2"),
      (Err(Error::Kv(err)), Ok(())) if is_cas_conflict(&err) => (4_u64, "s2", 3_u64, "s1"),
      (left, right) => {
        return Err(
          format!("expected one schema rename winner and one CAS loser, got {left:?} / {right:?}")
            .into(),
        );
      }
    };
    assert_eq!(
      cat_a
        .get_raw(
          &meta_name_key(
            org_id.get(),
            db_id.get(),
            0,
            CatalogNameKind::Schema,
            "target",
          ),
          budget,
        )
        .await?,
      Some(winner_id.to_be_bytes().to_vec())
    );
    assert!(
      cat_a
        .get_raw(
          &meta_name_key(
            org_id.get(),
            db_id.get(),
            0,
            CatalogNameKind::Schema,
            winner_old,
          ),
          budget,
        )
        .await?
        .is_none()
    );
    assert_eq!(
      cat_a
        .get_raw(
          &meta_name_key(
            org_id.get(),
            db_id.get(),
            0,
            CatalogNameKind::Schema,
            loser_old,
          ),
          budget,
        )
        .await?,
      Some(loser_id.to_be_bytes().to_vec())
    );
    assert_eq!(
      cat_a
        .get_schema(org_id, db_id, SchemaId::new(winner_id), budget)
        .await?
        .map(|meta| meta.name),
      Some("target".into())
    );
    assert_eq!(
      cat_a
        .get_schema(org_id, db_id, SchemaId::new(loser_id), budget)
        .await?
        .map(|meta| meta.name),
      Some(loser_old.into())
    );
    Ok(())
  }))
}

#[test]
fn r10k19_named_meta_writes_reject_collision_and_keep_old_name_on_failed_rename() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let catalog = catalog(&cluster)?;
    let budget = TimeoutBudget::empty();
    let org_id = OrgId::new(1);
    let db_id = DatabaseId::new(2);
    let schema_id = SchemaId::new(3);
    prepare_schema(&catalog, org_id, db_id, schema_id, "public", budget).await?;

    let routine = object_meta(org_id, db_id, schema_id, 7, "f");
    catalog
      .put_named_meta_object(CatalogNameKind::Routine, "f", &routine, None, budget)
      .await?;
    assert!(
      matches!(
        catalog
          .put_named_meta_object(
            CatalogNameKind::Routine,
            "f",
            &object_meta(org_id, db_id, schema_id, 8, "f"),
            None,
            budget,
          )
          .await,
        Err(Error::Kv(KvErr::AlreadyExists))
      ),
      "named metadata create must reject a duplicate index name"
    );
    assert_eq!(
      catalog
        .get_raw(
          &meta_name_key(
            org_id.get(),
            db_id.get(),
            schema_id.get(),
            CatalogNameKind::Routine,
            "f",
          ),
          budget,
        )
        .await?,
      Some(7_u64.to_be_bytes().to_vec())
    );

    let other = object_meta(org_id, db_id, schema_id, 9, "g");
    catalog
      .put_named_meta_object(CatalogNameKind::Routine, "g", &other, None, budget)
      .await?;
    assert!(
      matches!(
        catalog
          .put_named_meta_object(
            CatalogNameKind::Routine,
            "f",
            &object_meta(org_id, db_id, schema_id, 9, "f"),
            None,
            budget,
          )
          .await,
        Err(Error::Kv(KvErr::AlreadyExists))
      ),
      "named metadata rename must reject a target owned by another object"
    );
    assert_eq!(
      catalog
        .get_named_meta_object(
          CatalogNameKind::Routine,
          (org_id, db_id, schema_id),
          "g",
          budget
        )
        .await?
        .map(|meta| meta.object_id),
      Some(9)
    );
    assert_eq!(
      catalog
        .get_raw(
          &meta_name_key(
            org_id.get(),
            db_id.get(),
            schema_id.get(),
            CatalogNameKind::Routine,
            "f",
          ),
          budget,
        )
        .await?,
      Some(7_u64.to_be_bytes().to_vec())
    );

    catalog
      .put_named_meta_object(
        CatalogNameKind::Routine,
        "h",
        &object_meta(org_id, db_id, schema_id, 9, "h"),
        None,
        budget,
      )
      .await?;
    assert!(
      catalog
        .get_raw(
          &meta_name_key(
            org_id.get(),
            db_id.get(),
            schema_id.get(),
            CatalogNameKind::Routine,
            "g",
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
            CatalogNameKind::Routine,
            "h",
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
fn r10k19_concurrent_schema_drop_and_view_move_keep_name_and_rows_consistent() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let cat_a = catalog(&cluster)?;
    let cat_b = catalog(&cluster)?;
    let budget = TimeoutBudget::empty();
    let org_id = OrgId::new(1);
    let db_id = DatabaseId::new(2);
    let src_schema = SchemaId::new(3);
    let dst_schema = SchemaId::new(4);
    prepare_schema(&cat_a, org_id, db_id, src_schema, "src", budget).await?;
    cat_a
      .put_schema(&schema_meta(org_id, db_id, dst_schema, "dst"), budget)
      .await?;
    let view = object_meta(org_id, db_id, src_schema, 7, "v");
    cat_a.put_view(&view, budget).await?;

    let moved = object_meta(org_id, db_id, dst_schema, 7, "v");
    let (drop_res, move_res) = hio::join(
      cat_a.delete_schema(org_id, db_id, src_schema, budget),
      cat_b.move_meta_object(MetaKind::View, src_schema, &moved, budget),
    )
    .await;
    let move_won = match (drop_res, move_res) {
      (Ok(()), Ok(())) => true,
      (Err(Error::Kv(err)), Ok(())) if is_cas_conflict(&err) => true,
      (Ok(()), Err(Error::SchemaNotFound { .. } | Error::Kv(_))) => false,
      (left, right) => {
        return Err(
          format!("unexpected schema-drop vs move race outcome: {left:?} / {right:?}").into(),
        );
      }
    };
    assert!(
      cat_a
        .get_view(org_id, db_id, src_schema, 7, budget)
        .await?
        .is_none(),
      "source view row must not survive the race"
    );
    assert!(
      cat_a
        .get_raw(
          &meta_name_key(
            org_id.get(),
            db_id.get(),
            src_schema.get(),
            CatalogNameKind::View,
            "v",
          ),
          budget,
        )
        .await?
        .is_none(),
      "source view name must not survive the race"
    );
    let dst_name = cat_a
      .get_raw(
        &meta_name_key(
          org_id.get(),
          db_id.get(),
          dst_schema.get(),
          CatalogNameKind::View,
          "v",
        ),
        budget,
      )
      .await?;
    if move_won {
      assert_eq!(dst_name, Some(7_u64.to_be_bytes().to_vec()));
      assert_eq!(
        cat_a
          .get_view(org_id, db_id, dst_schema, 7, budget)
          .await?
          .map(|meta| meta.name),
        Some("v".into())
      );
    } else {
      assert!(
        dst_name.is_none(),
        "failed move must not publish a name key"
      );
      assert!(
        cat_a
          .get_view(org_id, db_id, dst_schema, 7, budget)
          .await?
          .is_none(),
        "failed move must not publish a destination row"
      );
    }
    Ok(())
  }))
}

#[test]
fn r10k19_db_named_move_requires_existing_name_and_survives_concurrent_delete() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let cat_a = catalog(&cluster)?;
    let cat_b = catalog(&cluster)?;
    let budget = TimeoutBudget::empty();
    let org_id = OrgId::new(1);
    let db_id = DatabaseId::new(2);
    let src_schema = SchemaId::new(3);
    let dst_schema = SchemaId::new(4);
    prepare_schema(&cat_a, org_id, db_id, src_schema, "src", budget).await?;
    cat_a
      .put_schema(&schema_meta(org_id, db_id, dst_schema, "dst"), budget)
      .await?;
    let ext = object_meta(org_id, db_id, src_schema, 10, "ext");
    cat_a
      .put_db_named_meta_object(CatalogNameKind::Extension, &ext, budget)
      .await?;

    let moved = object_meta(org_id, db_id, dst_schema, 10, "ext");
    let (delete_res, move_res) = hio::join(
      cat_a.delete_db_named_meta_object(
        CatalogNameKind::Extension,
        MetaObjectKey::new(MetaKind::Extension, org_id, db_id, src_schema, 10),
        budget,
      ),
      cat_b.move_db_named_meta_object(CatalogNameKind::Extension, src_schema, &moved, budget),
    )
    .await;
    let move_won = match (delete_res, move_res) {
      (Ok(()), Ok(())) => true,
      (Err(Error::Kv(err)), Ok(())) if is_cas_conflict(&err) => true,
      (Ok(()), Err(Error::Kv(err))) if is_cas_conflict(&err) => false,
      (left, right) => {
        return Err(
          format!("unexpected db-named delete vs move race outcome: {left:?} / {right:?}").into(),
        );
      }
    };
    let name_raw = cat_a
      .get_raw(
        &meta_name_key(
          org_id.get(),
          db_id.get(),
          0,
          CatalogNameKind::Extension,
          "ext",
        ),
        budget,
      )
      .await?;
    if move_won {
      let mut want = [0_u8; 16];
      want[..8].copy_from_slice(&dst_schema.get().to_be_bytes());
      want[8..].copy_from_slice(&10_u64.to_be_bytes());
      assert_eq!(name_raw, Some(want.to_vec()));
      assert_eq!(
        cat_a
          .get_db_named_meta_object(CatalogNameKind::Extension, org_id, db_id, "ext", budget)
          .await?
          .map(|meta| (meta.schema_id, meta.object_id)),
        Some((dst_schema, 10))
      );
    } else {
      assert!(
        name_raw.is_none(),
        "deleted extension must drop its name key"
      );
      assert!(
        cat_a
          .get_db_named_meta_object(CatalogNameKind::Extension, org_id, db_id, "ext", budget)
          .await?
          .is_none(),
        "failed move must not resurrect a deleted extension"
      );
    }

    // A stale second move from the old schema cannot overwrite the destination.
    assert!(
      matches!(
        cat_a
          .move_db_named_meta_object(CatalogNameKind::Extension, src_schema, &moved, budget)
          .await,
        Err(Error::Kv(KvErr::KeyNotFound))
      ),
      "stale source move must fail"
    );
    Ok(())
  }))
}
