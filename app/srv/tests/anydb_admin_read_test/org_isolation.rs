use anydb_base::RoleId;
use anydb_pg_engine::{CreateRoleSpec, SharedEngineCfg};
use anydb_rel_sys::{TenantChildRow, TlsCertStoreRecord};
use anydb_spi_type::EngineMask;
use anydb_tenant::TenantPlane;

use super::*;

#[test]
fn anydb_schema_reads_enforce_tenant_isolation_and_hide_verifier() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let pg_cfg = AnyDbConfig::default();
    let sys_cfg = AnyDbConfig {
      shared: SharedEngineCfg {
        keyspace: String::from("anydb_sys"),
        ..SharedEngineCfg::default()
      },
      ..AnyDbConfig::default()
    };
    let pg_ks = support::resolve_keyspace(&cluster, &pg_cfg)?;
    let sys_ks = support::resolve_keyspace(&cluster, &sys_cfg)?;
    let pg_client = cluster.scoped(pg_ks.clone());
    let sys_client = cluster.scoped(sys_ks.clone());
    let sys_plane = TenantPlane::new(sys_client.clone()).map_err(|err| err.to_string())?;
    let engine = Rc::new(EngineCtx::from_backends_with_keyspace_and_plane(
      pg_client,
      pg_ks,
      sys_client,
      sys_ks,
      Rc::new(sys_plane),
      &pg_cfg,
    )?);
    let pg_schemas: Vec<_> = PgModule.static_schema_li().iter().collect();
    engine.register_static_schemas(&pg_schemas);

    let root_meta = engine
      .tenant_plane()
      .bootstrap_root(EngineMask::one(EngineId::PG).unwrap_or_default())
      .await?;
    let root_org_id = OrgId::new(root_meta.tenant_id);
    let root_db = engine
      .ensure_database(root_org_id, "sys_db", RoleId::new(1))
      .await?;
    let root_role = engine
      .create_role(CreateRoleSpec::login(
        root_org_id,
        root_db.db_id,
        "root_admin",
        true,
        CapMask::from_raw(CAP_TENANT_ADMIN),
        Some(b"SCRAM-SHA-256$root:secret".to_vec()),
      ))
      .await?;

    let (tenant_a, db_a, role_a) = engine
      .seed(
        "alpha_org",
        "app_a",
        "alpha_admin",
        TimeoutCeiling::default(),
      )
      .await?;
    let (tenant_b, _db_b, _role_b) = engine
      .seed("beta_org", "app_b", "beta_admin", TimeoutCeiling::default())
      .await?;
    let tenant_a_id = OrgId::new(tenant_a.tenant_id);
    let tenant_b_id = OrgId::new(tenant_b.tenant_id);

    let _alpha_user = engine
      .create_role(CreateRoleSpec::login(
        tenant_a_id,
        db_a.db_id,
        "alpha_user",
        false,
        CapMask::from_raw(0),
        Some(b"SCRAM-SHA-256$alpha:secret".to_vec()),
      ))
      .await?;

    let txn = engine
      .rel_catalog()
      .begin(
        TenantId::new(tenant_a.tenant_id).ok_or("tid a")?,
        DatabaseId::new(0),
        SchemaId::new(0),
        TenantRow::TABLE,
      )
      .await?;
    let row_a = TenantRow::get(
      &txn,
      &anydb_rel_sys::TenantRowKey {
        tenant_id: tenant_a.tenant_id,
      },
    )
    .await?;
    assert!(row_a.is_some());
    txn.rollback().await?;

    let mut root_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(root_meta, root_db, root_role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    let mut tenant_a_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(tenant_a.clone(), db_a, role_a)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );

    // A. Root admin reads across tenants and sees `database_ext` (table ID 22).
    let root_principals = exec_ok(
      &mut root_sess,
      "SELECT tenant_id, name FROM anydb.db_user ORDER BY tenant_id, name",
    )
    .await?;
    assert!(
      root_principals
        .iter()
        .any(|r| r[0].as_deref() == Some(&tenant_b_id.get().to_string())),
      "root admin must see tenant B principals: {root_principals:?}"
    );
    let db_exts = exec_ok(
      &mut root_sess,
      "SELECT database_id, tenant_id, owner_id FROM anydb.database_ext",
    )
    .await?;
    assert!(
      !db_exts.is_empty(),
      "database_ext must return database rows"
    );

    // B. Tenant A admin only observes tenant A rows.
    let a_principals = exec_ok(
      &mut tenant_a_sess,
      "SELECT tenant_id, name FROM anydb.db_user ORDER BY name",
    )
    .await?;
    assert!(!a_principals.is_empty());
    assert!(
      a_principals
        .iter()
        .all(|r| r[0].as_deref() == Some(&tenant_a_id.get().to_string())),
      "tenant A must never observe foreign tenant principals: {a_principals:?}"
    );
    assert!(
      exec_ok(
        &mut tenant_a_sess,
        &format!(
          "SELECT name FROM anydb.db_user WHERE tenant_id = {}",
          tenant_b_id.get()
        )
      )
      .await?
      .is_empty()
    );

    // C. Hidden column enforcement: `credential.verifier` cannot be projected or selected directly.
    expect_sqlstate(
      &mut root_sess,
      "SELECT verifier FROM anydb.credential",
      "42703",
    )
    .await?;
    let cred_rows = exec_ok(&mut root_sess, "SELECT * FROM anydb.credential").await?;
    assert!(!cred_rows.is_empty());
    assert_eq!(
      cred_rows[0].len(),
      10,
      "SELECT * FROM anydb.credential must exclude hidden `verifier` (11 - 1 = 10 cols)"
    );
    let attr_rows = exec_ok(
      &mut root_sess,
      "SELECT attname FROM pg_attribute a JOIN pg_class c ON a.attrelid = c.oid \
       WHERE c.relname = 'credential' AND a.attname = 'verifier'",
    )
    .await?;
    assert!(
      attr_rows.is_empty(),
      "pg_attribute must not expose hidden column `verifier`"
    );

    // D. `tls_cert_store` masks `key_enc` and isolates rows by tenant shard.
    let cert_pem =
      String::from("-----BEGIN CERTIFICATE-----\nMAYCAgICAgI=\n-----END CERTIFICATE-----\n");
    for (tid, host) in [
      (tenant_a.tenant_id, "mail.alpha.test"),
      (tenant_b.tenant_id, "mail.beta.test"),
    ] {
      let txn_tid = TenantId::new(tid).ok_or("seeded tenant must be non-zero")?;
      let mut txn = engine
        .rel_catalog()
        .begin(
          txn_tid,
          DatabaseId::new(0),
          SchemaId::new(0),
          TlsCertStoreRecord::TABLE,
        )
        .await?;
      TlsCertStoreRecord::put(
        &mut txn,
        &TlsCertStoreRecord {
          tenant_id: tid,
          host_norm: host.into(),
          cert_pem: cert_pem.clone(),
          key_enc: vec![0xAA; 16],
          enc_key_ver: 1,
          not_before_ms: 1_000,
          not_after_ms: 2_000,
          version: 1,
          updated_ms: 1_500,
        },
      )
      .await?;
      txn.commit().await?;
    }
    expect_sqlstate(
      &mut tenant_a_sess,
      "SELECT key_enc FROM anydb.tls_cert_store",
      "42703",
    )
    .await?;
    let own_rows = exec_ok(&mut tenant_a_sess, "SELECT * FROM anydb.tls_cert_store").await?;
    assert_eq!(
      own_rows.len(),
      1,
      "tenant A must only observe its own tls_cert_store row: {own_rows:?}"
    );
    assert_eq!(
      own_rows[0].len(),
      8,
      "SELECT * FROM anydb.tls_cert_store must exclude hidden `key_enc` (9 - 1 = 8 cols)"
    );
    let aid = tenant_a_id.get().to_string();
    assert_eq!(own_rows[0][0].as_deref(), Some(aid.as_str()));
    assert_eq!(own_rows[0][1].as_deref(), Some("mail.alpha.test"));
    let root_rows = exec_ok(
      &mut root_sess,
      "SELECT tenant_id FROM anydb.tls_cert_store ORDER BY tenant_id",
    )
    .await?;
    assert_eq!(
      root_rows.len(),
      2,
      "root admin must observe both tenant tls_cert_store rows"
    );
    let key_attr = exec_ok(
      &mut root_sess,
      "SELECT attname FROM pg_attribute a JOIN pg_class c ON a.attrelid = c.oid \
       WHERE c.relname = 'tls_cert_store' AND a.attname = 'key_enc'",
    )
    .await?;
    assert!(
      key_attr.is_empty(),
      "pg_attribute must not expose hidden column `key_enc`"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn ar73_03_corrupt_zero_child_id_reports_internal_error() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let pg_cfg = AnyDbConfig::default();
    let sys_cfg = AnyDbConfig {
      shared: SharedEngineCfg {
        keyspace: String::from("anydb_sys_ar73_03"),
        ..SharedEngineCfg::default()
      },
      ..AnyDbConfig::default()
    };
    let pg_ks = support::resolve_keyspace(&cluster, &pg_cfg)?;
    let sys_ks = support::resolve_keyspace(&cluster, &sys_cfg)?;
    let pg_client = cluster.scoped(pg_ks.clone());
    let sys_client = cluster.scoped(sys_ks.clone());
    let sys_plane = TenantPlane::new(sys_client.clone()).map_err(|err| err.to_string())?;
    let engine = Rc::new(EngineCtx::from_backends_with_keyspace_and_plane(
      pg_client,
      pg_ks,
      sys_client,
      sys_ks,
      Rc::new(sys_plane),
      &pg_cfg,
    )?);
    let pg_schemas: Vec<_> = PgModule.static_schema_li().iter().collect();
    engine.register_static_schemas(&pg_schemas);

    engine
      .tenant_plane()
      .bootstrap_root(EngineMask::one(EngineId::PG).unwrap_or_default())
      .await?;
    let (tenant_a, db_a, role_a) = engine
      .seed(
        "ar73_03_org",
        "ar73_03_db",
        "ar73_03_admin",
        TimeoutCeiling::default(),
      )
      .await?;
    let tenant_a_tid =
      TenantId::new(tenant_a.tenant_id).ok_or("seeded tenant must have non-zero tenant_id")?;
    let mut corrupt_txn = engine
      .rel_catalog()
      .begin(
        tenant_a_tid,
        DatabaseId::new(0),
        SchemaId::new(0),
        TenantChildRow::TABLE,
      )
      .await?;
    TenantChildRow::put(
      &mut corrupt_txn,
      &TenantChildRow {
        parent_id: tenant_a.tenant_id,
        name: String::from("corrupt_zero_child"),
        child_id: 0,
      },
    )
    .await?;
    corrupt_txn.commit().await?;

    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(tenant_a, db_a, role_a)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    expect_sqlstate(
      &mut sess,
      "SELECT tenant_id FROM anydb.tenant ORDER BY tenant_id",
      "XX000",
    )
    .await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
