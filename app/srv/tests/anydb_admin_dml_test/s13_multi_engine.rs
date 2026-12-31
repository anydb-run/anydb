use std::{cell::Cell, str::from_utf8};

use anydb_base::RoleId;
use anydb_pg_engine::{CreateRoleSpec, PgEngineAdapter};
use anydb_pg_proto::ServerSecret;
use anydb_spi_tenant::{
  AuthSession, CAP_TENANT_ADMIN, CredentialMode, CredentialPayload, EngineAdapterSpi, EngineHub,
  ProvisionReq, ProvisionRes, RetireReq, TenantErr, TenantResult as SpiResult,
};
use anydb_spi_type::{PrincipalId, TenantId};
use anydb_tenant::ResourceArgs;

use super::*;

#[derive(Debug, Clone, Copy, Default)]
struct TestS3BucketAdapter;

impl EngineAdapterSpi for TestS3BucketAdapter {
  const ENGINE_ID: EngineId = EngineId::S3;
  const ENGINE_NAME: &'static str = "s3";

  fn credential_mode() -> CredentialMode {
    CredentialMode::Optional
  }

  fn validate_resource_name(name: &str) -> SpiResult<()> {
    if name.len() < 3
      || name.len() > 63
      || !name
        .bytes()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    {
      return Err(TenantErr::InvalidResourceName(name.into()));
    }
    Ok(())
  }

  fn parse_config(bytes: &[u8]) -> SpiResult<Vec<u8>> {
    Ok(bytes.to_vec())
  }

  fn encode_credential(kind: u8, bytes: &[u8]) -> SpiResult<CredentialPayload> {
    if bytes.is_empty() {
      return Err(TenantErr::InvalidCredential);
    }
    Ok(CredentialPayload::new(kind, bytes.to_vec()))
  }

  async fn provision(&self, req: &ProvisionReq<'_>) -> SpiResult<ProvisionRes> {
    Ok(ProvisionRes {
      resource_id: req.resource_id,
      incarnation: req.incarnation,
    })
  }

  async fn retire(&self, _req: &RetireReq) -> SpiResult<()> {
    Ok(())
  }
}

/// S3 test adapter that injects provisioning failures and counts retirement calls.
#[derive(Debug, Clone, Default)]
struct FailingS3BucketAdapter {
  fail_provision: Rc<Cell<bool>>,
  retire_calls: Rc<Cell<usize>>,
}

impl EngineAdapterSpi for FailingS3BucketAdapter {
  const ENGINE_ID: EngineId = EngineId::S3;
  const ENGINE_NAME: &'static str = "s3";

  fn credential_mode() -> CredentialMode {
    CredentialMode::Optional
  }

  fn validate_resource_name(name: &str) -> SpiResult<()> {
    TestS3BucketAdapter::validate_resource_name(name)
  }

  fn parse_config(bytes: &[u8]) -> SpiResult<Vec<u8>> {
    TestS3BucketAdapter::parse_config(bytes)
  }

  fn encode_credential(kind: u8, bytes: &[u8]) -> SpiResult<CredentialPayload> {
    TestS3BucketAdapter::encode_credential(kind, bytes)
  }

  async fn provision(&self, req: &ProvisionReq<'_>) -> SpiResult<ProvisionRes> {
    if self.fail_provision.get() {
      return Err(TenantErr::Backend(Box::from(
        "injected s3 provision failure",
      )));
    }
    Ok(ProvisionRes {
      resource_id: req.resource_id,
      incarnation: req.incarnation,
    })
  }

  async fn retire(&self, _req: &RetireReq) -> SpiResult<()> {
    self
      .retire_calls
      .set(self.retire_calls.get().saturating_add(1));
    Ok(())
  }
}

#[test]
fn s13_pg_adapter_and_same_name_s3_buckets_isolated_across_tenants() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    // 1. Validate PgEngineAdapter contract directly.
    PgEngineAdapter::validate_resource_name("analytics_db")?;
    let too_long = "a".repeat(64);
    for bad in ["", " padded ", "bad\0name", too_long.as_str()] {
      let err = PgEngineAdapter::validate_resource_name(bad)
        .expect_err("invalid resource name must fail validation");
      assert!(
        matches!(
          err,
          TenantErr::InvalidResourceName(ref got) if got.as_ref() == bad
        ),
        "unexpected validation error for {bad:?}: {err:?}"
      );
    }
    assert_eq!(PgEngineAdapter::parse_config(b"")?, Vec::<u8>::new());
    let cfg_err = PgEngineAdapter::parse_config(&vec![b'x'; 64 * 1024 + 1])
      .expect_err("oversized pg config must be rejected");
    assert!(
      matches!(
        cfg_err,
        TenantErr::InvalidConfig(ref msg) if msg.contains("64 KiB")
      ),
      "unexpected config error: {cfg_err:?}"
    );

    let encoded = PgEngineAdapter::encode_credential(1, b"s3cr3t-pg-pw")?;
    let verifier_str = from_utf8(&encoded.bytes)?;
    assert!(verifier_str.starts_with("SCRAM-SHA-256$"));
    let parsed_secret = ServerSecret::parse(verifier_str)?;
    assert_eq!(parsed_secret.encode(), verifier_str);

    // 2. Provision PG & S3 resources across two independent tenants using identical bucket names.
    let cluster = MockKvCluster::new();
    let (engine, _pg_client) = admin_provision_engine(&cluster)?;
    let hub = EngineHub::new(PgEngineAdapter).with(TestS3BucketAdapter);
    let mask = hub.engine_mask();
    assert!(mask.contains(EngineId::PG));
    assert!(mask.contains(EngineId::S3));

    let root = engine.tenant_plane().bootstrap_root(mask).await?;
    let root_id = TenantId::new(root.tenant_id).ok_or("root id")?;
    let root_db = engine
      .ensure_database(OrgId::new(root.tenant_id), "sys_db", RoleId::new(1))
      .await?;
    let root_role = engine
      .create_role(CreateRoleSpec::login(
        OrgId::new(root.tenant_id),
        root_db.db_id,
        "root_adm",
        true,
        CapMask::from_raw(CAP_TENANT_ADMIN),
        None,
      ))
      .await?;

    let (org_a, db_a, role_a) = engine
      .seed(
        "s13_alpha",
        "alpha_db",
        "alpha_adm",
        TimeoutCeiling::default(),
      )
      .await?;
    let (org_b, db_b, role_b) = engine
      .seed("s13_beta", "beta_db", "beta_adm", TimeoutCeiling::default())
      .await?;
    let tid_a = TenantId::new(org_a.tenant_id).ok_or("tid a")?;
    let tid_b = TenantId::new(org_b.tenant_id).ok_or("tid b")?;
    let caller_a = AuthSession {
      tenant_id: tid_a,
      principal_id: PrincipalId::new(role_a.role_id.get()).ok_or("pid a")?,
      engine_id: EngineId::PG,
      cap_mask: CapMask::from_raw(CAP_TENANT_ADMIN),
      trigger_ctx: Default::default(),
      is_system: false,
    };
    let caller_b = AuthSession {
      tenant_id: tid_b,
      principal_id: PrincipalId::new(role_b.role_id.get()).ok_or("pid b")?,
      engine_id: EngineId::PG,
      cap_mask: CapMask::from_raw(CAP_TENANT_ADMIN),
      trigger_ctx: Default::default(),
      is_system: false,
    };

    // Provision PG resource with password and passwordless PG resource via PgEngineAdapter.
    let pg_with_pw = engine
      .tenant_plane()
      .provision_resource(
        &hub,
        &ResourceArgs {
          caller: &caller_a,
          namespace: "pg",
          engine_id: EngineId::PG,
          name: "pg_app_db",
          config: br#"{"encoding":"UTF8"}"#,
          password: Some(b"pg-bucket-pw"),
        },
      )
      .await?;
    let pg_no_pw = engine
      .tenant_plane()
      .provision_resource(
        &hub,
        &ResourceArgs {
          caller: &caller_a,
          namespace: "pg",
          engine_id: EngineId::PG,
          name: "pg_no_pw_db",
          config: b"",
          password: None,
        },
      )
      .await?;
    assert_ne!(pg_with_pw.resource_id, pg_no_pw.resource_id);

    // Tenant A (with password) and Tenant B (passwordless) both create S3 bucket "shared-logs".
    let bucket_a = engine
      .tenant_plane()
      .provision_resource(
        &hub,
        &ResourceArgs {
          caller: &caller_a,
          namespace: "default",
          engine_id: EngineId::S3,
          name: "shared-logs",
          config: br#"{"region":"us-east-1"}"#,
          password: Some(b"s3-ak-sk-secret"),
        },
      )
      .await?;
    let bucket_b = engine
      .tenant_plane()
      .provision_resource(
        &hub,
        &ResourceArgs {
          caller: &caller_b,
          namespace: "default",
          engine_id: EngineId::S3,
          name: "shared-logs",
          config: br#"{"region":"eu-west-1"}"#,
          password: None,
        },
      )
      .await?;
    assert_ne!(bucket_a.resource_id, bucket_b.resource_id);

    let mut sess_a = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_a.clone(), db_a, role_a)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    let mut sess_b = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_b.clone(), db_b, role_b)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    let mut sess_root = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(root, root_db, root_role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );

    let a_s3_rows = exec_ok(
      &mut sess_a,
      &format!(
        "SELECT resource_id, tenant_id, name FROM anydb.resource \
         WHERE engine_id = {} AND name = 'shared-logs'",
        EngineId::S3.get()
      ),
    )
    .await?;
    assert_eq!(a_s3_rows.len(), 1);
    assert_eq!(
      a_s3_rows[0][0].as_deref(),
      Some(bucket_a.resource_id.to_string().as_str())
    );
    assert_eq!(
      a_s3_rows[0][1].as_deref(),
      Some(tid_a.get().to_string().as_str())
    );

    let b_s3_rows = exec_ok(
      &mut sess_b,
      &format!(
        "SELECT resource_id, tenant_id, name FROM anydb.resource \
         WHERE engine_id = {} AND name = 'shared-logs'",
        EngineId::S3.get()
      ),
    )
    .await?;
    assert_eq!(b_s3_rows.len(), 1);
    assert_eq!(
      b_s3_rows[0][0].as_deref(),
      Some(bucket_b.resource_id.to_string().as_str())
    );
    assert_eq!(
      b_s3_rows[0][1].as_deref(),
      Some(tid_b.get().to_string().as_str())
    );

    // Root admin observes both distinct S3 buckets plus both PG resources.
    let all_s3_rows = exec_ok(
      &mut sess_root,
      &format!(
        "SELECT resource_id, tenant_id FROM anydb.resource \
         WHERE engine_id = {} AND name = 'shared-logs' ORDER BY tenant_id",
        EngineId::S3.get()
      ),
    )
    .await?;
    assert_eq!(all_s3_rows.len(), 2);
    let mut got_ids: Vec<String> = all_s3_rows
      .iter()
      .map(|row| row[0].clone().unwrap_or_default())
      .collect();
    got_ids.sort();
    let mut want_ids = vec![
      bucket_a.resource_id.to_string(),
      bucket_b.resource_id.to_string(),
    ];
    want_ids.sort();
    assert_eq!(
      got_ids, want_ids,
      "root must observe exactly the two distinct S3 bucket resource ids"
    );

    // Same-name buckets resolve per tenant and match their SQL row field by field.
    for (tid, bucket) in [(tid_a, &bucket_a), (tid_b, &bucket_b)] {
      let rec = engine
        .tenant_plane()
        .resource_by_name(tid, "default", EngineId::S3.get(), "shared-logs")
        .await?
        .ok_or("shared-logs must resolve for its owning tenant")?;
      assert_eq!(rec.resource_id, bucket.resource_id);
      assert_eq!(
        (
          rec.tenant_id,
          rec.namespace.as_str(),
          rec.engine_id,
          rec.name.as_str(),
          rec.state,
        ),
        (tid.get(), "default", EngineId::S3.get(), "shared-logs", 0),
        "resource_by_name must mirror the provisioned active bucket"
      );
      let sql_rows = exec_ok(
        &mut sess_root,
        &format!(
          "SELECT resource_id, tenant_id, namespace, engine_id, name, incarnation, state \
           FROM anydb.resource WHERE resource_id = {}",
          rec.resource_id
        ),
      )
      .await?;
      assert_eq!(
        sql_rows.len(),
        1,
        "SQL must see exactly one row for resource {}",
        rec.resource_id
      );
      let expect_row = vec![
        rec.resource_id.to_string(),
        rec.tenant_id.to_string(),
        rec.namespace.clone(),
        rec.engine_id.to_string(),
        rec.name.clone(),
        rec.incarnation.to_string(),
        rec.state.to_string(),
      ];
      let got_row: Vec<String> = sql_rows[0]
        .iter()
        .map(|col| col.clone().unwrap_or_default())
        .collect();
      assert_eq!(got_row, expect_row, "SQL row must match resource_by_name");
    }
    let _ = root_id;
    Ok(())
  }))
}

#[test]
fn s13_anydb_tenant_recursive_subtree_visibility_and_isolation() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let (engine, _pg_client) = admin_provision_engine(&cluster)?;
    let hub = EngineHub::new(PgEngineAdapter);
    let root = engine
      .tenant_plane()
      .bootstrap_root(hub.engine_mask())
      .await?;
    let root_id = TenantId::new(root.tenant_id).ok_or("root id")?;

    let parent = engine
      .tenant_plane()
      .create_tenant(root_id, root_id, "corp_parent", Some("corp-parent"))
      .await?;
    let parent_id = TenantId::new(parent.tenant_id).ok_or("parent id")?;
    let child = engine
      .tenant_plane()
      .create_tenant(parent_id, parent_id, "corp_child", Some("corp-child"))
      .await?;
    let child_id = TenantId::new(child.tenant_id).ok_or("child id")?;
    let grandchild = engine
      .tenant_plane()
      .create_tenant(child_id, child_id, "corp_grand", Some("corp-grand"))
      .await?;
    let grandchild_id = TenantId::new(grandchild.tenant_id).ok_or("grandchild id")?;
    let sibling = engine
      .tenant_plane()
      .create_tenant(root_id, root_id, "other_sib", Some("other-sib"))
      .await?;

    let parent_db = engine
      .ensure_database(OrgId::new(parent.tenant_id), "p_db", RoleId::new(1))
      .await?;
    let parent_adm = engine
      .create_role(CreateRoleSpec::login(
        OrgId::new(parent.tenant_id),
        parent_db.db_id,
        "parent_adm",
        true,
        CapMask::from_raw(CAP_TENANT_ADMIN),
        None,
      ))
      .await?;
    let grand_db = engine
      .ensure_database(OrgId::new(grandchild.tenant_id), "g_db", RoleId::new(1))
      .await?;
    let grand_adm = engine
      .create_role(CreateRoleSpec::login(
        OrgId::new(grandchild.tenant_id),
        grand_db.db_id,
        "grand_adm",
        true,
        CapMask::from_raw(CAP_TENANT_ADMIN),
        None,
      ))
      .await?;

    let mut parent_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(parent.clone(), parent_db, parent_adm)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    let mut grand_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(grandchild.clone(), grand_db, grand_adm)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );

    // Parent tenant admin sees itself, child, and grandchild across depths 1..=3, never sibling.
    let parent_tree = exec_ok(
      &mut parent_sess,
      "SELECT tenant_id, parent_id, depth, name FROM anydb.tenant ORDER BY depth, tenant_id",
    )
    .await?;
    let names: Vec<Option<&str>> = parent_tree.iter().map(|r| r[3].as_deref()).collect();
    assert_eq!(
      names,
      vec![Some("corp_parent"), Some("corp_child"), Some("corp_grand")]
    );
    assert_eq!(parent_tree[0][2].as_deref(), Some("1"));
    assert_eq!(parent_tree[1][2].as_deref(), Some("2"));
    assert_eq!(
      parent_tree[1][1].as_deref(),
      Some(parent_id.get().to_string().as_str())
    );
    assert_eq!(parent_tree[2][2].as_deref(), Some("3"));
    assert_eq!(
      parent_tree[2][1].as_deref(),
      Some(child_id.get().to_string().as_str())
    );
    assert!(
      !parent_tree
        .iter()
        .any(|r| r[0].as_deref() == Some(sibling.tenant_id.to_string().as_str())),
      "parent must never observe unrelated sibling tenant"
    );

    // Leaf grandchild sees only itself.
    let grand_tree = exec_ok(
      &mut grand_sess,
      "SELECT tenant_id, depth, name FROM anydb.tenant ORDER BY depth",
    )
    .await?;
    assert_eq!(grand_tree.len(), 1);
    assert_eq!(
      grand_tree[0][0].as_deref(),
      Some(grandchild_id.get().to_string().as_str())
    );
    assert_eq!(grand_tree[0][1].as_deref(), Some("3"));
    Ok(())
  }))
}

#[test]
fn s13_create_and_drop_role_preserve_cross_engine_principal_only_when_needed() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let (engine, _pg_client) = admin_provision_engine(&cluster)?;
    let (org, db, admin_role) = engine
      .seed(
        "s13_role_org",
        "main_db",
        "org_adm",
        TimeoutCeiling::default(),
      )
      .await?;
    let tid = TenantId::new(org.tenant_id).ok_or("tid")?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org.clone(), db, admin_role.clone())
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );

    exec_ok(
      &mut sess,
      "CREATE ROLE cross_u LOGIN PASSWORD 'pg-pw' NOSUPERUSER;",
    )
    .await?;
    exec_ok(
      &mut sess,
      "CREATE ROLE pg_only_u LOGIN PASSWORD 'pg-only-pw' NOSUPERUSER;",
    )
    .await?;

    let cross_role = engine
      .get_role_by_name(OrgId::new(org.tenant_id), "cross_u", TimeoutBudget::empty())
      .await?
      .ok_or("missing cross_u")?;
    let pg_only_role = engine
      .get_role_by_name(
        OrgId::new(org.tenant_id),
        "pg_only_u",
        TimeoutBudget::empty(),
      )
      .await?
      .ok_or("missing pg_only_u")?;

    let caller = AuthSession {
      tenant_id: tid,
      principal_id: PrincipalId::new(admin_role.role_id.get()).ok_or("admin pid")?,
      engine_id: EngineId::PG,
      cap_mask: CapMask::from_raw(CAP_TENANT_ADMIN),
      trigger_ctx: Default::default(),
      is_system: false,
    };
    engine
      .tenant_plane()
      .bind_credential(
        &caller,
        cross_role.role_id.get(),
        EngineId::S3,
        1,
        b"s3-secret-verifier",
      )
      .await?;

    exec_ok(&mut sess, "DROP ROLE cross_u;").await?;
    exec_ok(&mut sess, "DROP ROLE pg_only_u;").await?;

    // Both PG roles are removed from PG authorization & `anydb.db_user_pg`.
    assert!(
      engine
        .get_role(
          OrgId::new(org.tenant_id),
          cross_role.role_id,
          TimeoutBudget::empty()
        )
        .await?
        .is_none()
    );
    assert!(
      engine
        .get_role(
          OrgId::new(org.tenant_id),
          pg_only_role.role_id,
          TimeoutBudget::empty()
        )
        .await?
        .is_none()
    );
    let pg_ext_rows = exec_ok(
      &mut sess,
      &format!(
        "SELECT db_user_id FROM anydb.db_user_pg WHERE db_user_id IN ({}, {})",
        cross_role.role_id.get(),
        pg_only_role.role_id.get()
      ),
    )
    .await?;
    assert!(pg_ext_rows.is_empty(), "db_user_pg must drop PG role rows");

    // Cross-engine db_user stays alive in `anydb.db_user` with its S3 credential intact,
    // whereas the PG-only role removes `anydb.db_user` and its PG credential.
    let kept_principals = exec_ok(
      &mut sess,
      &format!(
        "SELECT db_user_id, name FROM anydb.db_user WHERE db_user_id IN ({}, {})",
        cross_role.role_id.get(),
        pg_only_role.role_id.get()
      ),
    )
    .await?;
    assert_eq!(kept_principals.len(), 1);
    assert_eq!(kept_principals[0][1].as_deref(), Some("cross_u"));

    let kept_creds = exec_ok(
      &mut sess,
      &format!(
        "SELECT engine_id FROM anydb.credential WHERE db_user_id IN ({}, {})",
        cross_role.role_id.get(),
        pg_only_role.role_id.get()
      ),
    )
    .await?;
    assert_eq!(kept_creds, vec![vec![Some(EngineId::S3.get().to_string())]]);
    Ok(())
  }))
}

#[test]
fn s13_failed_provision_and_static_dml_leave_no_half_registered_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let (engine, _pg_client) = admin_provision_engine(&cluster)?;
    let fail_provision = Rc::new(Cell::new(true));
    let retire_calls = Rc::new(Cell::new(0usize));
    let hub = EngineHub::new(PgEngineAdapter).with(FailingS3BucketAdapter {
      fail_provision: Rc::clone(&fail_provision),
      retire_calls: Rc::clone(&retire_calls),
    });
    let _root = engine
      .tenant_plane()
      .bootstrap_root(hub.engine_mask())
      .await?;
    let (org, db, admin_role) = engine
      .seed(
        "s13_fail_org",
        "fail_db",
        "fail_adm",
        TimeoutCeiling::default(),
      )
      .await?;
    let plane = engine.tenant_plane();
    let tid = TenantId::new(org.tenant_id).ok_or("tid")?;
    let caller = AuthSession {
      tenant_id: tid,
      principal_id: PrincipalId::new(admin_role.role_id.get()).ok_or("admin pid")?,
      engine_id: EngineId::PG,
      cap_mask: CapMask::from_raw(CAP_TENANT_ADMIN),
      trigger_ctx: Default::default(),
      is_system: false,
    };
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org.clone(), db, admin_role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );

    // 1. A failing engine provision retires once and leaves no routable row behind.
    let err = plane
      .provision_resource(
        &hub,
        &ResourceArgs {
          caller: &caller,
          namespace: "default",
          engine_id: EngineId::S3,
          name: "fail-bucket",
          config: br#"{"region":"us-east-1"}"#,
          password: Some(b"s3-fail-secret"),
        },
      )
      .await
      .expect_err("injected provision failure must surface");
    assert!(
      err.to_string().contains("injected s3 provision failure"),
      "{err}"
    );
    assert_eq!(
      retire_calls.get(),
      1,
      "failed provisioning must retire once"
    );
    assert!(
      plane
        .resource_by_name(tid, "default", EngineId::S3.get(), "fail-bucket")
        .await?
        .is_none(),
      "failed bucket must not resolve by name"
    );
    let live = plane.resources_of(tid).await?;
    assert!(live.iter().all(|rec| rec.name != "fail-bucket"), "{live:?}");
    let sql_live = exec_ok(
      &mut sess,
      "SELECT resource_id FROM anydb.resource WHERE name = 'fail-bucket'",
    )
    .await?;
    assert!(
      sql_live.is_empty(),
      "failed bucket left a live row: {sql_live:?}"
    );
    let s3_live = exec_ok(
      &mut sess,
      &format!(
        "SELECT resource_id FROM anydb.resource WHERE engine_id = {} AND state IN (0, 1, 3)",
        EngineId::S3.get()
      ),
    )
    .await?;
    assert!(s3_live.is_empty(), "live s3 rows remain: {s3_live:?}");
    let tombstones = exec_ok(
      &mut sess,
      "SELECT state, name FROM anydb.resource WHERE state = 2 AND retired_ms IS NOT NULL",
    )
    .await?;
    assert_eq!(tombstones.len(), 1, "tombstones: {tombstones:?}");
    assert_eq!(tombstones[0][0].as_deref(), Some("2"));
    assert!(
      tombstones[0][1]
        .as_deref()
        .is_some_and(|name| name.starts_with("fail-bucket#retired:")),
      "unexpected tombstone name: {:?}",
      tombstones[0][1]
    );
    let creds = exec_ok(
      &mut sess,
      &format!(
        "SELECT credential_id FROM anydb.credential WHERE tenant_id = {} AND engine_id = {}",
        tid.get(),
        EngineId::S3.get()
      ),
    )
    .await?;
    assert!(creds.is_empty(), "unexpected s3 credentials: {creds:?}");

    // 2. A multi-row direct INSERT into a control-plane-only system table is
    // rejected atomically with 42501 and leaves no partial rows behind.
    let tid_raw = tid.get();
    let (sqlstate, msg) = run_sql(
      &mut sess,
      &format!(
        "INSERT INTO anydb.db_user \
         (db_user_id, tenant_id, name, kind, disabled, frozen, created_ms, updated_ms) \
         VALUES \
         (9201, {tid_raw}, 'rollback_ok', 0, false, false, 1, 1), \
         (9202, {tid_raw}, 'rollback_bad', 4, false, false, 1, 1)"
      ),
    )
    .await
    .expect_err("direct db_user INSERT must be rejected by the write policy");
    assert_eq!(sqlstate, "42501", "unexpected error: {msg}");
    let leftover = exec_ok(
      &mut sess,
      "SELECT db_user_id FROM anydb.db_user WHERE db_user_id IN (9201, 9202)",
    )
    .await?;
    assert!(leftover.is_empty(), "failed insert kept rows: {leftover:?}");
    Ok(())
  }))
}
