//! Four-layer timeout, tenant-role isolation and dual-keyspace verification.
//!
//! Every policy check is exercised through the same public API the server uses
//! on a live connection: `EffectiveTimeout::resolve`, the catalog guards, the
//! login resolver and the planner's billing guard. The dual-keyspace test
//! writes the same logical key into two API v2 keyspaces and proves scans,
//! destroy-range and GC safe points never cross the physical prefix.

mod support;

use std::{rc::Rc, time::Instant};

use anydb::{AnyDbConfig, PgTenantAuth, engine::seed_id};
use anydb_base::{
  DatabaseId, EffectiveTimeout, EngineKind, Error as BaseError, RoleId, RoleScope,
  SQLSTATE_INSUFFICIENT_PRIVILEGE, SQLSTATE_QUERY_CANCELED, SQLSTATE_TRANSACTION_TIMEOUT, TenantId,
  TimeoutBudget, TimeoutCeiling, TimeoutCfg, TimeoutKind,
};
use anydb_catalog::{Error as CatalogError, TenantPolicy};
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq};
use anydb_kv::{GcPd, KvError, MIN_PHYSICAL_TABLE_ID, TiKvTxn, TxnCfg, unsafe_destroy_range};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_pg_binder::{SchemaSnapshotExt, bind_sql};
use anydb_pg_err::{SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION, SQLSTATE_INVALID_PASSWORD};
use anydb_plan::{
  BindContext, Error as PlanError, PlanId, PlanIr, PlanNode, RoleContext, SchemaSnapshot,
  SysViewScanNode,
};
use anydb_sql_dialect::PgDialect;
use anydb_sysview::{BILLING_CURRENT_OID, BILLING_USAGE_HOURLY_OID, is_billing_view};
use anydb_verify_e2e::{TestResult, VerifyError, message, mock_runtime, row_key};
use hio::sync::AbortSource;

const TENANT_CEILING: TimeoutCeiling = TimeoutCeiling {
  statement_ms: 5_000,
  transaction_ms: 60_000,
  idle_in_txn_ms: 30_000,
  lock_ms: 2_000,
  idle_session_ms: 600_000,
  lock_ttl_cap_ms: 15_000,
};

const DATABASE_CEILING: TimeoutCeiling = TimeoutCeiling {
  statement_ms: 4_000,
  transaction_ms: 50_000,
  idle_in_txn_ms: 20_000,
  lock_ms: 1_000,
  idle_session_ms: 500_000,
  lock_ttl_cap_ms: 10_000,
};

const ROLE_CEILING: TimeoutCeiling = TimeoutCeiling {
  statement_ms: 3_000,
  transaction_ms: 40_000,
  idle_in_txn_ms: 10_000,
  lock_ms: 500,
  idle_session_ms: 400_000,
  lock_ttl_cap_ms: 5_000,
};

const SESSION_CFG: TimeoutCfg = TimeoutCfg {
  statement_ms: 1_000,
  transaction_ms: 30_000,
  idle_in_txn_ms: 5_000,
  lock_ms: 100,
  idle_session_ms: 300_000,
};

#[test]
fn four_layer_timeout_resolves_to_the_documented_sqlstate() {
  // Every layer sets a value: the session wins each minimum, and the storage
  // lock cap ignores the session layer.
  let effective =
    EffectiveTimeout::resolve(SESSION_CFG, TENANT_CEILING, DATABASE_CEILING, ROLE_CEILING);
  assert_eq!(effective.statement_ms, 1_000);
  assert_eq!(effective.transaction_ms, 30_000);
  assert_eq!(effective.idle_in_txn_ms, 5_000);
  assert_eq!(effective.lock_ms, 100);
  assert_eq!(effective.idle_session_ms, 300_000);
  assert_eq!(effective.lock_ttl_cap_ms, 5_000);
  assert_eq!(TimeoutKind::Statement.sqlstate(), SQLSTATE_QUERY_CANCELED);
  assert_eq!(
    TimeoutKind::Transaction.sqlstate(),
    SQLSTATE_TRANSACTION_TIMEOUT
  );
  assert_eq!(TimeoutKind::Lock.sqlstate(), "55P03");
  assert_eq!(TimeoutKind::IdleInTransaction.sqlstate(), "25P03");
  assert_eq!(TimeoutKind::IdleSession.sqlstate(), "57P05");

  // A `0` in the session layer never disables a configured ceiling, and
  // `u64::MAX` cannot widen it either.
  let open_session = EffectiveTimeout::resolve(
    TimeoutCfg::default(),
    TENANT_CEILING,
    DATABASE_CEILING,
    ROLE_CEILING,
  );
  assert_eq!(open_session.statement_ms, 3_000);
  let bypass = TimeoutCfg {
    statement_ms: u64::MAX,
    transaction_ms: u64::MAX,
    idle_in_txn_ms: u64::MAX,
    lock_ms: u64::MAX,
    idle_session_ms: u64::MAX,
  };
  let clamped = EffectiveTimeout::resolve(bypass, TENANT_CEILING, DATABASE_CEILING, ROLE_CEILING);
  assert_eq!(clamped.statement_ms, 3_000);
  assert_eq!(clamped.lock_ms, 500);

  // Enterprise (`0`) tenant plus every child at zero means truly unlimited.
  let enterprise = EffectiveTimeout::resolve(
    TimeoutCfg::default(),
    TimeoutCeiling::default(),
    TimeoutCeiling::default(),
    TimeoutCeiling::default(),
  );
  assert_eq!(enterprise, EffectiveTimeout::default());
  assert_eq!(enterprise.statement_ms, 0);

  // Lowering the tenant ceiling at runtime clamps already configured child
  // layers on the next resolution; no database or role migration is needed.
  let lowered = TimeoutCeiling {
    statement_ms: 200,
    transaction_ms: 500,
    idle_in_txn_ms: 100,
    lock_ms: 50,
    idle_session_ms: 1_000,
    lock_ttl_cap_ms: 100,
  };
  let rebound = EffectiveTimeout::resolve(SESSION_CFG, lowered, DATABASE_CEILING, ROLE_CEILING);
  assert_eq!(rebound.statement_ms, 200);
  assert_eq!(rebound.transaction_ms, 500);
  assert_eq!(rebound.idle_in_txn_ms, 100);
  assert_eq!(rebound.lock_ms, 50);
  assert_eq!(rebound.idle_session_ms, 1_000);
  assert_eq!(rebound.lock_ttl_cap_ms, 100);
}

#[test]
fn child_ceiling_above_tenant_is_rejected_with_42501() -> TestResult {
  let rt = mock_runtime()?;
  rt.block_on(async {
    let engine = support::mock_engine(&AnyDbConfig::default())?;
    let (tenant, database, _role) = engine
      .seed("acme", "acme_db", "alice", TENANT_CEILING)
      .await?;
    let mut database_meta = engine
      .probe()
      .kv
      .get_database(tenant.tenant_id, database.db_id, TimeoutBudget::empty())
      .await?
      .ok_or_else(|| message("seeded database missing"))?;
    let wider = TimeoutCeiling {
      statement_ms: TENANT_CEILING.statement_ms + 1,
      ..TENANT_CEILING
    };
    database_meta.timeout_ceiling = wider;
    let tenant_policy = engine
      .tenant_store()?
      .get_tenant(tenant.tenant_id, TimeoutBudget::empty())
      .await?
      .map(|tenant| TenantPolicy::new(tenant.timeout_ceiling, tenant.max_conn));
    let error = engine
      .probe()
      .kv
      .update_database(
        tenant.tenant_id,
        &database_meta,
        tenant_policy,
        TimeoutBudget::empty(),
      )
      .await
      .err()
      .ok_or_else(|| message("wider database ceiling was accepted"))?;
    assert!(matches!(error, CatalogError::LimitExceedsTenant { .. }));
    assert_eq!(error.sqlstate(), SQLSTATE_INSUFFICIENT_PRIVILEGE);

    // The same guard applies to roles.
    let tenant_store = engine.tenant_store()?;
    let mut role_meta = tenant_store
      .get_role(
        tenant.tenant_id,
        EngineKind::Pg,
        _role.role_id,
        TimeoutBudget::empty(),
      )
      .await?
      .ok_or_else(|| message("seeded role missing"))?;
    role_meta.timeout_ceiling.lock_ms = TENANT_CEILING.lock_ms + 1;
    let error = tenant_store
      .alter_role(&role_meta, TimeoutBudget::empty())
      .await
      .err()
      .ok_or_else(|| message("wider role ceiling was accepted"))?;
    assert_eq!(error.sqlstate(), SQLSTATE_INSUFFICIENT_PRIVILEGE);
    Ok::<(), VerifyError>(())
  })?;
  Ok(())
}

#[test]
fn tenant_role_is_scoped_and_cross_tenant_login_is_denied() -> TestResult {
  let rt = mock_runtime()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (tenant_a, database_a, _role_a) = engine
      .seed("tenant_a", "db_a", "admin_a", TimeoutCeiling::default())
      .await?;
    let tenant_b = engine
      .create_tenant("tenant_b", TimeoutCeiling::default())
      .await?;
    let owner_b = RoleId::new(seed_id("tenant_b.role", "admin_b"));
    let database_b = engine
      .create_database(tenant_b.tenant_id, "db_b", owner_b)
      .await?;
    let role_b = engine
      .create_role(
        tenant_b.tenant_id,
        database_b.db_id,
        "admin_b",
        RoleScope::TenantAdmin,
        None,
      )
      .await?;
    // Same name, independent role row and name index per tenant.
    let shared_a = engine
      .create_role(
        tenant_a.tenant_id,
        database_a.db_id,
        "shared",
        RoleScope::DatabaseScoped,
        None,
      )
      .await?;
    let shared_b = engine
      .create_role(
        tenant_b.tenant_id,
        database_b.db_id,
        "shared",
        RoleScope::DatabaseScoped,
        None,
      )
      .await?;
    assert_ne!(shared_a.role_id, shared_b.role_id);
    assert_eq!(
      engine
        .tenant_store()?
        .get_role_by_name(
          tenant_a.tenant_id,
          EngineKind::Pg,
          "shared",
          TimeoutBudget::empty()
        )
        .await?
        .map(|meta| meta.role_id),
      Some(shared_a.role_id)
    );
    assert_eq!(
      engine
        .tenant_store()?
        .get_role_by_name(
          tenant_b.tenant_id,
          EngineKind::Pg,
          "shared",
          TimeoutBudget::empty()
        )
        .await?
        .map(|meta| meta.role_id),
      Some(shared_b.role_id)
    );
    // The role id is tenant scoped, so a foreign id never resolves.
    assert!(
      engine
        .tenant_store()?
        .get_role(
          tenant_a.tenant_id,
          EngineKind::Pg,
          shared_b.role_id,
          TimeoutBudget::empty()
        )
        .await?
        .is_none()
    );
    let auth = PgTenantAuth::new(Rc::clone(&engine), 0, None)?;
    let abort = AbortSource::new();
    let token = abort.token();
    let budget = TimeoutBudget::empty();
    let own = auth
      .resolve_auth(
        &EngineLoginReq {
          engine: EngineKind::Pg,
          role_name: "shared",
          database_name: "",
          tenant_hint: Some("tenant_a"),
          sni_host: None,
          is_tls: false,
          default_tenant: None,
        },
        budget,
        &token,
      )
      .await;
    assert_eq!(
      own.expect("own-tenant login").identity.role_id,
      shared_a.role_id
    );

    // A role that only exists in tenant B is invisible to a tenant A login.
    // The denial is a hard `28000`, never an empty-role placeholder that a
    // later admission step could accept.
    let denied = auth
      .resolve_auth(
        &EngineLoginReq {
          engine: EngineKind::Pg,
          role_name: "admin_b",
          database_name: "",
          tenant_hint: Some("tenant_a"),
          sni_host: None,
          is_tls: false,
          default_tenant: Some("tenant_a"),
        },
        budget,
        &token,
      )
      .await
      .expect_err("cross-tenant login must be rejected");
    assert_eq!(
      denied.sqlstate(),
      SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION
    );
    assert_ne!(denied.sqlstate(), SQLSTATE_INVALID_PASSWORD);
    // An absent role in the resolved tenant keeps the same precise `28000`
    // instead of collapsing into the wrong-password `28P01`.
    let absent = auth
      .resolve_auth(
        &EngineLoginReq {
          engine: EngineKind::Pg,
          role_name: "ghost_a",
          database_name: "",
          tenant_hint: Some("tenant_a"),
          sni_host: None,
          is_tls: false,
          default_tenant: Some("tenant_a"),
        },
        budget,
        &token,
      )
      .await
      .expect_err("an absent role must be rejected");
    assert_eq!(
      absent.sqlstate(),
      SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION
    );
    // An explicit tenant hint must win over the deployment default tenant:
    // tenant B's role can never be authorized by falling back to it.
    let fallback = auth
      .resolve_auth(
        &EngineLoginReq {
          engine: EngineKind::Pg,
          role_name: "admin_b",
          database_name: "",
          tenant_hint: Some("tenant_a"),
          sni_host: None,
          is_tls: false,
          default_tenant: Some("tenant_b"),
        },
        budget,
        &token,
      )
      .await
      .expect_err("the default tenant must not override the hint");
    assert_eq!(
      fallback.sqlstate(),
      SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION
    );
    // The same role succeeds when routed to its own tenant through either the
    // startup `tenant` hint or the `role@tenant` compound form.
    let hinted = auth
      .resolve_auth(
        &EngineLoginReq {
          engine: EngineKind::Pg,
          role_name: "admin_b",
          database_name: "",
          tenant_hint: Some("tenant_b"),
          sni_host: None,
          is_tls: false,
          default_tenant: None,
        },
        budget,
        &token,
      )
      .await
      .map_err(auth_error)?;
    assert_eq!(hinted.identity.role_id, role_b.role_id);
    let compound = auth
      .resolve_auth(
        &EngineLoginReq {
          engine: EngineKind::Pg,
          role_name: "admin_b@tenant_b",
          database_name: "",
          tenant_hint: None,
          sni_host: None,
          is_tls: false,
          default_tenant: None,
        },
        budget,
        &token,
      )
      .await
      .map_err(auth_error)?;
    assert_eq!(compound.identity.role_id, role_b.role_id);
    // TLS SNI routing resolves the tenant from the leftmost label.
    let req = EngineLoginReq {
      engine: EngineKind::Pg,
      role_name: "admin_b",
      database_name: "",
      tenant_hint: None,
      sni_host: Some("tenant_b.example.com"),
      is_tls: true,
      default_tenant: None,
    };
    assert_eq!(req.resolve().tenant_name, Some("tenant_b"));
    let sni = auth
      .resolve_auth(&req, budget, &token)
      .await
      .map_err(auth_error)?;
    assert_eq!(sni.identity.role_id, role_b.role_id);
    Ok::<(), VerifyError>(())
  })?;
  Ok(())
}

fn auth_error(err: BaseError) -> VerifyError {
  message(format!("{err} ({})", err.sqlstate()))
}

fn bind(schema: &SchemaSnapshot, role: RoleContext, sql: &str) -> Result<PlanIr, PlanError> {
  let context =
    BindContext::<PgDialect>::new(TenantId::new(1), DatabaseId::new(1), "offline", "alice");
  bind_sql(schema, context, role, sql)
}

#[test]
fn billing_view_is_write_protected_and_projects_per_scope() -> TestResult {
  let schema = SchemaSnapshot::from_ddl("CREATE TABLE plain (id int8, name text);")
    .map_err(|err| message(err.to_string()))?;
  let superuser = RoleContext::superuser(RoleId::new(1));
  assert!(is_billing_view(BILLING_CURRENT_OID));
  assert!(is_billing_view(BILLING_USAGE_HOURLY_OID));
  for sql in [
    "INSERT INTO pg_billing_current (tenant_id) VALUES (1)",
    "UPDATE pg_billing_current SET cpu_ms = 1",
    "DELETE FROM pg_billing_current",
    "COPY pg_billing_current FROM STDIN",
    "ALTER TABLE pg_billing_current ADD COLUMN x int8",
    "DROP TABLE pg_billing_current",
    "TRUNCATE pg_billing_current",
  ] {
    let error = bind(&schema, superuser, sql).expect_err(sql);
    assert_eq!(error.sqlstate(), SQLSTATE_INSUFFICIENT_PRIVILEGE, "{sql}");
  }
  // Reads and exported reads stay available.
  assert!(bind(&schema, superuser, "SELECT * FROM pg_billing_current").is_ok());
  assert!(
    bind(
      &schema,
      superuser,
      "COPY (SELECT tenant_id FROM pg_billing_current) TO STDOUT"
    )
    .is_ok()
  );
  // A database-scoped role reads only its own database projection and cannot
  // read the cross-tenant metering view.
  let database_role = RoleContext::role(RoleId::new(1)).with_scope(RoleScope::DatabaseScoped);
  assert!(
    bind(
      &schema,
      database_role,
      "SELECT tenant_id FROM pg_billing_current"
    )
    .is_ok()
  );
  let error = bind(&schema, database_role, "SELECT * FROM pg_stat_tenant_usage")
    .expect_err("tenant metering must be hidden");
  assert_eq!(error.sqlstate(), SQLSTATE_INSUFFICIENT_PRIVILEGE);
  let plan = bind(
    &schema,
    database_role,
    "SELECT tenant_id FROM pg_billing_current",
  )
  .map_err(|err| message(err.to_string()))?;
  let view =
    sys_view_scan(&plan, plan.root()).ok_or_else(|| message("missing billing view scan"))?;
  assert_eq!(view.db_filter, Some(DatabaseId::new(1)));
  Ok(())
}

/// Depth-first search for the first synthesized view scan.
fn sys_view_scan(plan: &PlanIr, id: PlanId) -> Option<&SysViewScanNode> {
  match plan.node(id)? {
    PlanNode::SysViewScan(view) => Some(view),
    PlanNode::Project { input, .. }
    | PlanNode::Filter { input, .. }
    | PlanNode::Sort { input, .. }
    | PlanNode::Limit { input, .. } => sys_view_scan(plan, *input),
    _ => None,
  }
}

#[test]
fn dual_keyspace_data_gc_and_destroy_range_stay_isolated() -> TestResult {
  let rt = mock_runtime()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    cluster.add_keyspace("ks_alpha");
    cluster.add_keyspace("ks_beta");
    let alpha = cluster.codec("ks_alpha")?;
    let beta = cluster.codec("ks_beta")?;
    assert_ne!(alpha.prefix(), beta.prefix());
    let key = row_key(1024, b"same");

    for (codec, value) in [(&alpha, b"alpha".as_slice()), (&beta, b"beta".as_slice())] {
      let mut txn = TiKvTxn::begin(
        MockTiKvClient::new(cluster.clone(), codec.clone()),
        TxnCfg::new(),
        TimeoutBudget::empty(),
      )
      .await?;
      txn.put(&key, value)?;
      txn.commit().await?;
    }
    let alpha_reader = TiKvTxn::begin(
      MockTiKvClient::new(cluster.clone(), alpha.clone()),
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    let beta_reader = TiKvTxn::begin(
      MockTiKvClient::new(cluster.clone(), beta.clone()),
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    assert_eq!(alpha_reader.get(&key).await?, Some(b"alpha".to_vec()));
    assert_eq!(beta_reader.get(&key).await?, Some(b"beta".to_vec()));

    // GC safe points are per keyspace: advancing alpha must not move beta,
    // and txn_safe_point advancement alone leaves physical gc_safe_point at 0.
    let alpha_id = alpha.id().get();
    let beta_id = beta.id().get();
    cluster.advance_txn_safe_point(alpha_id, 500).await?;
    assert_eq!(cluster.get_gc_state(alpha_id).await?.txn_safe_point, 500);
    assert_eq!(cluster.get_gc_state(alpha_id).await?.gc_safe_point, 0);
    GcPd::advance_gc_safe_point(&cluster, alpha_id, 500).await?;
    assert_eq!(cluster.get_gc_state(alpha_id).await?.gc_safe_point, 500);
    assert_eq!(cluster.get_gc_state(beta_id).await?.txn_safe_point, 0);
    assert_eq!(cluster.get_gc_state(beta_id).await?.gc_safe_point, 0);
    assert_ne!(alpha_id, beta_id);

    // Destroying alpha's range leaves every beta key in place, and a physical
    // range outside the caller's keyspace is rejected before any RPC.
    let alpha_client = MockTiKvClient::new(cluster.clone(), alpha.clone());
    let foreign_start = beta.pack_key(&row_key(2048, b"x"));
    assert!(matches!(
      alpha.validate_unsafe_destroy_range(&foreign_start, beta.end_key(), MIN_PHYSICAL_TABLE_ID),
      Err(KvError::UnsafeDestroyRejected(_))
    ));
    unsafe_destroy_range(
      &alpha_client,
      &row_key(1024, b""),
      b"",
      MIN_PHYSICAL_TABLE_ID,
      TimeoutBudget::empty(),
      Instant::now(),
    )
    .await?;
    let remaining = cluster.key_li();
    assert!(!remaining.is_empty());
    for physical in remaining {
      assert!(beta.strip_key(&physical).is_ok(), "beta data disappeared");
    }
    Ok::<(), VerifyError>(())
  })?;
  Ok(())
}
