//! Four-layer timeout, org-role isolation and dual-keyspace verification.
//!
//! Every policy check is exercised through the same public API the server uses
//! on a live connection: `EffectiveTimeout::resolve`, the catalog guards, the
//! login resolver and the planner's billing guard. The dual-keyspace test
//! writes the same logical key into two API v2 keyspaces and proves scans,
//! destroy-range and GC safe points never cross the physical prefix.

mod support;

use std::{rc::Rc, time::Instant};

use anydb_base::{
  DatabaseId, EffectiveTimeout, EngineKind, Error as BaseError, OrgId, RoleId, RoleScope,
  SQLSTATE_INSUFFICIENT_PRIVILEGE, SQLSTATE_QUERY_CANCELED, SQLSTATE_TRANSACTION_TIMEOUT,
  TimeoutBudget, TimeoutCeiling, TimeoutCfg, TimeoutKind,
};
use anydb_catalog::{Error as CatalogError, FIRST_USER_PHYS_TABLE_ID, OrgPolicy};
use anydb_ddl::{Error as DdlError, SafePointPlane, SafePointSet, validate_range};
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq};
use anydb_kv_mock::spi::MockKvCluster;
use anydb_kv_spi::{KeyRange, KvStore, KvTxn};
use anydb_pg_binder::{SchemaSnapshotExt, bind_sql};
use anydb_pg_engine::{PgOrgAuth, engine::seed_id};
use anydb_pg_err::{SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION, SQLSTATE_INVALID_PASSWORD};
use anydb_pg_sysview::{BILLING_CURRENT_OID, BILLING_USAGE_HOURLY_OID, is_billing_view};
use anydb_plan::{
  BindContext, Error as PlanError, PlanId, PlanIr, PlanNode, RoleContext, SchemaSnapshot,
  SysViewScanNode,
};
use anydb_runtime::AnyDbConfig;
use anydb_sql_dialect::PgDialect;
use anydb_tuple::sql_range_end;
use anydb_verify_e2e::{TestResult, VerifyError, message, mock_runtime, row_key};
use hio_sync::AbortSource;

const ORG_CEILING: TimeoutCeiling = TimeoutCeiling {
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
    EffectiveTimeout::resolve(SESSION_CFG, ORG_CEILING, DATABASE_CEILING, ROLE_CEILING);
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
    ORG_CEILING,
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
  let clamped = EffectiveTimeout::resolve(bypass, ORG_CEILING, DATABASE_CEILING, ROLE_CEILING);
  assert_eq!(clamped.statement_ms, 3_000);
  assert_eq!(clamped.lock_ms, 500);

  // Enterprise (`0`) org plus every child at zero means truly unlimited.
  let enterprise = EffectiveTimeout::resolve(
    TimeoutCfg::default(),
    TimeoutCeiling::default(),
    TimeoutCeiling::default(),
    TimeoutCeiling::default(),
  );
  assert_eq!(enterprise, EffectiveTimeout::default());
  assert_eq!(enterprise.statement_ms, 0);

  // Lowering the org ceiling at runtime clamps already configured child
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
fn child_ceiling_above_org_is_rejected_with_42501() -> TestResult {
  let rt = mock_runtime()?;
  rt.block_on(async {
    let engine = support::mock_engine(&AnyDbConfig::default())?;
    let (org, database, _role) = engine.seed("acme", "acme_db", "alice", ORG_CEILING).await?;
    let mut database_meta = engine
      .probe()
      .kv
      .get_database(org.org_id, database.db_id, TimeoutBudget::empty())
      .await?
      .ok_or_else(|| message("seeded database missing"))?;
    let wider = TimeoutCeiling {
      statement_ms: ORG_CEILING.statement_ms + 1,
      ..ORG_CEILING
    };
    database_meta.timeout_ceiling = wider;
    let org_policy = engine
      .org_store()?
      .get_org(org.org_id, TimeoutBudget::empty())
      .await?
      .map(|org| OrgPolicy::new(org.timeout_ceiling, org.max_conn));
    let error = engine
      .probe()
      .kv
      .update_database(
        org.org_id,
        &database_meta,
        org_policy,
        TimeoutBudget::empty(),
      )
      .await
      .err()
      .ok_or_else(|| message("wider database ceiling was accepted"))?;
    assert!(matches!(error, CatalogError::LimitExceedsOrg { .. }));
    assert_eq!(error.sqlstate(), SQLSTATE_INSUFFICIENT_PRIVILEGE);

    // The same guard applies to roles.
    let org_store = engine.org_store()?;
    let mut role_meta = org_store
      .get_role(
        org.org_id,
        EngineKind::Pg,
        _role.role_id,
        TimeoutBudget::empty(),
      )
      .await?
      .ok_or_else(|| message("seeded role missing"))?;
    role_meta.timeout_ceiling.lock_ms = ORG_CEILING.lock_ms + 1;
    let error = org_store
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
fn org_role_is_scoped_and_cross_org_login_is_denied() -> TestResult {
  let rt = mock_runtime()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org_a, database_a, _role_a) = engine
      .seed("org_a", "db_a", "admin_a", TimeoutCeiling::default())
      .await?;
    let org_b = engine
      .create_org("org_b", TimeoutCeiling::default())
      .await?;
    let owner_b = RoleId::new(seed_id("org_b.role", "admin_b"));
    let database_b = engine
      .create_database(org_b.org_id, "db_b", owner_b)
      .await?;
    let role_b = engine
      .create_role(
        org_b.org_id,
        database_b.db_id,
        "admin_b",
        RoleScope::OrgAdmin,
        None,
      )
      .await?;
    // Same name, independent role row and name index per org.
    let shared_a = engine
      .create_role(
        org_a.org_id,
        database_a.db_id,
        "shared",
        RoleScope::DatabaseScoped,
        None,
      )
      .await?;
    let shared_b = engine
      .create_role(
        org_b.org_id,
        database_b.db_id,
        "shared",
        RoleScope::DatabaseScoped,
        None,
      )
      .await?;
    assert_ne!(shared_a.role_id, shared_b.role_id);
    assert_eq!(
      engine
        .org_store()?
        .get_role_by_name(
          org_a.org_id,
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
        .org_store()?
        .get_role_by_name(
          org_b.org_id,
          EngineKind::Pg,
          "shared",
          TimeoutBudget::empty()
        )
        .await?
        .map(|meta| meta.role_id),
      Some(shared_b.role_id)
    );
    // The role id is org scoped, so a foreign id never resolves.
    assert!(
      engine
        .org_store()?
        .get_role(
          org_a.org_id,
          EngineKind::Pg,
          shared_b.role_id,
          TimeoutBudget::empty()
        )
        .await?
        .is_none()
    );
    let auth = PgOrgAuth::new(Rc::clone(&engine), 0, None)?;
    let abort = AbortSource::new();
    let token = abort.token();
    let budget = TimeoutBudget::empty();
    let own = auth
      .resolve_auth(
        &EngineLoginReq {
          engine: EngineKind::Pg,
          role_name: "shared",
          database_name: "",
          org_hint: Some("org_a"),
          sni_host: None,
          is_tls: false,
          default_org: None,
        },
        budget,
        &token,
      )
      .await;
    assert_eq!(
      own.expect("own-org login").identity.role_id,
      shared_a.role_id
    );

    // A role that only exists in org B is invisible to an org A login.
    // The denial is a hard `28000`, never an empty-role placeholder that a
    // later admission step could accept.
    let denied = auth
      .resolve_auth(
        &EngineLoginReq {
          engine: EngineKind::Pg,
          role_name: "admin_b",
          database_name: "",
          org_hint: Some("org_a"),
          sni_host: None,
          is_tls: false,
          default_org: Some("org_a"),
        },
        budget,
        &token,
      )
      .await
      .expect_err("cross-org login must be rejected");
    assert_eq!(
      denied.sqlstate(),
      SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION
    );
    assert_ne!(denied.sqlstate(), SQLSTATE_INVALID_PASSWORD);
    // An absent role in the resolved org keeps the same precise `28000`
    // instead of collapsing into the wrong-password `28P01`.
    let absent = auth
      .resolve_auth(
        &EngineLoginReq {
          engine: EngineKind::Pg,
          role_name: "ghost_a",
          database_name: "",
          org_hint: Some("org_a"),
          sni_host: None,
          is_tls: false,
          default_org: Some("org_a"),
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
    // An explicit org hint must win over the deployment default org:
    // org B's role can never be authorized by falling back to it.
    let fallback = auth
      .resolve_auth(
        &EngineLoginReq {
          engine: EngineKind::Pg,
          role_name: "admin_b",
          database_name: "",
          org_hint: Some("org_a"),
          sni_host: None,
          is_tls: false,
          default_org: Some("org_b"),
        },
        budget,
        &token,
      )
      .await
      .expect_err("the default org must not override the hint");
    assert_eq!(
      fallback.sqlstate(),
      SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION
    );
    // The same role succeeds when routed to its own org through either the
    // startup `org` hint or the `role@org` compound form.
    let hinted = auth
      .resolve_auth(
        &EngineLoginReq {
          engine: EngineKind::Pg,
          role_name: "admin_b",
          database_name: "",
          org_hint: Some("org_b"),
          sni_host: None,
          is_tls: false,
          default_org: None,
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
          role_name: "admin_b@org_b",
          database_name: "",
          org_hint: None,
          sni_host: None,
          is_tls: false,
          default_org: None,
        },
        budget,
        &token,
      )
      .await
      .map_err(auth_error)?;
    assert_eq!(compound.identity.role_id, role_b.role_id);
    // TLS SNI routing resolves the org from the leftmost label.
    let req = EngineLoginReq {
      engine: EngineKind::Pg,
      role_name: "admin_b",
      database_name: "",
      org_hint: None,
      sni_host: Some("org_b.example.com"),
      is_tls: true,
      default_org: None,
    };
    assert_eq!(req.resolve().org_name, Some("org_b"));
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
    BindContext::<PgDialect>::new(OrgId::new(1), DatabaseId::new(1), "offline", "alice");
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
    "INSERT INTO pg_billing_current (org_id) VALUES (1)",
    "UPDATE pg_billing_current SET storage_byte = 1",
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
      "COPY (SELECT org_id FROM pg_billing_current) TO STDOUT"
    )
    .is_ok()
  );
  // A database-scoped role reads only its own database projection and cannot
  // read the cross-org metering view.
  let database_role = RoleContext::role(RoleId::new(1)).with_scope(RoleScope::DatabaseScoped);
  assert!(
    bind(
      &schema,
      database_role,
      "SELECT org_id FROM pg_billing_current"
    )
    .is_ok()
  );
  let error = bind(&schema, database_role, "SELECT * FROM pg_stat_org_usage")
    .expect_err("org metering must be hidden");
  assert_eq!(error.sqlstate(), SQLSTATE_INSUFFICIENT_PRIVILEGE);
  let plan = bind(
    &schema,
    database_role,
    "SELECT org_id FROM pg_billing_current",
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
    let cluster = MockKvCluster::new();
    let alpha_store = cluster.scoped_by_name("ks_alpha")?;
    let beta_store = cluster.scoped_by_name("ks_beta")?;
    let alpha = alpha_store.codec().clone();
    let beta = beta_store.codec().clone();
    assert_ne!(alpha.prefix(), beta.prefix());
    let key = row_key(1024, b"same");

    for (store, value) in [
      (&alpha_store, b"alpha".as_slice()),
      (&beta_store, b"beta".as_slice()),
    ] {
      let mut txn = store.begin(None).await?;
      txn.put(key.clone(), value.to_vec())?;
      txn.commit(None).await?;
    }
    assert_eq!(
      alpha_store.get(&key, None, None).await?,
      Some(b"alpha".to_vec())
    );
    assert_eq!(
      beta_store.get(&key, None, None).await?,
      Some(b"beta".to_vec())
    );

    // GC safe points are per keyspace: advancing alpha must not move beta,
    // and txn_safe_point advancement alone leaves gc_safe_point at 0.
    let alpha_id = alpha.id().get();
    let beta_id = beta.id().get();
    let safe_point = SafePointSet::new();
    safe_point.register(alpha_id);
    safe_point.register(beta_id);
    let now = Instant::now();
    safe_point.advance_txn_safe_point(alpha_id, 500, now)?;
    let alpha_bound = safe_point.gc_bound(alpha_id)?;
    assert_eq!(alpha_bound.txn_safe_point, 500);
    assert_eq!(alpha_bound.gc_safe_point, 0);
    safe_point.advance_gc_safe_point(alpha_id, 500, now)?;
    let alpha_bound = safe_point.gc_bound(alpha_id)?;
    let beta_bound = safe_point.gc_bound(beta_id)?;
    assert_eq!(alpha_bound.gc_safe_point, 500);
    assert_eq!(beta_bound.txn_safe_point, 0);
    assert_eq!(beta_bound.gc_safe_point, 0);
    assert_ne!(alpha_id, beta_id);

    // Destroying alpha's range leaves every beta key in place, and a physical
    // range outside the caller's keyspace is rejected before any storage call.
    let foreign_start = beta.pack_key(&row_key(2048, b"x"));
    let beta_end = beta.pack_key(&row_key(2049, b""));
    assert!(matches!(
      alpha.validate_physical_range(&foreign_start, &beta_end),
      Err(_)
    ));
    let destroy_start = row_key(1024, b"");
    let destroy_end =
      sql_range_end(&destroy_start).ok_or_else(|| message("malformed destroy start"))?;
    assert!(matches!(
      validate_range(b"s000", b"s001", FIRST_USER_PHYS_TABLE_ID),
      Err(DdlError::UnsafeRange(_))
    ));
    validate_range(&destroy_start, &destroy_end, FIRST_USER_PHYS_TABLE_ID)?;
    let removed = alpha_store
      .delete_range(&destroy_start, &destroy_end, None)
      .await?;
    assert_eq!(removed, 1);
    assert!(
      alpha_store
        .scan(&KeyRange::forward(Vec::new(), Vec::new(), 100), None, None)
        .await?
        .is_empty()
    );
    let beta_rows = beta_store
      .scan(&KeyRange::forward(Vec::new(), Vec::new(), 100), None, None)
      .await?;
    assert_eq!(beta_rows.len(), 1);
    assert_eq!(beta_rows[0].key, key);
    assert_eq!(beta_rows[0].val, b"beta");
    Ok::<(), VerifyError>(())
  })?;
  Ok(())
}
