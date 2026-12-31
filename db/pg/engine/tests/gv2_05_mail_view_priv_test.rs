//! Regression tests for `GV2_05`: all nine read-only `mail.*` control-plane views
//! must reject non-admin roles with SQLSTATE `42501` and zero KV reads, while
//! allowing non-superuser `CAP_TENANT_ADMIN` (with parent-child subtree isolation)
//! and cluster superusers.

use std::{error, rc::Rc};

use anydb_base::{OrgId, TimeoutCeiling};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_mock_tenant::MockTenantPlane;
use anydb_pg_engine::{
  AnyDbConfig, CreateRoleSpec, EmbedSqlSession, EngineCtx, PgModule, QueryOutcome,
  auth::try_auth_lookup,
};
use anydb_rel_sys::{TenantChildRow, UsageDeltaRow};
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_tenant::{CAP_TENANT_ADMIN, CapMask};
use anydb_spi_type::{DatabaseId, EngineId, SchemaId, TenantId};
use hio::MockRuntime;
use hio_exec::try_set_wall_clock_us;
use probe_store::ProbeStore;

#[path = "em1_06/schema.rs"]
mod mail_schema;
#[path = "support/probe_store.rs"]
mod probe_store;
#[path = "support/simple.rs"]
mod simple;
#[path = "support/mod.rs"]
mod support;

use mail_schema::{TEST_MAIL_TABLE_LI, TestMailAllocRow, TestOutboxRow, seed_mock_tenant_row};
use simple::{exec, try_exec};

type TestResult = Result<(), Box<dyn error::Error>>;
type ProbeEngine = EngineCtx<ProbeStore, MockTenantPlane>;

const MAIL_VIEWS: [&str; 9] = [
  "anydb.mail_domain",
  "anydb.mail_route",
  "anydb.mail_forward_dest",
  "anydb.mail_quota_group",
  "anydb.mail_quota_usage_today",
  "anydb.mail_traffic_hourly",
  "anydb.mail_traffic_daily",
  "anydb.mail_delivery_log",
  "anydb.mail_account",
];

fn cell(out: &QueryOutcome, row: usize, col: usize) -> String {
  out
    .row_li
    .get(row)
    .and_then(|r| r.get(col))
    .and_then(|c| c.as_deref())
    .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
}

async fn setup_probe_engine()
-> Result<(Rc<ProbeEngine>, Rc<probe_store::ProbeMetric>), Box<dyn error::Error>> {
  let cfg = AnyDbConfig::default();
  let cluster = MockKvCluster::new();
  let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
  let (store, metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
  let plane = Rc::new(MockTenantPlane::new());
  let engine = Rc::new(EngineCtx::from_backend_with_keyspace_and_plane(
    store, keyspace, plane, &cfg,
  )?);
  let pg_schemas: Vec<_> = PgModule.static_schema_li().iter().collect();
  engine.register_static_schemas(&pg_schemas);
  engine.register_static_schemas(TEST_MAIL_TABLE_LI);
  Ok((engine, metric))
}

#[test]
fn mail_views_reject_non_admin_zero_kv_and_allow_admins_and_superuser() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let base_ms: u64 = 1_750_000_000_000;
    let _ = try_set_wall_clock_us(base_ms * 1000);
    let (engine, metric) = setup_probe_engine().await?;

    let (parent_org, parent_db, _) = engine
      .seed(
        "parent_org",
        "main",
        "p_seed_super",
        TimeoutCeiling::default(),
      )
      .await?;
    seed_mock_tenant_row(&engine, &parent_org, base_ms).await?;
    let (child_org, child_db, child_admin) = engine
      .seed("child_org", "cdb", "c_admin", TimeoutCeiling::default())
      .await?;
    seed_mock_tenant_row(&engine, &child_org, base_ms).await?;
    let (sib_org, sib_db, sib_admin) = engine
      .seed("sib_org", "sdb", "s_admin", TimeoutCeiling::default())
      .await?;
    seed_mock_tenant_row(&engine, &sib_org, base_ms).await?;

    // Create three distinct test roles inside `parent_org`:
    // 1. Non-admin role (neither superuser nor CAP_TENANT_ADMIN)
    // 2. Non-superuser tenant admin (superuser=false, CAP_TENANT_ADMIN set)
    // 3. Superuser without explicit CAP_TENANT_ADMIN bit (superuser=true, cap_mask=0)
    let regular_role = engine
      .create_role(CreateRoleSpec::login(
        OrgId::new(parent_org.tenant_id),
        parent_db.db_id,
        "regular_user",
        false,
        CapMask::from_raw(0),
        None,
      ))
      .await?;
    let tenant_admin_role = engine
      .create_role(CreateRoleSpec::login(
        OrgId::new(parent_org.tenant_id),
        parent_db.db_id,
        "tenant_admin",
        false,
        CapMask::from_raw(CAP_TENANT_ADMIN),
        None,
      ))
      .await?;
    let superuser_role = engine
      .create_role(CreateRoleSpec::login(
        OrgId::new(parent_org.tenant_id),
        parent_db.db_id,
        "cluster_super",
        true,
        CapMask::from_raw(0),
        None,
      ))
      .await?;

    // Register parent -> child subtree topology and seed traffic + outbox rows.
    {
      let mut txn = engine
        .rel_catalog()
        .begin(
          TenantId::ROOT,
          DatabaseId::new(0),
          SchemaId::new(0),
          TenantChildRow::TABLE,
        )
        .await?;
      TenantChildRow::put(
        &mut txn,
        &TenantChildRow {
          parent_id: parent_org.tenant_id,
          name: String::from("child_org"),
          child_id: child_org.tenant_id,
        },
      )
      .await?;
      UsageDeltaRow::put(
        &mut txn,
        &UsageDeltaRow {
          tenant_id: parent_org.tenant_id,
          subject_kind: 3,
          subject_id: parent_org.tenant_id,
          engine_id: EngineId::MAIL.get(),
          hour_ts: 100,
          obj_cnt: 1,
          byte_cnt: 100,
          req_cnt: 10,
          in_byte: 100,
          out_byte: 200,
          sealed: false,
          lua_cpu_ns: 0,
          writer_epoch: 0,
        },
      )
      .await?;
      UsageDeltaRow::put(
        &mut txn,
        &UsageDeltaRow {
          tenant_id: child_org.tenant_id,
          subject_kind: 3,
          subject_id: child_org.tenant_id,
          engine_id: EngineId::MAIL.get(),
          hour_ts: 100,
          obj_cnt: 1,
          byte_cnt: 200,
          req_cnt: 25,
          in_byte: 300,
          out_byte: 400,
          sealed: false,
          lua_cpu_ns: 0,
          writer_epoch: 0,
        },
      )
      .await?;
      UsageDeltaRow::put(
        &mut txn,
        &UsageDeltaRow {
          tenant_id: sib_org.tenant_id,
          subject_kind: 3,
          subject_id: sib_org.tenant_id,
          engine_id: EngineId::MAIL.get(),
          hour_ts: 100,
          obj_cnt: 1,
          byte_cnt: 999,
          req_cnt: 999,
          in_byte: 999,
          out_byte: 999,
          sealed: false,
          lua_cpu_ns: 0,
          writer_epoch: 0,
        },
      )
      .await?;
      TestMailAllocRow::put(
        &mut txn,
        &TestMailAllocRow {
          category: 10,
          next_id: 1,
        },
      )
      .await?;
      TestOutboxRow::put(
        &mut txn,
        &TestOutboxRow {
          outbox_id: 1,
          tenant_id: parent_org.tenant_id,
          shard_bucket: 0,
          domain_id: 1,
          account_id: Some(1),
          message_id: 1001,
          envelope_from: String::from("alice@parent.test"),
          rcpt_domain: String::from("ext.test"),
          rcpt_to_raw: b"bob@ext.test".to_vec(),
          raw_blob_raw: b"hello".to_vec(),
          state: 1,
          attempt_cnt: 1,
          next_attempt_ms: base_ms,
          lease_owner_host_id: 1,
          lease_until_ms: base_ms,
          fence_token: 1,
          last_host_id: Some(1),
          last_src_v4_raw: None,
          last_src_v6_raw: None,
          last_mx_host: String::from("mx.ext.test"),
          last_smtp_code: Some(250),
          last_err_code: 0,
          trace_id: 1,
          hop_depth: 0,
          created_ms: base_ms,
          updated_ms: base_ms,
        },
      )
      .await?;
      txn.commit().await?;
    }

    let mut parent_admin_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(parent_org.clone(), parent_db.clone(), tenant_admin_role)
        .expect("tenant admin auth")
        .identity,
    );
    let mut parent_super_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(parent_org.clone(), parent_db.clone(), superuser_role)
        .expect("superuser auth")
        .identity,
    );
    let mut non_admin_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(parent_org.clone(), parent_db.clone(), regular_role)
        .expect("non-admin auth")
        .identity,
    );
    let mut child_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(child_org, child_db, child_admin)
        .expect("child admin auth")
        .identity,
    );
    let mut sib_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(sib_org, sib_db, sib_admin)
        .expect("sib admin auth")
        .identity,
    );

    // Populate control-plane data via non-superuser CAP_TENANT_ADMIN.
    exec(&mut parent_admin_sess, "SELECT anydb.mail_enable()").await?;
    exec(
      &mut parent_admin_sess,
      "SELECT anydb.mail_domain_bind('parent.test', 'both')",
    )
    .await?;
    exec(
      &mut parent_admin_sess,
      "SELECT anydb.mail_quota_group_set('ops', 100, 10485760, 50, 10)",
    )
    .await?;
    exec(
      &mut parent_admin_sess,
      "SELECT anydb.mail_quota_group_assign('parent.test', 'ops')",
    )
    .await?;
    exec(
      &mut parent_admin_sess,
      "SELECT anydb.mail_forward_dest_set('fwd@ext.test')",
    )
    .await?;
    exec(
      &mut parent_admin_sess,
      "SELECT anydb.mail_route_set('parent.test', 10, 'catch_all', '*', 'discard', '')",
    )
    .await?;
    exec(
      &mut parent_admin_sess,
      "SELECT anydb.mail_account_set('parent.test', 'alice', 'pw123', true, true, true)",
    )
    .await?;

    // Warm session catalog/org cache once so non-admin queries test steady-state enforcement.
    exec(&mut non_admin_sess, "SELECT 1").await?;
    metric.reset();

    // Every single one of the 9 `mail.*` views must fail with 42501 and 0 KV reads for non-admin.
    for view in MAIL_VIEWS {
      for sql in [
        format!("SELECT * FROM {view}"),
        format!("SELECT count(*) FROM {view}"),
      ] {
        let err = try_exec(&mut non_admin_sess, &sql)
          .await
          .expect_err("non-admin must be denied access to mail control views");
        assert_eq!(err.sqlstate, "42501", "expected 42501 for {sql}");
        assert_eq!(metric.get_req_cnt.get(), 0, "unexpected get for {sql}");
        assert_eq!(metric.get_key_cnt.get(), 0, "unexpected get_key for {sql}");
        assert_eq!(
          metric.batch_get_req_cnt.get(),
          0,
          "unexpected batch_get for {sql}"
        );
        assert_eq!(metric.scan_req_cnt.get(), 0, "unexpected scan for {sql}");
        assert_eq!(
          metric.user_scan_req_cnt.get(),
          0,
          "unexpected user scan for {sql}"
        );
        assert_eq!(
          metric.read_byte_cnt.get(),
          0,
          "unexpected read bytes for {sql}"
        );
      }
    }

    // Tenant admin (non-superuser CAP_TENANT_ADMIN) reads all 9 views and sees subtree usage only.
    for view in MAIL_VIEWS {
      exec(&mut parent_admin_sess, &format!("SELECT * FROM {view}")).await?;
    }
    let p_doms = exec(
      &mut parent_admin_sess,
      "SELECT count(*) FROM anydb.mail_domain",
    )
    .await?;
    assert_eq!(cell(&p_doms, 0, 0), "1");
    let p_traffic = exec(
      &mut parent_admin_sess,
      "SELECT sum(req_cnt) FROM anydb.mail_traffic_daily",
    )
    .await?;
    assert_eq!(cell(&p_traffic, 0, 0), "35");

    // Child admin sees only child tenant data; sibling sees only sibling tenant data.
    let c_doms = exec(&mut child_sess, "SELECT count(*) FROM anydb.mail_domain").await?;
    assert_eq!(cell(&c_doms, 0, 0), "0");
    let c_traffic = exec(
      &mut child_sess,
      "SELECT sum(req_cnt) FROM anydb.mail_traffic_hourly",
    )
    .await?;
    assert_eq!(cell(&c_traffic, 0, 0), "25");

    let s_doms = exec(&mut sib_sess, "SELECT count(*) FROM anydb.mail_domain").await?;
    assert_eq!(cell(&s_doms, 0, 0), "0");
    let s_traffic = exec(
      &mut sib_sess,
      "SELECT sum(req_cnt) FROM anydb.mail_traffic_daily",
    )
    .await?;
    assert_eq!(cell(&s_traffic, 0, 0), "999");

    // Cluster superuser reads all 9 views normally even without CAP_TENANT_ADMIN bit.
    for view in MAIL_VIEWS {
      exec(
        &mut parent_super_sess,
        &format!("SELECT count(*) FROM {view}"),
      )
      .await?;
    }

    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn mail_views_reject_newly_created_non_admin_on_cold_org_cache() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let base_ms: u64 = 1_750_000_000_000;
    let _ = try_set_wall_clock_us(base_ms * 1000);
    let (engine, metric) = setup_probe_engine().await?;

    let (org, db, admin_role) = engine
      .seed("cold_org", "main", "admin", TimeoutCeiling::default())
      .await?;
    seed_mock_tenant_row(&engine, &org, base_ms).await?;
    let mut admin_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org.clone(), db.clone(), admin_role)
        .expect("admin auth")
        .identity,
    );
    exec(&mut admin_sess, "SELECT anydb.mail_enable()").await?;
    exec(
      &mut admin_sess,
      "SELECT anydb.mail_domain_bind('cold.test', 'both')",
    )
    .await?;

    // `create_role` invalidates the resident sys org snapshot; immediate mail view SELECT
    // on a fresh non-admin session must still fail with 42501.
    let regular = engine
      .create_role(CreateRoleSpec::login(
        OrgId::new(org.tenant_id),
        db.db_id,
        "cold_reader",
        false,
        CapMask::from_raw(0),
        None,
      ))
      .await?;
    let mut non_admin_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, db, regular)
        .expect("non-admin auth")
        .identity,
    );

    metric.reset();
    for view in MAIL_VIEWS {
      let err = try_exec(&mut non_admin_sess, &format!("SELECT * FROM {view}"))
        .await
        .expect_err("cold non-admin must be denied access to mail control views");
      assert_eq!(err.sqlstate, "42501", "expected 42501 for {view}");
    }
    // After the initial cold org-snapshot reload, subsequent mail view checks read zero KV keys.
    metric.reset();
    for view in MAIL_VIEWS {
      let err = try_exec(&mut non_admin_sess, &format!("SELECT count(*) FROM {view}"))
        .await
        .expect_err("non-admin must stay denied");
      assert_eq!(err.sqlstate, "42501", "expected 42501 for {view}");
      assert_eq!(metric.get_req_cnt.get(), 0, "unexpected get for {view}");
      assert_eq!(metric.scan_req_cnt.get(), 0, "unexpected scan for {view}");
    }

    Ok::<(), Box<dyn error::Error>>(())
  }))
}
