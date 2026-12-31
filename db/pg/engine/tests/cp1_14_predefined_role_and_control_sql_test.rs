//! Integration tests for predefined administrator roles and trigger/DNS control SQL (`CP1_14`).

use std::{cell::RefCell, error, rc::Rc};

use anydb_base::{DatabaseId, OrgId, SchemaId, TimeoutCeiling};
use anydb_pg_engine::{
  AnyDbConfig, CreateRoleSpec, DnsControlBridge, DnsControlFut, DnsControlSqlErr, DnsRecordRmReq,
  DnsRecordSetReq, DnsZoneRmReq, DnsZoneSetReq, EmbedSqlSession, PgModule, QueryOutcome,
  TriggerBridge, TriggerEmitReq, TriggerFut, TriggerReplayReq, TriggerRuleSetReq, TriggerSqlErr,
  auth::try_auth_lookup,
};
use anydb_rel_sys::GrantRow;
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_tenant::{CAP_CLUSTER_ADMIN, CAP_TENANT_ADMIN, CapMask};
use anydb_spi_type::{PrincipalId, TenantId};
use hio::MockRuntime;

#[path = "support/simple.rs"]
mod simple;
#[path = "support/mod.rs"]
mod support;

use simple::{exec, try_exec};
use support::mock_engine;

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

const SQLSTATE_INSUFFICIENT_PRIVILEGE: &str = "42501";
const SQLSTATE_INVALID_PARAMETER: &str = "22023";
const SQLSTATE_FEATURE_UNSUPPORTED: &str = "0A000";

fn cell(out: &QueryOutcome, row: usize, col: usize) -> String {
  out
    .row_li
    .get(row)
    .and_then(|r| r.get(col))
    .and_then(|c| c.as_deref())
    .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
}

#[derive(Clone)]
struct RuleCall {
  tenant_id: TenantId,
  rule_id: u64,
  scope: u8,
  engine_mask: u64,
  source_prefix: String,
  event_mask: u64,
  target_path: String,
  max_depth: u8,
  timeout_ms: u32,
  max_attempts: u32,
  base_backoff_ms: u64,
  enabled: bool,
  is_alert_rule: bool,
}

#[derive(Default)]
struct FakeTriggerState {
  set_li: Vec<RuleCall>,
  rm_li: Vec<(TenantId, u64)>,
  owner_li: Vec<(u64, TenantId)>,
}

struct FakeTriggerBridge {
  state: Rc<RefCell<FakeTriggerState>>,
}

impl FakeTriggerBridge {
  fn new(state: Rc<RefCell<FakeTriggerState>>) -> Self {
    Self { state }
  }
}

impl TriggerBridge for FakeTriggerBridge {
  fn emit_event<'a>(&'a self, _req: TriggerEmitReq<'a>) -> TriggerFut<'a> {
    Box::pin(async { Err(TriggerSqlErr::new("0A000", "emit is not used by this test")) })
  }

  fn replay_error<'a>(&'a self, _req: TriggerReplayReq) -> TriggerFut<'a> {
    Box::pin(async {
      Err(TriggerSqlErr::new(
        "0A000",
        "replay is not used by this test",
      ))
    })
  }

  fn set_rule<'a>(
    &'a self,
    tenant_id: TenantId,
    _caller_principal_id: PrincipalId,
    req: TriggerRuleSetReq<'a>,
  ) -> TriggerFut<'a> {
    Box::pin(async move {
      self.state.borrow_mut().set_li.push(RuleCall {
        tenant_id,
        rule_id: req.rule_id,
        scope: req.scope,
        engine_mask: req.engine_mask,
        source_prefix: req.source_prefix.to_owned(),
        event_mask: req.event_mask,
        target_path: req.target_path.to_owned(),
        max_depth: req.max_depth,
        timeout_ms: req.timeout_ms,
        max_attempts: req.max_attempts,
        base_backoff_ms: req.base_backoff_ms,
        enabled: req.enabled,
        is_alert_rule: req.is_alert_rule,
      });
      Ok(format!(
        "{{\"ok\":true,\"tenant_id\":{},\"rule_id\":{}}}",
        tenant_id.get(),
        req.rule_id
      ))
    })
  }

  fn rm_rule<'a>(
    &'a self,
    tenant_id: TenantId,
    _caller_principal_id: PrincipalId,
    rule_id: u64,
  ) -> TriggerFut<'a> {
    Box::pin(async move {
      let mut state = self.state.borrow_mut();
      if let Some(owner) = state
        .owner_li
        .iter()
        .find_map(|(id, owner)| (*id == rule_id).then_some(*owner))
        && owner != tenant_id
      {
        return Err(TriggerSqlErr::new(
          SQLSTATE_INSUFFICIENT_PRIVILEGE,
          "permission denied: trigger rule belongs to another tenant",
        ));
      }
      state.rm_li.push((tenant_id, rule_id));
      Ok(format!(
        "{{\"ok\":true,\"tenant_id\":{},\"rule_id\":{rule_id},\"removed\":true}}",
        tenant_id.get()
      ))
    })
  }
}

type DnsRecordSetCall = (TenantId, u64, u64, String, u16, u32, Vec<u8>);

#[derive(Default)]
struct DnsCalls {
  zone_set_li: Vec<(TenantId, u64, String, u8)>,
  zone_rm_li: Vec<(TenantId, u64, String)>,
  record_set_li: Vec<DnsRecordSetCall>,
  record_rm_li: Vec<(TenantId, u64)>,
  zone_owner_li: Vec<(u64, TenantId)>,
  record_owner_li: Vec<(u64, TenantId)>,
}

struct FakeDnsBridge {
  state: Rc<RefCell<DnsCalls>>,
}

impl FakeDnsBridge {
  fn new(state: Rc<RefCell<DnsCalls>>) -> Self {
    Self { state }
  }
}

impl DnsControlBridge for FakeDnsBridge {
  fn zone_set<'a>(
    &'a self,
    tenant_id: TenantId,
    _caller_principal_id: PrincipalId,
    req: DnsZoneSetReq<'a>,
  ) -> DnsControlFut<'a> {
    Box::pin(async move {
      let mut state = self.state.borrow_mut();
      if let Some(owner) = state
        .zone_owner_li
        .iter()
        .find_map(|(id, owner)| (*id == req.zone_id && req.zone_id != 0).then_some(*owner))
        && owner != tenant_id
      {
        return Err(DnsControlSqlErr::new(
          SQLSTATE_INSUFFICIENT_PRIVILEGE,
          "permission denied: dns zone belongs to another tenant",
        ));
      }
      state.zone_set_li.push((
        tenant_id,
        req.zone_id,
        req.zone_name.to_owned(),
        req.zone_kind,
      ));
      Ok(format!(
        "{{\"ok\":true,\"tenant_id\":{},\"zone_name\":\"{}\"}}",
        tenant_id.get(),
        req.zone_name
      ))
    })
  }

  fn zone_rm<'a>(
    &'a self,
    tenant_id: TenantId,
    _caller_principal_id: PrincipalId,
    req: DnsZoneRmReq<'a>,
  ) -> DnsControlFut<'a> {
    Box::pin(async move {
      let mut state = self.state.borrow_mut();
      if let Some(owner) = state
        .zone_owner_li
        .iter()
        .find_map(|(id, owner)| (*id == req.zone_id && req.zone_id != 0).then_some(*owner))
        && owner != tenant_id
      {
        return Err(DnsControlSqlErr::new(
          SQLSTATE_INSUFFICIENT_PRIVILEGE,
          "permission denied: dns zone belongs to another tenant",
        ));
      }
      state
        .zone_rm_li
        .push((tenant_id, req.zone_id, req.zone_name.to_owned()));
      Ok(format!(
        "{{\"ok\":true,\"tenant_id\":{},\"zone_id\":{},\"zone_name\":\"{}\"}}",
        tenant_id.get(),
        req.zone_id,
        req.zone_name
      ))
    })
  }

  fn record_set<'a>(
    &'a self,
    tenant_id: TenantId,
    _caller_principal_id: PrincipalId,
    req: DnsRecordSetReq<'a>,
  ) -> DnsControlFut<'a> {
    Box::pin(async move {
      let mut state = self.state.borrow_mut();
      if let Some(owner) = state
        .zone_owner_li
        .iter()
        .find_map(|(id, owner)| (*id == req.zone_id).then_some(*owner))
        && owner != tenant_id
      {
        return Err(DnsControlSqlErr::new(
          SQLSTATE_INSUFFICIENT_PRIVILEGE,
          "permission denied: dns zone belongs to another tenant",
        ));
      }
      state.record_set_li.push((
        tenant_id,
        req.record_id,
        req.zone_id,
        req.owner_name.to_owned(),
        req.rtype,
        req.ttl,
        req.rdata_wire.to_vec(),
      ));
      Ok(format!(
        "{{\"ok\":true,\"tenant_id\":{},\"record_id\":{},\"zone_id\":{}}}",
        tenant_id.get(),
        req.record_id,
        req.zone_id
      ))
    })
  }

  fn record_rm<'a>(
    &'a self,
    tenant_id: TenantId,
    _caller_principal_id: PrincipalId,
    req: DnsRecordRmReq,
  ) -> DnsControlFut<'a> {
    Box::pin(async move {
      let mut state = self.state.borrow_mut();
      if let Some(owner) = state
        .record_owner_li
        .iter()
        .find_map(|(id, owner)| (*id == req.record_id).then_some(*owner))
        && owner != tenant_id
      {
        return Err(DnsControlSqlErr::new(
          SQLSTATE_INSUFFICIENT_PRIVILEGE,
          "permission denied: dns record belongs to another tenant",
        ));
      }
      state.record_rm_li.push((tenant_id, req.record_id));
      Ok(format!(
        "{{\"ok\":true,\"tenant_id\":{},\"record_id\":{},\"removed\":true}}",
        tenant_id.get(),
        req.record_id
      ))
    })
  }
}

async fn role_caps(
  engine: &Rc<support::MockEngine>,
  org_id: OrgId,
  role_id: anydb_base::RoleId,
) -> TestResult<u64> {
  let role = engine
    .get_role(org_id, role_id, anydb_base::TimeoutBudget::empty())
    .await?;
  Ok(role.map_or(0, |role| role.cap_mask.raw()))
}

#[test]
fn predefined_role_and_control_sql_contract() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(mock_engine(&AnyDbConfig::default())?);
    let pg_schemas: Vec<_> = PgModule.static_schema_li().iter().collect();
    engine.register_static_schemas(&pg_schemas);

    let (root_org, root_db, root_admin) = engine
      .seed(
        "root",
        "cp114_root_db",
        "root_admin",
        TimeoutCeiling::default(),
      )
      .await?;
    let (org_a, db_a, admin_a) = engine
      .seed(
        "cp114_org_a",
        "cp114_db_a",
        "admin_a",
        TimeoutCeiling::default(),
      )
      .await?;
    let (org_b, db_b, admin_b) = engine
      .seed(
        "cp114_org_b",
        "cp114_db_b",
        "admin_b",
        TimeoutCeiling::default(),
      )
      .await?;
    let tid_a = TenantId::new(org_a.tenant_id).ok_or("missing tid_a")?;
    let tid_b = TenantId::new(org_b.tenant_id).ok_or("missing tid_b")?;
    let root_tid = TenantId::new(root_org.tenant_id).ok_or("missing root tid")?;
    assert!(root_tid.is_root());

    let viewer_a = engine
      .create_role(CreateRoleSpec::login(
        OrgId::new(org_a.tenant_id),
        db_a.db_id,
        "viewer_a",
        false,
        CapMask::EMPTY,
        None,
      ))
      .await?;
    let tenant_admin_a = engine
      .create_role(CreateRoleSpec::login(
        OrgId::new(org_a.tenant_id),
        db_a.db_id,
        "tenant_admin_a",
        false,
        CapMask::from_raw(CAP_TENANT_ADMIN),
        None,
      ))
      .await?;
    let root_tenant_admin = engine
      .create_role(CreateRoleSpec::login(
        OrgId::new(root_org.tenant_id),
        root_db.db_id,
        "root_tenant_admin",
        false,
        CapMask::from_raw(CAP_TENANT_ADMIN),
        None,
      ))
      .await?;
    let root_member = engine
      .create_role(CreateRoleSpec::login(
        OrgId::new(root_org.tenant_id),
        root_db.db_id,
        "root_member",
        false,
        CapMask::EMPTY,
        None,
      ))
      .await?;

    let mut sess_a = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_a.clone(), db_a.clone(), admin_a.clone())?.identity,
    );
    let mut sess_b = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_b.clone(), db_b.clone(), admin_b.clone())?.identity,
    );
    let mut sess_root = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(root_org.clone(), root_db.clone(), root_admin.clone())?.identity,
    );
    let mut sess_viewer = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_a.clone(), db_a.clone(), viewer_a.clone())?.identity,
    );
    let mut sess_tenant_admin = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_a.clone(), db_a.clone(), tenant_admin_a.clone())?.identity,
    );
    let mut sess_root_tenant_admin = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(root_org.clone(), root_db.clone(), root_tenant_admin.clone())?.identity,
    );

    // 1. pg_roles exposes both predefined NOLOGIN system roles in every tenant.
    let roles = exec(
      &mut sess_a,
      "SELECT rolname, rolcanlogin FROM pg_roles \
       WHERE rolname IN ('anydb_tenant_admin', 'anydb_cluster_admin') ORDER BY rolname",
    )
    .await?;
    assert_eq!(cell(&roles, 0, 0), "anydb_cluster_admin");
    assert_eq!(cell(&roles, 0, 1), "f");
    assert_eq!(cell(&roles, 1, 0), "anydb_tenant_admin");
    assert_eq!(cell(&roles, 1, 1), "f");
    let authid = exec(
      &mut sess_a,
      "SELECT count(*) FROM pg_authid \
       WHERE rolname IN ('anydb_tenant_admin', 'anydb_cluster_admin') AND NOT rolcanlogin",
    )
    .await?;
    assert_eq!(cell(&authid, 0, 0), "2");

    // 2. CREATE/ALTER/DROP of predefined roles are rejected with 42501.
    for sql in [
      "CREATE ROLE anydb_tenant_admin NOLOGIN",
      "ALTER ROLE anydb_tenant_admin NOLOGIN",
      "DROP ROLE anydb_cluster_admin",
    ] {
      let Err(err) = try_exec(&mut sess_a, sql).await else {
        return Err(format!("expected predefined role DDL rejection: {sql}").into());
      };
      assert_eq!(err.sqlstate, SQLSTATE_INSUFFICIENT_PRIVILEGE, "{sql}");
    }

    // 3. Non-admin callers cannot grant predefined roles.
    let Err(denied_tenant) =
      try_exec(&mut sess_viewer, "GRANT anydb_tenant_admin TO viewer_a").await
    else {
      return Err("expected non-admin predefined grant rejection".into());
    };
    assert_eq!(denied_tenant.sqlstate, SQLSTATE_INSUFFICIENT_PRIVILEGE);
    let Err(non_root_cluster) =
      try_exec(&mut sess_a, "GRANT anydb_cluster_admin TO viewer_a").await
    else {
      return Err("expected non-root cluster admin grant rejection".into());
    };
    assert_eq!(non_root_cluster.sqlstate, SQLSTATE_INSUFFICIENT_PRIVILEGE);
    let Err(root_tenant_admin_cluster) = try_exec(
      &mut sess_root_tenant_admin,
      "GRANT anydb_cluster_admin TO root_member",
    )
    .await
    else {
      return Err("expected root tenant admin cluster grant rejection".into());
    };
    assert_eq!(
      root_tenant_admin_cluster.sqlstate,
      SQLSTATE_INSUFFICIENT_PRIVILEGE
    );

    // 3b. A multi-role grant with a missing member writes nothing for valid members.
    let Err(missing_member) = try_exec(
      &mut sess_a,
      "GRANT anydb_tenant_admin TO viewer_a, missing_member_cp114",
    )
    .await
    else {
      return Err("expected missing predefined grant member rejection".into());
    };
    assert_ne!(missing_member.sqlstate, SQLSTATE_INSUFFICIENT_PRIVILEGE);
    {
      let txn = engine
        .rel_catalog()
        .begin(tid_a, DatabaseId::new(0), SchemaId::new(0), GrantRow::TABLE)
        .await?;
      let partial = GrantRow::lookup(&txn, tid_a.get(), None, viewer_a.role_id.get()).await?;
      txn.rollback().await?;
      assert!(partial.is_none(), "partial predefined grant was committed");
    }

    // 4. Tenant admin capability grant and revoke update grant row and cached role caps.
    exec(
      &mut sess_tenant_admin,
      "GRANT anydb_tenant_admin TO viewer_a",
    )
    .await?;
    let org_a_id = OrgId::new(org_a.tenant_id);
    assert_ne!(
      role_caps(&engine, org_a_id, viewer_a.role_id).await? & CAP_TENANT_ADMIN,
      0
    );
    {
      let mut txn = engine
        .rel_catalog()
        .begin(tid_a, DatabaseId::new(0), SchemaId::new(0), GrantRow::TABLE)
        .await?;
      let mut row = GrantRow::lookup(&txn, tid_a.get(), None, viewer_a.role_id.get())
        .await?
        .ok_or("missing viewer_a grant")?;
      assert_eq!(row.expires_ms, None);
      row.expires_ms = Some(1);
      GrantRow::put(&mut txn, &row).await?;
      txn.commit().await?;
    }
    exec(
      &mut sess_tenant_admin,
      "GRANT anydb_tenant_admin TO viewer_a",
    )
    .await?;
    {
      let txn = engine
        .rel_catalog()
        .begin(tid_a, DatabaseId::new(0), SchemaId::new(0), GrantRow::TABLE)
        .await?;
      let row = GrantRow::lookup(&txn, tid_a.get(), None, viewer_a.role_id.get())
        .await?
        .ok_or("missing re-granted viewer_a grant")?;
      txn.rollback().await?;
      assert_eq!(row.expires_ms, None);
      assert_ne!(row.cap_mask & CAP_TENANT_ADMIN, 0);
    }
    exec(&mut sess_a, "REVOKE anydb_tenant_admin FROM viewer_a").await?;
    assert_eq!(
      role_caps(&engine, org_a_id, viewer_a.role_id).await? & CAP_TENANT_ADMIN,
      0
    );

    // 5. Cluster admin grant requires the root tenant and a privileged caller.
    exec(&mut sess_root, "GRANT anydb_cluster_admin TO root_member").await?;
    let root_org_id = OrgId::new(root_org.tenant_id);
    assert_ne!(
      role_caps(&engine, root_org_id, root_member.role_id).await? & CAP_CLUSTER_ADMIN,
      0
    );
    exec(
      &mut sess_root,
      "REVOKE anydb_cluster_admin FROM root_member",
    )
    .await?;
    assert_eq!(
      role_caps(&engine, root_org_id, root_member.role_id).await? & CAP_CLUSTER_ADMIN,
      0
    );

    // 6. Trigger rule set/rm control functions use the mounted bridge.
    let trig_state = Rc::new(RefCell::new(FakeTriggerState::default()));
    trig_state.borrow_mut().owner_li.push((202, tid_b));
    engine.set_trigger_bridge(Some(Rc::new(FakeTriggerBridge::new(Rc::clone(
      &trig_state,
    )))));

    let set_json = cell(
      &exec(
        &mut sess_a,
        "SELECT anydb.trigger_rule_set(
           101, 0, 1, 'pg/demo/', 3, 'worker/demo/handler', 4, 5000, 3, 100, true, false
         )::text",
      )
      .await?,
      0,
      0,
    );
    assert!(set_json.contains("\"ok\":true"), "{set_json}");
    assert!(set_json.contains("\"rule_id\":101"), "{set_json}");
    {
      let state = trig_state.borrow();
      assert_eq!(state.set_li.len(), 1);
      let call = &state.set_li[0];
      assert_eq!(call.tenant_id, tid_a);
      assert_eq!(call.rule_id, 101);
      assert_eq!(call.scope, 0);
      assert_eq!(call.engine_mask, 1);
      assert_eq!(call.source_prefix, "pg/demo/");
      assert_eq!(call.event_mask, 3);
      assert_eq!(call.target_path, "worker/demo/handler");
      assert_eq!(call.max_depth, 4);
      assert_eq!(call.timeout_ms, 5000);
      assert_eq!(call.max_attempts, 3);
      assert_eq!(call.base_backoff_ms, 100);
      assert!(call.enabled);
      assert!(!call.is_alert_rule);
    }
    let rm_json = cell(
      &exec(
        &mut sess_a,
        "SELECT anydb.trigger_rule_rm(rule_id => 101)::text",
      )
      .await?,
      0,
      0,
    );
    assert!(rm_json.contains("\"removed\":true"), "{rm_json}");
    assert_eq!(trig_state.borrow().rm_li, vec![(tid_a, 101)]);

    // Validation failures are rejected before reaching the bridge.
    let Err(bad_rule) = try_exec(
      &mut sess_a,
      "SELECT anydb.trigger_rule_set(
         102, 0, 1, 'pg/demo/', 3, 'worker/demo/handler', 9, 5000, 3, 100, true, false
       )",
    )
    .await
    else {
      return Err("expected trigger rule validation rejection".into());
    };
    assert_eq!(bad_rule.sqlstate, SQLSTATE_INVALID_PARAMETER);

    // 7. Trigger control functions enforce CAP_TENANT_ADMIN and tenant isolation.
    for sql in [
      "SELECT anydb.trigger_rule_set(
         103, 0, 1, 'pg/demo/', 3, 'worker/demo/handler', 4, 5000, 3, 100, true, false
       )",
      "SELECT anydb.trigger_rule_rm(101)",
    ] {
      let Err(err) = try_exec(&mut sess_viewer, sql).await else {
        return Err(format!("expected non-admin trigger rejection: {sql}").into());
      };
      assert_eq!(err.sqlstate, SQLSTATE_INSUFFICIENT_PRIVILEGE);
    }
    let Err(cross_rule) = try_exec(&mut sess_a, "SELECT anydb.trigger_rule_rm(202)").await else {
      return Err("expected cross-tenant trigger rule rejection".into());
    };
    assert_eq!(cross_rule.sqlstate, SQLSTATE_INSUFFICIENT_PRIVILEGE);

    engine.set_trigger_bridge(None);
    for sql in [
      "SELECT anydb.trigger_rule_set(
         104, 0, 1, 'pg/demo/', 3, 'worker/demo/handler', 4, 5000, 3, 100, true, false
       )",
      "SELECT anydb.trigger_rule_rm(101)",
    ] {
      let Err(err) = try_exec(&mut sess_a, sql).await else {
        return Err(format!("expected unmounted trigger rejection: {sql}").into());
      };
      assert_eq!(err.sqlstate, SQLSTATE_FEATURE_UNSUPPORTED);
    }

    // 8. DNS control functions use the mounted bridge and enforce tenant ownership.
    let dns_state = Rc::new(RefCell::new(DnsCalls::default()));
    {
      let mut state = dns_state.borrow_mut();
      state.zone_owner_li.push((50, tid_a));
      state.record_owner_li.push((60, tid_b));
    }
    engine.set_dns_bridge(Some(Rc::new(FakeDnsBridge::new(Rc::clone(&dns_state)))));

    let zone_json = cell(
      &exec(
        &mut sess_a,
        "SELECT anydb.dns_zone_set('example.com')::text",
      )
      .await?,
      0,
      0,
    );
    assert!(zone_json.contains("\"ok\":true"), "{zone_json}");
    let zone_named = cell(
      &exec(
        &mut sess_a,
        "SELECT anydb.dns_zone_set(zone_name => 'named.example.com', zone_kind => 0)::text",
      )
      .await?,
      0,
      0,
    );
    assert!(zone_named.contains("\"named.example.com\""), "{zone_named}");
    let zone_rm_json = cell(
      &exec(&mut sess_a, "SELECT anydb.dns_zone_rm(50)::text").await?,
      0,
      0,
    );
    assert!(zone_rm_json.contains("\"removed\":true") || zone_rm_json.contains("\"zone_id\":50"));
    let record_json = cell(
      &exec(
        &mut sess_a,
        "SELECT anydb.dns_record_set(
           50, 'www.example.com', 1, 60, '\\x01020304'::bytea
         )::text",
      )
      .await?,
      0,
      0,
    );
    assert!(record_json.contains("\"ok\":true"), "{record_json}");
    let record_rm_json = cell(
      &exec(&mut sess_b, "SELECT anydb.dns_record_rm(60)::text").await?,
      0,
      0,
    );
    assert!(
      record_rm_json.contains("\"removed\":true"),
      "{record_rm_json}"
    );
    {
      let state = dns_state.borrow();
      assert_eq!(state.zone_set_li.len(), 2);
      assert_eq!(
        state.zone_set_li[0],
        (tid_a, 0, String::from("example.com"), 0)
      );
      assert_eq!(
        state.zone_set_li[1],
        (tid_a, 0, String::from("named.example.com"), 0)
      );
      assert_eq!(state.zone_rm_li, vec![(tid_a, 50, String::new())]);
      assert_eq!(state.record_set_li.len(), 1);
      let rec = &state.record_set_li[0];
      assert_eq!(rec.0, tid_a);
      assert_eq!(rec.1, 0);
      assert_eq!(rec.2, 50);
      assert_eq!(rec.3, "www.example.com");
      assert_eq!(rec.4, 1);
      assert_eq!(rec.5, 60);
      assert_eq!(rec.6, vec![1, 2, 3, 4]);
      assert_eq!(state.record_rm_li, vec![(tid_b, 60)]);
    }

    // 9. DNS control functions reject non-admin callers, cross-tenant ids and invalid args.
    for sql in [
      "SELECT anydb.dns_zone_set('example.com')",
      "SELECT anydb.dns_zone_rm(50)",
      "SELECT anydb.dns_record_set(
         50, 'www.example.com', 1, 60, '\\x01020304'::bytea
       )",
      "SELECT anydb.dns_record_rm(60)",
    ] {
      let Err(err) = try_exec(&mut sess_viewer, sql).await else {
        return Err(format!("expected non-admin dns rejection: {sql}").into());
      };
      assert_eq!(err.sqlstate, SQLSTATE_INSUFFICIENT_PRIVILEGE);
    }
    let Err(cross_zone) = try_exec(&mut sess_b, "SELECT anydb.dns_zone_rm(50)").await else {
      return Err("expected cross-tenant dns zone rejection".into());
    };
    assert_eq!(cross_zone.sqlstate, SQLSTATE_INSUFFICIENT_PRIVILEGE);
    let Err(cross_record) = try_exec(&mut sess_a, "SELECT anydb.dns_record_rm(60)").await else {
      return Err("expected cross-tenant dns record rejection".into());
    };
    assert_eq!(cross_record.sqlstate, SQLSTATE_INSUFFICIENT_PRIVILEGE);
    let Err(bad_zone) = try_exec(&mut sess_a, "SELECT anydb.dns_zone_set('example.com', 9)").await
    else {
      return Err("expected invalid dns zone kind rejection".into());
    };
    assert_eq!(bad_zone.sqlstate, SQLSTATE_INVALID_PARAMETER);
    let Err(null_zone_kind) = try_exec(
      &mut sess_a,
      "SELECT anydb.dns_zone_set('example.com', NULL::int4)",
    )
    .await
    else {
      return Err("expected NULL dns zone kind rejection".into());
    };
    assert_eq!(null_zone_kind.sqlstate, SQLSTATE_INVALID_PARAMETER);
    assert!(null_zone_kind.message.contains("zone_kind cannot be NULL"));

    // 10. An unmounted DNS bridge reports explicit 0A000 feature unavailability.
    engine.set_dns_bridge(None);
    for sql in [
      "SELECT anydb.dns_zone_set('example.com')",
      "SELECT anydb.dns_zone_rm(50)",
      "SELECT anydb.dns_record_set(
         50, 'www.example.com', 1, 60, '\\x01020304'::bytea
       )",
      "SELECT anydb.dns_record_rm(60)",
    ] {
      let Err(err) = try_exec(&mut sess_a, sql).await else {
        return Err(format!("expected unmounted dns rejection: {sql}").into());
      };
      assert_eq!(err.sqlstate, SQLSTATE_FEATURE_UNSUPPORTED);
    }

    Ok(())
  }))
}
