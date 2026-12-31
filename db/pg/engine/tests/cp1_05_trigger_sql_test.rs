//! Integration tests for `anydb.trigger_emit` and `anydb.trigger_replay` (`CP1_05`).

use std::{cell::RefCell, error, rc::Rc};

use anydb_base::{OrgId, TimeoutCeiling};
use anydb_pg_engine::{
  AnyDbConfig, CreateRoleSpec, EmbedSqlSession, PgModule, QueryOutcome, TriggerBridge,
  TriggerEmitReq, TriggerFut, TriggerReplayReq, TriggerRuleSetReq, TriggerSqlErr,
  auth::try_auth_lookup,
};
use anydb_spi_tenant::{CAP_TENANT_ADMIN, CapMask, DEFAULT_MAX_DEPTH, TriggerCtx};
use anydb_spi_type::{EngineId, PrincipalId, TenantId};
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
struct EmitCall {
  tenant_id: TenantId,
  principal_id: PrincipalId,
  engine_id: EngineId,
  source_path: String,
  event_kind: String,
  payload: String,
  trigger_ctx: TriggerCtx,
}

#[derive(Clone)]
struct ReplayCall {
  tenant_id: TenantId,
  error_id: u64,
}

#[derive(Default)]
struct FakeState {
  emit_li: Vec<EmitCall>,
  replay_li: Vec<ReplayCall>,
  error_owner_li: Vec<(u64, TenantId)>,
  loop_ctx_li: Vec<TriggerCtx>,
}

struct FakeTriggerBridge {
  state: Rc<RefCell<FakeState>>,
}

impl FakeTriggerBridge {
  fn new(state: Rc<RefCell<FakeState>>) -> Self {
    Self { state }
  }
}

impl TriggerBridge for FakeTriggerBridge {
  fn emit_event<'a>(&'a self, req: TriggerEmitReq<'a>) -> TriggerFut<'a> {
    Box::pin(async move {
      let mut state = self.state.borrow_mut();
      if req.trigger_ctx.hop_depth >= DEFAULT_MAX_DEPTH {
        state.loop_ctx_li.push(req.trigger_ctx);
        return Ok(format!(
          "{{\"ok\":true,\"tenant_id\":{},\"staged\":0,\"source_path\":\"{}\",\"event_kind\":\"{}\"}}",
          req.tenant_id.get(),
          req.source_path,
          req.event_kind
        ));
      }
      state.emit_li.push(EmitCall {
        tenant_id: req.tenant_id,
        principal_id: req.caller_principal_id,
        engine_id: req.engine_id,
        source_path: req.source_path.to_owned(),
        event_kind: req.event_kind.to_owned(),
        payload: String::from_utf8_lossy(req.payload).into_owned(),
        trigger_ctx: req.trigger_ctx,
      });
      Ok(format!(
        "{{\"ok\":true,\"tenant_id\":{},\"staged\":1,\"source_path\":\"{}\",\"event_kind\":\"{}\"}}",
        req.tenant_id.get(),
        req.source_path,
        req.event_kind
      ))
    })
  }

  fn replay_error<'a>(&'a self, req: TriggerReplayReq) -> TriggerFut<'a> {
    Box::pin(async move {
      let mut state = self.state.borrow_mut();
      let Some(owner) = state
        .error_owner_li
        .iter()
        .find_map(|(id, owner)| (*id == req.error_id).then_some(*owner))
      else {
        return Err(TriggerSqlErr::new(
          SQLSTATE_INVALID_PARAMETER,
          "trigger error does not exist",
        ));
      };
      if owner != req.tenant_id {
        return Err(TriggerSqlErr::new(
          SQLSTATE_INSUFFICIENT_PRIVILEGE,
          "permission denied: trigger error belongs to another tenant",
        ));
      }
      state.replay_li.push(ReplayCall {
        tenant_id: req.tenant_id,
        error_id: req.error_id,
      });
      Ok(format!(
        "{{\"ok\":true,\"tenant_id\":{},\"error_id\":{},\"event_id\":{}}}",
        req.tenant_id.get(),
        req.error_id,
        9_000 + req.error_id
      ))
    })
  }

  fn set_rule<'a>(
    &'a self,
    _tenant_id: TenantId,
    _caller_principal_id: PrincipalId,
    _req: TriggerRuleSetReq<'a>,
  ) -> TriggerFut<'a> {
    Box::pin(async {
      Err(TriggerSqlErr::new(
        "0A000",
        "trigger rule bridge is not exercised by this test",
      ))
    })
  }

  fn rm_rule<'a>(
    &'a self,
    _tenant_id: TenantId,
    _caller_principal_id: PrincipalId,
    _rule_id: u64,
  ) -> TriggerFut<'a> {
    Box::pin(async {
      Err(TriggerSqlErr::new(
        "0A000",
        "trigger rule bridge is not exercised by this test",
      ))
    })
  }
}

#[test]
fn trigger_sql_contract_over_bridge() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(mock_engine(&AnyDbConfig::default())?);
    let pg_schemas: Vec<_> = PgModule.static_schema_li().iter().collect();
    engine.register_static_schemas(&pg_schemas);

    let (org_a, db_a, admin_a) = engine
      .seed("cp105_org_a", "cp105_db_a", "admin_a", TimeoutCeiling::default())
      .await?;
    let (org_b, db_b, admin_b) = engine
      .seed("cp105_org_b", "cp105_db_b", "admin_b", TimeoutCeiling::default())
      .await?;
    let tid_a = TenantId::new(org_a.tenant_id).ok_or("missing tid_a")?;
    let tid_b = TenantId::new(org_b.tenant_id).ok_or("missing tid_b")?;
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
    let mut sess_a = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_a.clone(), db_a.clone(), admin_a.clone())?.identity,
    );
    let mut sess_b = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_b.clone(), db_b.clone(), admin_b.clone())?.identity,
    );
    let mut sess_viewer = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_a.clone(), db_a.clone(), viewer_a.clone())?.identity,
    );
    let mut sess_tenant_admin = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_a.clone(), db_a.clone(), tenant_admin_a.clone())?.identity,
    );

    let state = Rc::new(RefCell::new(FakeState::default()));
    {
      let mut state_mut = state.borrow_mut();
      state_mut.error_owner_li.push((42, tid_a));
      state_mut.error_owner_li.push((77, tid_b));
    }
    engine.set_trigger_bridge(Some(Rc::new(FakeTriggerBridge::new(Rc::clone(&state)))));

    // 1. anydb.trigger_emit stages one tenant-scoped event with parsed path and payload.
    let emit_json = cell(
      &exec(
        &mut sess_a,
        "SELECT anydb.trigger_emit('sys/demo/event#created', '{\"k\":1}'::jsonb)::text",
      )
      .await?,
      0,
      0,
    );
    assert!(emit_json.contains("\"ok\":true"), "{emit_json}");
    assert!(emit_json.contains("\"staged\":1"), "{emit_json}");
    assert!(emit_json.contains(&format!("\"tenant_id\":{}", tid_a.get())));
    assert!(emit_json.contains("\"source_path\":\"sys/demo/event\""));
    assert!(emit_json.contains("\"event_kind\":\"created\""));
    let emit_li = state.borrow().emit_li.clone();
    assert_eq!(emit_li.len(), 1);
    assert_eq!(emit_li[0].tenant_id, tid_a);
    assert!(emit_li[0].principal_id.get() != 0);
    assert_eq!(emit_li[0].engine_id, EngineId::SYS);
    assert_eq!(emit_li[0].source_path, "sys/demo/event");
    assert_eq!(emit_li[0].event_kind, "created");
    assert!(emit_li[0].payload.contains("\"k\":1"), "{}", emit_li[0].payload);
    assert_eq!(emit_li[0].trigger_ctx, TriggerCtx::default());

    // 2. Named notation resolves and non-superuser CAP_TENANT_ADMIN callers are accepted.
    let named_json = cell(
      &exec(
        &mut sess_tenant_admin,
        "SELECT anydb.trigger_emit(event_path => 'pg/demo/named', payload => '{\"named\":true}'::jsonb)::text",
      )
      .await?,
      0,
      0,
    );
    assert!(named_json.contains("\"ok\":true"), "{named_json}");
    assert!(named_json.contains("\"staged\":1"), "{named_json}");
    let emit_li = state.borrow().emit_li.clone();
    assert_eq!(emit_li.len(), 2);
    assert_eq!(emit_li[1].engine_id, EngineId::PG);
    assert_eq!(emit_li[1].source_path, "pg/demo/named");
    assert_eq!(emit_li[1].event_kind, "emit");
    assert!(emit_li[1].payload.contains("\"named\":true"));

    // 3. anydb.trigger_replay replays a dead letter owned by the caller tenant.
    let replay_json = cell(
      &exec(
        &mut sess_a,
        "SELECT anydb.trigger_replay(error_id => 42)::text",
      )
      .await?,
      0,
      0,
    );
    assert!(replay_json.contains("\"ok\":true"), "{replay_json}");
    assert!(replay_json.contains(&format!("\"tenant_id\":{}", tid_a.get())));
    assert!(replay_json.contains("\"error_id\":42"));
    assert!(replay_json.contains("\"event_id\":9042"));
    let replay_li = state.borrow().replay_li.clone();
    assert_eq!(replay_li.len(), 1);
    assert_eq!(replay_li[0].tenant_id, tid_a);
    assert_eq!(replay_li[0].error_id, 42);

    // 4. Callers without CAP_TENANT_ADMIN are denied with 42501.
    for sql in [
      "SELECT anydb.trigger_emit('sys/demo/event', '{}'::jsonb)",
      "SELECT anydb.trigger_replay(42)",
    ] {
      let Err(err) = try_exec(&mut sess_viewer, sql).await else {
        return Err(format!("expected non-admin rejection for {sql}").into());
      };
      assert_eq!(err.sqlstate, SQLSTATE_INSUFFICIENT_PRIVILEGE);
    }

    // 5. Cross-tenant replay is rejected and never reaches the caller tenant.
    let Err(cross) = try_exec(&mut sess_a, "SELECT anydb.trigger_replay(77)").await else {
      return Err("expected cross-tenant replay rejection".into());
    };
    assert_eq!(cross.sqlstate, SQLSTATE_INSUFFICIENT_PRIVILEGE);
    let replay_li = state.borrow().replay_li.clone();
    assert_eq!(replay_li.len(), 1);

    // 6. The session TriggerCtx reaches the bridge so the loop breaker can trip.
    sess_a.set_trigger_ctx(TriggerCtx {
      trace_id: 77,
      hop_depth: DEFAULT_MAX_DEPTH,
    });
    let loop_json = cell(
      &exec(
        &mut sess_a,
        "SELECT anydb.trigger_emit('sys/demo/loop#tick', '{\"loop\":true}'::jsonb)::text",
      )
      .await?,
      0,
      0,
    );
    assert!(loop_json.contains("\"staged\":0"), "{loop_json}");
    let loop_ctx_li = state.borrow().loop_ctx_li.clone();
    assert_eq!(loop_ctx_li.len(), 1);
    assert_eq!(loop_ctx_li[0].trace_id, 77);
    assert_eq!(loop_ctx_li[0].hop_depth, DEFAULT_MAX_DEPTH);

    // 7. Malformed arguments are rejected with 22023 before reaching the bridge.
    let Err(bad_path) = try_exec(&mut sess_b, "SELECT anydb.trigger_emit('', '{}'::jsonb)").await
    else {
      return Err("expected empty event_path rejection".into());
    };
    assert_eq!(bad_path.sqlstate, SQLSTATE_INVALID_PARAMETER);
    let Err(bad_error) = try_exec(&mut sess_b, "SELECT anydb.trigger_replay(0)").await else {
      return Err("expected zero error_id rejection".into());
    };
    assert_eq!(bad_error.sqlstate, SQLSTATE_INVALID_PARAMETER);

    // 8. An unmounted bridge reports explicit 0A000 feature unavailability.
    engine.set_trigger_bridge(None);
    for sql in [
      "SELECT anydb.trigger_emit('sys/demo/event', '{}'::jsonb)",
      "SELECT anydb.trigger_replay(42)",
    ] {
      let Err(err) = try_exec(&mut sess_a, sql).await else {
        return Err(format!("expected unmounted trigger rejection for {sql}").into());
      };
      assert_eq!(err.sqlstate, SQLSTATE_FEATURE_UNSUPPORTED);
    }

    Ok(())
  }))
}
