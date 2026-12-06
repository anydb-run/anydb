//! Instance assembly, cross-core routing and embedded SQL behaviour.

use std::{error, rc::Rc};

use anydb::{
  AnyDbConfig, AnyDbInstance, EmbedSqlSession, EngineCtx, Error, WorkerReq, auth::auth_lookup,
};
use anydb_base::{
  DatabaseId, EngineKind, RoleId, RoleScope, TenantId, TimeoutBudget, TimeoutCeiling, UsageSlice,
};
use anydb_catalog::CatalogInvalidation;
use anydb_pg_proto::{ExecOutput, SqlSessionSpi, TransactionStatus};
use anydb_usage::{
  SYS_USAGE_ENGINE_HOURLY, SYS_USAGE_TENANT_HOURLY, UsageStore, UsageTarget, decode_total_value,
  decode_value, table_range,
};
use hio::{MockRuntime, chan::mpmc};
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;

fn sql<T>(out: anydb_pg_proto::PgResult<T>) -> Result<T, Box<dyn error::Error>> {
  out.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

fn rt() -> Result<MockRuntime, Box<dyn error::Error>> {
  Ok(MockRuntime::new()?)
}

#[test]
fn instance_owns_one_infra_core_plus_worker() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let cfg = AnyDbConfig {
      worker_core_cnt: 2,
      ..AnyDbConfig::default()
    };
    let instance = AnyDbInstance::new(cfg).await?;
    assert_eq!(instance.worker_core_cnt(), 2);
    assert_eq!(instance.core_cnt(), instance.core_li().len());
    assert!(instance.infra_core().is_infra());
    assert_eq!(instance.worker_core_li().count(), instance.core_cnt() - 1);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn duplicate_instance_is_rejected_until_the_first_is_dropped() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let first = AnyDbInstance::new(AnyDbConfig::default()).await?;
    assert!(matches!(
      AnyDbInstance::new(AnyDbConfig::default()).await,
      Err(Error::DuplicateInstance)
    ));
    drop(first);
    let _second = AnyDbInstance::new(AnyDbConfig::default()).await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn cross_core_invalidation_reaches_every_worker() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let cfg = AnyDbConfig {
      worker_core_cnt: 2,
      ..AnyDbConfig::default()
    };
    let mut instance = AnyDbInstance::new(cfg).await?;
    let msg = CatalogInvalidation {
      tenant_id: 7,
      db_id: 9,
      schema_id: 1,
      table_id: 42,
      new_epoch: 3,
    };
    let sent = instance.broadcast_invalidation(msg);
    assert_eq!(sent, instance.core_cnt() - 1);
    assert_eq!(instance.invalidation_cnt(), sent as u64);
    assert!(instance.drain_invalidation(0).is_empty());
    for core in 1..instance.core_cnt() {
      assert_eq!(instance.drain_invalidation(core), vec![msg]);
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn usage_and_control_queues_cross_to_the_infra_core() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let mut instance = AnyDbInstance::new(AnyDbConfig::default()).await?;
    let mut slice = UsageSlice::new(
      EngineKind::Pg,
      1,
      TenantId::new(1),
      DatabaseId::new(1),
      RoleId::new(1),
    );
    slice.sql_cpu_us = 10;
    slice.window_start_ms = 5;
    assert!(instance.flush_usage(slice));
    assert_eq!(instance.compact_usage(), 1);
    assert_eq!(
      instance
        .usage_rollup()
        .borrow()
        .tenant_total(1)
        .expect("tenant total")
        .sql_cpu_us,
      10
    );

    let req = WorkerReq {
      worker: 1,
      kind: 3,
      tenant_id: 1,
      db_id: 1,
      seq: 1,
    };
    assert!(instance.submit_worker_req(req));
    assert_eq!(instance.drain_worker_req(), vec![req]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn embedded_session_executes_constant_and_guc() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let instance = AnyDbInstance::new(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    let out = sql(session.execute("SELECT 1 AS one, 'x' AS two").await)?;
    assert_eq!(out.col_li, vec!["one", "two"]);
    assert_eq!(
      out.row_li,
      vec![vec![Some(b"1".to_vec()), Some(b"x".to_vec())]]
    );
    assert!(
      session
        .execute("SET statement_timeout = '1s'")
        .await
        .is_ok()
    );
    let out = sql(session.execute("SHOW statement_timeout").await)?;
    assert_eq!(out.row_li, vec![vec![Some(b"1s".to_vec())]]);
    assert_eq!(session.txn_status(), TransactionStatus::Idle);
    assert!(session.execute("BEGIN").await.is_ok());
    assert_eq!(session.txn_status(), TransactionStatus::InTransaction);
    assert!(session.execute("COMMIT").await.is_ok());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn four_layer_timeout_never_exceeds_the_tenant_ceiling() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let mut instance = AnyDbInstance::new(AnyDbConfig::default()).await?;
    let ceiling = TimeoutCeiling {
      statement_ms: 100,
      ..TimeoutCeiling::default()
    };
    let tenant = instance.engine().create_tenant("acme", ceiling).await?;
    let db = instance
      .engine()
      .create_database(tenant.tenant_id, "acme_db", RoleId::new(9))
      .await?;
    instance
      .engine()
      .create_role(
        tenant.tenant_id,
        db.db_id,
        "alice",
        RoleScope::DatabaseScoped,
        None,
      )
      .await?;
    let mut session = sql(instance.session_as("acme", "acme_db", "alice").await)?;
    assert_eq!(session.effective_timeout().statement_ms, 100);
    sql(session.execute("SET statement_timeout = '50ms'").await)?;
    assert_eq!(session.effective_timeout().statement_ms, 50);
    let err = session
      .execute("SET statement_timeout = '5s'")
      .await
      .expect_err("a session cannot widen the tenant ceiling");
    assert_eq!(err.sqlstate, "42501");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn billing_views_require_privilege() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let mut instance = AnyDbInstance::new(AnyDbConfig::default()).await?;
    let tenant = instance
      .engine()
      .create_tenant("acme", TimeoutCeiling::default())
      .await?;
    let db = instance
      .engine()
      .create_database(tenant.tenant_id, "acme_db", RoleId::new(9))
      .await?;
    instance
      .engine()
      .create_role(
        tenant.tenant_id,
        db.db_id,
        "reader",
        RoleScope::DatabaseScoped,
        None,
      )
      .await?;
    let mut session = sql(instance.session_as("acme", "acme_db", "reader").await)?;
    let err = session
      .execute("SELECT * FROM pg_stat_tenant_usage")
      .await
      .expect_err("billing views are protected");
    assert_eq!(err.sqlstate, "42501");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn identity_insert_allocates_sequentially_and_reads_back() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let instance = AnyDbInstance::new(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    sql(
      session
        .execute("CREATE TABLE t (id int8 GENERATED ALWAYS AS IDENTITY, name text)")
        .await,
    )?;
    sql(session.execute("INSERT INTO t (name) VALUES ('a')").await)?;
    sql(session.execute("INSERT INTO t (name) VALUES ('b')").await)?;
    let out = sql(session.execute("SELECT * FROM t").await)?;
    assert_eq!(out.col_li, vec!["id", "name"]);
    assert_eq!(
      out.row_li,
      vec![
        vec![Some(b"1".to_vec()), Some(b"a".to_vec())],
        vec![Some(b"2".to_vec()), Some(b"b".to_vec())],
      ]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn n_plus_one_pinned_topology_boots_and_reaches_every_core() -> TestResult {
  use anydb::instance::{CoreRole, run_topology};

  let (_close, stop) = mpmc::null_async();
  let (_src_tx, src_rx) = mpmc::bounded_async::<CatalogInvalidation>(8);
  let cfg = AnyDbConfig {
    worker_core_cnt: 2,
    ..AnyDbConfig::default()
  };
  let boot_li = run_topology(cfg, &stop, &src_rx, |worker, engine, rx| async move {
    assert!(worker > 0);
    let _ = (&engine, &rx);
    Ok(())
  })?;
  assert_eq!(boot_li.len(), 3);
  assert_eq!(boot_li[0].core_idx, 0);
  assert_eq!(boot_li[0].role, CoreRole::Infra);
  assert!(boot_li[1..].iter().all(|boot| boot.role == CoreRole::Sql));
  assert!(
    boot_li
      .iter()
      .enumerate()
      .all(|(index, boot)| boot.core_idx == index)
  );
  Ok(())
}

#[test]
fn hio_run_each_smoke() -> TestResult {
  use hio::topo::Placement;
  let (tx, rx) = mpmc::bounded_async::<usize>(3);
  let out = hio::run_each(3, Placement::Auto, |ctx| {
    let tx = &tx;
    async move {
      let sent = tx.send(ctx.core_idx).await.is_ok();
      (ctx.core_idx, sent)
    }
  })?;
  assert_eq!(out, vec![(0, true), (1, true), (2, true)]);
  let mut got = Vec::new();
  while let Ok(v) = rx.try_recv() {
    got.push(v);
  }
  assert_eq!(got.len(), 3);
  Ok(())
}

#[test]
fn broadcast_invalidation_wakes_every_worker_gate() -> TestResult {
  use anydb::instance::broadcast_invalidation;
  use hio::{CORE_NOTIFIED, CORE_SLEEPING, CoreState, chan::mpmc, run_each, topo::Placement};
  use hio_mesh::WakeMatrix;

  let wake_li = run_each(2, Placement::Auto, |ctx| async move { ctx.local_wake() })?;
  let state_li = [CoreState::new(), CoreState::new()];
  for state in &state_li {
    state.enter_sleep();
    assert_eq!(state.load(), CORE_SLEEPING);
  }
  let wake = WakeMatrix::new_with_state(vec![
    (wake_li[0].clone(), state_li[0].clone()),
    (wake_li[1].clone(), state_li[1].clone()),
  ])?;
  let (tx0, rx0) = mpmc::bounded_async::<CatalogInvalidation>(4);
  let (tx1, rx1) = mpmc::bounded_async::<CatalogInvalidation>(4);
  let msg = CatalogInvalidation {
    tenant_id: 1,
    db_id: 2,
    schema_id: 3,
    table_id: 4,
    new_epoch: 5,
  };
  broadcast_invalidation(&wake, &[tx0, tx1], msg);
  assert_eq!(wake.state(0).ok(), Some(CORE_NOTIFIED));
  assert_eq!(wake.state(1).ok(), Some(CORE_NOTIFIED));
  assert_eq!(rx0.try_recv().ok(), Some(msg));
  assert_eq!(rx1.try_recv().ok(), Some(msg));
  Ok(())
}

#[test]
fn cross_core_sys_meta_embed_reloads_on_invalidation() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine_a = Rc::new(EngineCtx::new_mock(&cfg)?);
    let (tenant, database, role) = engine_a
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(tenant.clone(), database.clone(), role.clone())
      .identity
      .clone();
    let abort = AbortSource::new();
    let mut sess_a = EmbedSqlSession::new(Rc::clone(&engine_a), auth.clone());
    for stmt in [
      "CREATE TABLE items (id int8 PRIMARY KEY, label text)",
      "INSERT INTO items (id, label) VALUES (1, 'one')",
      "CREATE VIEW items_v AS SELECT id, label FROM items",
      "CREATE FUNCTION fn_five() RETURNS int AS $$ BEGIN RETURN 5; END; $$ LANGUAGE plpgsql",
    ] {
      sql(
        sess_a
          .execute_simple(stmt, TimeoutBudget::empty(), &abort.token())
          .await,
      )?;
    }

    let engine_b = Rc::new(engine_a.clone_mock(&cfg)?);
    engine_b.apply_invalidation(CatalogInvalidation {
      tenant_id: 0,
      db_id: 0,
      schema_id: 0,
      table_id: 0,
      new_epoch: 99,
    });
    let mut sess_b = EmbedSqlSession::new(Rc::clone(&engine_b), auth);
    // Test routine invocation first to verify `exec_tier2` syncs the embedded snapshot row before lookup.
    let fn_out = sql(
      sess_b
        .execute_simple("SELECT fn_five()", TimeoutBudget::empty(), &abort.token())
        .await,
    )?;
    let ExecOutput::RowSet(fn_batch) = &fn_out[0] else {
      return Err("expected query rows for function".into());
    };
    assert_eq!(fn_batch.row_li[0][0], Some(b"5".as_slice()));
    let view_out = sql(
      sess_b
        .execute_simple(
          "SELECT id, label FROM items_v ORDER BY id",
          TimeoutBudget::empty(),
          &abort.token(),
        )
        .await,
    )?;
    let ExecOutput::RowSet(view_batch) = &view_out[0] else {
      return Err("expected query rows for view".into());
    };
    assert_eq!(view_batch.row_li.len(), 1);
    let mut got_row = Vec::with_capacity(view_batch.row_li[0].len());
    for cell in view_batch.row_li[0].iter() {
      got_row.push(cell.as_deref().map(<[u8]>::to_vec));
    }
    assert_eq!(got_row, vec![Some(b"1".to_vec()), Some(b"one".to_vec())]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn usage_slice_persists_and_mirrors_into_the_rollup() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let mut instance = AnyDbInstance::new(AnyDbConfig::default()).await?;
    let node_id = u64::from(instance.engine().node_id);
    let mut slice = UsageSlice::new(
      EngineKind::Pg,
      node_id,
      TenantId::new(1),
      DatabaseId::new(10),
      RoleId::new(1),
    );
    slice.sql_cpu_us = 350;
    slice.read_op_cnt = 5;
    slice.write_op_cnt = 2;
    slice.processed_byte_cnt = 100;
    slice.write_byte_cnt = 20;
    slice.window_start_ms = 1_000;
    assert!(instance.flush_usage(slice));
    assert_eq!(instance.compact_usage(), 1);
    {
      let rollup = instance.usage_rollup();
      let rollup = rollup.borrow();
      let total = rollup.tenant_total(1).expect("tenant rollup");
      assert_eq!(total.sql_cpu_us, 350);
      assert_eq!(total.read_op_cnt, 5);
      assert_eq!(total.write_op_cnt, 2);
    }
    let _ = instance.infra_tick().await?;

    let source = AbortSource::new();
    let abort = source.token();
    let budget = TimeoutBudget::empty();
    let store = instance.usage_store();
    let engine_li = store
      .scan_range(
        UsageTarget::Engine(EngineKind::Pg),
        &table_range(SYS_USAGE_ENGINE_HOURLY),
        budget,
        &abort,
      )
      .await?;
    assert_eq!(engine_li.len(), 1);
    let engine = decode_value(&engine_li[0].value)?;
    assert_eq!(engine.sql_cpu_us, 350);
    assert_eq!(engine.read_op_cnt, 5);
    assert_eq!(engine.write_op_cnt, 2);
    assert_eq!(engine.processed_byte_cnt, 100);
    assert_eq!(engine.write_byte_cnt, 20);

    let sys_li = store
      .scan_range(
        UsageTarget::Sys,
        &table_range(SYS_USAGE_TENANT_HOURLY),
        budget,
        &abort,
      )
      .await?;
    assert_eq!(sys_li.len(), 1);
    let total = decode_total_value(&sys_li[0].value)?;
    assert_eq!(total.tenant_id, 1);
    assert_eq!(total.sql_cpu_us, 350);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn internal_usage_is_observed_but_not_billed() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let mut instance = AnyDbInstance::new(AnyDbConfig::default()).await?;
    let node_id = u64::from(instance.engine().node_id);
    let mut slice = UsageSlice::new(
      EngineKind::Pg,
      node_id,
      TenantId::new(0),
      DatabaseId::new(10),
      RoleId::new(1),
    )
    .with_internal(true);
    slice.sql_cpu_us = 30;
    slice.window_start_ms = 1_000;
    assert!(instance.flush_usage(slice));
    // The internal delta is observed by the mirror but consumes no billable
    // drain quota.
    assert_eq!(instance.compact_usage(), 0);
    let rollup = instance.usage_rollup();
    let rollup = rollup.borrow();
    assert!(rollup.tenant_total(0).is_none());
    let text = rollup.render_prometheus();
    let needle =
      format!("anydb_usage_internal_sql_cpu_us_total{{engine=\"pg\",node_id=\"{node_id}\"}} 30");
    assert!(text.contains(&needle), "{text}");
    assert!(!text.contains("anydb_usage_sql_cpu_us_total{engine=\"pg\",tenant_id=\"0\""));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
