//! Delayed self-echo CDC invalidations must keep the cloned database's
//! resident auto-id windows instead of forcing an early rebase.

mod support;

use std::{error, rc::Rc, time::Instant};

use anydb_autoid::AutoIdKey;
use anydb_base::{SchemaId, TimeoutBudget, TimeoutCeiling};
use anydb_cdc::{InvalidationKey, WatchEvent};
use anydb_kv_mock::MockTiKvClient;
use anydb_pg_engine::{EmbedSqlSession, QueryOutcome, auth::auth_lookup, own_output};
use anydb_pg_proto::SqlSessionSpi;
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;
use support::{MockInstance, SimEngine};

type TestResult = Result<(), Box<dyn error::Error>>;

fn rt() -> Result<MockRuntime, Box<dyn error::Error>> {
  Ok(MockRuntime::new()?)
}

async fn exec(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  query: &str,
) -> Result<QueryOutcome, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let token = abort.token();
  let budget = session.budget_at(Instant::now());
  let out_li = session
    .execute_simple(query, budget, &token)
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
  Ok(
    out_li
      .into_iter()
      .next()
      .map_or_else(QueryOutcome::default, own_output),
  )
}

fn scalar(out: &QueryOutcome) -> String {
  out
    .row_li
    .first()
    .and_then(|row| row.first())
    .and_then(|cell| cell.as_deref())
    .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
}

/// Drains every virtual worker and returns `(core, event)` in publication order.
fn drain_in_order(instance: &MockInstance) -> Vec<(usize, WatchEvent)> {
  let mut out_li = Vec::new();
  for core in 1..instance.core_cnt() {
    out_li.extend(
      instance
        .drain_watch(core)
        .into_iter()
        .map(|event| (core, event)),
    );
  }
  out_li
}

/// Polls the Infra core until it stops producing invalidations and returns them.
async fn drain_after_commit(
  instance: &mut MockInstance,
) -> Result<Vec<(usize, WatchEvent)>, Box<dyn error::Error>> {
  let mut out_li = Vec::new();
  let mut idle = 0_u32;
  for _ in 0..64 {
    instance.infra_tick().await?;
    let batch = drain_in_order(instance);
    if batch.is_empty() {
      idle += 1;
      if idle >= 3 {
        break;
      }
    } else {
      idle = 0;
      out_li.extend(batch);
    }
  }
  Ok(out_li)
}

#[test]
fn template_clone_delayed_cdc_self_echo_keeps_cloned_db_autoid_window() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let mut instance = support::new_instance(cfg.clone()).await?;
    let engine = instance.engine_handle();
    let (tenant, site0_db, role) = engine
      .seed("echo_t", "site0", "admin", TimeoutCeiling::default())
      .await?;
    let tpl_db = engine
      .create_database(tenant.tenant_id, "site_tpl", role.role_id)
      .await
      .map_err(|err| err.to_string())?;
    let mut tpl_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      auth_lookup(tenant.clone(), tpl_db, role.clone()).identity,
    );
    exec(
      &mut tpl_sess,
      "CREATE TABLE public.uid (id int8 GENERATED ALWAYS AS IDENTITY PRIMARY KEY, name text); CREATE SEQUENCE public.u_seq;",
    )
    .await?;
    drain_after_commit(&mut instance).await?;

    let mut site0_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      auth_lookup(tenant.clone(), site0_db, role.clone()).identity,
    );
    exec(&mut site0_sess, "CREATE DATABASE site_dst TEMPLATE site_tpl").await?;
    let dst_db = engine
      .probe().kv
      .list_database_li(tenant.tenant_id, TimeoutBudget::empty())
      .await?
      .into_iter()
      .find(|db| db.name.as_str() == "site_dst")
      .ok_or("missing site_dst")?;
    let mut dst_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      auth_lookup(tenant.clone(), dst_db.clone(), role.clone()).identity,
    );
    for expected in ["1", "2"] {
      assert_eq!(
        scalar(&exec(&mut dst_sess, "INSERT INTO public.uid (name) VALUES ('a') RETURNING id").await?),
        expected
      );
      assert_eq!(scalar(&exec(&mut dst_sess, "SELECT nextval('u_seq')").await?), expected);
    }

    // Drain delayed CDC invalidations from `CREATE DATABASE site_dst TEMPLATE site_tpl`.
    drain_after_commit(&mut instance).await?;
    assert_eq!(
      scalar(&exec(&mut dst_sess, "INSERT INTO public.uid (name) VALUES ('c') RETURNING id").await?),
      "3"
    );
    assert_eq!(scalar(&exec(&mut dst_sess, "SELECT nextval('u_seq')").await?), "3");

    let node_b = Rc::new(engine.clone_core(&cfg)?);
    let mut node_b_sess = EmbedSqlSession::new(
      Rc::clone(&node_b),
      auth_lookup(tenant.clone(), dst_db.clone(), role).identity,
    );
    assert_eq!(scalar(&exec(&mut node_b_sess, "SELECT nextval('u_seq')").await?), "9");
    let seq_oid = node_b
      .probe().dir
      .borrow()
      .sequence_in(tenant.tenant_id, dst_db.db_id, SchemaId::new(1), "u_seq")
      .ok_or("missing u_seq")?
      .meta
      .pg_oid;
    let seq_key = AutoIdKey::column(tenant.tenant_id.get(), dst_db.db_id.get(), 0, seq_oid.get())?;

    drop(dst_sess);
    drop(node_b_sess);
    exec(&mut site0_sess, "DROP DATABASE site_dst").await?;
    let drop_event_li = drain_after_commit(&mut instance).await?;
    assert!(drop_event_li.iter().any(|(_, ev)| matches!(
      ev.invalidation(),
      Some(InvalidationKey::DatabaseDropped { db_id, .. }) if db_id == dst_db.db_id
    )));
    for (_, ev) in drop_event_li {
      node_b.apply_invalidation(ev);
    }
    assert!(node_b.probe().auto_id.0.slot_of(seq_key).is_none());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
