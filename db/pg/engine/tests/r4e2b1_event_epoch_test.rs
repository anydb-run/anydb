//! Regression coverage for the r4e2b1 event-driven infra tick:
//! - no fixed 10 ms CDC poll window remains in the embedded or topology loop
//! - the node lease reports the cluster-global schema epoch across databases

mod support;

use std::{
  error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_pg_engine::{EmbedSqlSession, auth::auth_lookup};
use anydb_pg_proto::SqlSessionSpi;
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;
use support::mock_engine;

type TestResult = Result<(), Box<dyn error::Error>>;

fn diag(error: Box<anydb_pg_err::PgDiag>) -> String {
  format!("{} ({})", error.message, error.sqlstate)
}

async fn exec(
  session: &mut EmbedSqlSession<anydb_kv_mock::MockTiKvClient>,
  sql: &str,
) -> TestResult {
  let abort = AbortSource::new();
  session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map(|_| ())
    .map_err(|err| diag(err).into())
}

#[test]
fn no_fixed_cdc_poll_window_remains() {
  let embedded = include_str!("../src/instance/mod.rs");
  let topology = include_str!("../src/instance/topology.rs");
  for (name, source) in [
    ("instance/mod.rs", embedded),
    ("instance/topology.rs", topology),
  ] {
    assert!(
      !source.contains("CDC_POLL_WINDOW_MS"),
      "{name} must not arm a fixed 10 ms CDC poll window"
    );
  }
}

#[test]
fn pending_scopes_are_event_driven() {
  // Usage flushes mount a deadline only after real unflushed usage exists.
  let topology = include_str!("../src/instance/topology.rs");
  assert!(
    topology.contains("collector.rollup().is_empty()"),
    "the usage deadline must be gated on pending usage"
  );
  // A replication stream wakes at its keepalive cadence, not a fixed 10 ms tick.
  let opener = include_str!("../src/opener.rs");
  assert!(
    !opener.contains("Duration::from_millis(10)"),
    "the replication opener must not configure a 10 ms idle poll"
  );
  // Partition detach waits on the lease wake channel inside `schema_barrier`
  // instead of probing on a fixed timer.
  let alter = include_str!("../src/sql/ddl/alter_table.rs");
  assert!(
    !alter.contains("DETACH_MIN_PROBE_GAP") && !alter.contains("DETACH_POLL_ROUND_MAX"),
    "partition detach must not poll on a fixed probe counter"
  );
  // A database drop wakes on session unregistration instead of a fixed count.
  let database = include_str!("../src/sql/ddl/database_role/mod.rs");
  assert!(
    !database.contains("for _ in 0..16"),
    "database drop must not sleep through a fixed retry count"
  );
}

#[test]
fn replication_phys_index_resolves_tables() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(mock_engine(&cfg)?);
    let (tenant, db, role) = engine
      .seed(
        "phys_index",
        "phys_index_db",
        "admin",
        TimeoutCeiling::default(),
      )
      .await?;
    let tenant_id = tenant.tenant_id;
    let db_id = db.db_id;
    let mut session =
      EmbedSqlSession::new(Rc::clone(&engine), auth_lookup(tenant, db, role).identity);
    exec(&mut session, "CREATE TABLE phys_idx (id int4 PRIMARY KEY);").await?;
    let dir = engine.probe().dir;
    let (phys, scope) = {
      let dir = dir.borrow();
      let table = dir
        .table(tenant_id, db_id, "phys_idx")
        .ok_or("created table is missing from the directory")?;
      (
        table.meta.phys_table_id,
        table.meta.scope_id.map(|value| value.get()),
      )
    };
    let dir = dir.borrow();
    let found = dir
      .table_by_phys_id(tenant_id, db_id, phys, scope)
      .ok_or("physical table index did not resolve the created table")?;
    assert_eq!(found.meta.phys_table_id, phys);
    assert_eq!(found.meta.name.as_str(), "phys_idx");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn node_lease_reports_global_schema_epoch_across_databases() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(mock_engine(&cfg)?);
    let (tenant, db, role) = engine
      .seed(
        "epoch_global",
        "epoch_db1",
        "admin",
        TimeoutCeiling::default(),
      )
      .await?;
    let mut session =
      EmbedSqlSession::new(Rc::clone(&engine), auth_lookup(tenant, db, role).identity);
    exec(
      &mut session,
      "CREATE TABLE epoch_one (id int4 PRIMARY KEY);",
    )
    .await?;
    engine.publish_node_lease(TimeoutBudget::empty()).await?;
    let first = engine
      .probe()
      .kv
      .get_node_lease(engine.node_id.get(), TimeoutBudget::empty())
      .await?
      .ok_or("node lease is missing")?
      .applied_schema_ver;
    assert!(first > 0, "a DDL must publish a nonzero applied epoch");

    // A second database on the same node must not lower the reported applied
    // watermark; the node reports the highest resident database epoch.
    let (tenant2, db2, role2) = engine
      .seed(
        "epoch_global",
        "epoch_db2",
        "admin",
        TimeoutCeiling::default(),
      )
      .await?;
    let mut session2 = EmbedSqlSession::new(
      Rc::clone(&engine),
      auth_lookup(tenant2, db2, role2).identity,
    );
    exec(
      &mut session2,
      "CREATE TABLE epoch_two (id int4 PRIMARY KEY);",
    )
    .await?;
    engine.publish_node_lease(TimeoutBudget::empty()).await?;
    let second = engine
      .probe()
      .kv
      .get_node_lease(engine.node_id.get(), TimeoutBudget::empty())
      .await?
      .ok_or("node lease is missing")?
      .applied_schema_ver;
    assert!(
      second >= first,
      "the applied watermark must not regress across databases, got {second} after {first}"
    );

    // An idle infra tick must not park on a timer: the cooperative CDC drain
    // returns promptly and leaves the feed for the next caller wake.
    let started = Instant::now();
    let mut instance = support::new_instance(cfg).await?;
    instance.infra_tick().await?;
    assert!(
      started.elapsed() < Duration::from_millis(500),
      "an idle infra tick must not wait on a fixed poll window"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
