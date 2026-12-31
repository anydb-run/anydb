//! FD1_13: truncate replication events follow committed physical table swaps.

use core::time::Duration;

use anydb_base::{DatabaseId, OrgId};
use anydb_pg_repl::{ChangeBatch, MetaEvent};
use hio::{Either, select};
use hio_exec::sleep;

use super::*;
use crate::support;

mod e2e_linkage;

/// Published truncate event reduced to its observable fields.
type TruncateEvent = (u64, i64, u32, bool, bool);

/// Local table physical state: `(pg_oid, phys_table_id, table_version)`.
type TableState = (u32, i64, u64);

/// Local table physical identity: `(pg_oid, phys_table_id)`.
type TableIdentity = (u32, i64);

/// Collects `(commit_ts, phys_table_id, pg_oid, cascade, restart_identity)` of
/// every truncate metadata event in one polled batch.
fn truncate_li(batch: &ChangeBatch) -> Vec<TruncateEvent> {
  batch
    .meta_li
    .iter()
    .filter_map(|event| match event {
      MetaEvent::Truncate {
        commit_ts,
        phys_table_id,
        pg_oid,
        cascade,
        restart_identity,
      } => Some((
        *commit_ts,
        *phys_table_id,
        *pg_oid,
        *cascade,
        *restart_identity,
      )),
      _ => None,
    })
    .collect()
}

/// Polls the publisher until `want` truncate events arrived or the feed parks.
async fn drain_truncate_li<B: ReplBackend>(
  backend: &mut B,
  checkpoint: u64,
  want: usize,
) -> Result<Vec<TruncateEvent>, Box<dyn error::Error>> {
  let mut out = Vec::new();
  for _ in 0..32 {
    if out.len() >= want {
      break;
    }
    let polled = select(sleep(Duration::from_millis(250)), backend.poll(checkpoint)).await;
    let Either::Right(res) = polled else {
      break;
    };
    let Some(batch) = res? else {
      break;
    };
    out.extend(truncate_li(&batch));
  }
  Ok(out)
}

/// Reads `(pg_oid, phys_table_id, table_version)` of one local table.
fn table_state_of(
  engine: &MockEngine,
  org_id: u64,
  database: &DatabaseId,
  name: &str,
) -> Result<TableState, Box<dyn error::Error>> {
  let dir = engine.probe().dir.borrow();
  let entry = dir
    .table(OrgId::new(org_id), *database, name)
    .ok_or_else(|| format!("missing table {name}"))?;
  Ok((
    entry.meta.pg_oid,
    entry.meta.phys_table_id,
    entry.meta.table_version,
  ))
}

/// Reads the committed pg OID and physical table id of one local table.
fn table_identity_of(
  engine: &MockEngine,
  org_id: u64,
  database: &DatabaseId,
  name: &str,
) -> Result<TableIdentity, Box<dyn error::Error>> {
  let (pg_oid, phys_table_id, _) = table_state_of(engine, org_id, database, name)?;
  Ok((pg_oid, phys_table_id))
}

#[test]
fn fd1_13_owner_change_emits_no_truncate_metadata() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org.clone(), database.clone(), role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity
      .clone();
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    run_sql(&mut session, "CREATE ROLE bob LOGIN").await?;
    run_sql(
      &mut session,
      "CREATE TABLE t_fd1_13_owner (id int8 PRIMARY KEY, v int8)",
    )
    .await?;
    run_sql(
      &mut session,
      "INSERT INTO t_fd1_13_owner (id, v) VALUES (1, 10)",
    )
    .await?;
    run_sql(
      &mut session,
      "CREATE PUBLICATION pub_fd1_13_owner FOR ALL TABLES",
    )
    .await?;
    let mut backend =
      engine.repl_backend_with::<BackgroundCdcFeed>(org.tenant_id, database.db_id.get());
    backend
      .set_publication_name_li(&[String::from("pub_fd1_13_owner")])
      .await?;
    let checkpoint = backend.current_tso().await?;

    run_sql(&mut session, "ALTER TABLE t_fd1_13_owner OWNER TO bob").await?;
    let trunc = drain_truncate_li(&mut backend, checkpoint, 2).await?;
    assert!(
      trunc.is_empty(),
      "an unrelated `ALTER TABLE OWNER TO` must never synthesize a truncate event"
    );
    let rows = run_sql(&mut session, "SELECT count(*) FROM t_fd1_13_owner").await?;
    assert_eq!(cell_txt(&rows[0], 0), "1");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn fd1_13_owner_change_after_truncate_keeps_one_event() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org.clone(), database.clone(), role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity
      .clone();
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    run_sql(&mut session, "CREATE ROLE bob LOGIN").await?;
    run_sql(
      &mut session,
      "CREATE TABLE t_fd1_13_keep (id int8 PRIMARY KEY, v int8)",
    )
    .await?;
    run_sql(
      &mut session,
      "INSERT INTO t_fd1_13_keep (id, v) VALUES (1, 10)",
    )
    .await?;
    run_sql(
      &mut session,
      "CREATE PUBLICATION pub_fd1_13_keep FOR ALL TABLES",
    )
    .await?;
    let mut backend =
      engine.repl_backend_with::<BackgroundCdcFeed>(org.tenant_id, database.db_id.get());
    backend
      .set_publication_name_li(&[String::from("pub_fd1_13_keep")])
      .await?;
    let checkpoint = backend.current_tso().await?;

    run_sql(
      &mut session,
      "TRUNCATE TABLE t_fd1_13_keep RESTART IDENTITY",
    )
    .await?;
    run_sql(&mut session, "ALTER TABLE t_fd1_13_keep OWNER TO bob").await?;
    let trunc = drain_truncate_li(&mut backend, checkpoint, 2).await?;
    assert_eq!(
      trunc.len(),
      1,
      "only the committed truncate may be published, never the later owner change"
    );
    let (meta_pg_oid, meta_phys) =
      table_identity_of(&engine, org.tenant_id, &database.db_id, "t_fd1_13_keep")?;
    let (commit_ts, phys_table_id, pg_oid, cascade, restart_identity) = trunc[0];
    assert!(
      commit_ts > 0,
      "the event must carry the truncate commit time"
    );
    assert_eq!(pg_oid, meta_pg_oid);
    assert_eq!(
      phys_table_id, meta_phys,
      "the event must carry the replacement physical identity"
    );
    assert!(!cascade, "a plain TRUNCATE must not report CASCADE");
    assert!(
      restart_identity,
      "RESTART IDENTITY must survive the committed swap"
    );
    let rows = run_sql(&mut session, "SELECT count(*) FROM t_fd1_13_keep").await?;
    assert_eq!(cell_txt(&rows[0], 0), "0");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn fd1_13_lagging_consumer_replays_every_committed_truncate() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org.clone(), database.clone(), role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity
      .clone();
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    run_sql(
      &mut session,
      "CREATE TABLE t_fd1_13_lag (id int8 PRIMARY KEY, v int8)",
    )
    .await?;
    run_sql(
      &mut session,
      "INSERT INTO t_fd1_13_lag (id, v) VALUES (1, 10)",
    )
    .await?;
    run_sql(
      &mut session,
      "CREATE PUBLICATION pub_fd1_13_lag FOR ALL TABLES",
    )
    .await?;
    let mut backend =
      engine.repl_backend_with::<BackgroundCdcFeed>(org.tenant_id, database.db_id.get());
    backend
      .set_publication_name_li(&[String::from("pub_fd1_13_lag")])
      .await?;
    let checkpoint = backend.current_tso().await?;

    // More truncate commits than the old four-version marker window.
    let step_li = [
      ("", false, false),
      (" RESTART IDENTITY", false, true),
      ("", false, false),
      (" CASCADE", true, false),
      (" RESTART IDENTITY CASCADE", true, true),
    ];
    for (suffix, ..) in step_li {
      run_sql(
        &mut session,
        &format!("TRUNCATE TABLE t_fd1_13_lag{suffix}"),
      )
      .await?;
    }
    let trunc = drain_truncate_li(&mut backend, checkpoint, step_li.len()).await?;
    assert_eq!(
      trunc.len(),
      step_li.len(),
      "every committed truncate must reach a consumer lagging past the old marker window"
    );
    let (meta_pg_oid, ..) =
      table_identity_of(&engine, org.tenant_id, &database.db_id, "t_fd1_13_lag")?;
    for (idx, event) in trunc.iter().enumerate() {
      assert_eq!(
        event.2, meta_pg_oid,
        "truncate #{idx} must carry the table OID"
      );
      assert_eq!(
        (event.3, event.4),
        (step_li[idx].1, step_li[idx].2),
        "truncate #{idx} options must be preserved"
      );
      if idx > 0 {
        assert!(
          event.0 >= trunc[idx - 1].0,
          "truncates must replay in commit order"
        );
        assert_ne!(
          event.1,
          trunc[idx - 1].1,
          "each truncate must publish its own replacement physical identity"
        );
      }
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
