//! FD1_12: exported snapshots bind to one slot creation generation end to end.

use anydb_base::OrgId;
use anydb_pg_proto::{ReplHandlerSpi, ReplOutcome};
use anydb_pg_repl::{PgReplService, ReplConfig};

use super::*;
use crate::support;

/// Reads one text cell from a replication row set outcome.
fn row_text<S>(outcome: &ReplOutcome<'_, S>, row: usize, col: usize) -> Option<String> {
  let ReplOutcome::RowSet { row_li, .. } = outcome else {
    panic!("expected a row set outcome");
  };
  let field = row_li.get(row)?.get(col).copied().flatten()?;
  Some(String::from_utf8_lossy(field).into_owned())
}

#[test]
fn fd1_12_exported_snapshot_name_is_generation_bound_end_to_end() -> TestResult {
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
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
    run_sql(
      &mut session,
      "CREATE TABLE t_snap (id int8 PRIMARY KEY, v int8)",
    )
    .await?;
    run_sql(&mut session, "INSERT INTO t_snap (id, v) VALUES (1, 10)").await?;

    let org_id = org.tenant_id;
    let db_id = database.db_id;
    let cfg = ReplConfig::try_new(OrgId::new(org_id), db_id, "acme_db")
      .expect("ReplConfig::try_new must succeed");
    let mut service = PgReplService::new(
      engine.repl_backend_with::<BackgroundCdcFeed>(org_id, db_id.get()),
      cfg,
    );
    let abort = AbortSource::new().token();

    let created = service
      .handle_command(
        &auth,
        "CREATE_REPLICATION_SLOT \"slot_snap\" LOGICAL pgoutput (SNAPSHOT 'export')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("first slot creation");
    let first_name = row_text(&created, 0, 2).expect("first exported snapshot name");
    drop(created);
    assert_ne!(
      first_name, "slot_snap",
      "the exported snapshot name must never alias the bare slot name"
    );
    assert_eq!(first_name.len(), 33, "generation-bound snapshot identity");
    let key = slot_key(org_id, db_id.get(), "slot_snap");
    let first_slot = SlotState::decode(
      &service
        .backend()
        .get(&key)
        .await?
        .ok_or("first slot row missing")?,
    )?;
    assert_eq!(first_name, first_slot.snapshot_name());
    let first_snapshot_key = first_slot.snapshot_key(org_id, db_id.get());
    let first_record = SnapshotRecord::decode(
      &service
        .backend()
        .get(&first_snapshot_key)
        .await?
        .ok_or("first snapshot row missing")?,
    )?;
    assert_eq!(first_record.name, first_name);
    assert_eq!(first_record.db_id, db_id.get());
    assert!(
      service
        .backend()
        .get(&snapshot_key(org_id, db_id.get(), "slot_snap"))
        .await?
        .is_none(),
      "the bare slot name must not resolve to any snapshot row"
    );

    // The exported snapshot pins a repeatable-read transaction to its own
    // creation timestamp and never sees rows committed after the export.
    run_sql(&mut session, "INSERT INTO t_snap (id, v) VALUES (2, 20)").await?;
    run_sql(
      &mut session,
      "BEGIN READ ONLY ISOLATION LEVEL REPEATABLE READ",
    )
    .await?;
    run_sql(
      &mut session,
      &format!("SET TRANSACTION SNAPSHOT '{first_name}'"),
    )
    .await?;
    let snap_cnt = run_sql(&mut session, "SELECT count(*) FROM t_snap").await?;
    assert_eq!(cell_txt(&snap_cnt[0], 0), "1");
    run_sql(&mut session, "COMMIT").await?;
    let live_cnt = run_sql(&mut session, "SELECT count(*) FROM t_snap").await?;
    assert_eq!(cell_txt(&live_cnt[0], 0), "2");

    // Dropping and recreating the same slot name must issue a new snapshot
    // identity and never reuse the previous catalog key.
    let dropped = service
      .handle_command(
        &auth,
        "DROP_REPLICATION_SLOT slot_snap",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("drop first slot");
    assert!(matches!(dropped, ReplOutcome::Done { .. }));
    drop(dropped);
    assert!(service.backend().get(&key).await?.is_none());
    assert!(service.backend().get(&first_snapshot_key).await?.is_none());

    let created = service
      .handle_command(
        &auth,
        "CREATE_REPLICATION_SLOT \"slot_snap\" LOGICAL pgoutput (SNAPSHOT 'export')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("second slot creation");
    let second_name = row_text(&created, 0, 2).expect("second exported snapshot name");
    drop(created);
    let second_slot = SlotState::decode(
      &service
        .backend()
        .get(&key)
        .await?
        .ok_or("second slot row missing")?,
    )?;
    assert_ne!(second_slot.creation_gen, first_slot.creation_gen);
    assert_ne!(second_name, first_name);
    assert_eq!(second_name, second_slot.snapshot_name());
    let second_snapshot_key = second_slot.snapshot_key(org_id, db_id.get());
    assert_ne!(second_snapshot_key, first_snapshot_key);
    let second_record = SnapshotRecord::decode(
      &service
        .backend()
        .get(&second_snapshot_key)
        .await?
        .ok_or("second snapshot row missing")?,
    )?;
    assert_eq!(second_record.name, second_name);
    assert_ne!(second_record.snapshot_ts, first_record.snapshot_ts);
    assert!(service.backend().get(&first_snapshot_key).await?.is_none());

    // The previously issued name and the bare slot name are both rejected
    // through the existing 22023 path; the new generation name imports the new
    // cutover and sees every row committed before it.
    for stale in [first_name.as_str(), "slot_snap"] {
      run_sql(
        &mut session,
        "BEGIN READ ONLY ISOLATION LEVEL REPEATABLE READ",
      )
      .await?;
      let err = run_sql(&mut session, &format!("SET TRANSACTION SNAPSHOT '{stale}'"))
        .await
        .expect_err("stale snapshot identifier must fail")
        .to_string();
      assert!(err.contains("22023"), "{stale}: {err}");
      run_sql(&mut session, "ROLLBACK").await?;
    }
    run_sql(
      &mut session,
      "BEGIN READ ONLY ISOLATION LEVEL REPEATABLE READ",
    )
    .await?;
    run_sql(
      &mut session,
      &format!("SET TRANSACTION SNAPSHOT '{second_name}'"),
    )
    .await?;
    let new_cnt = run_sql(&mut session, "SELECT count(*) FROM t_snap").await?;
    assert_eq!(cell_txt(&new_cnt[0], 0), "2");
    run_sql(&mut session, "COMMIT").await?;

    // `READ_REPLICATION_SLOT` reports the same generation-bound snapshot name.
    let read = service
      .handle_command(
        &auth,
        "READ_REPLICATION_SLOT slot_snap",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("read recreated slot");
    assert_eq!(row_text(&read, 0, 3), Some(second_name));
    drop(read);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
