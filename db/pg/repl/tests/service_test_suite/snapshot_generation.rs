//! FD1_12 generation-bound slot snapshots and FD1_14 cutover availability.

use super::*;

/// Reads one text cell from a replication row set outcome.
fn row_text(
  outcome: &ReplOutcome<'_, PgReplStream<MockBackend>>,
  row: usize,
  col: usize,
) -> Option<String> {
  let ReplOutcome::RowSet { row_li, .. } = outcome else {
    panic!("expected a row set outcome");
  };
  let field = row_li.get(row)?.get(col).copied().flatten()?;
  Some(String::from_utf8_lossy(field).into_owned())
}

#[test]
fn fd1_12_recreated_slot_uses_distinct_snapshot_name_and_key() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.set_tso(1_000);
  let mut service = PgReplService::new(backend.clone(), config());
  let abort = AbortSource::new().token();
  let sess = session(true);
  let key = slot_key(1, 1, "slot_gen");
  let bare_key = snapshot_key(1, 1, "slot_gen");
  runtime.block_on(Box::pin(async {
    let first = service
      .handle_command(
        &sess,
        "CREATE_REPLICATION_SLOT \"slot_gen\" LOGICAL pgoutput (SNAPSHOT 'export')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("first create");
    let first_state =
      SlotState::decode(&backend.stored(&key).expect("first slot")).expect("decode first");
    let first_snapshot_key = first_state.snapshot_key(1, 1);
    let first_name = row_text(&first, 0, 2).expect("first snapshot name");
    drop(first);
    assert_eq!(first_name, first_state.snapshot_name());
    assert_ne!(first_name, "slot_gen");
    assert!(
      backend.stored(&bare_key).is_none(),
      "the bare slot name must never be the snapshot key"
    );
    let first_record = SnapshotRecord::decode(
      &backend
        .stored(&first_snapshot_key)
        .expect("first snapshot record"),
    )
    .expect("decode first snapshot");
    assert_eq!(first_record.name, first_name);
    assert_eq!(first_record.snapshot_ts, 1_000);

    backend.set_tso(2_000);
    let dropped = service
      .handle_command(
        &sess,
        "DROP_REPLICATION_SLOT slot_gen",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("drop first");
    drop(dropped);
    assert!(backend.stored(&key).is_none());
    assert!(backend.stored(&first_snapshot_key).is_none());
    assert!(backend.stored(&bare_key).is_none());

    backend.set_tso(3_000);
    let second = service
      .handle_command(
        &sess,
        "CREATE_REPLICATION_SLOT \"slot_gen\" LOGICAL pgoutput (SNAPSHOT 'export')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("second create");
    let second_state =
      SlotState::decode(&backend.stored(&key).expect("second slot")).expect("decode second");
    let second_snapshot_key = second_state.snapshot_key(1, 1);
    let second_name = row_text(&second, 0, 2).expect("second snapshot name");
    drop(second);
    assert_eq!(second_name, second_state.snapshot_name());
    assert_ne!(second_state.creation_gen, first_state.creation_gen);
    assert_ne!(second_name, first_name);
    assert_ne!(second_snapshot_key, first_snapshot_key);
    assert!(
      backend.stored(&first_snapshot_key).is_none(),
      "the old snapshot key must never be reused"
    );
    assert!(backend.stored(&bare_key).is_none());
    let second_record = SnapshotRecord::decode(
      &backend
        .stored(&second_snapshot_key)
        .expect("second snapshot record"),
    )
    .expect("decode second snapshot");
    assert_eq!(second_record.name, second_name);
    assert_eq!(second_record.snapshot_ts, 3_000);

    // `READ_REPLICATION_SLOT` reports the generation-bound name, not the slot name.
    let read = service
      .handle_command(
        &sess,
        "READ_REPLICATION_SLOT slot_gen",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("read recreated");
    assert_eq!(row_text(&read, 0, 3).as_deref(), Some(second_name.as_str()));
    drop(read);
  }));
}

#[test]
fn fd1_12_temporary_slot_recreate_uses_distinct_generation() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.set_tso(1_000);
  let mut service = PgReplService::new(backend.clone(), config());
  let abort = AbortSource::new().token();
  let sess = session(true);
  let key = slot_key(1, 1, "slot_tmp");
  let bare_key = snapshot_key(1, 1, "slot_tmp");
  runtime.block_on(Box::pin(async {
    let first = service
      .handle_command(
        &sess,
        "CREATE_REPLICATION_SLOT \"slot_tmp\" TEMPORARY LOGICAL pgoutput (SNAPSHOT 'export')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("first temporary");
    let first_state =
      SlotState::decode(&backend.stored(&key).expect("first slot")).expect("decode first");
    let first_snapshot_key = first_state.snapshot_key(1, 1);
    let first_name = row_text(&first, 0, 2).expect("first snapshot name");
    drop(first);
    assert!(first_state.temporary);
    assert_eq!(first_name, first_state.snapshot_name());
    assert!(backend.stored(&first_snapshot_key).is_some());
    assert!(backend.stored(&bare_key).is_none());

    service.cleanup().await;
    assert!(backend.stored(&key).is_none());
    assert!(
      backend.stored(&first_snapshot_key).is_none(),
      "temporary cleanup must delete its own generation snapshot"
    );

    backend.set_tso(2_000);
    let second = service
      .handle_command(
        &sess,
        "CREATE_REPLICATION_SLOT \"slot_tmp\" TEMPORARY LOGICAL pgoutput (SNAPSHOT 'export')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("second temporary");
    let second_state =
      SlotState::decode(&backend.stored(&key).expect("second slot")).expect("decode second");
    let second_snapshot_key = second_state.snapshot_key(1, 1);
    let second_name = row_text(&second, 0, 2).expect("second snapshot name");
    drop(second);
    assert_eq!(second_name, second_state.snapshot_name());
    assert_ne!(second_state.creation_gen, first_state.creation_gen);
    assert_ne!(second_name, first_name);
    assert_ne!(second_snapshot_key, first_snapshot_key);
    assert!(backend.stored(&first_snapshot_key).is_none());
    assert!(backend.stored(&second_snapshot_key).is_some());
    assert!(backend.stored(&bare_key).is_none());

    service.cleanup().await;
    assert!(backend.stored(&key).is_none());
    assert!(backend.stored(&second_snapshot_key).is_none());
  }));
}

#[test]
fn fd1_12_stale_cleanup_keeps_the_recreated_snapshot_record() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.set_tso(1_000);
  let mut first_cfg = config();
  first_cfg.owner_id = 11;
  let mut second_cfg = config();
  second_cfg.owner_id = 22;
  let mut first = PgReplService::new(backend.clone(), first_cfg);
  let mut second = PgReplService::new(backend.clone(), second_cfg);
  let sess = session(true);
  let abort = AbortSource::new().token();
  let key = slot_key(1, 1, "slot_late");
  runtime.block_on(Box::pin(async {
    first
      .handle_command(
        &sess,
        "CREATE_REPLICATION_SLOT \"slot_late\" TEMPORARY LOGICAL pgoutput (SNAPSHOT 'export')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("create old temporary");
    let old = SlotState::decode(&backend.stored(&key).expect("old slot")).expect("decode old");
    let old_snapshot = old.snapshot_key(1, 1);

    backend.set_tso(2_000);
    let dropped = second
      .handle_command(
        &sess,
        "DROP_REPLICATION_SLOT slot_late",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("drop old temporary");
    drop(dropped);
    assert!(backend.stored(&old_snapshot).is_none());

    backend.set_tso(3_000);
    let recreated_outcome = second
      .handle_command(
        &sess,
        "CREATE_REPLICATION_SLOT \"slot_late\" LOGICAL pgoutput (SNAPSHOT 'export')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("recreate persistent");
    drop(recreated_outcome);
    let recreated =
      SlotState::decode(&backend.stored(&key).expect("recreated slot")).expect("decode new");
    let recreated_snapshot_key = recreated.snapshot_key(1, 1);
    let recreated_snapshot = backend
      .stored(&recreated_snapshot_key)
      .expect("recreated snapshot");

    // The stale connection cleans up its old identity: neither the recreated
    // slot row nor its generation-bound snapshot may be deleted.
    first.cleanup().await;
    assert_eq!(
      backend.stored(&recreated_snapshot_key),
      Some(recreated_snapshot)
    );
    assert!(backend.stored(&key).is_some());
    assert!(backend.stored(&old_snapshot).is_none());

    // Dropping the recreated slot removes only its own generation snapshot.
    backend.set_tso(4_000);
    let dropped_new = second
      .handle_command(
        &sess,
        "DROP_REPLICATION_SLOT slot_late",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("drop recreated");
    drop(dropped_new);
    assert!(backend.stored(&key).is_none());
    assert!(backend.stored(&recreated_snapshot_key).is_none());
    assert!(backend.stored(&old_snapshot).is_none());
  }));
}

#[test]
fn fd1_12_read_slot_never_mixes_snapshot_generations() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.set_tso(1_000);
  let mut service = PgReplService::new(backend.clone(), config());
  let abort = AbortSource::new().token();
  let sess = session(true);
  let key = slot_key(1, 1, "slot_mix");
  runtime.block_on(Box::pin(async {
    let created = service
      .handle_command(
        &sess,
        "CREATE_REPLICATION_SLOT \"slot_mix\" LOGICAL pgoutput (SNAPSHOT 'export')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("create");
    drop(created);
    let state = SlotState::decode(&backend.stored(&key).expect("slot")).expect("decode");
    let snapshot_key_val = state.snapshot_key(1, 1);
    let record_raw = backend.stored(&snapshot_key_val).expect("snapshot");
    let record = SnapshotRecord::decode(&record_raw).expect("decode snapshot");
    assert_eq!(record.name, state.snapshot_name());

    let read = service
      .handle_command(
        &sess,
        "READ_REPLICATION_SLOT slot_mix",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("read live");
    assert_eq!(row_text(&read, 0, 3), Some(state.snapshot_name()));
    assert_ne!(row_text(&read, 0, 3), Some(String::from("slot_mix")));
    drop(read);

    // A snapshot record naming another slot generation must not be reusable.
    let alien_name = slot_snapshot_name(state.slot_id, state.creation_gen.wrapping_add(1));
    let alien = SnapshotRecord::new(
      &alien_name,
      record.snapshot_ts,
      record.owner_lease,
      record.ttl_ms,
      record.db_id,
    );
    backend
      .put(&snapshot_key_val, &alien.encode().expect("encode alien"))
      .await
      .expect("put alien");
    let read = service
      .handle_command(
        &sess,
        "READ_REPLICATION_SLOT slot_mix",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("read alien");
    assert_eq!(row_text(&read, 0, 3), None);
    drop(read);

    // A record written for another database must not match either.
    let other_db = SnapshotRecord::new(
      &state.snapshot_name(),
      record.snapshot_ts,
      record.owner_lease,
      record.ttl_ms,
      record.db_id.wrapping_add(1),
    );
    backend
      .put(&snapshot_key_val, &other_db.encode().expect("encode db"))
      .await
      .expect("put db");
    let read = service
      .handle_command(
        &sess,
        "READ_REPLICATION_SLOT slot_mix",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("read other db");
    assert_eq!(row_text(&read, 0, 3), None);
    drop(read);

    // A record with another snapshot timestamp is a different cutover.
    let other_ts = SnapshotRecord::new(
      &state.snapshot_name(),
      record.snapshot_ts.wrapping_add(1),
      record.owner_lease,
      record.ttl_ms,
      record.db_id,
    );
    backend
      .put(&snapshot_key_val, &other_ts.encode().expect("encode ts"))
      .await
      .expect("put ts");
    let read = service
      .handle_command(
        &sess,
        "READ_REPLICATION_SLOT slot_mix",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("read other ts");
    assert_eq!(row_text(&read, 0, 3), None);
    drop(read);

    // An expired record is no longer reusable. The mock TSO 1_000 has a zero
    // physical-millisecond part, so TTL 0 is already at its expiry instant.
    let expired = SnapshotRecord::new(
      &state.snapshot_name(),
      record.snapshot_ts,
      record.owner_lease,
      0,
      record.db_id,
    );
    backend
      .put(
        &snapshot_key_val,
        &expired.encode().expect("encode expired"),
      )
      .await
      .expect("put expired");
    let read = service
      .handle_command(
        &sess,
        "READ_REPLICATION_SLOT slot_mix",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("read expired");
    assert_eq!(row_text(&read, 0, 3), None);
    drop(read);

    backend
      .put(&snapshot_key_val, &record_raw)
      .await
      .expect("restore snapshot");
    let read = service
      .handle_command(
        &sess,
        "READ_REPLICATION_SLOT slot_mix",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("read restored");
    assert_eq!(row_text(&read, 0, 3), Some(state.snapshot_name()));
    drop(read);
  }));
}

#[test]
fn fd1_14_read_slot_hides_snapshot_once_confirmed_advances() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.set_tso(1_000);
  let mut service = PgReplService::new(backend.clone(), config());
  let abort = AbortSource::new().token();
  let sess = session(true);
  let key = slot_key(1, 1, "slot_cut");
  runtime.block_on(Box::pin(async {
    let created = service
      .handle_command(
        &sess,
        "CREATE_REPLICATION_SLOT \"slot_cut\" LOGICAL pgoutput (SNAPSHOT 'export')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("create");
    drop(created);
    let state = SlotState::decode(&backend.stored(&key).expect("slot")).expect("decode");
    let snapshot_key_val = state.snapshot_key(1, 1);

    let read = service
      .handle_command(
        &sess,
        "READ_REPLICATION_SLOT slot_cut",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("read before advance");
    assert_eq!(row_text(&read, 0, 3), Some(state.snapshot_name()));
    drop(read);

    // One confirmed acknowledgement moves the slot past its consistent point.
    let mut advanced = state.clone();
    advanced
      .acknowledge(LsnTsoCodec::end_lsn(1_500))
      .expect("acknowledge");
    assert!(advanced.confirmed_flush_lsn > advanced.restart_lsn);
    assert!(advanced.confirmed_commit_ts > advanced.snapshot_ts);
    backend
      .put(&key, &advanced.encode().expect("encode advanced"))
      .await
      .expect("put advanced");

    let read = service
      .handle_command(
        &sess,
        "READ_REPLICATION_SLOT slot_cut",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("read after advance");
    assert_eq!(row_text(&read, 0, 3), None);
    assert_eq!(
      row_text(&read, 0, 1).as_deref(),
      Some(lsn_text(state.restart_lsn).as_str())
    );
    drop(read);
    assert!(
      backend.stored(&snapshot_key_val).is_some(),
      "the hiding must come from the cutover, not from snapshot expiry"
    );
  }));
}

#[test]
fn fd1_14_start_replication_rejects_start_behind_confirmed() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.set_tso(1_000);
  let mut service = PgReplService::new(backend.clone(), config());
  let abort = AbortSource::new().token();
  let sess = session(true);
  let key = slot_key(1, 1, "slot_cut_start");
  runtime.block_on(Box::pin(async {
    let created = service
      .handle_command(
        &sess,
        "CREATE_REPLICATION_SLOT \"slot_cut_start\" LOGICAL pgoutput (SNAPSHOT 'export')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("create");
    drop(created);
    let state = SlotState::decode(&backend.stored(&key).expect("slot")).expect("decode");

    let start_lsn = LsnTsoCodec::commit_lsn(500);
    let cmd = format!(
      "START_REPLICATION SLOT slot_cut_start LOGICAL {} (proto_version '4', origin 'none')",
      lsn_text(start_lsn)
    );
    let Err(err) = service
      .handle_command(&sess, &cmd, TimeoutBudget::empty(), &abort)
      .await
    else {
      panic!("a start behind the confirmed position must be rejected");
    };
    assert_eq!(err.sqlstate, anydb_base::SQLSTATE_PROTOCOL_VIOLATION);
    let confirmed_text = lsn_text(state.confirmed_flush_lsn);
    let start_text = lsn_text(start_lsn);
    assert!(
      err.message.contains("is ahead of requested start"),
      "{}",
      err.message
    );
    assert!(
      err.message.contains(confirmed_text.as_str()),
      "{}",
      err.message
    );
    assert!(err.message.contains(start_text.as_str()), "{}", err.message);

    // `0/0` still resumes from the slot waterline after the rejection.
    let outcome = service
      .handle_command(
        &sess,
        "START_REPLICATION SLOT slot_cut_start LOGICAL 0/0 (proto_version '4', origin 'none')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("resume at the waterline");
    let ReplOutcome::Stream(mut stream) = outcome else {
      panic!("expected stream");
    };
    stream.finish(&abort).await.expect("finish");
    drop(stream);
  }));
}
