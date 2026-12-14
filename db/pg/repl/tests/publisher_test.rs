//! Publisher test split: ordering and scope cases.

use anydb_base::{ColId, OwnedDatum};
use anydb_kv::CdcOp;
use anydb_pg_proto::{OldTuple, PgOutputMsg, ReplStreamSpi};
use anydb_pg_repl::{ChangeBatch, MetaEvent, PgReplStream, SlotState, TRUNCATE_RESTART_IDENTITY};
use hio::MockRuntime;
use hio_sync::AbortSource;

mod publisher_support;

use publisher_support::*;

#[test]
fn publisher_emits_type_relation_and_old_tuple() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.insert_table(table_meta(None));
  let key = row_key(2_048, None);
  let insert_row = row_value(&[(ColId::new(1), OwnedDatum::Int8(1))]);
  // A replica-identity key change is what makes PostgreSQL send a `'K'` tuple.
  let update_row = row_value(&[(ColId::new(1), OwnedDatum::Int8(2))]);
  let delete_row = row_value(&[(ColId::new(1), OwnedDatum::Int8(1))]);
  backend.push_batch(ChangeBatch {
    event_li: vec![
      cdc_event(
        100,
        10,
        CdcOp::Insert,
        key.clone(),
        insert_row.clone(),
        None,
      ),
      cdc_event(
        200,
        20,
        CdcOp::Update,
        key.clone(),
        update_row,
        Some(insert_row),
      ),
      cdc_event(300, 30, CdcOp::Delete, key, Vec::new(), Some(delete_row)),
    ],
    meta_li: Vec::new(),
    resolved_ts: 300,
  });

  let slot = SlotState::new("slot_a", "pgoutput", 0);
  backend.seed_slot(&slot);
  let mut stream = PgReplStream::new(backend, config(), slot, stream_setup());
  let raw_li = collect_message(&runtime, &mut stream);
  let message_li = message_li(&raw_li);

  let first_type = message_li
    .iter()
    .position(|message| matches!(message, PgOutputMsg::Type { .. }))
    .expect("extension Type");
  let first_relation = message_li
    .iter()
    .position(|message| matches!(message, PgOutputMsg::Relation { .. }))
    .expect("relation");
  assert!(first_type < first_relation);
  let Some(PgOutputMsg::Relation { col_li, .. }) = message_li.get(first_relation) else {
    panic!("expected relation");
  };
  assert_eq!(col_li[0].flag, 0x01);
  assert_eq!(col_li[1].flag, 0);

  let mut begin_li = Vec::new();
  let mut commit_li = Vec::new();
  let mut update_cnt = 0;
  let mut insert_cnt = 0;
  let mut delete_cnt = 0;
  for message in &message_li {
    match message {
      PgOutputMsg::Begin { final_lsn, .. } => begin_li.push(*final_lsn),
      PgOutputMsg::Commit {
        commit_lsn,
        end_lsn,
        ..
      } => commit_li.push((*commit_lsn, *end_lsn)),
      PgOutputMsg::Insert { .. } => insert_cnt += 1,
      PgOutputMsg::Update { old, .. } => {
        update_cnt += 1;
        assert!(old.is_some(), "update must carry the key tuple");
      }
      PgOutputMsg::Delete { old, .. } => {
        delete_cnt += 1;
        assert!(matches!(old, OldTuple::Key(_)));
      }
      _ => {}
    }
  }
  assert_eq!(insert_cnt, 1);
  assert_eq!(update_cnt, 1);
  assert_eq!(delete_cnt, 1);
  assert_eq!(begin_li, vec![200, 400, 600]);
  assert_eq!(commit_li, vec![(200, 201), (400, 401), (600, 601)]);
}

#[test]
fn truncate_retires_the_old_scope_and_suppresses_delayed_delete() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.insert_table(table_meta(Some(7)));
  // The truncate installs scope 8, and the stream resolves its descriptor
  // before emitting `Relation` and `Truncate`.
  backend.insert_table(table_meta(Some(8)));
  let key = row_key(2_048, Some(7));
  backend.push_batch(ChangeBatch {
    event_li: vec![cdc_event(
      500,
      50,
      CdcOp::Delete,
      key,
      Vec::new(),
      Some(Vec::new()),
    )],
    meta_li: vec![MetaEvent::Truncate {
      commit_ts: 400,
      phys_table_id: 2_048,
      pg_oid: 20_000,
      old_scope_id: Some(7),
      new_scope_id: Some(8),
      cascade: false,
      restart_identity: true,
    }],
    resolved_ts: 500,
  });

  let slot = SlotState::new("slot_a", "pgoutput", 0);
  backend.seed_slot(&slot);
  let mut stream = PgReplStream::new(backend, config(), slot, stream_setup());
  let raw_li = collect_message(&runtime, &mut stream);
  let message_li = message_li(&raw_li);

  let truncate_cnt = message_li
    .iter()
    .filter(|message| matches!(message, PgOutputMsg::Truncate { .. }))
    .count();
  let delete_cnt = message_li
    .iter()
    .filter(|message| matches!(message, PgOutputMsg::Delete { .. }))
    .count();
  assert_eq!(truncate_cnt, 1);
  assert_eq!(delete_cnt, 0);
  let relation_index = message_li
    .iter()
    .position(|message| matches!(message, PgOutputMsg::Relation { .. }))
    .expect("relation");
  let truncate_index = message_li
    .iter()
    .position(|message| matches!(message, PgOutputMsg::Truncate { .. }))
    .expect("truncate");
  assert!(relation_index < truncate_index);
  let Some(PgOutputMsg::Truncate { opt, .. }) = message_li
    .iter()
    .find(|message| matches!(message, PgOutputMsg::Truncate { .. }))
  else {
    panic!("expected truncate");
  };
  assert_eq!(*opt, TRUNCATE_RESTART_IDENTITY);
}

#[test]
fn truncate_of_one_commit_follows_its_dml() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.insert_table(table_meta(Some(7)));
  backend.insert_table(table_meta(Some(8)));
  backend.push_batch(ChangeBatch {
    event_li: vec![cdc_event(
      400,
      40,
      CdcOp::Insert,
      row_key(2_048, Some(7)),
      row_value(&[(ColId::new(1), OwnedDatum::Int8(1))]),
      None,
    )],
    meta_li: vec![MetaEvent::Truncate {
      commit_ts: 400,
      phys_table_id: 2_048,
      pg_oid: 20_000,
      old_scope_id: Some(7),
      new_scope_id: Some(8),
      cascade: false,
      restart_identity: false,
    }],
    resolved_ts: 400,
  });
  let slot = SlotState::new("slot_a", "pgoutput", 0);
  backend.seed_slot(&slot);
  let mut stream = PgReplStream::new(backend, config(), slot, stream_setup());
  let raw_li = collect_message(&runtime, &mut stream);
  let message_li = message_li(&raw_li);
  let insert_index = message_li
    .iter()
    .position(|message| matches!(message, PgOutputMsg::Insert { .. }))
    .expect("insert");
  let truncate_index = message_li
    .iter()
    .position(|message| matches!(message, PgOutputMsg::Truncate { .. }))
    .expect("truncate");
  assert!(insert_index < truncate_index);
}

#[test]
fn missing_old_value_fails_instead_of_inserting() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.insert_table(table_meta(None));
  backend.push_batch(ChangeBatch {
    event_li: vec![cdc_event(
      100,
      10,
      CdcOp::Update,
      row_key(2_048, None),
      row_value(&[(ColId::new(1), OwnedDatum::Int8(1))]),
      None,
    )],
    meta_li: Vec::new(),
    resolved_ts: 100,
  });
  let slot = SlotState::new("slot_a", "pgoutput", 0);
  backend.seed_slot(&slot);
  let mut stream = PgReplStream::new(backend, config(), slot, stream_setup());
  runtime.block_on(async {
    let abort = AbortSource::new().token();
    let mut result = Ok(None);
    for _ in 0..4 {
      result = stream.next_frame(&abort).await;
      if result.is_err() {
        break;
      }
    }
    assert!(result.is_err());
  });
}

#[test]
fn stream_buffer_bound_is_enforced() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.insert_table(table_meta(None));
  backend.push_batch(ChangeBatch {
    event_li: vec![cdc_event(
      100,
      10,
      CdcOp::Insert,
      row_key(2_048, None),
      row_value(&[(ColId::new(1), OwnedDatum::Int8(1))]),
      None,
    )],
    meta_li: Vec::new(),
    resolved_ts: 100,
  });
  let slot = SlotState::new("slot_a", "pgoutput", 0);
  let mut cfg = config();
  cfg.max_buffer_len = 8;
  backend.seed_slot(&slot);
  let mut stream = PgReplStream::new(backend, cfg, slot, stream_setup());
  runtime.block_on(async {
    let abort = AbortSource::new().token();
    let mut result = Ok(None);
    for _ in 0..4 {
      result = stream.next_frame(&abort).await;
      if result.is_err() {
        break;
      }
    }
    assert!(result.is_err());
  });
}
