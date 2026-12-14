//! Publisher test split: ordering and scope cases.

use anydb_base::{ColId, OwnedDatum, TenantId};
use anydb_kv::CdcOp;
use anydb_pg_proto::{OldTuple, PgOutputMsg, PgOutputVersion, TupleValue};
use anydb_pg_repl::{ChangeBatch, MetaEvent, PgReplStream, SlotState, StreamSetup, StreamingMode};
use hio::MockRuntime;

mod publisher_support;

use publisher_support::*;

#[test]
fn stream_keeps_the_negotiated_options() {
  let slot = SlotState::new("slot_a", "pgoutput", 0);
  let setup = StreamSetup {
    streaming: StreamingMode::On,
    two_phase: true,
    logical_message: true,
    ..stream_setup()
  };
  let stream = PgReplStream::new(MockBackend::new(), config(), slot, setup);
  assert!(stream.streaming());
  assert!(stream.two_phase());
  assert!(stream.logical_message());
}

#[test]
fn key_tuple_is_full_width_when_the_key_is_not_first() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.insert_table(table_meta_key_second());
  let value = row_value(&[
    (ColId::new(1), OwnedDatum::Text("payload".into())),
    (ColId::new(2), OwnedDatum::Int8(1)),
  ]);
  backend.push_batch(ChangeBatch {
    event_li: vec![cdc_event(
      100,
      10,
      CdcOp::Delete,
      row_key(2_048, None),
      Vec::new(),
      Some(value),
    )],
    meta_li: Vec::new(),
    resolved_ts: 100,
  });
  let slot = SlotState::new("slot_a", "pgoutput", 0);
  backend.seed_slot(&slot);
  let mut stream = PgReplStream::new(backend, config(), slot, stream_setup());
  let raw_li = collect_message(&runtime, &mut stream);
  let message_li = message_li(&raw_li);
  let Some(PgOutputMsg::Delete {
    old: OldTuple::Key(tuple),
    ..
  }) = message_li
    .iter()
    .find(|message| matches!(message, PgOutputMsg::Delete { .. }))
  else {
    panic!("expected delete");
  };
  assert_eq!(tuple.col_li.len(), 2);
  assert_eq!(tuple.col_li[0], TupleValue::Null);
  assert!(matches!(&tuple.col_li[1], TupleValue::Text(raw) if **raw == b"1"[..]));
}

#[test]
fn unresolved_batch_does_not_end_the_stream() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.insert_table(table_meta(None));
  let key = row_key(2_048, None);
  let payload = row_value(&[(ColId::new(1), OwnedDatum::Int8(1))]);
  backend.push_batch(ChangeBatch {
    event_li: vec![cdc_event(
      300,
      30,
      CdcOp::Insert,
      key.clone(),
      payload.clone(),
      None,
    )],
    meta_li: Vec::new(),
    resolved_ts: 100,
  });
  backend.push_batch(ChangeBatch {
    event_li: vec![cdc_event(200, 20, CdcOp::Insert, key, payload, None)],
    meta_li: Vec::new(),
    resolved_ts: 300,
  });
  let slot = SlotState::new("slot_a", "pgoutput", 0);
  backend.seed_slot(&slot);
  let mut stream = PgReplStream::new(backend, config(), slot, stream_setup());
  let raw_li = collect_message(&runtime, &mut stream);
  let message_li = message_li(&raw_li);
  let begin_li: Vec<u64> = message_li
    .iter()
    .filter_map(|message| match message {
      PgOutputMsg::Begin { final_lsn, .. } => Some(*final_lsn),
      _ => None,
    })
    .collect();
  assert_eq!(begin_li, vec![400, 600]);
}

#[test]
fn poll_position_follows_the_resolved_watermark_only() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.insert_table(table_meta(None));
  backend.push_batch(ChangeBatch {
    event_li: vec![cdc_event(
      300,
      30,
      CdcOp::Insert,
      row_key(2_048, None),
      row_value(&[(ColId::new(1), OwnedDatum::Int8(1))]),
      None,
    )],
    meta_li: Vec::new(),
    resolved_ts: 100,
  });
  let slot = SlotState::new("slot_a", "pgoutput", 0);
  backend.seed_slot(&slot);
  let mut stream = PgReplStream::new(backend.clone(), config(), slot, stream_setup());
  let raw_li = collect_message(&runtime, &mut stream);
  assert!(raw_li.is_empty());
  // The unresolved commit 300 must not move the next poll past 100.
  assert_eq!(backend.checkpoint_li(), vec![0, 100]);
}

#[test]
fn truncate_of_a_foreign_tenant_is_ignored() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  let mut foreign = table_meta(Some(8));
  foreign.tenant_id = TenantId::new(2);
  backend.insert_table(foreign);
  backend.push_batch(ChangeBatch {
    event_li: Vec::new(),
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
  assert!(message_li.iter().all(|message| !matches!(
    message,
    PgOutputMsg::Truncate { .. } | PgOutputMsg::Relation { .. } | PgOutputMsg::Type { .. }
  )));
}

#[test]
fn publisher_skips_foreign_scope_and_unpublished_table() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.insert_table(table_meta(Some(7)));
  backend.set_publication(Some(vec![1]));
  let own_key = row_key(2_048, Some(7));
  let foreign_key = row_key(2_048, Some(9));
  let payload = row_value(&[(ColId::new(1), OwnedDatum::Int8(1))]);
  backend.push_batch(ChangeBatch {
    event_li: vec![
      cdc_event(100, 10, CdcOp::Insert, own_key, payload.clone(), None),
      cdc_event(200, 20, CdcOp::Insert, foreign_key, payload, None),
    ],
    meta_li: Vec::new(),
    resolved_ts: 200,
  });
  let slot = SlotState::new("slot_a", "pgoutput", 0);
  let setup = StreamSetup {
    publication_oid_li: Some(vec![1]),
    ..stream_setup()
  };
  backend.seed_slot(&slot);
  let mut stream = PgReplStream::new(backend, config(), slot, setup);
  let raw_li = collect_message(&runtime, &mut stream);
  let message_li = message_li(&raw_li);
  assert!(
    message_li
      .iter()
      .all(|message| !matches!(message, PgOutputMsg::Insert { .. }))
  );
}

#[test]
fn unchanged_identity_key_omits_the_old_tuple() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.insert_table(table_meta(None));
  let key = row_key(2_048, None);
  let insert_row = row_value(&[
    (ColId::new(1), OwnedDatum::Int8(1)),
    (ColId::new(2), OwnedDatum::Uint128(5_u128.into())),
  ]);
  let update_row = row_value(&[
    (ColId::new(1), OwnedDatum::Int8(1)),
    (ColId::new(2), OwnedDatum::Uint128(9_u128.into())),
  ]);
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
      cdc_event(200, 20, CdcOp::Update, key, update_row, Some(insert_row)),
    ],
    meta_li: Vec::new(),
    resolved_ts: 200,
  });
  let slot = SlotState::new("slot_a", "pgoutput", 0);
  backend.seed_slot(&slot);
  let mut stream = PgReplStream::new(backend, config(), slot, stream_setup());
  let raw_li = collect_message(&runtime, &mut stream);
  let message_li = message_li(&raw_li);
  let update = message_li
    .iter()
    .find(|message| matches!(message, PgOutputMsg::Update { .. }))
    .expect("update");
  let PgOutputMsg::Update { old, .. } = update else {
    unreachable!("matched update");
  };
  assert!(
    old.is_none(),
    "an update that keeps the replica-identity key omits the old tuple"
  );
}

/// Parses streamed messages, whose `Relation`/`Insert`/`Type` bodies start with
/// the transaction id.
fn streaming_message_li(raw_li: &[Vec<u8>]) -> Vec<PgOutputMsg<'_>> {
  raw_li
    .iter()
    .map(|raw| PgOutputMsg::parse_in_stream(PgOutputVersion::V4, true, raw).expect("pgoutput"))
    .collect()
}

#[test]
fn large_transaction_streams_each_change_with_the_transaction_id() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.insert_table(table_meta(None));
  let key = row_key(2_048, None);
  let event_li = (0..64)
    .map(|index| {
      cdc_event(
        100,
        10,
        CdcOp::Insert,
        key.clone(),
        row_value(&[(ColId::new(1), OwnedDatum::Int8(index))]),
        None,
      )
    })
    .collect();
  backend.push_batch(ChangeBatch {
    event_li,
    meta_li: Vec::new(),
    resolved_ts: 100,
  });
  let slot = SlotState::new("slot_a", "pgoutput", 0);
  backend.seed_slot(&slot);
  let setup = StreamSetup {
    streaming: StreamingMode::On,
    ..stream_setup()
  };
  let mut stream = PgReplStream::new(backend, config(), slot, setup);
  let raw_li = collect_message(&runtime, &mut stream);
  let message_li = streaming_message_li(&raw_li);
  let xid = match &message_li[0] {
    PgOutputMsg::StreamStart { xid, .. } => *xid,
    other => panic!("first message must be StreamStart: {other:?}"),
  };
  assert!(
    message_li
      .iter()
      .all(|message| !matches!(message, PgOutputMsg::Begin { .. })),
    "a streamed transaction never sends Begin"
  );
  let insert_cnt = message_li
    .iter()
    .filter(|message| matches!(message, PgOutputMsg::Insert { .. }))
    .count();
  assert_eq!(insert_cnt, 64, "every insert is streamed");
  assert!(message_li.iter().all(|message| match message {
    PgOutputMsg::Insert { stream_xid, .. }
    | PgOutputMsg::Relation { stream_xid, .. }
    | PgOutputMsg::Type { stream_xid, .. } => *stream_xid == Some(xid),
    _ => true,
  }));
  assert!(
    message_li
      .iter()
      .any(|message| matches!(message, PgOutputMsg::StreamStop))
  );
  assert!(message_li.iter().any(|message| matches!(
    message,
    PgOutputMsg::StreamCommit { xid: commit_xid, .. } if *commit_xid == xid
  )));
  assert!(
    message_li
      .iter()
      .all(|message| !matches!(message, PgOutputMsg::Commit { .. })),
    "a streamed transaction never sends Commit"
  );
}

#[test]
fn streamed_update_with_unchanged_key_omits_the_old_tuple() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.insert_table(table_meta(None));
  let key = row_key(2_048, None);
  let insert_row = row_value(&[
    (ColId::new(1), OwnedDatum::Int8(1)),
    (ColId::new(2), OwnedDatum::Uint128(5_u128.into())),
  ]);
  let update_row = row_value(&[
    (ColId::new(1), OwnedDatum::Int8(1)),
    (ColId::new(2), OwnedDatum::Uint128(9_u128.into())),
  ]);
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
      cdc_event(200, 20, CdcOp::Update, key, update_row, Some(insert_row)),
    ],
    meta_li: Vec::new(),
    resolved_ts: 200,
  });
  let slot = SlotState::new("slot_a", "pgoutput", 0);
  backend.seed_slot(&slot);
  let setup = StreamSetup {
    streaming: StreamingMode::On,
    ..stream_setup()
  };
  let mut stream = PgReplStream::new(backend, config(), slot, setup);
  let raw_li = collect_message(&runtime, &mut stream);
  let message_li = streaming_message_li(&raw_li);
  let update = message_li
    .iter()
    .find(|message| matches!(message, PgOutputMsg::Update { .. }))
    .expect("update");
  let PgOutputMsg::Update { old, .. } = update else {
    unreachable!("matched update");
  };
  assert!(old.is_none());
}
