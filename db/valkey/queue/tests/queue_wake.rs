use core::cell::Cell;

use anydb_base::{DatabaseId, EngineKind, KeyspaceId, TenantId, Tso};
use anydb_cdc::{WatchEvent, WatchKind, WatchPayload};
use anydb_frame::Frame;
use anydb_valkey_queue::{
  KeyWakeInbox, QueueWake, Waiter, WakeInbox, blocking_watch_kind, chunk_key, decode_chunk,
  decode_i64, encode_chunk, encode_i64, queue_seq_key, stream_watch_kind, watch_cfg,
};
use anydb_valkey_store::{SubTag, ValkeyKeyspace, sub_key};
use hio::IoResult;
use hio_sync::AbortSource;

thread_local! {
  static REMOTE_WAKE_CNT: Cell<u32> = const { Cell::new(0) };
}

fn remote_wake() -> IoResult<()> {
  REMOTE_WAKE_CNT.with(|cnt| cnt.set(cnt.get().saturating_add(1)));
  Ok(())
}

fn watch_event(key: &[u8]) -> WatchEvent {
  WatchEvent {
    payload: WatchPayload::Key(key.to_vec()),
    resolved_ts: Tso::ZERO,
    kind: WatchKind::BlockingList,
  }
}

#[test]
fn chunk_round_trips_multiple_rows() {
  let item_li = vec![b"a".to_vec(), Vec::new(), b"longer row".to_vec()];
  let raw = encode_chunk(&item_li).unwrap();
  assert_eq!(decode_chunk(&raw).unwrap(), item_li);
}

#[test]
fn corrupt_chunk_is_rejected() {
  assert!(decode_chunk(b"not-a-frame").is_err());
}

#[test]
fn oversized_declared_count_is_rejected_before_allocating() {
  let body = 1_000_u32.to_be_bytes();
  let raw = Frame::pack_adaptive(&body).unwrap();
  assert!(decode_chunk(&raw).is_err());
}

#[test]
fn signed_sequence_encoding_is_order_preserving() {
  let value_li = [i64::MIN, -1_000, -1, 0, 1, 1_000, i64::MAX];
  let mut prev = encode_i64(value_li[0]);
  for value in &value_li[1..] {
    let raw = encode_i64(*value);
    assert!(prev < raw);
    prev = raw;
  }
  for value in value_li {
    assert_eq!(decode_i64(&encode_i64(value)), Some(value));
  }
}

#[test]
fn waiter_notifies_exactly_once() {
  let mut waiter = Waiter::new();
  assert!(waiter.is_pending());
  assert!(waiter.notify());
  assert!(!waiter.notify());
  assert!(!waiter.is_pending());
}

#[test]
fn wake_inbox_drains_until_abort() {
  let inbox = WakeInbox::new();
  inbox.push(QueueWake {
    key_hash: [1; 8],
    waiter: Waiter::new(),
  });
  inbox.push(QueueWake {
    key_hash: [2; 8],
    waiter: Waiter::new(),
  });
  let source = AbortSource::new();
  let abort = source.token();
  assert_eq!(inbox.drain(8, &abort), 2);
  assert!(!inbox.has_pending());
  inbox.push(QueueWake {
    key_hash: [3; 8],
    waiter: Waiter::new(),
  });
  source.abort();
  assert_eq!(inbox.drain(8, &abort), 0);
}

#[test]
fn keys_and_watch_cfg_target_valkey() {
  let keyspace = ValkeyKeyspace::new(KeyspaceId::new(5).unwrap(), "valkey");
  let key = chunk_key(&keyspace, TenantId::new(1), DatabaseId::new(2), 3, -1);
  let logical = sub_key(
    TenantId::new(1),
    DatabaseId::new(2),
    3,
    SubTag::Data,
    &encode_i64(-1),
  );
  assert_eq!(key, keyspace.pack(&logical));
  assert_eq!(watch_cfg(Tso::ZERO).engine(), Some(EngineKind::Valkey));
  assert_eq!(blocking_watch_kind(), WatchKind::BlockingList);
  assert_eq!(stream_watch_kind(), WatchKind::StreamRead);
  let seq = queue_seq_key(TenantId::new(1), DatabaseId::new(2), 9);
  assert_eq!(seq.seq_id(), 9);
}

#[test]
fn remote_sleep_gate_wakes_a_parked_inbox() {
  REMOTE_WAKE_CNT.with(|cnt| cnt.set(0));
  let inbox = KeyWakeInbox::new().with_remote(remote_wake);
  assert!(inbox.prepare_sleep(|| false));
  inbox.handle().wake(b"q", 1);
  assert_eq!(REMOTE_WAKE_CNT.with(Cell::get), 1);
  inbox.finish_sleep();
  assert!(inbox.has_pending());
  assert!(!inbox.prepare_sleep(|| true));
}

#[test]
fn watch_event_routes_only_blocking_list_keys() {
  let inbox = KeyWakeInbox::new();
  assert!(inbox.apply_watch_event(&watch_event(b"q")));
  assert!(inbox.has_pending());
  let other = WatchEvent {
    kind: WatchKind::Generic,
    ..watch_event(b"q")
  };
  assert!(!inbox.apply_watch_event(&other));
  let stream = WatchEvent {
    kind: WatchKind::StreamRead,
    ..watch_event(b"s")
  };
  assert!(inbox.apply_watch_event(&stream));
}
