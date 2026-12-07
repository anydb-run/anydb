use anydb_base::{DatabaseId, EngineKind, KeyspaceId, TenantId, Tso};
use anydb_valkey_queue::{
  QueueWake, Waiter, WakeInbox, chunk_key, decode_chunk, encode_chunk, queue_seq_key, watch_cfg,
};
use anydb_valkey_store::{SubTag, ValkeyKeyspace, sub_key};
use hio_sync::AbortSource;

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
    &(-1_i64).to_be_bytes(),
  );
  assert_eq!(key, keyspace.pack(&logical));
  assert_eq!(watch_cfg(Tso::ZERO).engine(), Some(EngineKind::Valkey));
  let seq = queue_seq_key(TenantId::new(1), DatabaseId::new(2), 9);
  assert_eq!(seq.seq_id(), 9);
}
