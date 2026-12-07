use core::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_base::{DatabaseId, EngineKind, KeyspaceId, TenantId, TimeoutBudget, Tso};
use anydb_engine_spi::{
  CdcOrigin, ChangeOp, LogicalBatch, LogicalMutation, ReplSinkSpi, ReplSourceSpi, ReplicaTag,
};
use anydb_valkey_proto::{RespDecoder, RespFrame, RespVersion};
use anydb_valkey_repl::{
  ReplPos, ValkeyReplSink, ValkeyReplSource, pipeline_cfg, replay_key, source_tag,
};
use anydb_valkey_store::{SubTag, ValkeyKeyspace, sub_key};
use hio_sync::AbortSource;

fn block_on<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(value) = fut.as_mut().poll(&mut cx) {
      return value;
    }
  }
}

fn batch<'a>(mutation_li: &'a [LogicalMutation<'a>]) -> LogicalBatch<'a> {
  LogicalBatch {
    engine: EngineKind::Valkey,
    resolved_ts: Tso::new(9),
    mutation_li,
  }
}

#[test]
fn source_advances_checkpoint_from_resolved_ts() {
  let source = AbortSource::new();
  let abort = source.token();
  let mut applier = ValkeyReplSource::default();
  let result = block_on(applier.apply_batch(&batch(&[]), &abort)).unwrap();
  assert_eq!(result.offset, 9);
  assert_eq!(applier.checkpoint().offset, 9);
  assert_eq!(applier.txn_source_tag(), source_tag());
}

#[test]
fn sink_encodes_mutation_keys_as_resp_array() {
  let source = AbortSource::new();
  let abort = source.token();
  let mutation_li = [LogicalMutation {
    op: ChangeOp::Put,
    key: b"user:1",
    value: Some(b"value"),
    old_value: None,
    start_ts: Tso::new(1),
    commit_ts: Tso::new(2),
    origin: CdcOrigin::Local,
  }];
  let mut sink = ValkeyReplSink::new(RespVersion::Resp2);
  let frame = block_on(sink.encode_batch(&batch(&mutation_li), TimeoutBudget::empty(), &abort))
    .unwrap()
    .unwrap();
  assert_eq!(frame.mutation_cnt, 1);
  let mut decoder = RespDecoder::new(&frame.bytes);
  let decoded = decoder.next_frame().unwrap().unwrap();
  assert_eq!(
    decoded,
    RespFrame::Array(Some(vec![RespFrame::Bulk(Some(b"user:1"))]))
  );
}

#[test]
fn empty_batch_emits_no_frame() {
  let source = AbortSource::new();
  let abort = source.token();
  let mut sink = ValkeyReplSink::default();
  assert!(
    block_on(sink.encode_batch(&batch(&[]), TimeoutBudget::empty(), &abort,))
      .unwrap()
      .is_none()
  );
}

fn tagged_mutation<'a>(key: &'a [u8], tag: ReplicaTag) -> LogicalMutation<'a> {
  LogicalMutation {
    op: ChangeOp::Put,
    key,
    value: Some(b"value"),
    old_value: None,
    start_ts: Tso::new(1),
    commit_ts: Tso::new(2),
    origin: CdcOrigin::Replica(tag),
  }
}

#[test]
fn source_rejects_an_untagged_local_batch() {
  let source = AbortSource::new();
  let mutation_li = [LogicalMutation {
    origin: CdcOrigin::Local,
    ..tagged_mutation(b"user:1", source_tag())
  }];
  let mut applier = ValkeyReplSource::default();
  assert!(
    block_on(applier.apply_batch(&batch(&mutation_li), &source.token())).is_err(),
    "an inbound batch without the replica tag must not be applied"
  );
}

#[test]
fn source_rejects_a_foreign_replica_tag_and_accepts_its_own() {
  let source = AbortSource::new();
  let foreign = ReplicaTag::new(source_tag().get() % 15 + 1).unwrap();
  let mutation_li = [tagged_mutation(b"user:1", foreign)];
  let mut applier = ValkeyReplSource::default();
  assert!(block_on(applier.apply_batch(&batch(&mutation_li), &source.token())).is_err());

  let mutation_li = [tagged_mutation(b"user:1", source_tag())];
  let checkpoint = block_on(applier.apply_batch(&batch(&mutation_li), &source.token())).unwrap();
  assert_eq!(checkpoint.offset, 9);
}

#[test]
fn sink_drops_replica_origin_mutations() {
  let source = AbortSource::new();
  let abort = source.token();
  let mutation_li = [
    LogicalMutation {
      op: ChangeOp::Put,
      key: b"local:1",
      value: Some(b"v"),
      old_value: None,
      start_ts: Tso::new(1),
      commit_ts: Tso::new(2),
      origin: CdcOrigin::Local,
    },
    tagged_mutation(b"replica:1", source_tag()),
  ];
  let mut sink = ValkeyReplSink::new(RespVersion::Resp2);
  let frame = block_on(sink.encode_batch(&batch(&mutation_li), TimeoutBudget::empty(), &abort))
    .unwrap()
    .unwrap();
  assert_eq!(frame.mutation_cnt, 1);
  let mut decoder = RespDecoder::new(&frame.bytes);
  let decoded = decoder.next_frame().unwrap().unwrap();
  assert_eq!(
    decoded,
    RespFrame::Array(Some(vec![RespFrame::Bulk(Some(b"local:1"))]))
  );

  let mutation_li = [tagged_mutation(b"replica:1", source_tag())];
  assert!(
    block_on(sink.encode_batch(&batch(&mutation_li), TimeoutBudget::empty(), &abort))
      .unwrap()
      .is_none()
  );
}

#[test]
fn replay_keys_and_cdc_config_are_valkey_scoped() {
  let keyspace = ValkeyKeyspace::new(KeyspaceId::new(6).unwrap(), "valkey");
  let pos = ReplPos::new([b'a'; 40], 12);
  let key = replay_key(&keyspace, TenantId::new(1), DatabaseId::new(2), pos);
  let mut payload = Vec::new();
  payload.extend_from_slice(&[b'a'; 40]);
  payload.extend_from_slice(&12_u64.to_be_bytes());
  let logical = sub_key(
    TenantId::new(1),
    DatabaseId::new(2),
    0,
    SubTag::Group,
    &payload,
  );
  assert_eq!(key, keyspace.pack(&logical));
  assert_eq!(pipeline_cfg(Tso::ZERO).engine(), Some(EngineKind::Valkey));
  assert!(ReplPos::parse(b"short", 0).is_err());
}
