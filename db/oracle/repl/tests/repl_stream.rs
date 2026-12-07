use core::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_base::{EngineKind, TimeoutBudget, Tso};
use anydb_catalog::repl_snapshot_key;
use anydb_engine_spi::{
  CdcOrigin, ChangeOp, LogicalBatch, LogicalMutation, ReplSinkSpi, ReplSourceSpi,
};
use anydb_oracle_proto::{TNS_DATA, TNS_HEADER_LEN, TnsHeader, split_packet};
use anydb_oracle_repl::{
  OracleReplSink, OracleReplSource, OracleScn, checkpoint_key, pipeline_cfg, replay_prefix,
  source_tag,
};
use anydb_store::row_prefix;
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
    engine: EngineKind::Oracle,
    resolved_ts: Tso::new(21),
    mutation_li,
  }
}

#[test]
fn source_advances_the_scn_checkpoint() {
  let source = AbortSource::new();
  let abort = source.token();
  let mut applier = OracleReplSource::default();
  let result = block_on(applier.apply_batch(&batch(&[]), &abort)).expect("apply");
  assert_eq!(result, OracleScn::new(21));
  assert_eq!(applier.checkpoint(), OracleScn::new(21));
  assert_eq!(applier.txn_source_tag(), source_tag());
  assert_eq!(source_tag().get(), 3);
}

#[test]
fn sink_encodes_mutation_keys_as_one_tns_packet() {
  let source = AbortSource::new();
  let abort = source.token();
  let mutation_li = [LogicalMutation {
    op: ChangeOp::Put,
    key: b"HR.EMP",
    value: Some(b"value"),
    old_value: None,
    start_ts: Tso::new(1),
    commit_ts: Tso::new(2),
    origin: CdcOrigin::Local,
  }];
  let mut sink = OracleReplSink::default();
  let frame = block_on(sink.encode_batch(&batch(&mutation_li), TimeoutBudget::empty(), &abort))
    .expect("encode")
    .expect("non-empty batch");
  assert_eq!(frame.mutation_cnt, 1);
  let (header, body) = split_packet(&frame.wire).expect("complete packet");
  assert_eq!(header, TnsHeader::new(TNS_DATA, 16));
  assert_eq!(usize::from(header.total_len), frame.wire.len());
  assert_eq!(header.payload_len(), body.len());
  assert_eq!(frame.wire.len(), TNS_HEADER_LEN + body.len());
  assert_eq!(&body[..2], &6_u16.to_be_bytes());
  assert_eq!(&body[2..], b"HR.EMP");
}

#[test]
fn empty_batch_emits_no_frame_and_ack_advances() {
  let source = AbortSource::new();
  let abort = source.token();
  let mut sink = OracleReplSink::default();
  assert!(
    block_on(sink.encode_batch(&batch(&[]), TimeoutBudget::empty(), &abort))
      .expect("encode")
      .is_none()
  );
  block_on(sink.ack_watermark(Tso::new(9), TimeoutBudget::empty(), &abort)).expect("ack");
  assert_eq!(sink.ack(), Tso::new(9));
}

#[test]
fn checkpoint_and_replay_keys_are_oracle_scoped() {
  assert_eq!(
    checkpoint_key(1, 2, OracleScn::new(3)),
    repl_snapshot_key(1, 2, 3)
  );
  assert_eq!(replay_prefix(7), row_prefix(7, None));
  assert_eq!(pipeline_cfg(Tso::ZERO).engine(), Some(EngineKind::Oracle));
  assert_eq!(OracleScn::from_tso(Tso::new(5)).get(), 5);
}
