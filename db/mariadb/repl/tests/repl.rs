use core::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_base::{EngineKind, KeyspaceSlot, TimeoutBudget, Tso};
use anydb_engine_spi::{
  CdcOrigin, LogicalBatch, LogicalMutation, MutationChange, ReplSinkSpi, ReplSourceSpi,
};
use anydb_mariadb_proto::BINLOG_MAGIC;
use anydb_mariadb_repl::{
  BinlogFrame, Error, Gtid, MariaDbReplSink, MariaDbReplSource, gtid_of, pipeline_cfg, source_tag,
};
use hio_sync::AbortSource;

/// Runs a future that never yields to an executor.
fn ready<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  match fut.as_mut().poll(&mut cx) {
    Poll::Ready(out) => out,
    Poll::Pending => panic!("future must complete without an executor"),
  }
}

#[test]
fn gtid_decodes_the_little_endian_event_body() {
  let mut body = [0u8; 12];
  body[..8].copy_from_slice(&42u64.to_le_bytes());
  body[8..].copy_from_slice(&7u32.to_le_bytes());
  assert_eq!(
    gtid_of(&body).ok(),
    Some(Gtid {
      domain: 7,
      server_id: 0,
      seq: 42,
    })
  );
  assert!(matches!(gtid_of(&body[..11]), Err(Error::ShortGtid)));
}

#[test]
fn source_applies_batches_and_keeps_the_checkpoint() {
  let mut source = MariaDbReplSource::new(Gtid {
    domain: 3,
    server_id: 9,
    seq: 1,
  });
  assert_eq!(source.txn_source_tag(), source_tag());
  let abort = AbortSource::new();
  let batch = LogicalBatch {
    engine: EngineKind::MariaDb,
    resolved_ts: Tso::new(99),
    mutation_li: &[],
  };
  let applied = ready(source.apply_batch(&batch, &abort.token()));
  assert_eq!(
    applied.ok(),
    Some(Gtid {
      domain: 3,
      server_id: 9,
      seq: 99,
    })
  );
  assert_eq!(
    source.checkpoint(),
    Gtid {
      domain: 3,
      server_id: 9,
      seq: 99,
    }
  );
}

#[test]
fn sink_emits_a_binlog_frame_for_a_non_empty_batch() {
  let mut sink = MariaDbReplSink::new();
  let mutation = LogicalMutation {
    key: b"k",
    change: MutationChange::Put(b"v"),
    old_value: None,
    start_ts: Tso::new(1),
    commit_ts: Tso::new(2),
    origin: CdcOrigin::Local,
  };
  let mutation_li = [mutation];
  let batch = LogicalBatch {
    engine: EngineKind::MariaDb,
    resolved_ts: Tso::new(2),
    mutation_li: &mutation_li,
  };
  let abort = AbortSource::new();
  let frame = ready(sink.encode_batch(&batch, TimeoutBudget::empty(), &abort.token()));
  assert_eq!(
    frame.ok(),
    Some(Some(BinlogFrame {
      magic: BINLOG_MAGIC,
      mutation_cnt: 1,
    }))
  );
  assert_eq!(sink.ack(), Tso::ZERO);
}

#[test]
fn cdc_pipeline_is_bound_to_the_mariadb_keyspace() {
  let cfg = pipeline_cfg(Tso::new(1));
  assert_eq!(cfg.slot, KeyspaceSlot::Engine(EngineKind::MariaDb));
}
