//! Integration tests for transactional mail path event staging helpers (`ZQ1_06`).

use core::{
  error::Error as CoreError,
  future::Future,
  hint::spin_loop,
  pin::pin,
  ptr,
  task::{Context, Poll, Waker},
};

use anydb_mail_core::{MailPlane, OutboxRecord};
use anydb_mail_server::{
  MailEventPayload, MailEventStage, Result as ServerResult, stage_mail_event_in_txn,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_proto::{EventEmitSpi, EventStageReq, EventTxnSink, ProtoErr, ProtoResult};
use anydb_spi_rel::RelRow;
use anydb_spi_tenant::TriggerCtx;
use anydb_spi_type::{EngineId, TenantId};

type TestResult<T = ()> = Result<T, Box<dyn CoreError>>;

fn block_on<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    spin_loop();
  }
}

struct BorrowCheckEmitter {
  expected_path: &'static str,
  expected_kind: &'static str,
  expected_payload: MailEventPayload,
}

impl EventEmitSpi for BorrowCheckEmitter {
  fn has_rules(&self, _tenant_id: TenantId, _engine_id: EngineId, _is_sys: bool) -> bool {
    true
  }

  fn stage_in_txn<S: EventTxnSink>(
    &self,
    _sink: &mut S,
    _ctx: &TriggerCtx,
    req: &EventStageReq<'_>,
  ) -> ProtoResult<usize> {
    assert!(ptr::eq(req.input.source_path, self.expected_path));
    assert!(ptr::eq(req.input.event_kind, self.expected_kind));
    let decoded = MailEventPayload::decode(req.input.payload)
      .map_err(|err| ProtoErr::EmitFailed(err.to_string().into()))?;
    assert_eq!(decoded, self.expected_payload);
    Ok(0)
  }
}

#[test]
fn stage_mail_event_borrows_path_and_kind_on_rule_miss() -> TestResult {
  static PATH: &str = "mail/example.com/info";
  static KIND: &str = "receive";
  let plane = MailPlane::new(MemKvStore::new(), MemObjStore::new())?;
  let tenant_id = TenantId::new(2).ok_or("invalid tenant id")?;
  let ctx = TriggerCtx::new(11);
  let payload = MailEventPayload {
    message_id: 7,
    outbox_id: 9,
    total_size_byte: 128,
    ..MailEventPayload::default()
  };
  let emitter = BorrowCheckEmitter {
    expected_path: PATH,
    expected_kind: KIND,
    expected_payload: payload.clone(),
  };
  let result: ServerResult<()> = block_on(Box::pin(async {
    plane
      .with_raw_txn(tenant_id, OutboxRecord::TABLE, |writer| {
        let stage = MailEventStage {
          tenant_id,
          path: PATH,
          kind: KIND,
          occurrence_id: 5,
          payload: &payload,
          ctx: &ctx,
          commit_ts: 1_000,
        };
        let staged = stage_mail_event_in_txn(&emitter, writer, &stage)?;
        assert_eq!(staged, 0);
        Ok(())
      })
      .await
  }));
  result?;
  Ok(())
}
