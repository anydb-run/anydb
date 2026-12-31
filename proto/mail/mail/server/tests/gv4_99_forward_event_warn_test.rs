//! GV4_99 regression test: forward confirmation event enqueue failure emits a warning log.

use core::{
  future::Future,
  hint::spin_loop,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::sync::Mutex;

use anydb_mail_core::MailPlane;
use anydb_mail_server::{
  FORWARD_CONFIRM_PATH, ForwardHttpReq, dispatch_forward_http, encode_forward_token_hex,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_proto::{EventEmitSpi, EventStageReq, EventTxnSink, ProtoErr, ProtoResult};
use anydb_spi_tenant::TriggerCtx;
use anydb_spi_type::{EngineId, TenantId};
use log::{Level, LevelFilter};

static LOG_MESSAGES: Mutex<Vec<String>> = Mutex::new(Vec::new());

struct CaptureLogger;

impl log::Log for CaptureLogger {
  fn enabled(&self, metadata: &log::Metadata<'_>) -> bool {
    metadata.level() <= Level::Warn
  }

  fn log(&self, record: &log::Record<'_>) {
    if self.enabled(record.metadata())
      && let Ok(mut guard) = LOG_MESSAGES.lock()
    {
      guard.push(record.args().to_string());
    }
  }

  fn flush(&self) {}
}

static CAPTURE_LOGGER: CaptureLogger = CaptureLogger;

struct FailingEmitter;

impl EventEmitSpi for FailingEmitter {
  fn has_rules(&self, _tenant_id: TenantId, _engine_id: EngineId, _is_sys: bool) -> bool {
    true
  }

  fn stage_in_txn<S: EventTxnSink>(
    &self,
    _sink: &mut S,
    _ctx: &TriggerCtx,
    _req: &EventStageReq<'_>,
  ) -> ProtoResult<usize> {
    Err(ProtoErr::EmitFailed("injected event sink failure".into()))
  }
}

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

#[test]
fn gv4_99_forward_event_enqueue_failure_logs_structured_warning() {
  let _ = log::set_logger(&CAPTURE_LOGGER);
  log::set_max_level(LevelFilter::Warn);
  if let Ok(mut guard) = LOG_MESSAGES.lock() {
    guard.clear();
  }

  block_on(async {
    let plane = MailPlane::new(MemKvStore::new(), MemObjStore::new()).expect("plane");
    let tid = TenantId::new(91).expect("tid");
    let now_ms = 1_700_001_000_000_u64;
    let (row, confirm_raw, _) = plane
      .add_forward_dest(tid, "warn.dest@remote.example", now_ms)
      .await
      .expect("forward dest");
    let confirm_hex = encode_forward_token_hex(&confirm_raw);
    let body = format!("t={confirm_hex}");

    let resp = dispatch_forward_http(
      &plane,
      &FailingEmitter,
      &ForwardHttpReq {
        method: "POST",
        path: FORWARD_CONFIRM_PATH,
        query: "",
        headers: &[("content-type", "application/x-www-form-urlencoded")],
        body: body.as_bytes(),
        peer_ip: None,
        trust_proxy_ip: false,
        now_ms: now_ms + 100,
      },
    )
    .await
    .expect("confirm response");

    assert_eq!(resp.status, 200);
    let messages = LOG_MESSAGES.lock().expect("log lock");
    assert!(
      messages.iter().any(|msg| {
        msg.contains("forward_dest_verified")
          && msg.contains(&format!("tenant_id={}", tid.get()))
          && msg.contains(&format!("dest_id={}", row.dest_id))
          && msg.contains("injected event sink failure")
      }),
      "missing structured warning log: {messages:?}"
    );
  });
}
