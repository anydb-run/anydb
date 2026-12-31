//! In-process Email Workers host policy tests over [`EmailBinding`] and
//! R03 `trigger_error` diagnostics.

use core::{
  cell::RefCell,
  error::Error,
  future::Future,
  hint::spin_loop,
  pin::Pin,
  task::{Context, Poll, Waker},
};

use anydb_mock_kv::MemKvStore;
use anydb_rel_sys::{TRIGGER_ERROR_SCHEMA, TriggerErrorRecord, TriggerErrorRecordKey};
use anydb_spi_rel::RelStaticTable;
use anydb_spi_tenant::{TriggerCtx, sys_table_id};
use anydb_spi_type::{DatabaseId, SchemaId, TenantId};
use anydb_spi_worker::{
  EmailBinding, EmailBindingSpec, EmailBlobRef, OutboundEmailReq, OutboundEmailRes, WorkerErr,
  WorkerResult,
};
use anydb_store::KvRelEngine;
use anydb_worker_host::EmailHostAdapter;
use ihash::HashMap;

fn block_on<F: Future>(mut fut: Pin<Box<F>>) -> F::Output {
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    spin_loop();
  }
}

type SentEntry = (Box<str>, OutboundEmailReq, TriggerCtx);

#[derive(Default)]
struct MockEmailInner {
  next_msg_id: u64,
  next_outbox_id: u64,
  gate_blocked: bool,
  raw_map: HashMap<(u64, u64), Vec<u8>>,
  sent_li: Vec<SentEntry>,
}

struct MockEmailBackend {
  state: RefCell<MockEmailInner>,
}

impl MockEmailBackend {
  fn new() -> Self {
    Self {
      state: RefCell::new(MockEmailInner::default()),
    }
  }

  fn insert_raw(&self, tenant_id: TenantId, message_id: u64, raw: Vec<u8>) {
    self
      .state
      .borrow_mut()
      .raw_map
      .insert((tenant_id.get(), message_id), raw);
  }

  fn set_gate_blocked(&self, blocked: bool) {
    self.state.borrow_mut().gate_blocked = blocked;
  }

  fn sent_count(&self) -> usize {
    self.state.borrow().sent_li.len()
  }
}

impl EmailBinding for MockEmailBackend {
  async fn send_email(
    &self,
    binding: &str,
    req: OutboundEmailReq,
    ctx: TriggerCtx,
  ) -> WorkerResult<OutboundEmailRes> {
    let mut state = self.state.borrow_mut();
    if state.gate_blocked {
      return Err(WorkerErr::EmailDenied(Box::from(
        "domain send gate blocked",
      )));
    }
    let accepted = u32::try_from(
      req
        .to
        .split(',')
        .map(str::trim)
        .filter(|addr| !addr.is_empty())
        .count(),
    )
    .unwrap_or(u32::MAX);
    state.next_msg_id = state.next_msg_id.saturating_add(1);
    state.next_outbox_id = state.next_outbox_id.saturating_add(1);
    let message_id = state.next_msg_id;
    let outbox_id = state.next_outbox_id;
    state.sent_li.push((Box::from(binding), req, ctx));
    Ok(OutboundEmailRes {
      message_id,
      outbox_id,
      accepted,
    })
  }

  async fn read_email_raw(
    &self,
    blob: &EmailBlobRef,
    offset: u64,
    len: usize,
  ) -> WorkerResult<Vec<u8>> {
    let state = self.state.borrow();
    let raw = state
      .raw_map
      .get(&(blob.tenant_id.get(), blob.message_id))
      .ok_or_else(|| WorkerErr::EmailDenied(Box::from("message not found")))?;
    let start = usize::try_from(offset).map_err(|_| WorkerErr::EmailDenied(Box::from("off")))?;
    let end = start
      .checked_add(len)
      .filter(|&end| end <= raw.len())
      .ok_or_else(|| WorkerErr::EmailDenied(Box::from("range outside raw message")))?;
    Ok(raw[start..end].to_vec())
  }

  async fn create_account(&self, _tenant_id: TenantId, _address: &str) -> WorkerResult<u64> {
    Ok(1)
  }
}

#[hio::test]
async fn email_binding_send_gate_allowlist_and_loop_depth() {
  let store = MemKvStore::new();
  let tenant_id = TenantId::new(2).expect("tenant");
  let binding_li = vec![EmailBindingSpec {
    binding: Box::from("SEND_EMAIL"),
    allow_domain_li: vec![Box::from("example.com")],
    max_send_per_call: 2,
  }];
  let backend = MockEmailBackend::new();
  let adapter =
    EmailHostAdapter::new(backend, store.clone(), tenant_id, binding_li).with_max_depth(3);
  let req = OutboundEmailReq {
    from: Box::from("worker@example.com"),
    to: Box::from("rcpt@remote.test"),
    subject: Box::from("hello"),
    body: b"body text".to_vec(),
    header_li: Vec::new(),
  };
  let res = adapter
    .send_email("SEND_EMAIL", req.clone(), TriggerCtx::new(9))
    .await
    .expect("send");
  assert_eq!(res.accepted, 1);
  let outbox = adapter
    .send_email("SEND_EMAIL", req.clone(), TriggerCtx::new(10))
    .await
    .expect("second send");
  assert_ne!(outbox.message_id, res.message_id);
  assert_eq!(adapter.sent_count("SEND_EMAIL"), 2);

  let too_many = adapter
    .send_email(
      "SEND_EMAIL",
      OutboundEmailReq {
        to: Box::from("a@r.test, b@r.test, c@r.test"),
        ..req.clone()
      },
      TriggerCtx::new(10),
    )
    .await;
  assert!(matches!(too_many, Err(WorkerErr::EmailDenied(_))));

  let denied = adapter
    .send_email(
      "SEND_EMAIL",
      OutboundEmailReq {
        from: Box::from("worker@evil.test"),
        ..req.clone()
      },
      TriggerCtx::new(11),
    )
    .await;
  assert!(matches!(denied, Err(WorkerErr::EmailDenied(_))));

  let unknown = adapter
    .send_email("MISSING", req.clone(), TriggerCtx::new(12))
    .await;
  assert!(matches!(unknown, Err(WorkerErr::EmailDenied(_))));

  let looped = adapter
    .send_email(
      "SEND_EMAIL",
      req,
      TriggerCtx {
        trace_id: 77,
        hop_depth: 3,
      },
    )
    .await;
  assert_eq!(looped, Err(WorkerErr::LoopDepthExceeded));

  let rel = KvRelEngine::new(store);
  rel.register_static_table(&TRIGGER_ERROR_SCHEMA);
  rel.register_table(TRIGGER_ERROR_SCHEMA.to_table_meta());
  let txn = rel
    .begin(
      tenant_id,
      DatabaseId::new(0),
      SchemaId::new(0),
      sys_table_id::TRIGGER_ERROR,
    )
    .await
    .expect("begin rel");
  let tagged_id = 77_u64 ^ 0x454d_4149_4c00_0000;
  let trigger_error = TriggerErrorRecord::get(
    &txn,
    &TriggerErrorRecordKey {
      tenant_id: tenant_id.get(),
      error_id: tagged_id,
    },
  )
  .await
  .expect("read error row")
  .expect("trigger_error row");
  assert_eq!(trigger_error.error_id, tagged_id);
  assert_eq!(trigger_error.tenant_id, tenant_id.get());
  assert_eq!(trigger_error.rule_id, 0);
  assert_eq!(trigger_error.code, 1001);
  assert_eq!(trigger_error.message, "LOOP_DEPTH_EXCEEDED");
  assert_eq!(trigger_error.event_id, 77);
  assert_eq!(trigger_error.hop_depth, 3);
  assert!(trigger_error.occurred_ms > 0);
}

#[test]
fn email_binding_blocks_disabled_domain_and_streams_raw_chunks() {
  block_on(Box::pin(async {
    let store = MemKvStore::new();
    let tenant_id = TenantId::new(2).expect("tenant");
    let raw =
      b"From: a@example.com\r\nTo: worker@example.com\r\nSubject: in\r\n\r\nhello world".to_vec();
    let backend = MockEmailBackend::new();
    backend.insert_raw(tenant_id, 55, raw.clone());
    let binding_li = vec![EmailBindingSpec {
      binding: Box::from("EMAIL"),
      allow_domain_li: vec![Box::from("example.com")],
      max_send_per_call: 1,
    }];
    let adapter = EmailHostAdapter::new(backend, store, tenant_id, binding_li);
    let blob = EmailBlobRef {
      tenant_id,
      account_id: 10,
      message_id: 55,
      object_key: Box::from("mail/2/10/55.eml"),
      len: raw.len() as u64,
    };
    let chunk = adapter.read_email_raw(&blob, 7, 5).await.expect("chunk");
    assert_eq!(chunk, b"@exam");
    let empty = adapter
      .read_email_raw(&blob, raw.len() as u64, 0)
      .await
      .expect("empty tail");
    assert!(empty.is_empty());
    let too_far = adapter.read_email_raw(&blob, 0, raw.len() + 1).await;
    assert!(matches!(too_far, Err(WorkerErr::EmailDenied(_))));
    let wrong_tenant = EmailBlobRef {
      tenant_id: TenantId::ROOT,
      ..blob.clone()
    };
    let cross_tenant = adapter.read_email_raw(&wrong_tenant, 0, 4).await;
    assert!(matches!(cross_tenant, Err(WorkerErr::EmailDenied(_))));

    let event = adapter
      .inbound_event(blob, "a@example.com", "worker@example.com")
      .expect("event");
    assert_eq!(event.raw_size_byte, raw.len() as u64);

    let backend_blocked = MockEmailBackend::new();
    backend_blocked.set_gate_blocked(true);
    let adapter_blocked = EmailHostAdapter::new(
      backend_blocked,
      MemKvStore::new(),
      tenant_id,
      vec![EmailBindingSpec {
        binding: Box::from("EMAIL"),
        allow_domain_li: vec![Box::from("example.com")],
        max_send_per_call: 1,
      }],
    );
    let blocked = adapter_blocked
      .send_email(
        "EMAIL",
        OutboundEmailReq {
          from: Box::from("worker@example.com"),
          to: Box::from("rcpt@remote.test"),
          subject: Box::from("blocked"),
          body: b"x".to_vec(),
          header_li: Vec::new(),
        },
        TriggerCtx::new(30),
      )
      .await;
    assert!(matches!(blocked, Err(WorkerErr::EmailDenied(_))));
    assert_eq!(MockEmailBackend::new().sent_count(), 0);
  }));
}

#[test]
fn email_binding_rejects_malformed_mailboxes_via_smtp_codec() -> Result<(), Box<dyn Error>> {
  block_on(Box::pin(async {
    let store = MemKvStore::new();
    let tenant_id = TenantId::new(2).ok_or("valid tenant")?;
    let backend = MockEmailBackend::new();
    let adapter = EmailHostAdapter::new(
      backend,
      store,
      tenant_id,
      vec![EmailBindingSpec {
        binding: Box::from("EMAIL"),
        allow_domain_li: vec![Box::from("example.com")],
        max_send_per_call: 2,
      }],
    );
    let normalized = adapter
      .send_email(
        "EMAIL",
        OutboundEmailReq {
          from: Box::from(" <Worker@EXAMPLE.COM.> "),
          to: Box::from("rcpt@remote.test"),
          subject: Box::from("ok"),
          body: b"hi".to_vec(),
          header_li: Vec::new(),
        },
        TriggerCtx::new(40),
      )
      .await?;
    assert_eq!(normalized.accepted, 1);

    for bad_addr in [
      "bad..dot@example.com",
      "worker@evil..example.com",
      "worker@[127.0.0.1]",
      "@example.com",
    ] {
      let send_res = adapter
        .send_email(
          "EMAIL",
          OutboundEmailReq {
            from: Box::from(bad_addr),
            to: Box::from("rcpt@remote.test"),
            subject: Box::from("bad"),
            body: b"x".to_vec(),
            header_li: Vec::new(),
          },
          TriggerCtx::new(41),
        )
        .await;
      assert!(
        matches!(send_res, Err(WorkerErr::EmailDenied(_))),
        "expected EmailDenied for {bad_addr}"
      );
      let acct_res = adapter.create_account(tenant_id, bad_addr).await;
      assert!(
        matches!(acct_res, Err(WorkerErr::EmailDenied(_))),
        "expected create_account EmailDenied for {bad_addr}"
      );
    }
    Ok(())
  }))
}

#[test]
fn email_loop_depth_error_requires_executor_wall_clock() {
  block_on(Box::pin(async {
    let store = MemKvStore::new();
    let tenant_id = TenantId::new(2).expect("tenant");
    let adapter = EmailHostAdapter::new(
      MockEmailBackend::new(),
      store.clone(),
      tenant_id,
      vec![EmailBindingSpec {
        binding: Box::from("SEND_EMAIL"),
        allow_domain_li: vec![Box::from("example.com")],
        max_send_per_call: 2,
      }],
    )
    .with_max_depth(1);

    let err = adapter
      .send_email(
        "SEND_EMAIL",
        OutboundEmailReq {
          from: Box::from("worker@example.com"),
          to: Box::from("rcpt@remote.test"),
          subject: Box::from("loop"),
          body: Vec::new(),
          header_li: Vec::new(),
        },
        TriggerCtx {
          trace_id: 88,
          hop_depth: 1,
        },
      )
      .await
      .expect_err("missing executor wall clock denied");
    assert!(matches!(err, WorkerErr::InvalidState(_)));

    let rel = KvRelEngine::new(store);
    rel.register_static_table(&TRIGGER_ERROR_SCHEMA);
    rel.register_table(TRIGGER_ERROR_SCHEMA.to_table_meta());
    let txn = rel
      .begin(
        tenant_id,
        DatabaseId::new(0),
        SchemaId::new(0),
        sys_table_id::TRIGGER_ERROR,
      )
      .await
      .expect("begin rel");
    let tagged_id = 88_u64 ^ 0x454d_4149_4c00_0000;
    let row = TriggerErrorRecord::get(
      &txn,
      &TriggerErrorRecordKey {
        tenant_id: tenant_id.get(),
        error_id: tagged_id,
      },
    )
    .await
    .expect("read error row");
    assert!(row.is_none());
  }));
}
