//! In-process Email Workers host bridge tests.

use core::{
  future::Future,
  hint::spin_loop,
  task::{Context, Poll, Waker},
};

use anydb_mail_core::{InboundMessageInput, MailPlane, OUTBOX_PENDING, raw_object_key};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_kv::KvStore;
use anydb_spi_type::TenantId;
use anydb_spi_tenant::{TriggerCtx, sys_table_id};
use anydb_spi_worker::{EmailBindingSpec, EmailBlobRef, OutboundEmailReq, WorkerErr};
use anydb_worker_host::EmailHostAdapter;

fn trigger_error_key(tenant_id: TenantId, error_id: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(1 + 2 + 8 + 8 + 1 + 8);
  out.push(b's');
  out.extend_from_slice(&8_u16.to_be_bytes());
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
  out.extend_from_slice(&sys_table_id::TRIGGER_ERROR.get().to_be_bytes());
  out.push(b'r');
  out.extend_from_slice(&error_id.to_be_bytes());
  out
}

fn block_on<F: Future>(fut: F) -> F::Output {
  let mut fut = core::pin::pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    spin_loop();
  }
}

struct Setup {
  plane: MailPlane<MemKvStore, MemObjStore>,
  store: MemKvStore,
  obj: MemObjStore,
  tenant_id: TenantId,
  domain_id: u64,
  account_id: u64,
}

async fn setup() -> Setup {
  let store = MemKvStore::new();
  let obj = MemObjStore::new();
  let plane = MailPlane::new(store.clone(), obj.clone()).expect("plane");
  let tenant_id = TenantId::new(2).expect("tenant");
  let pool = plane
    .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
    .await
    .expect("pool");
  let (domain, _) = plane
    .create_domain(tenant_id, "example.com", 1, pool.pool_id, 2)
    .await
    .expect("domain");
  plane
    .verify_domain(tenant_id, domain.domain_id, 3)
    .await
    .expect("verify");
  let account = plane
    .create_account(&anydb_mail_core::CreateAccountReq {
      tenant_id,
      domain_id: domain.domain_id,
      local_part: "worker",
      password: b"secret",
      principal_id: None,
      storage_quota_byte: 64 * 1024 * 1024,
      now_ms: 4,
    })
    .await
    .expect("account");
  Setup {
    plane,
    store,
    obj,
    tenant_id,
    domain_id: domain.domain_id,
    account_id: account.account_id,
  }
}

#[test]
fn email_binding_send_gate_allowlist_and_loop_depth() {
  block_on(async {
    let setup = setup().await;
    let binding_li = vec![EmailBindingSpec {
      binding: Box::from("SEND_EMAIL"),
      allow_domain_li: vec![Box::from("example.com")],
      max_send_per_call: 2,
    }];
    let adapter =
      EmailHostAdapter::new(setup.plane, setup.obj.clone(), binding_li).with_max_depth(3);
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
    assert!(outbox.message_id != res.message_id);
    let inspect = MailPlane::new(setup.store.clone(), setup.obj.clone()).expect("inspect");
    let stored_outbox = inspect
      .get_outbox(setup.tenant_id, res.outbox_id)
      .await
      .expect("outbox read")
      .expect("outbox row");
    assert_eq!(stored_outbox.state, OUTBOX_PENDING);
    assert_eq!(stored_outbox.message_id, res.message_id);
    assert_eq!(stored_outbox.envelope_from, "worker@example.com");
    assert_eq!(
      stored_outbox.rcpt_to_li,
      vec!["rcpt@remote.test".to_owned()]
    );
    let stored_msg = inspect
      .get_message(setup.tenant_id, setup.account_id, res.message_id)
      .await
      .expect("message read")
      .expect("message row");
    assert_eq!(stored_msg.subject, "hello");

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
    let key = trigger_error_key(setup.tenant_id, 77);
    assert_eq!(key.len(), 28);
    assert_eq!(sys_table_id::TRIGGER_ERROR.get(), 8);
    let row = setup
      .store
      .get(&key, None, None)
      .await
      .expect("get error row")
      .expect("trigger_error row");
    let (&ver, payload) = row.split_first().expect("non-empty trigger_error value");
    assert_eq!(ver, 1);
    let trigger_error: TriggerErrorProbe = icode::decode(payload).expect("decode");
    assert_eq!(trigger_error.error_id, 77);
    assert_eq!(trigger_error.tenant_id, setup.tenant_id.get());
    assert_eq!(trigger_error.rule_id, 0);
    assert_eq!(trigger_error.error_code, 1001);
    assert_eq!(trigger_error.message, "LOOP_DEPTH_EXCEEDED");
    assert_eq!(trigger_error.trace_id, 77);
    assert_eq!(trigger_error.hop_depth, 3);
    assert!(trigger_error.created_ms > 0);
  });
}

#[test]
fn email_binding_blocks_disabled_domain_and_streams_raw_chunks() {
  block_on(async {
    let setup = setup().await;
    let raw =
      b"From: a@example.com\r\nTo: worker@example.com\r\nSubject: in\r\n\r\nhello world".to_vec();
    let to_li = vec!["worker@example.com".to_owned()];
    let message = setup
      .plane
      .store_inbound_message(
        setup.tenant_id,
        setup.account_id,
        &InboundMessageInput {
          bucket_resource_id: 1,
          envelope_from: "a@example.com",
          envelope_to_li: &to_li,
          rfc_message_id: "<m1@example.com>",
          subject: "in",
          snippet: "hello",
          auth_result_mask: 0,
          raw_eml: &raw,
          now_ms: 20,
        },
        &[],
      )
      .await
      .expect("inbound message");
    let binding_li = vec![EmailBindingSpec {
      binding: Box::from("EMAIL"),
      allow_domain_li: vec![Box::from("example.com")],
      max_send_per_call: 1,
    }];
    let adapter = EmailHostAdapter::new(setup.plane, setup.obj.clone(), binding_li);
    let blob = EmailBlobRef {
      tenant_id: setup.tenant_id,
      account_id: setup.account_id,
      message_id: message.message_id,
      object_key: Box::from(raw_object_key(
        setup.tenant_id.get(),
        setup.account_id,
        message.message_id,
      )),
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
    let event = adapter
      .inbound_event(blob, "a@example.com", "worker@example.com")
      .expect("event");
    assert_eq!(event.raw_size_byte, raw.len() as u64);

    let inspect = MailPlane::new(setup.store.clone(), setup.obj.clone()).expect("inspect");
    let mut check = inspect
      .get_domain_check(setup.tenant_id, setup.domain_id)
      .await
      .expect("check")
      .expect("check row");
    check.send_gate_ok = false;
    inspect
      .put_check(setup.tenant_id, &check)
      .await
      .expect("block gate");
    let blocked = adapter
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
  });
}

#[derive(icode::Decode)]
struct TriggerErrorProbe {
  error_id: u64,
  tenant_id: u64,
  rule_id: u64,
  trace_id: u64,
  hop_depth: u8,
  error_code: u16,
  message: String,
  created_ms: u64,
}
