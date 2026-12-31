//! Batch 2 P0/P1 integration tests (`ML12`, `ML13`, `ML15`, `ML18`, `ML19`, `ML21`, `ML22`, `ML25`, `ML26`).

use core::{
  future::Future,
  hint::spin_loop,
  net::{Ipv4Addr, Ipv6Addr},
  pin::pin,
  result::Result as StdResult,
  task::{Context, Poll, Waker},
};
use std::{
  cell::RefCell,
  net::{IpAddr, SocketAddr},
  rc::Rc,
};

use anydb_mail_core::{
  ACTION_DISCARD, ACTION_FORWARD, ACTION_MAILBOX, ACTION_WORKER, CreateAccountReq, DkimKeyring,
  MAX_MAIL_HOP_DEPTH, MESSAGE_BOUNCED, MailPlane, OUTBOX_DELIVERED, OUTBOX_FAILED, OUTBOX_PENDING,
  ROUTE_CATCH_ALL, ROUTE_EXACT, ROUTE_PLUS_PREFIX, RouteRuleReq, SUPPRESS_COMPLAINT,
  SUPPRESS_HARD_BOUNCE, V6_RETIRED, forward_object_key, worker_object_key,
};
use anydb_mail_route::{
  AttemptOutcome, BounceClass, MailOutboxScheduler, SchedulerCfg, SourceOutcomeAction,
};
use anydb_mail_server::{
  ARC_STATUS_PASS, AUTH_MASK_ARC_PASS, AUTH_MASK_DKIM_PASS, AUTH_MASK_DMARC_PASS, AuthDnsErr,
  AuthDnsSpi, DnsAuthVerifier, Error, FLAG_DMARC_QUARANTINE, FOLDER_JUNK_QUARANTINE,
  INLINE_SPOOL_CAP_BYTE, InboundTxReq, MailEventPayload, MailServer, MailServerConfig,
  OutboxAttemptCompleteReq, OutboxFailNotice, OutboxSendResultsReq, RouteAction, RouteOutcome,
  SmtpBounceReportReq, SubmitTxReq,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{ListPageReq, ObjKey, ObjStore};
use anydb_spi_proto::{EventEmitSpi, EventStageReq, EventTxnSink, ProtoResult};
use anydb_spi_tenant::TriggerCtx;
use anydb_spi_type::{EngineId, TenantId};
use hio_conn::{DialContext, SourceIpPickerSpi};
use mail_auth_core::{
  ArcChainStatus, DkimCanon, DkimKey, DkimSigner, ed25519_from_seed, verify_arc,
};

mod support;
use support::TestNoopEmitter;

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

fn peer_v6() -> SocketAddr {
  SocketAddr::new(
    IpAddr::V6(Ipv6Addr::new(0x2001, 0x0db8, 0, 0, 0, 0, 0, 0x42)),
    2525,
  )
}

#[derive(Clone, Default)]
struct MockDns {
  txt: Vec<(String, String)>,
  temp_err_names: Vec<String>,
}

impl AuthDnsSpi for MockDns {
  async fn lookup_txt(&self, name: &str) -> StdResult<Vec<String>, AuthDnsErr> {
    let q = name.trim_end_matches('.').to_ascii_lowercase();
    if self
      .temp_err_names
      .iter()
      .any(|n| n.eq_ignore_ascii_case(&q))
    {
      return Err(AuthDnsErr::TempError);
    }
    let recs: Vec<String> = self
      .txt
      .iter()
      .filter(|(k, _)| k.to_ascii_lowercase() == q)
      .map(|(_, v)| v.clone())
      .collect();
    if recs.is_empty() {
      Err(AuthDnsErr::NotFound)
    } else {
      Ok(recs)
    }
  }

  async fn lookup_a(&self, _name: &str) -> StdResult<Vec<Ipv4Addr>, AuthDnsErr> {
    Err(AuthDnsErr::NotFound)
  }

  async fn lookup_aaaa(&self, _name: &str) -> StdResult<Vec<Ipv6Addr>, AuthDnsErr> {
    Err(AuthDnsErr::NotFound)
  }

  async fn lookup_mx(&self, _name: &str) -> StdResult<Vec<String>, AuthDnsErr> {
    Err(AuthDnsErr::NotFound)
  }
}

type EvEntry = (String, String, u64, u8, MailEventPayload);

#[derive(Clone, Default)]
struct EvLog(Rc<RefCell<Vec<EvEntry>>>);

impl EventEmitSpi for EvLog {
  fn has_rules(&self, _tenant_id: TenantId, _engine_id: EngineId, _is_sys: bool) -> bool {
    true
  }

  fn stage_in_txn<S: EventTxnSink>(
    &self,
    _sink: &mut S,
    ctx: &TriggerCtx,
    req: &EventStageReq<'_>,
  ) -> ProtoResult<usize> {
    let payload = MailEventPayload::decode(req.input.payload).expect("decode mail event payload");
    self.0.borrow_mut().push((
      req.input.source_path.to_owned(),
      req.input.event_kind.to_owned(),
      req.occurrence_id,
      ctx.hop_depth,
      payload,
    ));
    Ok(1)
  }
}

struct Harness {
  tenant_id: TenantId,
  domain_id: u64,
  account_id: u64,
  plane: MailPlane<MemKvStore, MemObjStore>,
}

async fn setup_domain_and_user() -> Harness {
  let kv = MemKvStore::new();
  let obj = MemObjStore::new();
  let plane = MailPlane::new(kv, obj)
    .expect("plane")
    .with_dkim_keyring(DkimKeyring::with_key(1, [0x77_u8; 32]));
  let tenant_id = TenantId::new(2).expect("tenant");
  let pool = plane
    .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
    .await
    .expect("pool");
  let (domain, _) = plane
    .create_domain(tenant_id, "example.com", 1, pool.pool_id, 1)
    .await
    .expect("domain");
  plane
    .verify_domain(tenant_id, domain.domain_id, 2)
    .await
    .expect("verify");
  let account = plane
    .create_account(&CreateAccountReq {
      tenant_id,
      domain_id: domain.domain_id,
      local_part: "alice",
      password: b"alice-pass",
      principal_id: Some(10),
      storage_quota_byte: 4 * 1024 * 1024,
      now_ms: 3,
    })
    .await
    .expect("account");
  Harness {
    tenant_id,
    domain_id: domain.domain_id,
    account_id: account.account_id,
    plane,
  }
}

#[path = "ml_deliver_suite/part1.rs"]
mod part1;
#[path = "ml_deliver_suite/part2.rs"]
mod part2;
#[path = "ml_deliver_suite/part3.rs"]
mod part3;
#[path = "ml_deliver_suite/part4.rs"]
mod part4;
#[path = "ml_deliver_suite/part5.rs"]
mod part5;
