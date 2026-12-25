//! P0/P1 regression suite for RV38_01, RV38_02, RV38_03 and RV38_04.

use core::{
  cell::Cell,
  future::Future,
  hint::spin_loop,
  net::{Ipv4Addr, Ipv6Addr},
  result::Result as StdResult,
  task::{Context, Poll, Waker},
};
use std::{
  net::{IpAddr, SocketAddr},
  rc::Rc,
};

use anydb_mail_core::{
  ACTION_FORWARD, CreateAccountReq, DkimKeyring, MailDomainRecord, MailPlane, OUTBOX_FAILED,
  OutboxRecord, RouteRuleReq, SUPPRESS_COMPLAINT,
};
use anydb_mail_server::{
  AuthDnsErr, AuthDnsSpi, DnsAuthVerifier, Error, InboundAuthInput, InboundAuthSpi, InboundTxReq,
  MAX_DKIM_KEY_QUERIES, MailEventPayload, MailServer, MailServerConfig, OutboxFailNotice,
  RouteOutcome, SubmitTxReq,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, PutCond, RangeSpec,
};
use anydb_spi_proto::{EventEmitSpi, EventStageReq, EventTxnSink, ProtoResult};
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_tenant::TriggerCtx;
use anydb_spi_type::{DatabaseId, EngineId, Epoch, SchemaId, TenantId};
use hio_smtp::{EnvelopeVerdict, SmtpDeliverSpi};
use mail_auth_core::{
  ArcSealer, AuthResEntry, AuthResMethod, AuthResStatus, DkimCanon, DkimKey, DkimSigner,
  DmarcPolicyAction, ed25519_from_seed,
};

mod support;
use support::TestNoopEmitter;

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

fn peer_v6() -> SocketAddr {
  SocketAddr::new(
    IpAddr::V6(Ipv6Addr::new(0x2001, 0x0db8, 0, 0, 0, 0, 0, 0x42)),
    2525,
  )
}

#[derive(Clone, Default)]
struct CountingObjStore {
  inner: MemObjStore,
  puts: Rc<Cell<usize>>,
  deletes: Rc<Cell<usize>>,
}

impl ObjStore for CountingObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.puts.set(self.puts.get() + 1);
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.deletes.set(self.deletes.get() + 1);
    self.inner.delete(key).await
  }

  async fn delete_if_version(&self, key: &ObjKey, expected_version: u64) -> ObjResult<bool> {
    self.deletes.set(self.deletes.get() + 1);
    self.inner.delete_if_version(key, expected_version).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

#[derive(Clone)]
struct CountingDns {
  txt: Vec<(String, String)>,
  temp_err_names: Vec<String>,
  txt_queries: Rc<Cell<usize>>,
}

impl CountingDns {
  fn new(txt: Vec<(String, String)>, temp_err_names: Vec<String>) -> Self {
    Self {
      txt,
      temp_err_names,
      txt_queries: Rc::new(Cell::new(0)),
    }
  }
}

impl AuthDnsSpi for CountingDns {
  async fn lookup_txt(&self, name: &str) -> StdResult<Vec<String>, AuthDnsErr> {
    self.txt_queries.set(self.txt_queries.get() + 1);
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

async fn setup_tenant(
  plane: &MailPlane<MemKvStore, MemObjStore>,
  tid: TenantId,
  dom_name: &str,
) -> (u64, u64) {
  let _ = plane
    .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
    .await;
  let (domain, _) = plane
    .create_domain(tid, dom_name, 1, 1, 1)
    .await
    .expect("domain");
  plane
    .verify_domain(tid, domain.domain_id, 2)
    .await
    .expect("verify");
  let acct = plane
    .create_account(&CreateAccountReq {
      tenant_id: tid,
      domain_id: domain.domain_id,
      local_part: "alice",
      password: b"alice-pass",
      principal_id: Some(10),
      storage_quota_byte: 128 * 1024 * 1024,
      now_ms: 3,
    })
    .await
    .expect("alice");
  (domain.domain_id, acct.account_id)
}

#[path = "rv38_regression_suite/part1.rs"]
mod part1;
#[path = "rv38_regression_suite/part2.rs"]
mod part2;
