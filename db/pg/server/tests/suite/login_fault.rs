//! Transient control-plane errors during login and lease admission map to standard SQLSTATEs.

use core::cell::RefCell;

use anydb_pg_proto::AuthLookup;
use anydb_pg_server::{Incoming, Server};
use anydb_spi_tenant::{
  AuthSession, CapMask, ConnLease, EngineAuthSpi, EngineLoginReq, TenantErr, TenantGate,
  TenantResult,
};
use anydb_spi_type::{DeadlineMs, ResourceId, TenantId};
use hio_sync::{AbortSource, AbortToken};
use support::{
  PASSWORD, USER,
  auth::MockAuth,
  client::Client,
  harness::{bind, cfg},
  hook::NoHook,
  repl::{MockOpen, MockRepl},
  session::MockSession,
};

use crate::support;

struct FaultAuth {
  inner: MockAuth,
  resolve_err: RefCell<Option<TenantErr>>,
  lease_err: RefCell<Option<TenantErr>>,
}

impl FaultAuth {
  fn new(resolve_err: Option<TenantErr>, lease_err: Option<TenantErr>) -> Self {
    Self {
      inner: MockAuth::new(),
      resolve_err: RefCell::new(resolve_err),
      lease_err: RefCell::new(lease_err),
    }
  }
}

impl EngineAuthSpi for FaultAuth {
  type Lookup = AuthLookup;

  fn check_gate(&self, tenant_id: TenantId) -> TenantGate {
    self.inner.check_gate(tenant_id)
  }

  async fn authorize(
    &self,
    session: &AuthSession,
    resource_id: ResourceId,
    cap: CapMask,
    deadline: Option<DeadlineMs>,
    abort: &AbortToken,
  ) -> TenantResult<bool> {
    self
      .inner
      .authorize(session, resource_id, cap, deadline, abort)
      .await
  }

  async fn resolve_auth(
    &self,
    req: &EngineLoginReq<'_>,
    deadline: Option<DeadlineMs>,
    abort: &AbortToken,
  ) -> TenantResult<Self::Lookup> {
    if let Some(err) = self.resolve_err.borrow_mut().take() {
      return Err(err);
    }
    self.inner.resolve_auth(req, deadline, abort).await
  }

  async fn acquire_conn_lease(
    &self,
    lookup: &Self::Lookup,
    deadline: Option<DeadlineMs>,
    abort: &AbortToken,
  ) -> TenantResult<ConnLease> {
    if let Some(err) = self.lease_err.borrow_mut().take() {
      return Err(err);
    }
    self.inner.acquire_conn_lease(lookup, deadline, abort).await
  }

  async fn release_conn_lease(&self, lease: ConnLease) -> TenantResult<()> {
    self.inner.release_conn_lease(lease).await
  }
}

async fn run_login_error_case(
  resolve_err: Option<TenantErr>,
  lease_err: Option<TenantErr>,
  expected_sqlstate: &str,
  expected_substr: &str,
) -> String {
  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let mut server = Server::<MockSession, MockRepl, FaultAuth, NoHook>::new(
    config,
    FaultAuth::new(resolve_err, lease_err),
    None,
    NoHook,
  )
  .expect("server");
  let server = async move {
    let Incoming::Conn(conn) = listener.accept().await.expect("accept") else {
      panic!("expected startup connection");
    };
    let mut open = MockOpen;
    let abort = AbortSource::new();
    server
      .serve_conn(*conn, None, &abort.token(), &mut open)
      .await
      .expect("serve connection");
  };
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    let err = client
      .login(USER, PASSWORD, 0x0003_0000)
      .await
      .expect_err("expected login rejection");
    let msg = err.to_string();
    assert!(
      msg.contains(expected_sqlstate),
      "expected SQLSTATE {expected_sqlstate}, got: {msg}"
    );
    assert!(
      msg.contains(expected_substr),
      "expected message containing {expected_substr:?}, got: {msg}"
    );
    assert!(
      !msg.contains("XX000") && !msg.contains("resource already exists"),
      "unexpected XX000 / conflict masking: {msg}"
    );
    msg
  };
  let (_, msg) = hio::join(server, client).await;
  msg
}

#[hio::test]
async fn transient_unavailable_and_timeout_do_not_leak_xx000_during_login() {
  let resolve_unavail = run_login_error_case(
    Some(TenantErr::Unavailable(Box::from("key locked"))),
    None,
    "08006",
    "temporarily unavailable",
  )
  .await;
  assert!(resolve_unavail.contains("08006"));

  let lease_unavail = run_login_error_case(
    None,
    Some(TenantErr::Unavailable(Box::from("lock contention"))),
    "08006",
    "temporarily unavailable",
  )
  .await;
  assert!(lease_unavail.contains("08006"));

  let timed_out = run_login_error_case(None, Some(TenantErr::Timeout), "28000", "timed out").await;
  assert!(timed_out.contains("28000"));

  let gate_blocked = run_login_error_case(
    None,
    Some(TenantErr::GateBlocked),
    "28000",
    "authentication failed",
  )
  .await;
  assert!(gate_blocked.contains("28000"));
}
