//! Integration tests verifying static-dispatch SPI traits and multi-protocol login routing.

use core::{cell::RefCell, future::Future, mem::size_of, task::Context, time::Duration};

use anydb_base::{
  DatabaseId, EngineKind, Error, KeyspaceLayout, RoleId, RoleScope, TenantId, TimeoutBudget,
  TimeoutCeiling, Tso, UsageSlice,
};
use anydb_engine_spi::{
  CdcOrigin, ChangeOp, ConnLease, DehydratedOverlay, EngineAuthSpi, EngineLoginReq,
  EngineModuleSpi, IdleSessionSpi, InlineOutcome, LogicalBatch, LogicalMutation, MutationChange,
  ProtocolServerSpi, ReplSinkSpi, ReplSourceSpi, ReplicaTag, RunOutcome, SessionIdentity,
  UsageSinkSpi,
};
use hio_sync::{AbortSource, AbortToken};
use hipstr::LocalHipStr;

struct MockAuth;

impl EngineAuthSpi for MockAuth {
  type Lookup = TenantId;

  async fn resolve_auth(
    &self,
    req: &EngineLoginReq<'_>,
    _timeout: TimeoutBudget,
    _abort: &AbortToken,
  ) -> Result<Self::Lookup, Error> {
    let resolved = req.resolve();
    if resolved.tenant_name == Some("acme") {
      return Ok(TenantId::new(42));
    }
    Err(Error::Auth)
  }

  async fn acquire_conn_lease(
    &self,
    lookup: &Self::Lookup,
    _timeout: TimeoutBudget,
    _abort: &AbortToken,
  ) -> Result<ConnLease, Error> {
    Ok(ConnLease::new(
      EngineKind::Valkey,
      *lookup,
      DatabaseId::new(0),
      RoleId::new(1),
    ))
  }

  async fn release_conn_lease(&self, _lease: ConnLease) -> Result<(), Error> {
    Ok(())
  }
}

struct MockIdle {
  restored: bool,
}

impl IdleSessionSpi for MockIdle {
  fn idle_timeout_ms(&self) -> u64 {
    60_000
  }

  fn dehydrate_overlay(&mut self) -> Option<DehydratedOverlay> {
    Some(DehydratedOverlay {
      payload: vec![1, 2, 3].into_boxed_slice(),
    })
  }

  fn rehydrate_overlay(&mut self, payload: &[u8]) -> Result<(), Error> {
    assert_eq!(payload, [1, 2, 3]);
    self.restored = true;
    Ok(())
  }
}

struct MockRepl {
  last_ts: Tso,
}

impl ReplSourceSpi for MockRepl {
  const ENGINE: EngineKind = EngineKind::Valkey;
  type Batch<'a> = LogicalBatch<'a>;
  type Checkpoint = Tso;

  fn txn_source_tag(&self) -> ReplicaTag {
    ReplicaTag::new(3).expect("valid replica tag")
  }

  async fn apply_batch<'b>(
    &mut self,
    batch: &'b Self::Batch<'b>,
    _abort: &'b AbortToken,
  ) -> Result<Tso, Error> {
    self.last_ts = batch.resolved_ts;
    Ok(self.last_ts)
  }

  fn checkpoint(&self) -> Tso {
    self.last_ts
  }
}

impl ReplSinkSpi for MockRepl {
  const ENGINE: EngineKind = EngineKind::Valkey;
  type Frame<'a> = usize;

  async fn encode_batch<'a, 'b>(
    &'a mut self,
    batch: &'b LogicalBatch<'b>,
    _timeout: TimeoutBudget,
    _abort: &'b AbortToken,
  ) -> Result<Option<Self::Frame<'a>>, Error> {
    Ok(Some(batch.mutation_li.len()))
  }

  async fn ack_watermark(
    &mut self,
    confirmed_ts: Tso,
    _timeout: TimeoutBudget,
    _abort: &AbortToken,
  ) -> Result<(), Error> {
    self.last_ts = confirmed_ts;
    Ok(())
  }
}

struct MockValkeyModule;

impl EngineModuleSpi for MockValkeyModule {
  const KIND: EngineKind = EngineKind::Valkey;
  type Auth = MockAuth;
  type ReplSource = MockRepl;
  type ReplSink = MockRepl;
  type Server = MockServer;
}

/// Minimal protocol server proving the driver seam stays statically dispatched.
struct MockServer;

impl ProtocolServerSpi for MockServer {
  type Conn = ();
  type Idle = MockIdle;

  async fn handshake(
    &self,
    _raw: anydb_engine_spi::RawConn,
    _abort: AbortToken,
  ) -> Result<anydb_engine_spi::HandshakeOutcome<Self::Conn>, Error> {
    Err(Error::Protocol("not implemented"))
  }

  async fn run_active(
    &self,
    _conn: Self::Conn,
    _abort: AbortToken,
    _idle_park_delay: Duration,
  ) -> anydb_engine_spi::RunOutcome<Self::Idle> {
    RunOutcome::Closed
  }

  async fn resume(
    &self,
    _idle: anydb_engine_spi::ResumedConn<Self::Idle>,
    _abort: AbortToken,
  ) -> Result<Self::Conn, Error> {
    Err(Error::Protocol("not implemented"))
  }
}

struct MockUsageCollector {
  slice_li: RefCell<Vec<UsageSlice>>,
}

impl UsageSinkSpi for MockUsageCollector {
  fn record_slice(&self, slice: UsageSlice) -> bool {
    self.slice_li.borrow_mut().push(slice);
    true
  }

  async fn flush(&self) -> Result<(), Error> {
    Ok(())
  }
}

fn block_ready<F: Future>(fut: F) -> F::Output {
  use core::{
    pin::pin,
    task::{Poll, Waker},
  };
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let fut = pin!(fut);
  match fut.poll(&mut cx) {
    Poll::Ready(out) => out,
    Poll::Pending => panic!("mock future is always immediately ready"),
  }
}

fn login_req<'a>(role: &'a str, tenant_hint: &'a str, sni_host: &'a str) -> EngineLoginReq<'a> {
  EngineLoginReq {
    engine: EngineKind::Valkey,
    role_name: role,
    database_name: "0",
    tenant_hint: Some(tenant_hint),
    sni_host: Some(sni_host),
    is_tls: true,
    default_tenant: Some("default"),
  }
}

#[test]
fn login_routing_precedence_across_engine() {
  let req = EngineLoginReq {
    engine: EngineKind::MariaDb,
    role_name: "app@comp_tenant",
    database_name: "shop",
    tenant_hint: Some("hint_tenant"),
    sni_host: Some("sni_tenant.anydb.run"),
    is_tls: true,
    default_tenant: Some("default"),
  };
  let resolved = req.resolve();
  assert_eq!(resolved.role_name, "app");
  assert_eq!(resolved.tenant_name, Some("sni_tenant"));

  let no_sni = EngineLoginReq {
    is_tls: false,
    tenant_hint: None,
    ..req
  };
  let resolved2 = no_sni.resolve();
  assert_eq!(resolved2.tenant_name, Some("comp_tenant"));
}

#[test]
fn sni_tenant_rejects_malformed_host() {
  let base = EngineLoginReq {
    engine: EngineKind::Pg,
    role_name: "app",
    database_name: "db",
    tenant_hint: None,
    sni_host: None,
    is_tls: true,
    default_tenant: None,
  };
  let tenant = |host: &'static str| {
    EngineLoginReq {
      sni_host: Some(host),
      ..base
    }
    .resolve()
    .tenant_name
  };
  assert_eq!(tenant("acme.anydb.run"), Some("acme"));
  assert_eq!(tenant("acme.anydb.run."), Some("acme"));
  assert_eq!(tenant("127.0.0.1"), None);
  assert_eq!(tenant("127.0.0.1."), None);
  assert_eq!(tenant("[::ffff:127.0.0.1]"), None);
  assert_eq!(tenant("acme.."), None);
  assert_eq!(tenant("acme. "), None);
  assert_eq!(tenant(".acme"), None);
  assert_eq!(tenant("acme"), None);
  assert_eq!(tenant("acme.\u{7}"), None);
}

#[test]
fn cdc_origin_validates_anti_loop_range() {
  assert_eq!(CdcOrigin::Local.txn_source(), 0);
  assert!(!CdcOrigin::Local.is_replica());
  assert!(ReplicaTag::new(0).is_err());
  assert!(ReplicaTag::new(16).is_err());
  assert_eq!(
    CdcOrigin::Replica(ReplicaTag::new(15).expect("valid")).txn_source(),
    15
  );
  assert_eq!(ReplicaTag::MIN.get(), 1);
  assert_eq!(CdcOrigin::from_txn_source(0), CdcOrigin::Local);
  assert_eq!(CdcOrigin::from_txn_source(16), CdcOrigin::Local);
  assert_eq!(CdcOrigin::from_txn_source(u64::MAX), CdcOrigin::Local);
  assert_eq!(
    CdcOrigin::from_txn_source(3 | (1_u64 << 40)),
    CdcOrigin::Replica(ReplicaTag::new(3).expect("valid"))
  );
  assert_eq!(size_of::<CdcOrigin>(), 1);
}

#[test]
fn logical_mutation_change_makes_an_after_image_less_put_unrepresentable() {
  let put = MutationChange::Put(b"v1");
  assert_eq!(put.op(), ChangeOp::Put);
  assert_eq!(put.value(), Some(&b"v1"[..]));

  let delete = MutationChange::Delete;
  assert_eq!(delete.op(), ChangeOp::Delete);
  assert!(delete.value().is_none());

  let mutation = LogicalMutation {
    key: b"k1",
    change: delete,
    old_value: Some(b"v1"),
    start_ts: Tso::new(3),
    commit_ts: Tso::new(4),
    origin: CdcOrigin::Local,
  };
  assert_eq!(mutation.op(), ChangeOp::Delete);
  assert!(mutation.value().is_none());
}

#[test]
fn protocol_server_capabilities_default_to_no_inline_and_no_cancel() {
  assert!(matches!(
    MockServer.try_inline_idle(&mut MockIdle { restored: false }, &[], &mut Vec::new()),
    InlineOutcome::Unpark
  ));
  assert!(!MockServer.handle_cancel(1, &[]));
}

#[test]
fn module_auth_session_repl_and_metering_compose_statically() {
  let layout = KeyspaceLayout::default();
  assert_eq!(MockValkeyModule::DEFAULT_PORT, 6379);
  assert_eq!(
    layout.engine_name(EngineKind::Valkey).as_str(),
    "anydb_valkey"
  );

  let auth = MockAuth;
  let abort = AbortSource::new();
  let token = abort.token();
  let lookup = block_ready(auth.resolve_auth(
    &login_req("app", "acme", "acme.anydb.run"),
    TimeoutBudget::empty(),
    &token,
  ))
  .expect("login resolves");
  assert_eq!(lookup, TenantId::new(42));
  let lease = block_ready(auth.acquire_conn_lease(&lookup, TimeoutBudget::empty(), &token));
  assert!(lease.is_ok());
  if let Ok(token) = lease {
    assert_eq!(token.tenant_id(), TenantId::new(42));
    assert!(block_ready(auth.release_conn_lease(token)).is_ok());
  }

  let mut idle = MockIdle { restored: false };
  assert_eq!(idle.idle_timeout_ms(), 60_000);
  let overlay = idle.dehydrate_overlay();
  assert!(overlay.is_some());
  if let Some(ov) = overlay {
    assert!(idle.rehydrate_overlay(&ov.payload).is_ok());
  }
  assert!(idle.restored);

  let collector = MockUsageCollector {
    slice_li: RefCell::new(Vec::new()),
  };
  let identity = SessionIdentity {
    user_id: None,
    engine: EngineKind::Valkey,
    tenant_id: TenantId::new(10),
    tenant_name: LocalHipStr::borrowed("acme"),
    db_id: DatabaseId::new(0),
    db_name: LocalHipStr::borrowed("0"),
    role_id: RoleId::new(1),
    role_name: LocalHipStr::borrowed("default"),
    scope: RoleScope::TenantAdmin,
    is_superuser: false,
    can_replicate: true,
    require_tls: false,
    tenant_ceiling: TimeoutCeiling::default(),
    db_ceiling: TimeoutCeiling::default(),
    role_ceiling: TimeoutCeiling::default(),
  };
  assert!(
    !identity.bypass_rls(),
    "a tenant admin must keep RLS enforced"
  );
  let system = identity.clone().as_system();
  assert!(system.is_superuser);
  assert!(system.bypass_rls());
  let definer = identity.clone().with_definer();
  assert!(!definer.is_superuser);
  assert!(definer.bypass_rls(), "definer rights bypass RLS");
  let mut slice = UsageSlice::new(
    identity.engine,
    1,
    identity.tenant_id,
    identity.db_id,
    identity.role_id,
  );
  slice.write_op_cnt = 1;
  slice.window_start_ms = 1_000;
  assert!(collector.record_slice(slice));
  assert_eq!(collector.slice_li.borrow().len(), 1);
  assert!(block_ready(collector.flush()).is_ok());

  let mut repl = MockRepl { last_ts: Tso::ZERO };
  let src = AbortSource::new();
  let mutation = LogicalMutation {
    key: b"k1",
    change: MutationChange::Put(b"v1"),
    old_value: None,
    start_ts: Tso::new(1),
    commit_ts: Tso::new(2),
    origin: CdcOrigin::Replica(repl.txn_source_tag()),
  };
  let mutation_li = [mutation];
  let batch = LogicalBatch {
    engine: EngineKind::Valkey,
    resolved_ts: Tso::new(2),
    mutation_li: &mutation_li,
  };
  let abort = src.token();
  let applied = block_ready(repl.apply_batch(&batch, &abort));
  assert!(matches!(applied, Ok(ts) if ts == Tso::new(2)));
  assert_eq!(repl.checkpoint(), Tso::new(2));
  let frame = block_ready(repl.encode_batch(&batch, TimeoutBudget::empty(), &abort));
  assert!(matches!(frame, Ok(Some(1))));
  assert!(block_ready(repl.ack_watermark(Tso::new(2), TimeoutBudget::empty(), &abort)).is_ok());
}
