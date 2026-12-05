//! Integration tests verifying static-dispatch SPI traits and multi-protocol login routing.

use core::{
  cell::{Cell, RefCell},
  future::Future,
  mem::size_of,
  task::Context,
  time::Duration,
};

use anydb_base::{
  DatabaseId, EngineKind, Error, KeyspaceLayout, RoleId, RoleScope, TenantId, TimeoutBudget,
  TimeoutCeiling, TimeoutKind, Tso, UsageSlice,
};
use anydb_engine_spi::{
  CdcOrigin, ChangeOp, ConnLease, DehydratedOverlay, EngineAuthSpi, EngineLoginReq,
  EngineModuleSpi, EngineSessionSpi, IdleSessionSpi, IdleTls, IdleTlsMode, InlineOutcome,
  LogicalBatch, LogicalMutation, LoginRoute, ProtocolServerSpi, ReplSinkSpi, ReplSourceSpi,
  ReplicaTag, SessionIdentity, UsageSinkSpi,
};
use hio_sync::AbortSource;
use hipstr::LocalHipStr;

struct MockAuth {
  released: Cell<u64>,
}

impl EngineAuthSpi for MockAuth {
  type Lookup = TenantId;

  async fn resolve_auth(&self, req: &EngineLoginReq<'_>) -> Result<Self::Lookup, Error> {
    let resolved = req.resolve();
    if resolved.tenant_name == Some("acme") {
      return Ok(TenantId::new(42));
    }
    Err(Error::Auth)
  }

  async fn acquire_conn_lease(
    &self,
    engine: EngineKind,
    tenant_id: TenantId,
    db_id: DatabaseId,
    role_id: RoleId,
  ) -> Result<ConnLease, Error> {
    Ok(ConnLease::new(engine, tenant_id, db_id, role_id, 7, 60_000))
  }

  async fn release_conn_lease(&self, lease: ConnLease) -> Result<(), Error> {
    self.released.set(lease.lease_id());
    Ok(())
  }
}

struct MockSession {
  id: SessionIdentity,
  budget: TimeoutBudget,
  aborted: Option<TimeoutKind>,
  saved_epoch: u64,
}

impl IdleSessionSpi for MockSession {
  fn can_dehydrate(&self) -> bool {
    true
  }

  fn idle_deadline_ms(&self) -> u64 {
    60_000
  }

  fn dehydrate_overlay(&mut self) -> Option<DehydratedOverlay> {
    Some(DehydratedOverlay {
      epoch: self.saved_epoch,
      payload: vec![1, 2, 3].into_boxed_slice(),
    })
  }

  fn rehydrate_overlay(&mut self, epoch: u64, payload: &[u8]) -> Result<(), Error> {
    assert_eq!(payload, [1, 2, 3]);
    self.saved_epoch = epoch;
    Ok(())
  }
}

impl EngineSessionSpi for MockSession {
  const ENGINE: EngineKind = EngineKind::Valkey;
  type Idle = Self;

  fn identity(&self) -> &SessionIdentity {
    &self.id
  }

  fn timeout_budget(&self) -> TimeoutBudget {
    self.budget
  }

  async fn rollback_on_timeout(&mut self, kind: TimeoutKind) -> Result<(), Error> {
    self.aborted = Some(kind);
    Ok(())
  }

  fn take_usage_slice(&mut self, window_start_ms: u64) -> Option<UsageSlice> {
    let mut slice = UsageSlice::new(
      Self::ENGINE,
      1,
      self.id.tenant_id,
      self.id.db_id,
      self.id.role_id,
    );
    slice.write_op_cnt = 1;
    slice.window_start_ms = window_start_ms;
    Some(slice)
  }

  fn into_idle(self) -> Option<Self::Idle> {
    Some(self)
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

  async fn apply_batch<'a>(
    &'a mut self,
    batch: &'a Self::Batch<'a>,
    _abort: &'a hio_sync::AbortToken,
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

  async fn encode_batch<'a>(
    &'a mut self,
    batch: &LogicalBatch<'_>,
    _abort: &hio_sync::AbortToken,
  ) -> Result<Option<Self::Frame<'a>>, Error> {
    Ok(Some(batch.mutation_li.len()))
  }

  async fn ack_watermark(&mut self, confirmed_ts: Tso) -> Result<(), Error> {
    self.last_ts = confirmed_ts;
    Ok(())
  }
}

struct MockValkeyModule;

impl EngineModuleSpi for MockValkeyModule {
  const KIND: EngineKind = EngineKind::Valkey;
  type Auth = MockAuth;
  type Session = MockSession;
  type ReplSource = MockRepl;
  type ReplSink = MockRepl;
  type Server = MockServer;
}

/// Minimal protocol server proving the driver seam stays statically dispatched.
struct MockServer;

impl ProtocolServerSpi for MockServer {
  type Conn = ();
  type Idle = MockSession;

  async fn handshake(
    &self,
    _raw: anydb_engine_spi::RawConn,
  ) -> Result<anydb_engine_spi::HandshakeOutcome<Self::Conn>, Error> {
    Err(Error::Protocol("not implemented"))
  }

  async fn run_active(
    &self,
    _conn: Self::Conn,
    _abort: hio_sync::AbortToken,
    _idle_park_delay: Duration,
  ) -> anydb_engine_spi::RunOutcome<Self::Idle> {
    anydb_engine_spi::RunOutcome::Closed
  }

  async fn resume(
    &self,
    _idle: anydb_engine_spi::ResumedConn<Self::Idle>,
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
    Poll::Pending => unreachable!("mock future is always immediately ready"),
  }
}

#[test]
fn login_routing_precedence_across_engines() {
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
  assert_eq!(resolved.route, LoginRoute::Sni);

  let no_sni = EngineLoginReq {
    is_tls: false,
    tenant_hint: None,
    ..req
  };
  let resolved2 = no_sni.resolve();
  assert_eq!(resolved2.tenant_name, Some("comp_tenant"));
  assert_eq!(resolved2.route, LoginRoute::Compound);
}

#[test]
fn sni_tenant_rejects_malformed_hosts() {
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
    .sni_tenant()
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
}

#[test]
fn cdc_origin_validates_anti_loop_range() {
  assert_eq!(CdcOrigin::Local.txn_source(), 0);
  assert!(!CdcOrigin::Local.is_replica());
  assert!(CdcOrigin::replica(0).is_err());
  assert!(CdcOrigin::replica(16).is_err());
  assert_eq!(CdcOrigin::replica(15).expect("valid").txn_source(), 15);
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
fn idle_tls_from_parts_rejects_inconsistent_pairs() {
  assert!(matches!(
    IdleTls::from_parts(IdleTlsMode::Plain, None),
    Ok(IdleTls::Plain)
  ));
  assert!(matches!(
    IdleTls::from_parts(IdleTlsMode::Ktls, None),
    Ok(IdleTls::Ktls)
  ));
  assert!(IdleTls::from_parts(IdleTlsMode::UserTls, None).is_err());
  assert!(IdleTls::from_parts(IdleTlsMode::Plain, None).is_ok());
}

#[test]
fn module_auth_session_repl_and_metering_compose_statically() {
  let layout = KeyspaceLayout::default();
  assert_eq!(MockValkeyModule::DEFAULT_PORT, 6379);
  assert_eq!(
    MockValkeyModule::keyspace_name(&layout).as_str(),
    "anydb_valkey"
  );

  let auth = MockAuth {
    released: Cell::new(0),
  };
  let lease = block_ready(auth.acquire_conn_lease(
    EngineKind::Valkey,
    TenantId::new(10),
    DatabaseId::new(0),
    RoleId::new(1),
  ));
  assert!(lease.is_ok());
  if let Ok(token) = lease {
    assert_eq!(token.tenant_id(), TenantId::new(10));
    assert_eq!(token.lease_id(), 7);
    assert_eq!(token.expires_at_ms(), 60_000);
    assert!(block_ready(auth.release_conn_lease(token)).is_ok());
    assert_eq!(auth.released.get(), 7);
  }

  let mut session = MockSession {
    id: SessionIdentity {
      engine: EngineKind::Valkey,
      tenant_id: TenantId::new(10),
      tenant_name: LocalHipStr::borrowed("acme"),
      db_id: DatabaseId::new(0),
      db_name: LocalHipStr::borrowed("0"),
      role_id: RoleId::new(1),
      role_name: LocalHipStr::borrowed("default"),
      scope: RoleScope::TenantAdmin,
      is_superuser: false,
      bypass_rls: false,
      can_replicate: true,
      require_tls: false,
      tenant_ceiling: TimeoutCeiling::default(),
      db_ceiling: TimeoutCeiling::default(),
      role_ceiling: TimeoutCeiling::default(),
      effective_conn_limit: Some(100),
    },
    budget: TimeoutBudget::empty(),
    aborted: None,
    saved_epoch: 7,
  };
  let overlay = session.dehydrate_overlay();
  assert!(overlay.is_some());
  if let Some(ov) = overlay {
    assert!(session.rehydrate_overlay(ov.epoch, &ov.payload).is_ok());
  }
  assert!(block_ready(session.rollback_on_timeout(TimeoutKind::Statement)).is_ok());
  assert_eq!(session.aborted, Some(TimeoutKind::Statement));

  let collector = MockUsageCollector {
    slice_li: RefCell::new(Vec::new()),
  };
  if let Some(slice) = session.take_usage_slice(1_000) {
    assert!(collector.record_slice(slice));
  }
  assert_eq!(collector.slice_li.borrow().len(), 1);
  assert!(block_ready(collector.flush()).is_ok());

  let mut repl = MockRepl { last_ts: Tso::ZERO };
  let src = AbortSource::new();
  let mut_item = LogicalMutation {
    op: ChangeOp::Put,
    key: b"k1",
    value: Some(b"v1"),
    old_value: None,
    start_ts: Tso::new(1),
    commit_ts: Tso::new(2),
    origin: CdcOrigin::Replica(repl.txn_source_tag()),
  };
  let mut_li = [mut_item];
  let batch = LogicalBatch {
    engine: EngineKind::Valkey,
    resolved_ts: Tso::new(2),
    mutation_li: &mut_li,
  };
  let abort = src.token();
  let applied = block_ready(repl.apply_batch(&batch, &abort));
  assert!(matches!(applied, Ok(ts) if ts == Tso::new(2)));
  assert_eq!(repl.checkpoint(), Tso::new(2));
  let frame = block_ready(repl.encode_batch(&batch, &abort));
  assert!(matches!(frame, Ok(Some(1))));

  assert!(matches!(
    MockServer.try_inline_idle(&mut session, IdleTlsMode::Plain, &[], &mut Vec::new()),
    InlineOutcome::Unpark
  ));
  assert!(!MockServer.handle_cancel(1, &[]));
  assert!(session.into_idle().is_some());
}
