//! Integration tests verifying static-dispatch SPI traits and multi-protocol login routing.

use core::{convert::Infallible, future::Future, mem::size_of};

use anydb_base::{
  DatabaseId, EngineKind, Error, KeyspaceLayout, RoleId, RoleScope, TenantId, TimeoutBudget,
  TimeoutCeiling, TimeoutKind, Tso, UsageSlice,
};
use anydb_engine_spi::{
  CdcOrigin, ChangeOp, ConnLease, DehydratedOverlay, EngineAuthSpi, EngineLoginReq,
  EngineModuleSpi, EngineSessionSpi, IdleSessionSpi, LogicalBatch, LogicalMutation, LoginRoute,
  ReplSinkSpi, ReplSourceSpi, SessionIdentity, UsageSinkSpi,
};
use hio_sync::AbortSource;
use hipstr::LocalHipStr;

struct MockAuth;

impl EngineAuthSpi for MockAuth {
  type Lookup = TenantId;

  async fn resolve_auth(&mut self, req: &EngineLoginReq<'_>) -> Result<Self::Lookup, Error> {
    let resolved = req.resolve();
    if resolved.tenant_name == Some("acme") {
      return Ok(TenantId::new(42));
    }
    Err(Error::Auth)
  }

  async fn acquire_conn_lease(
    &mut self,
    engine: EngineKind,
    tenant_id: TenantId,
    db_id: DatabaseId,
    role_id: RoleId,
  ) -> Result<ConnLease, Error> {
    Ok(ConnLease::new(engine, tenant_id, db_id, role_id))
  }

  fn release_conn_lease(&mut self, lease: ConnLease) {
    assert_eq!(lease.engine(), EngineKind::Valkey);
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
      payload: vec![1, 2, 3],
    })
  }

  fn rehydrate_overlay(&mut self, overlay: DehydratedOverlay) -> Result<(), Error> {
    self.saved_epoch = overlay.epoch;
    Ok(())
  }
}

impl EngineSessionSpi for MockSession {
  const ENGINE: EngineKind = EngineKind::Valkey;

  fn identity(&self) -> &SessionIdentity {
    &self.id
  }

  fn timeout_budget(&self) -> TimeoutBudget {
    self.budget
  }

  async fn abort_on_timeout(&mut self, kind: TimeoutKind) {
    self.aborted = Some(kind);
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
}

struct MockRepl {
  last_ts: Tso,
}

impl ReplSourceSpi for MockRepl {
  const ENGINE: EngineKind = EngineKind::Valkey;

  fn txn_source_tag(&self) -> u8 {
    3
  }

  async fn apply_batch(
    &mut self,
    batch: &LogicalBatch<'_>,
    _abort: &hio_sync::AbortToken,
  ) -> Result<Tso, Error> {
    self.last_ts = batch.resolved_ts;
    Ok(self.last_ts)
  }

  fn checkpoint_ts(&self) -> Tso {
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
}

struct MockUsageCollector {
  slice_li: Vec<UsageSlice>,
}

impl UsageSinkSpi for MockUsageCollector {
  fn record_slice(&mut self, slice: UsageSlice) {
    self.slice_li.push(slice);
  }

  async fn flush(&mut self) -> Result<(), Error> {
    Ok(())
  }
}

fn block_ready<F: Future>(fut: F) -> F::Output {
  use core::{
    pin::pin,
    task::{Context, Poll, RawWaker, RawWakerVTable, Waker},
  };
  const fn noop(_: *const ()) {}
  fn clone(p: *const ()) -> RawWaker {
    RawWaker::new(p, &VTABLE)
  }
  const VTABLE: RawWakerVTable = RawWakerVTable::new(clone, noop, noop, noop);
  // SAFETY: no-op vtable with unit pointer never dereferences memory.
  let waker = unsafe { Waker::from_raw(RawWaker::new(&(), &VTABLE)) };
  let mut cx = Context::from_waker(&waker);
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
fn cdc_origin_validates_anti_loop_range() {
  assert_eq!(CdcOrigin::Local.txn_source(), 0);
  assert!(!CdcOrigin::Local.is_replica());
  assert!(CdcOrigin::replica(0).is_err());
  assert!(CdcOrigin::replica(16).is_err());
  let rep = CdcOrigin::replica(15);
  assert!(matches!(rep, Ok(CdcOrigin::Replica(15))));
}

#[test]
fn module_auth_session_repl_and_metering_compose_statically() {
  let layout = KeyspaceLayout::default();
  assert_eq!(MockValkeyModule::DEFAULT_PORT, 6379);
  assert_eq!(
    MockValkeyModule::keyspace_name(&layout).as_str(),
    "anydb_valkey"
  );

  let mut auth = MockAuth;
  let lease = block_ready(auth.acquire_conn_lease(
    EngineKind::Valkey,
    TenantId::new(10),
    DatabaseId::new(0),
    RoleId::new(1),
  ));
  assert!(lease.is_ok());
  if let Ok(token) = lease {
    assert_eq!(token.tenant_id(), TenantId::new(10));
    auth.release_conn_lease(token);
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
    assert!(session.rehydrate_overlay(ov).is_ok());
  }

  let mut collector = MockUsageCollector {
    slice_li: Vec::new(),
  };
  if let Some(slice) = session.take_usage_slice(1_000) {
    collector.record_slice(slice);
  }
  assert_eq!(collector.slice_li.len(), 1);
  assert!(block_ready(collector.flush()).is_ok());

  let mut repl = MockRepl { last_ts: Tso::ZERO };
  let src = AbortSource::new();
  let mut mut_item = LogicalMutation {
    op: ChangeOp::Put,
    key: b"k1",
    value: Some(b"v1"),
    old_value: None,
    start_ts: Tso::new(1),
    commit_ts: Tso::new(2),
    origin: CdcOrigin::Local,
  };
  mut_item.origin = CdcOrigin::Replica(repl.txn_source_tag());
  let mut_li = [mut_item];
  let batch = LogicalBatch {
    engine: EngineKind::Valkey,
    resolved_ts: Tso::new(2),
    mutation_li: &mut_li,
  };
  let abort = src.token();
  let applied = block_ready(repl.apply_batch(&batch, &abort));
  assert!(matches!(applied, Ok(ts) if ts == Tso::new(2)));
  assert_eq!(repl.checkpoint_ts(), Tso::new(2));
  let frame = block_ready(repl.encode_batch(&batch, &abort));
  assert!(matches!(frame, Ok(Some(1))));
  assert_eq!(size_of::<Infallible>(), 0);
}
