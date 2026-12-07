use core::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_base::{EngineKind, Error as BaseError, TimeoutBudget};
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq, EngineModuleSpi, IdleSessionSpi};
use anydb_mariadb_server::{LISTEN_PORT, MariaDbAuth, MariaDbIdle, MariaDbModule, core_cfg};
use hio_sync::AbortSource;

/// Runs a future that never yields to an executor.
fn ready<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  match fut.as_mut().poll(&mut cx) {
    Poll::Ready(out) => out,
    Poll::Pending => panic!("future must complete without an executor"),
  }
}

fn login(engine: EngineKind) -> EngineLoginReq<'static> {
  EngineLoginReq {
    engine,
    role_name: "root",
    database_name: "test",
    tenant_hint: Some("t1"),
    sni_host: None,
    is_tls: false,
    default_tenant: None,
  }
}

#[test]
fn module_registration_binds_the_mariadb_engine() {
  assert_eq!(MariaDbModule::KIND, EngineKind::MariaDb);
  assert_eq!(MariaDbModule::DEFAULT_PORT, 3306);
  assert_eq!(LISTEN_PORT, 3306);
  assert_eq!(core_cfg().idle_batch, 16);
}

#[test]
fn idle_session_dehydrates_without_an_overlay() {
  let mut idle = MariaDbIdle;
  assert!(idle.can_dehydrate());
  assert_eq!(idle.idle_timeout_ms(), 0);
  assert!(idle.dehydrate_overlay().is_none());
  assert!(idle.rehydrate_overlay(1, &[]).is_ok());
}

#[test]
fn auth_rejects_a_foreign_engine_before_slot_accounting() {
  let abort = AbortSource::new();
  let auth = MariaDbAuth;
  assert!(matches!(
    ready(auth.resolve_auth(
      &login(EngineKind::MariaDb),
      TimeoutBudget::empty(),
      &abort.token(),
    )),
    Ok(EngineKind::MariaDb)
  ));
  assert!(matches!(
    ready(auth.resolve_auth(
      &login(EngineKind::Pg),
      TimeoutBudget::empty(),
      &abort.token(),
    )),
    Err(BaseError::Protocol(_))
  ));
}

#[test]
fn aborted_handshake_setup_does_not_leak_a_slot() {
  let abort = AbortSource::new();
  abort.abort();
  assert!(matches!(
    ready(MariaDbAuth.acquire_conn_lease(
      &EngineKind::MariaDb,
      TimeoutBudget::empty(),
      &abort.token(),
    )),
    Err(BaseError::Canceled)
  ));
}
