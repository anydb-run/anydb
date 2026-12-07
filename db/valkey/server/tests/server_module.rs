use core::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_base::{EngineKind, TimeoutBudget};
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq, EngineModuleSpi, IdleSessionSpi};
use anydb_valkey_proto::RespVersion;
use anydb_valkey_repl::source_tag;
use anydb_valkey_server::{LISTEN_PORT, ValkeyAuth, ValkeyIdle, ValkeyModule, ValkeyServer};
use hio_sync::AbortSource;

fn block_on<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(value) = fut.as_mut().poll(&mut cx) {
      return value;
    }
  }
}

#[test]
fn module_binds_valkey_contracts() {
  assert_eq!(ValkeyModule::KIND, EngineKind::Valkey);
  assert_eq!(ValkeyModule::DEFAULT_PORT, 6379);
  assert_eq!(LISTEN_PORT, 6379);
}

#[test]
fn server_defaults_to_resp2_and_idle_can_dehydrate() {
  let server = ValkeyServer::default();
  assert_eq!(server.version(), RespVersion::Resp2);
  assert!(ValkeyIdle.can_dehydrate());
  assert_eq!(ValkeyIdle.idle_timeout_ms(), 0);
}

#[test]
fn auth_rejects_foreign_engine() {
  let source = AbortSource::new();
  let abort = source.token();
  let req = EngineLoginReq {
    engine: EngineKind::Pg,
    role_name: "default",
    database_name: "0",
    tenant_hint: None,
    sni_host: None,
    is_tls: false,
    default_tenant: None,
  };
  assert!(block_on(ValkeyAuth.resolve_auth(&req, TimeoutBudget::empty(), &abort)).is_err());
}

#[test]
fn auth_resolves_valkey_login() {
  let source = AbortSource::new();
  let abort = source.token();
  let req = EngineLoginReq {
    engine: EngineKind::Valkey,
    role_name: "acl_user@tenant_a",
    database_name: "0",
    tenant_hint: None,
    sni_host: None,
    is_tls: false,
    default_tenant: None,
  };
  assert!(block_on(ValkeyAuth.resolve_auth(&req, TimeoutBudget::empty(), &abort)).is_ok());
  assert_eq!(source_tag().get(), 4);
}
