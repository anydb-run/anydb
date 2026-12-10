//! Module registration, multi-tenant login resolution and idle dehydration.

mod support;

use core::mem::size_of;
use std::rc::Rc;

use anydb_base::{DatabaseId, EngineKind, RoleId, TenantId, TimeoutBudget};
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq, EngineModuleSpi, IdleSessionSpi};
use anydb_valkey_proto::RespVersion;
use anydb_valkey_server::{LISTEN_PORT, ValkeyIdle, ValkeyModule, ValkeySession};
use hio_sync::AbortSource;
use hipstr::LocalHipStr;
use support::{
  block_on,
  snapshot::{ROLE_ID, TENANT_ID, USER, auth, server},
};

fn login_req<'a>(role_name: &'a str, database_name: &'a str) -> EngineLoginReq<'a> {
  EngineLoginReq {
    engine: EngineKind::Valkey,
    role_name,
    database_name,
    tenant_hint: None,
    sni_host: None,
    is_tls: false,
    default_tenant: None,
  }
}

/// Parks one session with the policy it currently carries.
fn park_idle(session: ValkeySession, wire_clean: bool) -> ValkeyIdle {
  let policy = Rc::new(session.policy.clone());
  ValkeyIdle::new(session, policy, None, wire_clean)
}

#[test]
fn module_binds_valkey_contract() {
  assert_eq!(ValkeyModule::KIND, EngineKind::Valkey);
  assert_eq!(ValkeyModule::DEFAULT_PORT, 6379);
  assert_eq!(LISTEN_PORT, 6379);
}

#[test]
fn server_defaults_to_resp2() {
  let server = server();
  assert_eq!(server.version(), RespVersion::Resp2);
}

#[test]
fn resolve_user_at_tenant_and_select_u64_database() {
  let auth = auth(&[]);
  let source = AbortSource::new();
  let req = login_req("alice@acme", "4294967296");
  let lookup = block_on(EngineAuthSpi::resolve_auth(
    &auth,
    &req,
    TimeoutBudget::empty(),
    &source.token(),
  ))
  .expect("login");
  assert_eq!(lookup.tenant_id(), TenantId::new(TENANT_ID));
  assert_eq!(lookup.role_id(), RoleId::new(ROLE_ID));
  assert_eq!(lookup.db_id(), DatabaseId::new(4_294_967_296));
}

#[test]
fn sni_routes_before_every_other_hint() {
  let auth = auth(&[]);
  let source = AbortSource::new();
  let req = EngineLoginReq {
    engine: EngineKind::Valkey,
    role_name: USER,
    database_name: "0",
    tenant_hint: Some("wrong"),
    sni_host: Some("acme.example.com"),
    is_tls: true,
    default_tenant: Some("also-wrong"),
  };
  let lookup = block_on(EngineAuthSpi::resolve_auth(
    &auth,
    &req,
    TimeoutBudget::empty(),
    &source.token(),
  ))
  .expect("sni login");
  assert_eq!(lookup.tenant_id(), TenantId::new(TENANT_ID));
}

#[test]
fn auth_rejects_foreign_engine_and_bad_database() {
  let auth = auth(&[]);
  let source = AbortSource::new();
  let foreign = EngineLoginReq {
    engine: EngineKind::Pg,
    ..login_req(USER, "0")
  };
  assert!(
    block_on(EngineAuthSpi::resolve_auth(
      &auth,
      &foreign,
      TimeoutBudget::empty(),
      &source.token()
    ))
    .is_err()
  );
  let bad_db = login_req(USER, "not-a-number");
  assert!(
    block_on(EngineAuthSpi::resolve_auth(
      &auth,
      &bad_db,
      TimeoutBudget::empty(),
      &source.token()
    ))
    .is_err()
  );
}

#[test]
fn connection_lease_round_trips() {
  let auth = auth(&[]);
  let source = AbortSource::new();
  let req = login_req(USER, "0");
  let lookup = block_on(EngineAuthSpi::resolve_auth(
    &auth,
    &req,
    TimeoutBudget::empty(),
    &source.token(),
  ))
  .expect("login");
  let lease = block_on(EngineAuthSpi::acquire_conn_lease(
    &auth,
    &lookup,
    TimeoutBudget::empty(),
    &source.token(),
  ))
  .expect("lease");
  assert_eq!(lease.engine(), EngineKind::Valkey);
  assert_eq!(lease.tenant_id(), TenantId::new(TENANT_ID));
  block_on(EngineAuthSpi::release_conn_lease(&auth, lease)).expect("release");
}

#[test]
fn idle_state_fits_the_budget_and_round_trips() {
  assert!(size_of::<ValkeyIdle>() <= 112);
  let mut session = ValkeySession::new(RespVersion::Resp3, 9, [3; 16], 0);
  session.select(42);
  session.client_name = Some(LocalHipStr::from("worker"));
  let mut idle = park_idle(session, true);
  assert!(idle.can_dehydrate());
  let overlay = idle.dehydrate_overlay().expect("overlay");
  assert!(!overlay.payload.is_empty());
  // Dehydration released the active session, so the slot alone cannot rebuild it.
  assert!(idle.rebuild_session().is_err());
  idle
    .rehydrate_overlay(0, &overlay.payload)
    .expect("rehydrate");
  let restored = idle.rebuild_session().expect("session");
  assert_eq!(restored.version, RespVersion::Resp3);
  assert_eq!(restored.db_id, DatabaseId::new(42));
  assert_eq!(
    restored.client_name.as_ref().map(LocalHipStr::as_str),
    Some("worker")
  );
  assert_eq!(restored.client_id, 9);
  assert_eq!(restored.token, [3; 16]);
}

#[test]
fn long_sni_survives_the_idle_overlay() {
  let mut session = ValkeySession::new(RespVersion::Resp2, 6, [0; 16], 0);
  let host = "a".repeat(200);
  session.sni = Some(LocalHipStr::from(host.clone()));
  let mut slot = park_idle(session, true);
  let overlay = slot.dehydrate_overlay().expect("overlay");
  slot
    .rehydrate_overlay(0, &overlay.payload)
    .expect("rehydrate");
  let restored = slot.rebuild_session().expect("session");
  assert_eq!(
    restored.sni.as_ref().map(LocalHipStr::as_str),
    Some(host.as_str())
  );
}

#[test]
fn gc_drains_the_default_tenant_before_the_first_login() {
  let auth = support::snapshot::auth_plane(8).with_default_tenant(support::snapshot::TENANT);
  let server = support::snapshot::server_from(auth);
  assert_eq!(block_on(server.drain_all_gc(16)), 0);
}

#[test]
fn empty_idle_overlay_is_rejected() {
  let session = ValkeySession::new(RespVersion::Resp2, 5, [0; 16], 0);
  let mut slot = park_idle(session, true);
  let err = slot.rehydrate_overlay(0, &[]).expect_err("empty overlay");
  assert!(matches!(
    err,
    anydb_base::Error::Protocol("empty Valkey idle overlay")
  ));
}

#[test]
fn clean_idle_rejects_open_surface() {
  let clean = ValkeySession::new(RespVersion::Resp2, 1, [0; 16], 0);
  assert!(clean.is_clean_idle());
  assert!(park_idle(clean, true).can_dehydrate());
  let mut multi = ValkeySession::new(RespVersion::Resp2, 1, [0; 16], 0);
  multi.in_multi = true;
  assert!(!park_idle(multi, true).can_dehydrate());
  let mut subscribed = ValkeySession::new(RespVersion::Resp2, 1, [0; 16], 0);
  subscribed.subscribed = true;
  assert!(!park_idle(subscribed, true).can_dehydrate());
  let mut partial = ValkeySession::new(RespVersion::Resp2, 1, [0; 16], 0);
  partial.partial_frame = true;
  assert!(!park_idle(partial, true).can_dehydrate());
  let mut buffered = ValkeySession::new(RespVersion::Resp2, 1, [0; 16], 0);
  buffered.buffered_byte = 7;
  assert!(!park_idle(buffered, true).can_dehydrate());
  let wire_dirty = park_idle(ValkeySession::new(RespVersion::Resp2, 1, [0; 16], 0), false);
  assert!(!wire_dirty.can_dehydrate());
  assert_eq!(wire_dirty.idle_timeout_ms(), 0);
}
