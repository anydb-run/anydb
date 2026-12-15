//! Per-core session identity interning: sharing, replacement and reclamation.

use std::rc::Rc;

use anydb_base::{DatabaseId, EngineKind, RoleId, RoleScope, TenantId, TimeoutCeiling};
use anydb_engine_spi::SessionIdentity;
use anydb_net::SessionIdentityTable;
use hipstr::LocalHipStr;

#[ctor::ctor(unsafe)]
fn init() {
  log_init::init();
}

fn identity(role_id: u64) -> SessionIdentity {
  SessionIdentity {
    user_id: None,
    engine: EngineKind::Pg,
    tenant_id: TenantId::new(10),
    tenant_name: LocalHipStr::borrowed("acme"),
    db_id: DatabaseId::new(0),
    db_name: LocalHipStr::borrowed("0"),
    role_id: RoleId::new(role_id),
    role_name: LocalHipStr::borrowed("default"),
    scope: RoleScope::TenantAdmin,
    is_superuser: false,
    can_replicate: true,
    require_tls: false,
    tenant_ceiling: TimeoutCeiling::default(),
    db_ceiling: TimeoutCeiling::default(),
    role_ceiling: TimeoutCeiling::default(),
  }
}

#[test]
fn same_identity_shares_one_handle() {
  let table = SessionIdentityTable::new();
  assert!(table.is_empty());

  let first = table.intern(identity(1));
  let second = table.intern(identity(1));
  assert!(Rc::ptr_eq(&first, &second));
  assert_eq!(table.len(), 1);

  let borrowed = table.intern_ref(&identity(1));
  assert!(Rc::ptr_eq(&first, &borrowed));

  let other = table.intern(identity(2));
  assert!(!Rc::ptr_eq(&first, &other));
  assert_eq!(table.len(), 2);
}

#[test]
fn policy_ceiling_change_creates_distinct_entry() {
  let table = SessionIdentityTable::new();
  let base = table.intern(identity(1));

  let mut stricter = identity(1);
  stricter.role_ceiling = TimeoutCeiling {
    statement_ms: 30_000,
    ..TimeoutCeiling::default()
  };
  let distinct = table.intern(stricter);
  assert!(!Rc::ptr_eq(&base, &distinct));
  assert_eq!(table.len(), 2);
}

#[test]
fn reclaim_drop_only_unreferenced_identity() {
  let table = SessionIdentityTable::new();
  let kept = table.intern(identity(1));
  let dropped = table.intern(identity(2));
  drop(dropped);
  assert_eq!(table.len(), 2);

  assert_eq!(table.reclaim(), 1);
  assert_eq!(table.len(), 1);
  assert_eq!(table.reclaim(), 0);

  // The retained handle still points at the interned identity.
  let again = table.intern(identity(1));
  assert!(Rc::ptr_eq(&kept, &again));
}

#[test]
fn repeated_lookup_under_churn_stays_bounded() {
  let table = SessionIdentityTable::new();
  for role in 0..256 {
    let _ = table.intern(identity(role));
  }
  assert_eq!(table.len(), 256);
  for _ in 0..10_000 {
    let shared = table.intern_ref(&identity(17));
    assert_eq!(shared.role_id, RoleId::new(17));
  }
  assert_eq!(table.len(), 256);
  assert_eq!(table.reclaim(), 256);
  assert!(table.is_empty());
}

#[test]
fn reclaim_hook_is_absent_without_an_executor() {
  // A plain owner outside a runtime still gets a working table; the caller
  // drives `reclaim` itself instead of waiting for the 1 Hz executor tick.
  let table = SessionIdentityTable::new();
  assert!(!table.is_reclaim_armed());
  let shared = table.intern(identity(1));
  drop(shared);
  assert_eq!(table.reclaim(), 1);
}

#[hio::test]
async fn reclaim_hook_arms_on_the_owning_core() {
  let table = SessionIdentityTable::new();
  assert!(table.is_reclaim_armed(), "the table must register its hook");

  let shared = table.intern(identity(4));
  drop(shared);
  assert_eq!(table.reclaim(), 1);
  assert!(table.is_empty());
}
