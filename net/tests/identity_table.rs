//! Per-core session identity interning: sharing, replacement and reclamation.

use std::rc::Rc;

use anydb_net::SessionIdentityTable;
use anydb_spi_tenant::SessionIdentity;
use anydb_spi_type::{DatabaseId, EngineId, PrincipalId, TenantId};

#[ctor::ctor(unsafe)]
fn init() {
  log_init::init();
}

fn identity(principal_id: u64) -> SessionIdentity {
  SessionIdentity {
    engine_id: EngineId::PG,
    tenant_id: TenantId::new(10).expect("non-zero tenant"),
    tenant_name: "acme".into(),
    db_id: DatabaseId::new(0),
    db_name: "0".into(),
    principal_id: PrincipalId::new(principal_id).expect("non-zero principal"),
    principal_name: "default".into(),
    is_superuser: false,
    is_system: false,
    can_replicate: true,
    require_tls: false,
    timeout_ceiling_ms: u64::MAX,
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
  stricter.timeout_ceiling_ms = 30_000;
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
  for role in 1..=256 {
    let _ = table.intern(identity(role));
  }
  assert_eq!(table.len(), 256);
  for _ in 0..10_000 {
    let shared = table.intern_ref(&identity(17));
    assert_eq!(
      shared.principal_id,
      PrincipalId::new(17).expect("non-zero principal")
    );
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
