//! Worker identity packing and role database-boundary enforcement.

pub mod support;
use std::error;

use anydb_base::{DatabaseId, EngineKind};
use anydb_tenant::{EnabledEngineSet, Error, cluster_node_id_of, worker_node_id};
use support::{local_plane, req, snapshot};

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn worker_identity_reverses_to_its_host_node() {
  for (cluster_id, core_id) in [(0, 0), (5, 0), (5, 3), (u32::MAX, 0)] {
    let worker = worker_node_id(cluster_id, core_id).expect("packed worker id");
    assert_eq!(cluster_node_id_of(worker), cluster_id);
  }
  let first = worker_node_id(5, 0).expect("first core");
  let second = worker_node_id(5, 1).expect("second core");
  assert_ne!(first, second);
  assert_eq!(cluster_node_id_of(first), cluster_node_id_of(second));
}

#[test]
fn role_allowed_db_rejects_a_foreign_valkey_database() -> TestResult {
  let plane = local_plane(4)?;
  let mut snap = snapshot(EnabledEngineSet::ALL, false, 0, 4, -1);
  for role in &mut snap.role_li {
    role.allowed_db_id = Some(DatabaseId::new(2));
  }
  plane.install_snapshot(snap);

  assert!(matches!(
    plane.resolve_login(&req(EngineKind::Valkey, "app@acme", "1", false)),
    Err(Error::RoleNotAuthorized)
  ));
  let lookup = plane.resolve_login(&req(EngineKind::Valkey, "app@acme", "2", false))?;
  assert_eq!(lookup.identity.db_id, DatabaseId::new(2));
  assert!(matches!(
    plane.resolve_login(&req(EngineKind::Valkey, "app@acme", "db", false)),
    Err(Error::InvalidDatabaseId)
  ));
  Ok(())
}
