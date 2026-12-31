//! GV1_39 regression tests for the `OrgCatalog` org name and residency
//! indexes kept in sync by renames, reuse and eviction.

use anydb_base::{DatabaseId, OrgId};
use anydb_pg_engine::OrgCatalog;

#[test]
fn org_name_index_evicts_only_its_own_rows() {
  let mut dir = OrgCatalog::default();
  let alpha = OrgId::new(1);
  let beta = OrgId::new(2);
  dir.insert_org("alpha", alpha);
  dir.insert_org("beta", beta);
  dir.evict_org_names(alpha);
  assert_eq!(dir.org("alpha"), None);
  assert_eq!(dir.org_name(alpha), None);
  assert_eq!(dir.org("beta"), Some(beta));
  assert_eq!(dir.org_name(beta), Some("beta"));
}

#[test]
fn org_name_index_follows_rename_and_name_reuse() {
  let mut dir = OrgCatalog::default();
  let alpha = OrgId::new(1);
  let beta = OrgId::new(2);
  dir.insert_org("alpha", alpha);
  dir.insert_org("alpha_v2", alpha);
  assert_eq!(dir.org("alpha"), None);
  assert_eq!(dir.org("alpha_v2"), Some(alpha));
  assert_eq!(dir.org_name(alpha), Some("alpha_v2"));
  dir.insert_org("alpha_v2", beta);
  assert_eq!(dir.org("alpha_v2"), Some(beta));
  assert_eq!(dir.org_name(alpha), None);
  assert_eq!(dir.org_name(beta), Some("alpha_v2"));
}

#[test]
fn org_residency_follows_domain_index() {
  let mut dir = OrgCatalog::default();
  let alpha = OrgId::new(1);
  let beta = OrgId::new(2);
  let db = DatabaseId::new(10);
  assert!(!dir.has_org_resident(alpha));
  dir.insert_database(alpha, "db_a", db);
  assert!(dir.has_org_resident(alpha));
  assert!(!dir.has_org_resident(beta));
  assert!(dir.drop_database(alpha, db).is_some());
  assert!(!dir.has_org_resident(alpha));
}
