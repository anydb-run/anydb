//! Regression tests for secondary-index `forget_org` on `IdentityCache`.

use std::error::Error;

use anydb_base::{EngineKind, OrgId, RoleId, Tso};
use anydb_org::{OrgCache, OrgInvalidation};

use crate::support::login::login_snapshot;

#[test]
fn forget_org_drops_only_target_identities_and_handles_missing_org() -> Result<(), Box<dyn Error>> {
  let cache = OrgCache::new(16)?;
  let mut snap1 = login_snapshot();
  snap1.meta.org_id = OrgId::new(1);
  snap1.meta.name = "org1".into();
  snap1.role_li[0].org_id = OrgId::new(1);
  snap1.role_li[0].role_id = RoleId::new(11);
  snap1.role_li[0].name = "r1".into();
  cache.install_identity(snap1);

  let mut snap2 = login_snapshot();
  snap2.meta.org_id = OrgId::new(2);
  snap2.meta.name = "org2".into();
  snap2.role_li[0].org_id = OrgId::new(2);
  snap2.role_li[0].role_id = RoleId::new(22);
  snap2.role_li[0].name = "r2".into();
  cache.install_identity(snap2);

  assert_eq!(cache.identity_cnt(), 2);
  // Missing org invalidation is an O(1) lookup with zero evictions.
  cache.apply_invalidation(OrgInvalidation::org(OrgId::new(999), Tso::new(10)));
  assert_eq!(cache.identity_cnt(), 2);

  cache.apply_invalidation(OrgInvalidation::org(OrgId::new(1), Tso::new(11)));
  assert_eq!(cache.identity_cnt(), 1);
  assert!(cache.identity_entry("org1", EngineKind::Pg, "r1").is_none());
  assert!(cache.identity_entry("org2", EngineKind::Pg, "r2").is_some());
  Ok(())
}
