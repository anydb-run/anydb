//! Run against a disposable metadata Valkey seeded by the management CLI.
#![cfg(any(feature = "pg", feature = "valkey"))]

use std::{env, path::Path, time::Duration};

use anydb_admin::{Conf, Tenant};
use anydb_base::{RoleId, TenantId, UserId, cpu::GroupPolicy};
use anydb_srv::server::ModuleScope;
use hio::time::sleep;

#[hio::test]
#[ignore = "run app/admin/test.sh --policy on a disposable Valkey"]
async fn worker_resolves_a_bound_user_across_protocols() {
  let socket = env::var_os("ANYDB_POLICY_SOCKET").unwrap();
  let password = env::var_os("ANYDB_TENANT_PASSWORD").unwrap();
  let scope = ModuleScope::new();
  let pg = GroupPolicy::default();
  let valkey = GroupPolicy::default();
  scope.attach_policy(&pg).unwrap();
  scope.attach_policy(&valkey).unwrap();
  let tenant = TenantId::new(42);
  let owner = Some(UserId::new(7));
  for (policy, role) in [(&pg, 4), (&valkey, 19)] {
    let ms = policy
      .resolve(tenant, RoleId::new(role), owner)
      .await
      .unwrap()
      .unwrap();
    assert_eq!(ms.get(), 30_000);
  }
  for (tenant, user) in [(tenant, None), (TenantId::new(43), owner)] {
    let ms = pg
      .resolve(tenant, RoleId::new(7), user)
      .await
      .unwrap()
      .unwrap();
    assert_eq!(ms.get(), 11);
  }

  // Keep both policies alive while the tenant removes the membership externally.
  let mut conf = Conf::new();
  conf.unix(Path::new(&socket));
  let admin = Tenant::connect(conf, 42, password.as_encoded_bytes())
    .await
    .unwrap();
  assert!(admin.remove_user_group(7, "paid").await.unwrap());
  sleep(Duration::from_millis(5100)).await;
  for policy in [&pg, &valkey] {
    let ms = policy
      .resolve(tenant, RoleId::new(4), owner)
      .await
      .unwrap()
      .unwrap();
    assert_eq!(ms.get(), 11);
  }
}
