//! Tenant-role fixture shared by role catalog tests.

use anydb_base::{AuthCredential, EngineKind, RoleId, RoleScope, TenantId, TimeoutCeiling};
use anydb_tenant::TenantRole;

pub fn role(role_id: u64, pg_oid: u32, name: &str) -> TenantRole {
  TenantRole {
    user_id: None,
    role_id: RoleId::new(role_id),
    tenant_id: TenantId::new(1),
    pg_oid,
    name: name.into(),
    scope: RoleScope::TenantAdmin,
    allowed_db_id: None,
    can_login: true,
    can_create_db: false,
    can_create_role: false,
    bypass_rls: false,
    can_replicate: false,
    conn_limit: -1,
    valid_until_us: None,
    engine: EngineKind::Pg,
    credential: AuthCredential::None,
    timeout_ceiling: TimeoutCeiling::default(),
  }
}
