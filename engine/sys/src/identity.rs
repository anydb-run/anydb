//! R03 static control-plane tables for tenant tree, RBAC, credentials,
//! resources, and global lookup directories.

use anydb_spi_rel::{StaticTable, TableSchema};
use rel_derive::RelTable;

/// `tenant` static table row (id 1).
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 1,
  name = "tenant",
  shard_by = "tenant_id",
  pk = "tenant_id",
  cdc = "gate",
  write_policy = "control_plane_only"
)]
pub struct TenantRow {
  /// Tenant identifier (root is `1`).
  pub tenant_id: u64,
  /// Parent tenant identifier (`0` or `1` for root).
  pub parent_id: u64,
  /// Tree depth (`0` for root).
  pub depth: u8,
  /// Fixed ancestor chain from root to parent.
  pub ancestor_path: Vec<u64>,
  /// Tenant name unique under `parent_id`.
  pub name: String,
  /// Optional globally unique route slug.
  pub route_slug: Option<String>,
  /// Whether the tenant is suspended.
  pub suspended: bool,
  /// Whether TLS is mandatory.
  pub require_tls: bool,
  /// Whether quota enforcement blocks new writes.
  pub quota_exceeded: bool,
  /// Enabled engine bitmask.
  pub engine_mask: u64,
  /// Maximum query timeout in milliseconds.
  pub timeout_ceiling: u64,
  /// Maximum child tenants allowed.
  pub child_limit: u32,
  /// Maximum resources allowed.
  pub resource_limit: u32,
  /// Monotonic tenant metadata epoch.
  pub epoch: u64,
  /// Bitmask of engines with active local trigger rules.
  pub has_local_rule_mask: u64,
  /// Whether any ancestor carries a subtree system trigger rule.
  pub has_subtree_sys_rule: bool,
  /// Creation timestamp (epoch ms).
  pub created_ms: u64,
  /// Last update timestamp (epoch ms).
  pub updated_ms: u64,
}

/// Static schema constant for `tenant` (id 1).
pub const TENANT_SCHEMA: TableSchema = TenantRow::SCHEMA;

/// `tenant_child` static table row (id 9).
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 9,
  name = "tenant_child",
  shard_by = "parent_id",
  pk = ["parent_id", "name"],
  cdc = "row",
  write_policy = "read_only"
)]
pub struct TenantChildRow {
  /// Parent tenant identifier.
  pub parent_id: u64,
  /// Child tenant name unique under `parent_id`.
  pub name: String,
  /// Child tenant identifier.
  pub child_id: u64,
}

/// Static schema constant for `tenant_child` (id 9).
pub const TENANT_CHILD_SCHEMA: TableSchema = TenantChildRow::SCHEMA;

/// `tenant_retire_task` static table row (id 10).
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 10,
  name = "tenant_retire_task",
  shard_by = "root_id",
  pk = ["root_id", "task_id"],
  cdc = "none",
  write_policy = "read_only"
)]
pub struct TenantRetireTaskRow {
  /// Root tenant being retired.
  pub root_id: u64,
  /// Task identifier.
  pub task_id: u64,
  /// Target tenant identifier.
  pub tenant_id: u64,
  /// Current retirement state machine phase.
  pub phase: u8,
  /// Opaque scan resume cursor.
  pub cursor: Vec<u8>,
  /// Creation timestamp (epoch ms).
  pub created_ms: u64,
}

/// Static schema constant for `tenant_retire_task` (id 10).
pub const TENANT_RETIRE_TASK_SCHEMA: TableSchema = TenantRetireTaskRow::SCHEMA;

/// `principal` static table row (id 2).
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 2,
  name = "principal",
  shard_by = "tenant_id",
  pk = "principal_id",
  cdc = "row",
  write_policy = "controlled_direct"
)]
#[rel_index(
  id = 1,
  name = "idx_principal_tenant_name",
  cols = ["tenant_id", "name"],
  unique = true
)]
#[rel_index(
  id = 2,
  name = "idx_principal_tenant_kind",
  cols = ["tenant_id", "kind"]
)]
pub struct PrincipalRow {
  /// Principal identifier.
  pub principal_id: u64,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Principal name unique within `tenant_id`.
  pub name: String,
  /// Principal kind (user, role, service).
  pub kind: u8,
  /// Administrative disable flag.
  pub disabled: bool,
  /// Frozen account flag.
  pub frozen: bool,
  /// Creation timestamp (epoch ms).
  pub created_ms: u64,
  /// Last update timestamp (epoch ms).
  pub updated_ms: u64,
}

/// Static schema constant for `principal` (id 2).
pub const PRINCIPAL_SCHEMA: TableSchema = PrincipalRow::SCHEMA;

/// `principal_pg` static table row (id 11).
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 11,
  name = "principal_pg",
  shard_by = "tenant_id",
  pk = "principal_id",
  cdc = "row",
  write_policy = "read_only"
)]
pub struct PrincipalPgRow {
  /// Principal identifier.
  pub principal_id: u64,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// PostgreSQL catalog OID.
  #[rel_col(ty = "Oid")]
  pub pg_oid: u32,
  /// PostgreSQL `LOGIN` privilege.
  pub can_login: bool,
  /// PostgreSQL `SUPERUSER` privilege.
  pub superuser: bool,
  /// PostgreSQL `CREATEDB` privilege.
  pub can_create_db: bool,
  /// PostgreSQL `CREATEROLE` privilege.
  pub can_create_role: bool,
  /// PostgreSQL `BYPASSRLS` privilege.
  pub bypass_rls: bool,
  /// PostgreSQL `REPLICATION` privilege.
  pub can_replicate: bool,
  /// Maximum concurrent connections (`-1` for unlimited).
  pub conn_limit: i32,
  /// Optional password expiration timestamp in microseconds.
  pub valid_until_us: Option<i64>,
}

/// Static schema constant for `principal_pg` (id 11).
pub const PRINCIPAL_PG_SCHEMA: TableSchema = PrincipalPgRow::SCHEMA;

/// `principal_member` static table row (id 15).
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 15,
  name = "principal_member",
  shard_by = "tenant_id",
  pk = ["tenant_id", "role_id", "member_id"],
  cdc = "row",
  write_policy = "controlled_direct"
)]
#[rel_index(
  id = 1,
  name = "idx_principal_member_by_member",
  cols = ["tenant_id", "member_id"]
)]
pub struct PrincipalMemberRow {
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Role principal identifier.
  pub role_id: u64,
  /// Member principal identifier.
  pub member_id: u64,
  /// Grantor principal identifier.
  pub grantor_id: u64,
  /// Creation timestamp (epoch ms).
  pub created_ms: u64,
}

/// Static schema constant for `principal_member` (id 15).
pub const PRINCIPAL_MEMBER_SCHEMA: TableSchema = PrincipalMemberRow::SCHEMA;

/// `credential` static table row (id 3); `verifier` is hidden from SQL projections.
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 3,
  name = "credential",
  shard_by = "tenant_id",
  pk = "credential_id",
  cdc = "row",
  write_policy = "control_plane_only"
)]
#[rel_index(
  id = 1,
  name = "idx_credential_principal_engine",
  cols = ["tenant_id", "principal_id", "engine_id"]
)]
#[rel_index(
  id = 2,
  name = "idx_credential_engine_key",
  cols = ["tenant_id", "engine_id", "cred_key"]
)]
pub struct CredentialRow {
  /// Credential identifier.
  pub credential_id: u64,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Owning principal identifier.
  pub principal_id: u64,
  /// Target engine identifier.
  pub engine_id: u16,
  /// Credential kind tag.
  pub kind: u8,
  /// Public lookup key (username or access key id).
  pub cred_key: String,
  /// Secret verifier material, hidden from SQL projections.
  #[rel_col(hidden)]
  pub verifier: Vec<u8>,
  /// Creation timestamp (epoch ms).
  pub created_ms: u64,
  /// Optional expiration timestamp (epoch ms).
  pub expires_ms: Option<u64>,
  /// Optional last-used timestamp (epoch ms).
  pub last_used_ms: Option<u64>,
  /// Whether this credential is disabled.
  pub disabled: bool,
}

/// Static schema constant for `credential` (id 3).
pub const CREDENTIAL_SCHEMA: TableSchema = CredentialRow::SCHEMA;

/// `grant` static table row (id 5).
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 5,
  name = "grant",
  shard_by = "tenant_id",
  pk = ["tenant_id", "resource_id", "principal_id"],
  cdc = "row",
  write_policy = "controlled_direct"
)]
#[rel_index(
  id = 1,
  name = "idx_grant_tenant_principal",
  cols = ["tenant_id", "principal_id"]
)]
pub struct GrantRow {
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Target resource identifier.
  pub resource_id: u64,
  /// Grantee principal identifier.
  pub principal_id: u64,
  /// Granted capability bitmask.
  pub cap_mask: u64,
  /// Grantor principal identifier.
  pub grantor_id: u64,
  /// Creation timestamp (epoch ms).
  pub created_ms: u64,
  /// Optional expiration timestamp (epoch ms).
  pub expires_ms: Option<u64>,
}

/// Static schema constant for `grant` (id 5).
pub const GRANT_SCHEMA: TableSchema = GrantRow::SCHEMA;

/// Resource lifecycle state: active and routable.
pub const RESOURCE_STATE_ACTIVE: u8 = 0;
/// Resource lifecycle state: retiring or cleanup retry pending.
pub const RESOURCE_STATE_RETIRING: u8 = 1;
/// Resource lifecycle state: retired and quota returned.
pub const RESOURCE_STATE_RETIRED: u8 = 2;
/// Resource lifecycle state: quota reserved while engine provisioning is in flight.
pub const RESOURCE_STATE_PROVISIONING: u8 = 3;

/// `resource` static table row (id 4).
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 4,
  name = "resource",
  shard_by = "tenant_id",
  pk = "resource_id",
  cdc = "row",
  write_policy = "controlled_direct"
)]
#[rel_index(
  id = 1,
  name = "idx_resource_tenant_ns_engine_name",
  cols = ["tenant_id", "namespace", "engine_id", "name"],
  unique = true
)]
#[rel_index(
  id = 2,
  name = "idx_resource_tenant_engine_state",
  cols = ["tenant_id", "engine_id", "state"]
)]
pub struct ResourceRow {
  /// Resource identifier (bucket id or database id).
  pub resource_id: u64,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Namespace within the engine.
  pub namespace: String,
  /// Owning engine identifier.
  pub engine_id: u16,
  /// Resource name unique within `(tenant_id, namespace, engine_id)`.
  pub name: String,
  /// Monotonic incarnation counter.
  pub incarnation: u64,
  /// Lifecycle state tag.
  pub state: u8,
  /// Storage tier tag.
  pub tier: u8,
  /// Serialized engine-specific resource configuration.
  pub config: Vec<u8>,
  /// Creation timestamp (epoch ms).
  pub created_ms: u64,
  /// Optional retirement timestamp (epoch ms).
  pub retired_ms: Option<u64>,
}

/// Static schema constant for `resource` (id 4).
pub const RESOURCE_SCHEMA: TableSchema = ResourceRow::SCHEMA;

/// `global_name` static table row (id 252).
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 252,
  name = "global_name",
  pk = ["kind", "engine_id", "name"],
  cdc = "row",
  write_policy = "read_only"
)]
pub struct GlobalNameRow {
  /// Name space category tag.
  pub kind: u8,
  /// Owning engine identifier.
  pub engine_id: u16,
  /// Globally unique normalized name.
  pub name: String,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Target subject identifier.
  pub subject_id: u64,
}

/// Static schema constant for `global_name` (id 252).
pub const GLOBAL_NAME_SCHEMA: TableSchema = GlobalNameRow::SCHEMA;

/// `global_route` static table row (id 251).
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 251,
  name = "global_route",
  pk = "route_key",
  cdc = "row",
  write_policy = "read_only"
)]
pub struct GlobalRouteRow {
  /// External custom domain or route key.
  pub route_key: String,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Target engine identifier.
  pub engine_id: u16,
  /// Target resource identifier.
  pub resource_id: u64,
  /// Route kind tag.
  pub kind: u8,
}

/// Static schema constant for `global_route` (id 251).
pub const GLOBAL_ROUTE_SCHEMA: TableSchema = GlobalRouteRow::SCHEMA;

/// `global_alloc` static table row (id 250).
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 250,
  name = "global_alloc",
  pk = "category",
  cdc = "none",
  write_policy = "read_only"
)]
pub struct GlobalAllocRow {
  /// Allocator category discriminant.
  pub category: u8,
  /// Next unallocated identifier.
  pub next_id: u64,
}

/// Static schema constant for `global_alloc` (id 250).
pub const GLOBAL_ALLOC_SCHEMA: TableSchema = GlobalAllocRow::SCHEMA;
