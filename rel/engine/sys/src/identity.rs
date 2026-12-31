//! R03 static control-plane tables for tenant tree, RBAC, credentials,
//! resources, and global lookup directories.

pub use anydb_spi_rel::{
  RESOURCE_SCHEMA, RESOURCE_STATE_ACTIVE, RESOURCE_STATE_PROVISIONING, RESOURCE_STATE_RETIRED,
  RESOURCE_STATE_RETIRING, ResourceRow, ResourceRowKey, TENANT_SCHEMA, TenantRow, TenantRowKey,
  WORKER_SECRET_COL_CIPHERTEXT, WORKER_SECRET_SCHEMA, WorkerSecretRow, WorkerSecretRowKey,
};
use anydb_spi_rel::{
  RelIndex, RelKey, RelResult, RelRow, RelStaticTable, ShardKey, StaticTable, TableSchema,
};
use anydb_spi_type::{Datum, IndexId};
use rel_derive::RelTable;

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
  #[rel_col(varchar = 255)]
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

/// `db_user` static table row (id 2).
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 2,
  name = "db_user",
  shard_by = "tenant_id",
  pk = "db_user_id",
  cdc = "row",
  write_policy = "control_plane_only"
)]
#[rel_index(
  id = 1,
  name = "idx_db_user_tenant_name",
  cols = ["tenant_id", "name"],
  unique = true
)]
#[rel_index(
  id = 2,
  name = "idx_db_user_tenant_kind",
  cols = ["tenant_id", "kind"]
)]
pub struct PrincipalRow {
  /// Principal identifier.
  #[rel_col(name = "db_user_id")]
  pub principal_id: u64,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Principal name unique within `tenant_id`.
  pub name: String,
  /// Principal kind (`0` user, `1` role, `2` service, `3` system).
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

/// Static schema constant for `db_user` (id 2).
pub const PRINCIPAL_SCHEMA: TableSchema = PrincipalRow::SCHEMA;

/// Principal kind discriminant for a tenant user (`create_principal`).
pub const PRINCIPAL_KIND_USER: u8 = 0;
/// Principal kind discriminant for a role or SQL role snapshot.
pub const PRINCIPAL_KIND_ROLE: u8 = 1;
/// Principal kind discriminant for a service account.
pub const PRINCIPAL_KIND_SERVICE: u8 = 2;
/// Principal kind discriminant for a built-in system principal.
pub const PRINCIPAL_KIND_SYSTEM: u8 = 3;
/// Inclusive upper bound on valid [`PrincipalRow::kind`] discriminants.
pub const PRINCIPAL_KIND_MAX: u8 = PRINCIPAL_KIND_SYSTEM;

/// `db_user_pg` static table row (id 11).
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 11,
  name = "db_user_pg",
  shard_by = "tenant_id",
  pk = "db_user_id",
  cdc = "row",
  write_policy = "read_only"
)]
pub struct PrincipalPgRow {
  /// Principal identifier.
  #[rel_col(name = "db_user_id")]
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
  /// Default inheritance policy for new role memberships.
  pub inherit: bool,
}

impl PrincipalPgRow {
  /// Map a newly allocated identity above PostgreSQL's reserved OIDs.
  /// Existing roles retain their stored OID, including the bootstrap role (10).
  #[must_use]
  pub fn allocated_oid(principal_id: u64) -> Option<u32> {
    const FIRST_NORMAL_OBJECT_ID: u32 = 16_384;
    u32::try_from(principal_id)
      .ok()?
      .checked_add(FIRST_NORMAL_OBJECT_ID)
  }
}

/// Static schema constant for `db_user_pg` (id 11).
pub const PRINCIPAL_PG_SCHEMA: TableSchema = PrincipalPgRow::SCHEMA;

/// `db_user_member` static table row (id 15).
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 15,
  name = "db_user_member",
  shard_by = "tenant_id",
  pk = ["tenant_id", "role_id", "member_id"],
  cdc = "row",
  write_policy = "control_plane_only"
)]
#[rel_index(
  id = 1,
  name = "idx_db_user_member_by_member",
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
  /// Grant privileges through membership without switching roles.
  pub inherit_option: bool,
  /// Allow an explicit switch to this role.
  pub set_option: bool,
}

/// Static schema constant for `db_user_member` (id 15).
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
  name = "idx_credential_db_user_engine",
  cols = ["tenant_id", "db_user_id", "engine_id"]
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
  #[rel_col(name = "db_user_id")]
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
  pk = "grant_id",
  cdc = "row",
  write_policy = "control_plane_only"
)]
#[rel_index(
  id = 2,
  name = "idx_grant_scope",
  cols = ["tenant_id", "resource_id", "db_user_id"],
  unique,
  nulls_not_distinct
)]
#[rel_index(
  id = 3,
  name = "idx_grant_user_scope",
  cols = ["tenant_id", "db_user_id", "resource_id"],
  unique,
  nulls_not_distinct
)]
pub struct GrantRow {
  /// Stable identity independent of nullable scope.
  pub grant_id: u64,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Target resource, or None for tenant-wide permissions.
  pub resource_id: Option<u64>,
  /// Grantee principal identifier.
  #[rel_col(name = "db_user_id")]
  pub principal_id: u64,
  /// Granted capability bitmask.
  pub cap_mask: u64,
  /// Grantor account, or None for a service operation.
  pub grantor_id: Option<u64>,
  /// Creation timestamp (epoch ms).
  pub created_ms: u64,
  /// Optional expiration timestamp (epoch ms).
  pub expires_ms: Option<u64>,
}

impl GrantRow {
  /// Looks up one scope by its unique index, including the tenant-wide null key.
  pub async fn lookup<T: RelIndex>(
    txn: &T,
    tenant_id: u64,
    resource_id: Option<u64>,
    principal_id: u64,
  ) -> RelResult<Option<Self>> {
    let handles = RelIndex::lookup(
      txn,
      Self::TABLE,
      &ShardKey::from_u64(tenant_id),
      IndexId::new(2),
      &[
        Datum::Uint8(tenant_id),
        resource_id.map_or(Datum::Null, Datum::Uint8),
        Datum::Uint8(principal_id),
      ],
    )
    .await?;
    let Some(handle) = handles.first() else {
      return Ok(None);
    };
    let mut key = GrantRowKey::decode(handle.as_slice())?;
    key.tenant_id = tenant_id;
    Self::get(txn, &key).await
  }
}

/// Static schema constant for `grant` (id 5).
pub const GRANT_SCHEMA: TableSchema = GrantRow::SCHEMA;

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
///
/// Retained as the control-plane bootstrap completion marker row (`category`
/// 255). Every control-plane identifier is allocated by
/// `anydb_autoid::SysIdAllocator` through its per-core window reservations, so
/// no caller increments a `global_alloc` row per identifier.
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
