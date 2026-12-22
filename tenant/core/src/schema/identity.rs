//! Static `TableSchema` definitions for identity, tenant tree, RBAC, resource,
//! and global lookup control-plane tables defined by R03.

use anydb_spi_rel::{
  CdcMode, IndexSchema, StaticHandleLayout, TableKind, TableSchema, WritePolicy,
};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{ColId, ColSchema, IndexId, SqlType};

use super::col;

/// Hidden verifier column identifier on [`CREDENTIAL_SCHEMA`].
pub const CREDENTIAL_COL_VERIFIER: ColId = ColId::new(7);

const TENANT_COL_LI: &[ColSchema] = &[
  col(1, "tenant_id", SqlType::Uint8, true),
  col(2, "parent_id", SqlType::Uint8, true),
  col(3, "depth", SqlType::Uint1, true),
  col(4, "ancestor_path", SqlType::Uint8Array, true),
  col(5, "name", SqlType::Text, true),
  col(6, "route_slug", SqlType::Text, false),
  col(7, "suspended", SqlType::Bool, true),
  col(8, "require_tls", SqlType::Bool, true),
  col(9, "quota_exceeded", SqlType::Bool, true),
  col(10, "engine_mask", SqlType::Uint8, true),
  col(11, "timeout_ceiling", SqlType::Uint8, true),
  col(12, "child_limit", SqlType::Uint4, true),
  col(13, "resource_limit", SqlType::Uint4, true),
  col(14, "epoch", SqlType::Uint8, true),
  col(15, "has_local_rule_mask", SqlType::Uint8, true),
  col(16, "has_subtree_sys_rule", SqlType::Bool, true),
  col(17, "created_ms", SqlType::Uint8, true),
  col(18, "updated_ms", SqlType::Uint8, true),
];

/// Static schema for `tenant` (id 1).
pub const TENANT_SCHEMA: TableSchema = TableSchema {
  table_id: sys_table_id::TENANT,
  name: "tenant",
  kind: TableKind::Static,
  shard_by: &[ColId::new(1)],
  col_li: TENANT_COL_LI,
  handle: StaticHandleLayout::IntPk(ColId::new(1)),
  index_li: &[],
  cdc_mode: CdcMode::Gate,
  write_policy: WritePolicy::ControlPlaneOnly,
  hidden_col_li: &[],
};

const TENANT_CHILD_COL_LI: &[ColSchema] = &[
  col(1, "parent_id", SqlType::Uint8, true),
  col(2, "name", SqlType::Text, true),
  col(3, "child_id", SqlType::Uint8, true),
];

/// Static schema for `tenant_child` (id 9).
pub const TENANT_CHILD_SCHEMA: TableSchema = TableSchema {
  table_id: sys_table_id::TENANT_CHILD,
  name: "tenant_child",
  kind: TableKind::Static,
  shard_by: &[ColId::new(1)],
  col_li: TENANT_CHILD_COL_LI,
  handle: StaticHandleLayout::CommonPk(&[ColId::new(1), ColId::new(2)]),
  index_li: &[],
  cdc_mode: CdcMode::Row,
  write_policy: WritePolicy::ReadOnly,
  hidden_col_li: &[],
};

const TENANT_RETIRE_TASK_COL_LI: &[ColSchema] = &[
  col(1, "root_id", SqlType::Uint8, true),
  col(2, "task_id", SqlType::Uint8, true),
  col(3, "tenant_id", SqlType::Uint8, true),
  col(4, "phase", SqlType::Uint1, true),
  col(5, "cursor", SqlType::Bytea, true),
  col(6, "created_ms", SqlType::Uint8, true),
];

/// Static schema for `tenant_retire_task` (id 10).
pub const TENANT_RETIRE_TASK_SCHEMA: TableSchema = TableSchema {
  table_id: sys_table_id::TENANT_RETIRE_TASK,
  name: "tenant_retire_task",
  kind: TableKind::Static,
  shard_by: &[ColId::new(1)],
  col_li: TENANT_RETIRE_TASK_COL_LI,
  handle: StaticHandleLayout::CommonPk(&[ColId::new(1), ColId::new(2)]),
  index_li: &[],
  cdc_mode: CdcMode::None,
  write_policy: WritePolicy::ReadOnly,
  hidden_col_li: &[],
};

const PRINCIPAL_COL_LI: &[ColSchema] = &[
  col(1, "principal_id", SqlType::Uint8, true),
  col(2, "tenant_id", SqlType::Uint8, true),
  col(3, "name", SqlType::Text, true),
  col(4, "kind", SqlType::Uint1, true),
  col(5, "disabled", SqlType::Bool, true),
  col(6, "frozen", SqlType::Bool, true),
  col(7, "created_ms", SqlType::Uint8, true),
  col(8, "updated_ms", SqlType::Uint8, true),
];

const PRINCIPAL_INDEX_LI: &[IndexSchema] = &[
  IndexSchema {
    index_id: IndexId::new(1),
    name: "idx_principal_tenant_name",
    key_col_li: &[ColId::new(2), ColId::new(3)],
    include_col_li: &[],
    unique: true,
    kind_tag: 0,
  },
  IndexSchema {
    index_id: IndexId::new(2),
    name: "idx_principal_tenant_kind",
    key_col_li: &[ColId::new(2), ColId::new(4)],
    include_col_li: &[],
    unique: false,
    kind_tag: 0,
  },
];

/// Static schema for `principal` (id 2).
pub const PRINCIPAL_SCHEMA: TableSchema = TableSchema {
  table_id: sys_table_id::PRINCIPAL,
  name: "principal",
  kind: TableKind::Static,
  shard_by: &[ColId::new(2)],
  col_li: PRINCIPAL_COL_LI,
  handle: StaticHandleLayout::IntPk(ColId::new(1)),
  index_li: PRINCIPAL_INDEX_LI,
  cdc_mode: CdcMode::Row,
  write_policy: WritePolicy::ControlledDirect,
  hidden_col_li: &[],
};

const PRINCIPAL_PG_COL_LI: &[ColSchema] = &[
  col(1, "principal_id", SqlType::Uint8, true),
  col(2, "tenant_id", SqlType::Uint8, true),
  col(3, "pg_oid", SqlType::Oid, true),
  col(4, "can_login", SqlType::Bool, true),
  col(5, "superuser", SqlType::Bool, true),
  col(6, "can_create_db", SqlType::Bool, true),
  col(7, "can_create_role", SqlType::Bool, true),
  col(8, "bypass_rls", SqlType::Bool, true),
  col(9, "can_replicate", SqlType::Bool, true),
  col(10, "conn_limit", SqlType::Int4, true),
  col(11, "valid_until_us", SqlType::Int8, false),
];

/// Static schema for `principal_pg` (id 11).
pub const PRINCIPAL_PG_SCHEMA: TableSchema = TableSchema {
  table_id: sys_table_id::PRINCIPAL_PG,
  name: "principal_pg",
  kind: TableKind::Static,
  shard_by: &[ColId::new(2)],
  col_li: PRINCIPAL_PG_COL_LI,
  handle: StaticHandleLayout::IntPk(ColId::new(1)),
  index_li: &[],
  cdc_mode: CdcMode::Row,
  write_policy: WritePolicy::ReadOnly,
  hidden_col_li: &[],
};

const PRINCIPAL_MEMBER_COL_LI: &[ColSchema] = &[
  col(1, "tenant_id", SqlType::Uint8, true),
  col(2, "role_id", SqlType::Uint8, true),
  col(3, "member_id", SqlType::Uint8, true),
  col(4, "grantor_id", SqlType::Uint8, true),
  col(5, "created_ms", SqlType::Uint8, true),
];

const PRINCIPAL_MEMBER_INDEX_LI: &[IndexSchema] = &[IndexSchema {
  index_id: IndexId::new(1),
  name: "idx_principal_member_by_member",
  key_col_li: &[ColId::new(1), ColId::new(3)],
  include_col_li: &[],
  unique: false,
  kind_tag: 0,
}];

/// Static schema for `principal_member` (id 15).
pub const PRINCIPAL_MEMBER_SCHEMA: TableSchema = TableSchema {
  table_id: sys_table_id::PRINCIPAL_MEMBER,
  name: "principal_member",
  kind: TableKind::Static,
  shard_by: &[ColId::new(1)],
  col_li: PRINCIPAL_MEMBER_COL_LI,
  handle: StaticHandleLayout::CommonPk(&[ColId::new(1), ColId::new(2), ColId::new(3)]),
  index_li: PRINCIPAL_MEMBER_INDEX_LI,
  cdc_mode: CdcMode::Row,
  write_policy: WritePolicy::ControlledDirect,
  hidden_col_li: &[],
};

const CREDENTIAL_COL_LI: &[ColSchema] = &[
  col(1, "credential_id", SqlType::Uint8, true),
  col(2, "tenant_id", SqlType::Uint8, true),
  col(3, "principal_id", SqlType::Uint8, true),
  col(4, "engine_id", SqlType::Uint2, true),
  col(5, "kind", SqlType::Uint1, true),
  col(6, "cred_key", SqlType::Text, true),
  col(CREDENTIAL_COL_VERIFIER.get(), "verifier", SqlType::Bytea, true),
  col(8, "created_ms", SqlType::Uint8, true),
  col(9, "expires_ms", SqlType::Uint8, false),
  col(10, "last_used_ms", SqlType::Uint8, false),
  col(11, "disabled", SqlType::Bool, true),
];

const CREDENTIAL_INDEX_LI: &[IndexSchema] = &[
  IndexSchema {
    index_id: IndexId::new(1),
    name: "idx_credential_principal_engine",
    key_col_li: &[ColId::new(2), ColId::new(3), ColId::new(4)],
    include_col_li: &[],
    unique: false,
    kind_tag: 0,
  },
  IndexSchema {
    index_id: IndexId::new(2),
    name: "idx_credential_engine_key",
    key_col_li: &[ColId::new(2), ColId::new(4), ColId::new(6)],
    include_col_li: &[],
    unique: false,
    kind_tag: 0,
  },
];

/// Static schema for `credential` (id 3); `verifier` is hidden from SQL projections.
pub const CREDENTIAL_SCHEMA: TableSchema = TableSchema {
  table_id: sys_table_id::CREDENTIAL,
  name: "credential",
  kind: TableKind::Static,
  shard_by: &[ColId::new(2)],
  col_li: CREDENTIAL_COL_LI,
  handle: StaticHandleLayout::IntPk(ColId::new(1)),
  index_li: CREDENTIAL_INDEX_LI,
  cdc_mode: CdcMode::Row,
  write_policy: WritePolicy::ControlPlaneOnly,
  hidden_col_li: &[CREDENTIAL_COL_VERIFIER],
};

const GRANT_COL_LI: &[ColSchema] = &[
  col(1, "tenant_id", SqlType::Uint8, true),
  col(2, "resource_id", SqlType::Uint8, true),
  col(3, "principal_id", SqlType::Uint8, true),
  col(4, "cap_mask", SqlType::Uint8, true),
  col(5, "grantor_id", SqlType::Uint8, true),
  col(6, "created_ms", SqlType::Uint8, true),
  col(7, "expires_ms", SqlType::Uint8, false),
];

const GRANT_INDEX_LI: &[IndexSchema] = &[IndexSchema {
  index_id: IndexId::new(1),
  name: "idx_grant_tenant_principal",
  key_col_li: &[ColId::new(1), ColId::new(3)],
  include_col_li: &[],
  unique: false,
  kind_tag: 0,
}];

/// Static schema for `grant` (id 5).
pub const GRANT_SCHEMA: TableSchema = TableSchema {
  table_id: sys_table_id::GRANT,
  name: "grant",
  kind: TableKind::Static,
  shard_by: &[ColId::new(1)],
  col_li: GRANT_COL_LI,
  handle: StaticHandleLayout::CommonPk(&[ColId::new(1), ColId::new(2), ColId::new(3)]),
  index_li: GRANT_INDEX_LI,
  cdc_mode: CdcMode::Row,
  write_policy: WritePolicy::ControlledDirect,
  hidden_col_li: &[],
};

const RESOURCE_COL_LI: &[ColSchema] = &[
  col(1, "resource_id", SqlType::Uint8, true),
  col(2, "tenant_id", SqlType::Uint8, true),
  col(3, "namespace", SqlType::Text, true),
  col(4, "engine_id", SqlType::Uint2, true),
  col(5, "name", SqlType::Text, true),
  col(6, "incarnation", SqlType::Uint8, true),
  col(7, "state", SqlType::Uint1, true),
  col(8, "tier", SqlType::Uint1, true),
  col(9, "config", SqlType::Bytea, true),
  col(10, "created_ms", SqlType::Uint8, true),
  col(11, "retired_ms", SqlType::Uint8, false),
];

const RESOURCE_INDEX_LI: &[IndexSchema] = &[
  IndexSchema {
    index_id: IndexId::new(1),
    name: "idx_resource_tenant_ns_engine_name",
    key_col_li: &[ColId::new(2), ColId::new(3), ColId::new(4), ColId::new(5)],
    include_col_li: &[],
    unique: true,
    kind_tag: 0,
  },
  IndexSchema {
    index_id: IndexId::new(2),
    name: "idx_resource_tenant_engine_state",
    key_col_li: &[ColId::new(2), ColId::new(4), ColId::new(7)],
    include_col_li: &[],
    unique: false,
    kind_tag: 0,
  },
];

/// Static schema for `resource` (id 4).
pub const RESOURCE_SCHEMA: TableSchema = TableSchema {
  table_id: sys_table_id::RESOURCE,
  name: "resource",
  kind: TableKind::Static,
  shard_by: &[ColId::new(2)],
  col_li: RESOURCE_COL_LI,
  handle: StaticHandleLayout::IntPk(ColId::new(1)),
  index_li: RESOURCE_INDEX_LI,
  cdc_mode: CdcMode::Row,
  write_policy: WritePolicy::ControlledDirect,
  hidden_col_li: &[],
};

const GLOBAL_NAME_COL_LI: &[ColSchema] = &[
  col(1, "kind", SqlType::Uint1, true),
  col(2, "engine_id", SqlType::Uint2, true),
  col(3, "name", SqlType::Text, true),
  col(4, "tenant_id", SqlType::Uint8, true),
  col(5, "subject_id", SqlType::Uint8, true),
];

/// Static schema for `global_name` (id 252).
pub const GLOBAL_NAME_SCHEMA: TableSchema = TableSchema {
  table_id: sys_table_id::GLOBAL_NAME,
  name: "global_name",
  kind: TableKind::Static,
  shard_by: &[],
  col_li: GLOBAL_NAME_COL_LI,
  handle: StaticHandleLayout::CommonPk(&[ColId::new(1), ColId::new(2), ColId::new(3)]),
  index_li: &[],
  cdc_mode: CdcMode::Row,
  write_policy: WritePolicy::ReadOnly,
  hidden_col_li: &[],
};

const GLOBAL_ROUTE_COL_LI: &[ColSchema] = &[
  col(1, "route_key", SqlType::Text, true),
  col(2, "tenant_id", SqlType::Uint8, true),
  col(3, "engine_id", SqlType::Uint2, true),
  col(4, "resource_id", SqlType::Uint8, true),
  col(5, "kind", SqlType::Uint1, true),
];

/// Static schema for `global_route` (id 251).
pub const GLOBAL_ROUTE_SCHEMA: TableSchema = TableSchema {
  table_id: sys_table_id::GLOBAL_ROUTE,
  name: "global_route",
  kind: TableKind::Static,
  shard_by: &[],
  col_li: GLOBAL_ROUTE_COL_LI,
  handle: StaticHandleLayout::CommonPk(&[ColId::new(1)]),
  index_li: &[],
  cdc_mode: CdcMode::Row,
  write_policy: WritePolicy::ReadOnly,
  hidden_col_li: &[],
};

const GLOBAL_ALLOC_COL_LI: &[ColSchema] = &[
  col(1, "category", SqlType::Uint1, true),
  col(2, "next_id", SqlType::Uint8, true),
];

/// Static schema for `global_alloc` (id 250).
pub const GLOBAL_ALLOC_SCHEMA: TableSchema = TableSchema {
  table_id: sys_table_id::GLOBAL_ALLOC,
  name: "global_alloc",
  kind: TableKind::Static,
  shard_by: &[],
  col_li: GLOBAL_ALLOC_COL_LI,
  handle: StaticHandleLayout::CommonPk(&[ColId::new(1)]),
  index_li: &[],
  cdc_mode: CdcMode::None,
  write_policy: WritePolicy::ReadOnly,
  hidden_col_li: &[],
};
