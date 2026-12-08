//! Imports and constants shared by every DDL submodule.

#[cfg(feature = "pg_abi")]
pub(super) use std::mem;
pub(super) use std::{
  cell::RefCell,
  rc::Rc,
  str::from_utf8,
  time::{Duration, Instant},
};

pub(super) use anydb_base::{
  ColId, IndexId, KeyBound, OwnedDatum, RoleId, RoleScope, SchemaId, ScopeId, SqlType, TableId,
  TierPolicy, TimeoutBudget, TimeoutCeiling, TimeoutKind, tso_physical_ms,
};
pub(super) use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, EnumLabelMeta, EnumTypeMeta, GeneratedKind,
  IndexKeyAttr, IndexMeta, IndexState, MetaKind, SchemaFence, TableKey, TableMeta,
};
pub(super) use anydb_ddl::{DdlCall, GcQueue, GcTask, physical_range_li, scope_range_li};
pub(super) use anydb_engine_spi::SessionIdentity;
pub(super) use anydb_exec::DataRow;
pub(super) use anydb_fts::TiKvGinStore;
pub(super) use anydb_fts_core::TsConfig;
pub(super) use anydb_index::{
  Handle, IndexSpec, KvHnsw, KvHnswIndex, Row as IndexRow, VectorMetric,
};
pub(super) use anydb_parser::{
  AlterActionKind, AlterExtensionAction, AlterExtensionDef, AlterObject, AlterPublication,
  AlterSubscription, AlterTable, AstArena, Constraint, CreateExtensionDef, CreateObject,
  DropBehavior, DropKind, DropStmt, Expr, ExprAstId, FunctionDef, IndexDef, Literal, Node, NodeId,
  NodeList, PolicyDef, PublicationAction, PublicationDef, RoleDef, SchemaDef, Stmt,
  StmtOptionValue, SubscriptionAction, SubscriptionDef, TableDef, TriggerDef,
  TriggerTiming as ParserTriggerTiming, TruncateStmt, TypeDef, TypeDefKind, TypeName, UnaryOp,
  ViewDef, parse,
};
pub(super) use anydb_partition::{
  BoundValue, DetachPhase, DetachPoll, PartBound, PartValue, Partition, PartitionMeta,
  PartitionStrategy, begin_detach, poll_detach,
};
#[cfg(feature = "pg_abi")]
pub(super) use anydb_pg_abi::AbiScope;
#[cfg(feature = "pg_abi")]
pub(super) use anydb_pg_abi::parse_created_type_def;
pub(super) use anydb_pg_binder::{
  bind_sql, canonical_index_elem, encode_index_expr_raw, index_elem_attr,
  rls::{PolicyCmd, RlsPolicy},
};
pub(super) use anydb_pg_err::{
  PgDiag, SQLSTATE_DUPLICATE_DATABASE, SQLSTATE_DUPLICATE_TABLE, SQLSTATE_FEATURE_NOT_SUPPORTED,
  SQLSTATE_INSUFFICIENT_PRIVILEGE, SQLSTATE_INTERNAL_ERROR, SQLSTATE_INVALID_OBJECT_DEFINITION,
  SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_LOCK_NOT_AVAILABLE, SQLSTATE_OBJECT_IN_USE,
  SQLSTATE_QUERY_CANCELED, SQLSTATE_SYNTAX_ERROR, SQLSTATE_UNDEFINED_COLUMN,
  SQLSTATE_UNDEFINED_DATABASE, SQLSTATE_UNDEFINED_FUNCTION, SQLSTATE_UNDEFINED_OBJECT,
  SQLSTATE_UNDEFINED_TABLE, SQLSTATE_UNIQUE_VIOLATION,
};
pub(super) use anydb_pg_proto::{PgResult, pg_error};
pub(super) use anydb_plan::{
  BindContext, ForeignKey, PolicyMeta, RoleContext, SchemaMeta, SequenceMeta, ViewColumn, ViewMeta,
};
#[cfg(feature = "pg_abi")]
pub(super) use anydb_plugin_spi::{FuncSig, InstalledExtension, PluginTypeDef};
pub(super) use anydb_plugin_spi::{
  InstallExtOpt, PluginDelta, PluginRegistry, PluginScope, PluginUndoOp, normalize_ext_name,
};
pub(super) use anydb_sql_ir::PolicyCommand;
pub(super) use anydb_store::{SqlTxn, SqlTxnCfg, TableStore, index_scope_range};
pub(super) use anydb_sysview::relation as sysview_relation;
pub(super) use anydb_trigger::{
  Event as TriggerEvent, Level as TriggerLevel, Timing as TriggerTiming,
};
pub(super) use hio::{sync::Mutex, time::sleep};
pub(super) use hio_sync::AbortSource;
pub(super) use hipstr::LocalHipStr;
pub(super) use ihash::{HashSet, hash64};

#[cfg(feature = "pg_abi")]
pub(super) use crate::plugin_txn::apply_db_undo_op;
pub(super) use crate::{
  catalog_store,
  engine::{
    CreateRoleSpec, CreateTableSpec, DEFAULT_SCHEMA_ID, EmbedCatalog, EngineCtx, PublicationEntry,
    SequenceEntry, SubscriptionEntry, TableExt, TableRef, ViewEntry,
  },
  partition_host::EmbedPartitionHost,
  plugin_host::{PersistedCFunc, PersistedExtension},
  plugin_txn::{CFuncLoadReq, DbUndoOp, PluginTxnState},
  repl_sub::spawn_subscription,
  sql::{
    EmbedTable, clean_ident,
    exec_bridge::{BridgeCtx, execute_query_plan, handle_col, handle_of, internal, store_diag},
    pinned, resolve_drop_arg_type, resolve_type_and_elem,
    util::{
      effective_search_path, has_kw_prefix, parse_duration_ms, pg_config_name, split_top_level,
    },
  },
  tier2::{
    GinDocAllocator, GinEntrySnapshot, GinSpec, GinWriteCtx, HnswBuiltReq, HnswEntrySnapshot,
    PartitionChild, PartitionRoot, SigArgTy, TriggerSpec, build_trigger_spec,
    sql_routine_from_source_in,
  },
};
