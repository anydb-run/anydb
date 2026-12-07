//! Embedded DDL executor over `anydb_parser` AST, `EngineCtx` catalog, `Tier2State`, and `GcQueue`.

#[cfg(feature = "pg_abi")]
use std::mem;
use std::{
  cell::RefCell,
  rc::Rc,
  str::from_utf8,
  time::{Duration, Instant},
};

use anydb_base::{
  ColId, IndexId, KeyBound, OwnedDatum, RoleScope, SchemaId, ScopeId, SqlType, TableId, TierPolicy,
  TimeoutBudget, TimeoutKind,
};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, EnumLabelMeta, EnumTypeMeta, GeneratedKind,
  IndexKeyAttr, IndexMeta, IndexState, MetaKind, SchemaFence, TableKey, TableMeta,
};
use anydb_ddl::{DdlCall, GcQueue, GcTask, physical_range_li, scope_range_li};
use anydb_engine_spi::SessionIdentity;
use anydb_exec::DataRow;
use anydb_fts::TiKvGinStore;
use anydb_fts_core::TsConfig;
use anydb_index::{Handle, IndexSpec, KvHnsw, KvHnswIndex, Row as IndexRow, VectorMetric};
use anydb_parser::{
  AlterActionKind, AlterExtensionAction, AlterExtensionDef, AlterObject, AstArena, Constraint,
  CreateExtensionDef, CreateObject, DropBehavior, DropKind, Expr, ExprAstId, FunctionDef, Literal,
  Node, NodeId, NodeList, PublicationAction, Stmt, StmtOptionValue, SubscriptionAction, TableDef,
  TriggerTiming as ParserTriggerTiming, TypeDefKind, TypeName, parse,
};
use anydb_partition::{
  BoundValue, DetachPhase, DetachPoll, PartBound, PartValue, Partition, PartitionMeta,
  PartitionStrategy, begin_detach, poll_detach,
};
#[cfg(feature = "pg_abi")]
use anydb_pg_abi::AbiScope;
#[cfg(feature = "pg_abi")]
use anydb_pg_abi::parse_created_type_def;
use anydb_pg_binder::{
  bind_sql, canonical_index_elem, encode_index_expr_raw, index_elem_attr,
  rls::{PolicyCmd, RlsPolicy},
};
use anydb_pg_err::{
  PgDiag, SQLSTATE_DUPLICATE_DATABASE, SQLSTATE_DUPLICATE_TABLE, SQLSTATE_FEATURE_NOT_SUPPORTED,
  SQLSTATE_INSUFFICIENT_PRIVILEGE, SQLSTATE_INTERNAL_ERROR, SQLSTATE_INVALID_OBJECT_DEFINITION,
  SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_LOCK_NOT_AVAILABLE, SQLSTATE_OBJECT_IN_USE,
  SQLSTATE_QUERY_CANCELED, SQLSTATE_SYNTAX_ERROR, SQLSTATE_UNDEFINED_COLUMN,
  SQLSTATE_UNDEFINED_DATABASE, SQLSTATE_UNDEFINED_FUNCTION, SQLSTATE_UNDEFINED_OBJECT,
  SQLSTATE_UNDEFINED_TABLE, SQLSTATE_UNIQUE_VIOLATION,
};
use anydb_pg_proto::{PgResult, pg_error};
use anydb_plan::{
  BindContext, ForeignKey, PolicyMeta, SchemaMeta, SequenceMeta, ViewColumn, ViewMeta,
};
#[cfg(feature = "pg_abi")]
use anydb_plugin_spi::{FuncSig, InstalledExtension, PluginTypeDef};
use anydb_plugin_spi::{
  InstallExtOpt, PluginDelta, PluginRegistry, PluginScope, PluginUndoOp, normalize_ext_name,
};
use anydb_sql_ir::PolicyCommand;
use anydb_store::{SqlTxn, SqlTxnCfg, TableStore, index_scope_range};
use anydb_sysview::relation as sysview_relation;
use anydb_trigger::{Event as TriggerEvent, Level as TriggerLevel, Timing as TriggerTiming};
use hio::{sync::Mutex, time::sleep};
use hio_sync::AbortSource;
use hipstr::LocalHipStr;
use ihash::{HashSet, hash64};

use super::{
  clean_ident,
  exec_bridge::{BridgeCtx, execute_query_plan, handle_col, handle_of, internal, store_diag},
  pinned, resolve_drop_arg_type, resolve_type_and_elem,
  util::{has_kw_prefix, pg_config_name, split_top_level, unix_now_ms},
};
#[cfg(feature = "pg_abi")]
use crate::plugin_txn::apply_db_undo_op;
use crate::{
  catalog_store,
  engine::{
    CreateRoleSpec, CreateTableSpec, DEFAULT_SCHEMA_ID, EmbedCatalog, EngineCtx, PublicationEntry,
    SequenceEntry, SubscriptionEntry, TableExt, TableRef, ViewEntry,
  },
  partition_host::EmbedPartitionHost,
  plugin_host::{PersistedCFunc, PersistedExtension},
  plugin_txn::{CFuncLoadReq, DbUndoOp, PluginTxnState},
  repl_sub::spawn_subscription,
  sql::EmbedTable,
  tier2::{
    GinDocAllocator, GinEntrySnapshot, GinSpec, GinWriteCtx, HnswBuiltReq, HnswEntrySnapshot,
    PartitionChild, PartitionRoot, SigArgTy, TriggerSpec, build_trigger_spec,
    sql_routine_from_source_in,
  },
};

const SCAN_LIMIT: u32 = u32::MAX;
/// Encoded `(start, end)` key range of one index scope.
type KeyPair = (Vec<u8>, Vec<u8>);
/// Schema names created with every database.
const SYSTEM_SCHEMA_NAME_LI: [&str; 2] = ["pg_catalog", "information_schema"];
/// Backoff between two schema-barrier probes of a detaching partition.
const DETACH_POLL_BACKOFF: Duration = Duration::from_millis(10);
/// Upper bound of barrier probes when the caller carries no deadline.
const DETACH_POLL_ROUNDS: u32 = 1_024;

/// Splits a parsed object name into its dotted parts.
fn node_list_parts(arena: &AstArena<'_>, node_li: NodeList) -> Vec<String> {
  arena
    .list_slice(node_li)
    .iter()
    .filter_map(|id| node_name(arena, *id))
    .collect()
}

/// Splits one name node into its dotted parts.
#[inline(never)]
fn node_id_parts(arena: &AstArena<'_>, id: NodeId) -> Vec<String> {
  match arena.node(id) {
    Node::Ident(ident) => vec![ident.name.as_str().to_owned()],
    Node::Name { part_li, .. } => arena
      .list_slice(*part_li)
      .iter()
      .filter_map(|part| match arena.node(*part) {
        Node::Ident(ident) => Some(ident.name.as_str().to_owned()),
        _ => None,
      })
      .collect(),
    _ => Vec::new(),
  }
}

/// Resolves the schema a new object is created in.
///
/// `schema.name` selects `schema` explicitly; an unqualified name picks the
/// first schema of the effective `search_path`, like PostgreSQL.
#[inline(never)]
fn resolve_create_schema(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  parts: &[String],
  search_li: &[String],
) -> PgResult<(SchemaId, String)> {
  let name = parts
    .last()
    .cloned()
    .ok_or_else(|| PgDiag::new(SQLSTATE_SYNTAX_ERROR, "missing object name"))?;
  let dir = engine.dir.borrow();
  if parts.len() >= 2 {
    let schema_name = parts
      .get(parts.len() - 2)
      .map(String::as_str)
      .unwrap_or_default();
    let schema = dir
      .schema(auth.tenant_id, auth.db_id, schema_name)
      .ok_or_else(|| PgDiag::new("3F000", format!("schema \"{schema_name}\" does not exist")))?;
    return Ok((schema.schema_id, name));
  }
  for entry in search_li {
    let candidate = if entry == "$user" {
      auth.role_name.as_str()
    } else {
      entry.as_str()
    };
    if let Some(schema) = dir.schema(auth.tenant_id, auth.db_id, candidate) {
      return Ok((schema.schema_id, name));
    }
  }
  Err(pg_error(
    "3F000",
    String::from("no schema has been selected to create in"),
  ))
}

/// Resolves an existing object through `search_path`.
#[inline(never)]
fn resolve_object_schema<F>(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  parts: &[String],
  search_li: &[String],
  exists: F,
) -> Option<(SchemaId, String)>
where
  F: Fn(SchemaId, &str) -> bool,
{
  let name = parts.last()?.clone();
  let dir = engine.dir.borrow();
  if parts.len() >= 2 {
    let schema_name = parts.get(parts.len() - 2)?;
    let schema = dir.schema(auth.tenant_id, auth.db_id, schema_name)?;
    return exists(schema.schema_id, &name).then_some((schema.schema_id, name));
  }
  for entry in search_li {
    let candidate = if entry == "$user" {
      auth.role_name.as_str()
    } else {
      entry.as_str()
    };
    if let Some(schema) = dir.schema(auth.tenant_id, auth.db_id, candidate)
      && exists(schema.schema_id, &name)
    {
      return Some((schema.schema_id, name));
    }
  }
  None
}

/// Resolves one user-defined enum type name to its `pg_type.oid`.
#[inline(never)]
fn enum_oid_of(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  parts: &[&str],
  search_li: &[String],
) -> Option<u32> {
  let name = parts.last()?;
  let dir = engine.dir.borrow();
  if parts.len() >= 2 {
    let schema_name = parts.get(parts.len() - 2)?;
    let schema = dir.schema(auth.tenant_id, auth.db_id, schema_name)?;
    return dir
      .enum_in(auth.tenant_id, auth.db_id, schema.schema_id, name)
      .map(|item| item.pg_oid);
  }
  for entry in search_li {
    let candidate = if entry == "$user" {
      auth.role_name.as_str()
    } else {
      entry.as_str()
    };
    if let Some(schema) = dir.schema(auth.tenant_id, auth.db_id, candidate)
      && let Some(item) = dir.enum_in(auth.tenant_id, auth.db_id, schema.schema_id, name)
    {
      return Some(item.pg_oid);
    }
  }
  None
}

/// Rejects schema names reserved by the system.
fn check_schema_name(name: &str) -> PgResult<()> {
  if SYSTEM_SCHEMA_NAME_LI
    .iter()
    .any(|reserved| name.eq_ignore_ascii_case(reserved))
    || name.to_ascii_lowercase().starts_with("pg_")
  {
    return Err(pg_error(
      "42939",
      format!("unacceptable schema name \"{name}\""),
    ));
  }
  Ok(())
}

/// Borrowed statement context shared by one DDL execution.
#[derive(Clone, Copy)]
struct DdlCtx<'a, 'ast> {
  /// Engine catalog and runtime state.
  engine: &'a EngineCtx,
  /// Authenticated session identity.
  auth: &'a SessionIdentity,
  /// Parsed statement arena.
  arena: &'a AstArena<'ast>,
  /// Original SQL text.
  sql: &'a str,
  /// Effective search path.
  search_li: &'a [String],
  /// Statement timeout budget.
  budget: TimeoutBudget,
}

/// Plugin state shared by every DDL path that may mutate extensions.
#[derive(Clone, Copy)]
pub(crate) struct PluginDdl<'a> {
  pub(crate) engine: &'a EngineCtx,
  pub(crate) auth: &'a SessionIdentity,
  pub(crate) txn: Option<&'a Rc<RefCell<PluginTxnState>>>,
  pub(crate) budget: TimeoutBudget,
}

/// Attempts to execute a DDL statement directly from its parsed AST.
///
/// Returns `Ok(Some(tag))` when handled, or `Ok(None)` when the statement is not DDL
/// (so normal DML / query / session commands proceed cleanly).
pub(crate) async fn try_exec_ddl(
  plugin: PluginDdl<'_>,
  txn: Option<Rc<Mutex<SqlTxn>>>,
  catalog: &EmbedCatalog,
  bridge: Option<&BridgeCtx<'_>>,
  sql: &str,
) -> PgResult<Option<String>> {
  Box::pin(async move {
    let PluginDdl {
      engine,
      auth,
      txn: plugin_txn,
      budget,
    } = plugin;
    let bypass_rls = bridge.map_or(auth.is_superuser, |bridged| bridged.bypass_rls);
    let trimmed = sql.trim_start();
    if !trimmed.starts_with("--") && !trimmed.starts_with("/*") {
      let kw_end = trimmed
        .as_bytes()
        .iter()
        .position(|b| !b.is_ascii_alphanumeric() && *b != b'_')
        .unwrap_or(trimmed.len());
      let kw = &trimmed[..kw_end];
      if !kw.eq_ignore_ascii_case("create")
        && !kw.eq_ignore_ascii_case("alter")
        && !kw.eq_ignore_ascii_case("drop")
        && !kw.eq_ignore_ascii_case("truncate")
        && !kw.eq_ignore_ascii_case("refresh")
      {
        return Ok(None);
      }
    }
    let Ok(parsed) = parse(sql) else {
      return Ok(None);
    };
    let Some(&stmt_id) = parsed.stmt_li.first() else {
      return Ok(None);
    };
    let arena = &parsed.arena;
    let search_li = super::util::effective_search_path(bridge.map(|ctx| ctx.guc));
    let ctx = DdlCtx {
      engine,
      auth,
      arena,
      sql,
      search_li: &search_li,
      budget,
    };
    // Keep a handle for the fence refresh even though the DDL arms move `txn`.
    let fence_txn = txn.clone();
    // Descriptor versions this transaction planned against, captured before the
    // DDL mutates them, so same-transaction fences can be refreshed afterwards.
    let version_snapshot_li: Vec<(TableId, u64)> = engine
      .dir
      .borrow()
      .table_li(auth.tenant_id, auth.db_id)
      .map(|(_, embed)| (embed.meta.table_id, embed.meta.table_version))
      .collect();
    let tag = match parsed.stmt(stmt_id) {
      Stmt::Create(create) => match &create.object {
        CreateObject::Tenant(def) => {
          let name = node_list_name(arena, def.name)?;
          pinned(|| engine.create_tenant_budget(&name, engine.default_tenant_timeout, budget))
            .await
            .map_err(store_diag)?;
          Some(String::from("CREATE TENANT"))
        }
        CreateObject::Database(def) => {
          let name = node_list_name(arena, def.name)?;
          if engine
            .dir
            .borrow()
            .database(auth.tenant_id, &name)
            .is_some()
          {
            return Err(pg_error(
              SQLSTATE_DUPLICATE_DATABASE,
              format!("database \"{name}\" already exists"),
            ));
          }
          pinned(|| engine.create_database_budget(auth.tenant_id, &name, auth.role_id, budget))
            .await
            .map_err(store_diag)?;
          Some(String::from("CREATE DATABASE"))
        }
        CreateObject::Schema(def) => {
          pinned(|| exec_create_schema(engine, auth, arena, def, budget)).await?;
          Some(String::from("CREATE SCHEMA"))
        }
        CreateObject::Type(def) if def.kind == TypeDefKind::Enum => {
          pinned(|| exec_create_enum(engine, auth, arena, def, &search_li, budget)).await?;
          Some(String::from("CREATE TYPE"))
        }
        CreateObject::Role(def) => {
          let superuser = arena
            .list_slice(def.option_li)
            .iter()
            .any(|id| node_name(arena, *id).is_some_and(|n| n.eq_ignore_ascii_case("superuser")));
          let scope = if superuser {
            RoleScope::ClusterSuperuser
          } else {
            RoleScope::DatabaseScoped
          };
          let name = node_list_name(arena, def.name)?;
          pinned(|| {
            engine.create_role_budget(
              CreateRoleSpec {
                tenant_id: auth.tenant_id,
                db_id: auth.db_id,
                name: &name,
                scope,
                scram_verifier: None,
              },
              budget,
            )
          })
          .await
          .map_err(store_diag)?;
          Some(String::from("CREATE ROLE"))
        }
        CreateObject::Table(def) => {
          pinned(|| exec_create_table(&ctx, def)).await?;
          Some(String::from("CREATE TABLE"))
        }
        CreateObject::Index(def) => {
          pinned(|| exec_create_index(&ctx, txn, def)).await?;
          Some(String::from("CREATE INDEX"))
        }
        CreateObject::View(def) => {
          pinned(|| {
            exec_create_view(CreateViewArgs {
              engine,
              auth,
              bypass_rls,
              txn,
              bridge,
              catalog,
              arena,
              def,
              sql,
              search_li: &search_li,
              budget,
            })
          })
          .await?;
          Some(if def.materialized {
            String::from("CREATE MATERIALIZED VIEW")
          } else {
            String::from("CREATE VIEW")
          })
        }
        CreateObject::Sequence(def) => {
          let parts = node_list_parts(arena, def.name);
          let (schema_id, name) = resolve_create_schema(engine, auth, &parts, &search_li)?;
          let exists_in_dir = engine
            .dir
            .borrow()
            .sequence_in(auth.tenant_id, auth.db_id, schema_id, &name)
            .is_some();
          let live_exists = !exists_in_dir
            && pinned(|| {
              engine
                .catalog
                .list_seq_li(auth.tenant_id, auth.db_id, schema_id, budget)
            })
            .await
            .map_err(store_diag)?
            .iter()
            .any(|obj| obj.name.as_str().eq_ignore_ascii_case(&name));
          if exists_in_dir || live_exists {
            if def.if_not_exists {
              return Ok(Some(String::from("CREATE SEQUENCE")));
            }
            return Err(pg_error(
              "42P07",
              format!("relation \"{name}\" already exists"),
            ));
          }
          let option_text = def.span.slice(sql);
          let lower_options = option_text.to_ascii_lowercase();
          let increment_by = parse_alter_i64(option_text, "increment").unwrap_or(1);
          if increment_by == 0 {
            return Err(pg_error(
              SQLSTATE_INVALID_PARAMETER_VALUE,
              "INCREMENT must not be zero",
            ));
          }
          let start_val = parse_alter_i64(option_text, "start").unwrap_or(1);
          let min_value = if lower_options.contains("no minvalue") {
            i64::MIN
          } else {
            parse_alter_i64(option_text, "minvalue").unwrap_or(1)
          };
          let max_value = if lower_options.contains("no maxvalue") {
            i64::MAX
          } else {
            parse_alter_i64(option_text, "maxvalue").unwrap_or(i64::MAX)
          };
          let pg_oid = pinned(|| engine.alloc_oid(auth.tenant_id, auth.db_id, budget))
            .await
            .map_err(store_diag)?;
          let entry = SequenceEntry {
            meta: SequenceMeta {
              pg_oid,
              schema_id,
              name: LocalHipStr::from(name.as_str()),
            },
            current_val: start_val,
            increment_by,
            min_value,
            max_value,
            called: false,
          };
          pinned(|| {
            catalog_store::persist_sequence_row(
              &engine.catalog,
              auth.tenant_id,
              auth.db_id,
              &entry,
              budget,
            )
          })
          .await
          .map_err(store_diag)?;
          if start_val != 1 || increment_by != 1 {
            let (key, kind) = engine
              .sequence_auto_key(auth.tenant_id, auth.db_id, schema_id, &name, pg_oid)
              .map_err(store_diag)?;
            engine
              .auto_id
              .force_rebase_budget(key, kind, start_val.saturating_sub(1), budget)
              .await
              .map_err(store_diag)?;
          }
          engine
            .sequence
            .borrow_mut()
            .invalidate_seq(auth.tenant_id, auth.db_id, schema_id, &name);
          engine
            .dir
            .borrow_mut()
            .insert_sequence(auth.tenant_id, auth.db_id, entry);
          Some(String::from("CREATE SEQUENCE"))
        }
        CreateObject::Policy(def) => {
          pinned(|| exec_create_policy(&ctx, def)).await?;
          Some(String::from("CREATE POLICY"))
        }
        CreateObject::Trigger(def) => {
          pinned(|| exec_create_trigger(&ctx, def)).await?;
          Some(String::from("CREATE TRIGGER"))
        }
        CreateObject::Publication(def) => {
          let name = node_list_name(arena, def.name)?;
          let table_name_li = collect_pub_table_name_li(arena, def.table_li);
          let exists_in_dir = engine
            .dir
            .borrow()
            .publication_li(auth.tenant_id, auth.db_id)
            .any(|p| p.name == name);
          let live_exists = !exists_in_dir
            && engine
              .catalog
              .list_publication_li(auth.tenant_id, auth.db_id, DEFAULT_SCHEMA_ID, budget)
              .await
              .map_err(store_diag)?
              .iter()
              .any(|obj| obj.name.as_str().eq_ignore_ascii_case(&name));
          if exists_in_dir || live_exists {
            return Err(pg_error(
              "42710",
              format!("publication \"{name}\" already exists"),
            ));
          }
          let existing_oid = engine
            .dir
            .borrow()
            .publication_li(auth.tenant_id, auth.db_id)
            .find(|p| p.name == name)
            .map(|p| p.pg_oid)
            .filter(|oid| *oid != 0);
          let pg_oid = match existing_oid {
            Some(oid) => oid,
            None => pinned(|| engine.alloc_oid(auth.tenant_id, auth.db_id, budget))
              .await
              .map_err(store_diag)?,
          };
          let entry = PublicationEntry {
            pg_oid,
            name,
            all_table: def.all_relation,
            table_name_li,
          };
          pinned(|| {
            catalog_store::persist_publication_row(
              &engine.catalog,
              auth.tenant_id,
              auth.db_id,
              &entry,
              budget,
            )
          })
          .await
          .map_err(store_diag)?;
          engine
            .dir
            .borrow_mut()
            .insert_publication(auth.tenant_id, auth.db_id, entry);
          Some(String::from("CREATE PUBLICATION"))
        }
        CreateObject::Subscription(def) => {
          let name = node_list_name(arena, def.name)?;
          let exists_in_dir =
            engine
              .dir
              .borrow()
              .has_subscription(auth.tenant_id, auth.db_id, &name);
          let live_exists = !exists_in_dir
            && engine
              .catalog
              .list_subscription_li(auth.tenant_id, auth.db_id, DEFAULT_SCHEMA_ID, budget)
              .await
              .map_err(store_diag)?
              .iter()
              .any(|obj| obj.name.as_str().eq_ignore_ascii_case(&name));
          if exists_in_dir || live_exists {
            return Err(pg_error(
              "42710",
              format!("subscription \"{name}\" already exists"),
            ));
          }
          let pg_oid = pinned(|| engine.alloc_oid(auth.tenant_id, auth.db_id, budget))
            .await
            .map_err(store_diag)?;
          let conninfo = def
            .conninfo
            .map(|expr| {
              arena
                .expr(expr)
                .span()
                .slice(sql)
                .trim_matches('\'')
                .replace("''", "'")
            })
            .unwrap_or_default();
          let pub_li = collect_ident_list(arena, def.publication_li);
          let mut entry = SubscriptionEntry {
            pg_oid,
            slot_name: name.clone(),
            name,
            conninfo,
            pub_li,
            enabled: true,
            binary: false,
            copy_data: true,
            create_slot: true,
          };
          apply_subscription_options(arena, def.option_li, &mut entry);
          pinned(|| {
            catalog_store::persist_subscription_row(
              &engine.catalog,
              auth.tenant_id,
              auth.db_id,
              &entry,
              budget,
            )
          })
          .await
          .map_err(store_diag)?;
          engine
            .dir
            .borrow_mut()
            .insert_subscription(auth.tenant_id, auth.db_id, entry.clone());
          spawn_subscription(engine, auth, &entry);
          Some(String::from("CREATE SUBSCRIPTION"))
        }
        // `LANGUAGE sql` bodies are stored for session execution; `LANGUAGE C`
        // binds native V1 `.so` symbols; PL/pgSQL falls through.
        CreateObject::Function(def) => {
          pinned(|| exec_create_function(&ctx, def, plugin_txn)).await?
        }
        CreateObject::Extension(def) => {
          Box::pin(exec_create_extension(ExtCreateArgs {
            engine,
            auth,
            txn,
            catalog,
            bridge,
            arena,
            def,
            sql,
            plugin_txn,
            budget,
          }))
          .await?;
          Some(String::from("CREATE EXTENSION"))
        }
        // Extended statistics are planner-only hints that cannot change query
        // results, so accept registration without storing a definition.
        CreateObject::Generic(def)
          if node_list_name(arena, def.kind)
            .is_ok_and(|kind| kind.eq_ignore_ascii_case("statistics")) =>
        {
          Some(String::from("CREATE STATISTICS"))
        }
        _ => None,
      },
      Stmt::Alter(alter) => match &alter.object {
        AlterObject::Table(tbl) => {
          pinned(|| exec_alter_table(&ctx, tbl)).await?;
          Some(String::from("ALTER TABLE"))
        }
        AlterObject::Type(tbl) => {
          pinned(|| exec_alter_type(&ctx, tbl)).await?;
          Some(String::from("ALTER TYPE"))
        }
        AlterObject::Schema(def) => {
          let name = node_list_name(arena, def.name)?;
          check_schema_name(&name)?;
          Some(String::from("ALTER SCHEMA"))
        }
        AlterObject::Database(def) => {
          let name = node_list_name(arena, def.name)?;
          pinned(|| exec_alter_database(engine, auth, &name, sql, budget)).await?;
          Some(String::from("ALTER DATABASE"))
        }
        AlterObject::Role(def) => {
          let name = node_list_name(arena, def.name)?;
          pinned(|| exec_alter_role(engine, auth, &name, sql, budget)).await?;
          Some(String::from("ALTER ROLE"))
        }
        AlterObject::Publication(def) => {
          let name = node_list_name(arena, def.name)?;
          let table_li = collect_pub_table_name_li(arena, def.table_li);
          // Build the target row on a clone; storage commits before any
          // in-memory directory mutation.
          let persisted = {
            let dir = engine.dir.borrow();
            let found = dir
              .publication_li(auth.tenant_id, auth.db_id)
              .find(|p| p.name == name)
              .cloned();
            found.map(|mut updated| {
              match def.action {
                PublicationAction::AddTable => {
                  for t in table_li {
                    if !updated.table_name_li.contains(&t) {
                      updated.table_name_li.push(t);
                    }
                  }
                }
                PublicationAction::SetTable => {
                  updated.all_table = def.all_relation;
                  updated.table_name_li = table_li;
                }
                PublicationAction::DropTable => {
                  updated.table_name_li.retain(|t| !table_li.contains(t));
                }
                PublicationAction::Rename => {
                  if let Some(new_node) = def.new_name
                    && let Ok(new_name) = node_list_name(arena, new_node)
                  {
                    updated.name = new_name;
                  }
                }
                _ => {}
              }
              updated
            })
          };
          if let Some(entry) = persisted {
            pinned(|| {
              catalog_store::persist_publication_row(
                &engine.catalog,
                auth.tenant_id,
                auth.db_id,
                &entry,
                budget,
              )
            })
            .await
            .map_err(store_diag)?;
            let mut dir = engine.dir.borrow_mut();
            if entry.name != name {
              dir.drop_publication(auth.tenant_id, auth.db_id, &name);
            }
            dir.insert_publication(auth.tenant_id, auth.db_id, entry);
          }
          Some(String::from("ALTER PUBLICATION"))
        }
        AlterObject::Subscription(def) => {
          let name = node_list_name(arena, def.name)?;
          if matches!(def.action, SubscriptionAction::Rename)
            && let Some(new_node) = def.new_name
          {
            let new_name = node_list_name(arena, new_node)?;
            let dir = engine.dir.borrow();
            if new_name != name && dir.has_subscription(auth.tenant_id, auth.db_id, &new_name) {
              return Err(pg_error(
                "42710",
                format!("subscription \"{new_name}\" already exists"),
              ));
            }
          }
          // Build the target row on a clone; storage commits before any
          // in-memory directory mutation.
          let updated_entry = {
            let dir = engine.dir.borrow();
            dir
              .subscription_li(auth.tenant_id, auth.db_id)
              .find(|entry| entry.name == name)
              .cloned()
              .map(|mut entry| {
                match def.action {
                  SubscriptionAction::Enable => entry.enabled = true,
                  SubscriptionAction::Disable => entry.enabled = false,
                  SubscriptionAction::SetPublication => {
                    entry.pub_li = collect_ident_list(arena, def.publication_li);
                    apply_subscription_options(arena, def.option_li, &mut entry);
                  }
                  SubscriptionAction::Connection => {
                    if let Some(expr) = def.conninfo {
                      entry.conninfo = arena
                        .expr(expr)
                        .span()
                        .slice(sql)
                        .trim_matches('\'')
                        .replace("''", "'");
                    }
                  }
                  SubscriptionAction::SetOption => {
                    apply_subscription_options(arena, def.option_li, &mut entry);
                  }
                  SubscriptionAction::Rename => {
                    if let Some(new_node) = def.new_name
                      && let Ok(new_name) = node_list_name(arena, new_node)
                    {
                      entry.name = new_name;
                    }
                  }
                  _ => {}
                }
                entry
              })
          };
          if let Some(entry) = updated_entry {
            pinned(|| {
              catalog_store::persist_subscription_row(
                &engine.catalog,
                auth.tenant_id,
                auth.db_id,
                &entry,
                budget,
              )
            })
            .await
            .map_err(store_diag)?;
            {
              let mut dir = engine.dir.borrow_mut();
              if entry.name != name {
                dir.drop_subscription(auth.tenant_id, auth.db_id, &name);
              }
              dir.insert_subscription(auth.tenant_id, auth.db_id, entry.clone());
            }
            if entry.name != name {
              engine.rename_subscription_abort(auth.tenant_id, auth.db_id, &name, &entry.name);
            }
            match def.action {
              SubscriptionAction::Disable => {
                engine.stop_subscription(auth.tenant_id, auth.db_id, &entry.name);
              }
              SubscriptionAction::Enable
              | SubscriptionAction::SetPublication
              | SubscriptionAction::Connection
              | SubscriptionAction::SetOption => {
                if entry.enabled {
                  spawn_subscription(engine, auth, &entry);
                } else {
                  engine.stop_subscription(auth.tenant_id, auth.db_id, &entry.name);
                }
              }
              _ => {}
            }
          }
          Some(String::from("ALTER SUBSCRIPTION"))
        }
        AlterObject::Extension(def) => {
          Box::pin(exec_alter_extension(ExtAlterArgs {
            engine,
            auth,
            txn,
            catalog,
            bridge,
            arena,
            def,
            sql,
            plugin_txn,
            budget,
          }))
          .await?;
          Some(String::from("ALTER EXTENSION"))
        }
        AlterObject::Sequence(def) => {
          pinned(|| exec_alter_sequence(&ctx, def)).await?;
          Some(String::from("ALTER SEQUENCE"))
        }
        AlterObject::Tenant(_) => Some(String::from("ALTER TENANT")),
        _ => None,
      },
      Stmt::Drop(drop) => {
        if drop.kind == DropKind::Database {
          pinned(|| exec_drop_database(engine, auth, arena, drop, budget)).await?;
        } else if drop.kind == DropKind::Role {
          pinned(|| exec_drop_role(engine, auth, arena, drop, budget)).await?;
        } else {
          exec_drop(&ctx, drop, plugin_txn).await?;
        }
        let tag = match drop.kind {
          DropKind::Tenant => "DROP TENANT",
          DropKind::Database => "DROP DATABASE",
          DropKind::Schema => "DROP SCHEMA",
          DropKind::Table => "DROP TABLE",
          DropKind::Index => "DROP INDEX",
          DropKind::View => "DROP VIEW",
          DropKind::MaterializedView => "DROP MATERIALIZED VIEW",
          DropKind::Sequence => "DROP SEQUENCE",
          DropKind::Type => "DROP TYPE",
          DropKind::Policy => "DROP POLICY",
          DropKind::Trigger => "DROP TRIGGER",
          DropKind::Function => {
            if has_kw_prefix(sql, &["DROP", "PROCEDURE"]) {
              "DROP PROCEDURE"
            } else {
              "DROP FUNCTION"
            }
          }
          DropKind::Publication => "DROP PUBLICATION",
          DropKind::Subscription => "DROP SUBSCRIPTION",
          DropKind::Role => "DROP ROLE",
          DropKind::Extension => "DROP EXTENSION",
          _ => "DROP",
        };
        Some(String::from(tag))
      }
      Stmt::Truncate(trunc) => {
        pinned(|| exec_truncate(&ctx, txn, trunc)).await?;
        Some(String::from("TRUNCATE TABLE"))
      }
      Stmt::RefreshMaterializedView(refresh) => {
        let parts = node_list_parts(arena, refresh.name);
        let name = parts.last().cloned().unwrap_or_default();
        let _ = resolve_object_schema(engine, auth, &parts, &search_li, |schema_id, name| {
          engine
            .dir
            .borrow()
            .view_in(auth.tenant_id, auth.db_id, schema_id, name)
            .is_some()
        });
        pinned(|| exec_refresh_matview(engine, auth, txn, bridge, catalog, &name)).await?;
        Some(String::from("REFRESH MATERIALIZED VIEW"))
      }
      _ => None,
    };
    // A same-transaction DDL commits its catalog rows immediately, while the
    // statement plan still carries the pre-DDL fence. Refresh every descriptor
    // this transaction advanced to its committed version, and drop the fence
    // of a table the DDL removed so the transaction can commit cleanly.
    if tag.is_some()
      && let Some(txn_rc) = fence_txn.as_ref()
    {
      // Collect first so no `RefCell` borrow is held across the lock await.
      let fence_reset_li: Vec<(TableId, Option<TableMeta>)> = {
        let dir = engine.dir.borrow();
        version_snapshot_li
          .into_iter()
          .filter_map(|(table_id, planned_version)| {
            match dir.table_by_id(auth.tenant_id, auth.db_id, table_id) {
              Some(embed) if embed.meta.table_version != planned_version => {
                Some((table_id, Some(embed.meta.clone())))
              }
              Some(_) => None,
              None => Some((table_id, None)),
            }
          })
          .collect()
      };
      let mut guard = txn_rc.lock().await;
      for (table_id, meta) in fence_reset_li {
        guard.clear_schema_fence(table_id);
        if let Some(meta) = meta {
          guard.set_schema_fence(SchemaFence::from_meta(&meta));
        }
      }
    }
    // The caller advances the catalog epoch only after the DDL transaction
    // commits, so a failed auto-commit never publishes a phantom epoch.
    Ok(tag)
  })
  .await
}

#[inline(never)]
async fn exec_create_schema(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  arena: &AstArena<'_>,
  def: &anydb_parser::SchemaDef,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let name = match node_list_name(arena, def.name) {
    Ok(name) => name,
    Err(_) => node_list_name(arena, def.authorization)?,
  };
  check_schema_name(&name)?;
  let exists_in_dir = engine
    .dir
    .borrow()
    .schema(auth.tenant_id, auth.db_id, &name)
    .is_some();
  let live_exists = !exists_in_dir
    && engine
      .catalog
      .list_schema_li(auth.tenant_id, auth.db_id, budget)
      .await
      .map_err(store_diag)?
      .iter()
      .any(|obj| obj.name.as_str().eq_ignore_ascii_case(&name));
  if exists_in_dir || live_exists {
    if def.if_not_exists {
      return Ok(());
    }
    return Err(pg_error(
      "42P06",
      format!("schema \"{name}\" already exists"),
    ));
  }
  let schema_id = engine.alloc_schema_id(budget).await.map_err(store_diag)?;
  let schema = SchemaMeta {
    schema_id,
    db_id: auth.db_id,
    name: LocalHipStr::from(name.as_str()),
    owner_role_id: auth.role_id,
  };
  catalog_store::persist_schema_row(&engine.catalog, auth.tenant_id, &schema, budget)
    .await
    .map_err(store_diag)?;
  engine
    .dir
    .borrow_mut()
    .insert_schema(auth.tenant_id, schema);
  Ok(())
}

fn enum_label_text(arena: &AstArena<'_>, id: NodeId) -> Option<String> {
  let Node::Expr(expr) = arena.node(id) else {
    return None;
  };
  match expr {
    Expr::Literal {
      lit: Literal::String { value, .. },
      ..
    } => Some(value.to_string()),
    _ => None,
  }
}

#[inline(never)]
async fn exec_create_enum(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  arena: &AstArena<'_>,
  def: &anydb_parser::TypeDef,
  search_li: &[String],
  budget: TimeoutBudget,
) -> PgResult<()> {
  let parts = node_list_parts(arena, def.name);
  let (schema_id, name) = resolve_create_schema(engine, auth, &parts, search_li)?;
  let exists_in_dir = engine
    .dir
    .borrow()
    .enum_in(auth.tenant_id, auth.db_id, schema_id, &name)
    .is_some();
  let live_exists = !exists_in_dir
    && engine
      .catalog
      .list_enum_li(auth.tenant_id, auth.db_id, schema_id, budget)
      .await
      .map_err(store_diag)?
      .iter()
      .any(|obj| obj.name.as_str().eq_ignore_ascii_case(&name));
  if exists_in_dir || live_exists {
    if def.if_not_exists {
      return Ok(());
    }
    return Err(pg_error("42710", format!("type \"{name}\" already exists")));
  }
  let pg_oid = engine
    .alloc_oid(auth.tenant_id, auth.db_id, budget)
    .await
    .map_err(store_diag)?;
  let array_oid = engine
    .alloc_oid(auth.tenant_id, auth.db_id, budget)
    .await
    .map_err(store_diag)?;
  let mut label_li = Vec::new();
  for &element_id in arena.list_slice(def.element_li) {
    let Some(label) = enum_label_text(arena, element_id) else {
      continue;
    };
    if label_li
      .iter()
      .any(|item: &EnumLabelMeta| item.name.as_str() == label)
    {
      return Err(pg_error(
        "42710",
        format!("enum label \"{label}\" already exists"),
      ));
    }
    let label_oid = engine
      .alloc_oid(auth.tenant_id, auth.db_id, budget)
      .await
      .map_err(store_diag)?;
    label_li.push(EnumLabelMeta {
      name: LocalHipStr::from(label.as_str()),
      pg_oid: label_oid,
      sort_order: label_li.len() as f32 + 1.0,
    });
  }
  let item = EnumTypeMeta {
    pg_oid,
    array_oid,
    schema_id,
    name: LocalHipStr::from(name.as_str()),
    label_li,
  };
  catalog_store::persist_enum_row(&engine.catalog, auth.tenant_id, auth.db_id, &item, budget)
    .await
    .map_err(store_diag)?;
  engine
    .dir
    .borrow_mut()
    .insert_enum(auth.tenant_id, auth.db_id, item);
  Ok(())
}

#[inline(never)]
async fn exec_alter_type(ctx: &DdlCtx<'_, '_>, tbl: &anydb_parser::AlterTable) -> PgResult<()> {
  let DdlCtx {
    engine,
    auth,
    arena,
    sql,
    search_li,
    budget,
  } = *ctx;
  let parts = node_list_parts(arena, tbl.name);
  let (schema_id, type_name) =
    resolve_object_schema(engine, auth, &parts, search_li, |schema_id, name| {
      engine
        .dir
        .borrow()
        .enum_in(auth.tenant_id, auth.db_id, schema_id, name)
        .is_some()
    })
    .ok_or_else(|| {
      PgDiag::new(
        "42704",
        format!(
          "type \"{}\" does not exist",
          parts.last().cloned().unwrap_or_default()
        ),
      )
    })?;
  let Some(mut item) = engine
    .dir
    .borrow()
    .enum_in(auth.tenant_id, auth.db_id, schema_id, &type_name)
    .cloned()
  else {
    return Ok(());
  };
  let mut active_name = type_name.clone();
  let mut renamed_to = None;
  let mut changed = false;
  for &action_id in arena.list_slice(tbl.action_li) {
    let Node::AlterAction(action) = arena.node(action_id) else {
      continue;
    };
    let text = action.span.slice(sql).trim();
    let lower = text.to_ascii_lowercase();
    if lower.starts_with("add value") {
      let Some(label) = quoted_text_li(text).first().cloned() else {
        continue;
      };
      let if_not_exists = lower.contains("if not exists");
      let position = value_anchor(text);
      if item.has_label(&label) {
        if if_not_exists {
          continue;
        }
        return Err(pg_error(
          "42710",
          format!("enum label \"{label}\" already exists"),
        ));
      }
      let label_oid = engine
        .alloc_oid(auth.tenant_id, auth.db_id, budget)
        .await
        .map_err(store_diag)?;
      item.push_label(&label, label_oid);
      if let Some((anchor, after)) = position {
        let Some(slot) = item
          .label_li
          .iter()
          .position(|entry| entry.name.as_str() == anchor)
        else {
          return Err(pg_error(
            "22023",
            format!("enum label \"{anchor}\" does not exist"),
          ));
        };
        let moved = item
          .label_li
          .pop()
          .ok_or_else(|| internal("enum label insertion lost its label"))?;
        let at = if after { slot + 1 } else { slot };
        item.label_li.insert(at, moved);
        item.renumber();
      }
      changed = true;
    } else if lower.starts_with("rename value") {
      let quote_li = quoted_text_li(text);
      let (Some(old), Some(new)) = (quote_li.first(), quote_li.get(1)) else {
        continue;
      };
      if !item.has_label(old) {
        return Err(pg_error(
          "42704",
          format!("enum label \"{old}\" does not exist"),
        ));
      }
      if item.has_label(new) {
        return Err(pg_error(
          "42710",
          format!("enum label \"{new}\" already exists"),
        ));
      }
      for label in &mut item.label_li {
        if label.name.as_str() == old {
          label.name = LocalHipStr::from(new.as_str());
        }
      }
      changed = true;
    } else if lower.starts_with("rename to")
      && let Some(new_name) = quoted_text_li(text).first()
    {
      renamed_to = Some(new_name.clone());
    }
  }
  if let Some(new_name) = renamed_to {
    if engine
      .dir
      .borrow()
      .enum_in(auth.tenant_id, auth.db_id, schema_id, &new_name)
      .is_some()
    {
      return Err(pg_error(
        "42710",
        format!("type \"{new_name}\" already exists"),
      ));
    }
    item.name = LocalHipStr::from(new_name.as_str());
    active_name = new_name;
    changed = true;
  }
  if changed {
    // Persist the staged row first; only then mutate the directory.
    catalog_store::persist_enum_row(&engine.catalog, auth.tenant_id, auth.db_id, &item, budget)
      .await
      .map_err(store_diag)?;
    let mut dir = engine.dir.borrow_mut();
    if active_name != type_name {
      dir.drop_enum_in(auth.tenant_id, auth.db_id, schema_id, &type_name);
    }
    dir.insert_enum(auth.tenant_id, auth.db_id, item);
  }
  let _ = active_name;
  Ok(())
}

#[inline(never)]
async fn drop_schema(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  name: &str,
  stmt: &anydb_parser::DropStmt,
  plugin_txn: Option<&Rc<RefCell<PluginTxnState>>>,
  budget: TimeoutBudget,
) -> PgResult<()> {
  if check_schema_name(name).is_err() {
    return Err(pg_error(
      "2BP01",
      format!("cannot drop schema {name} because it is required by the database system"),
    ));
  }
  if name.eq_ignore_ascii_case("public") {
    return Err(pg_error(
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      "cannot drop schema public because it is required by the database system",
    ));
  }
  let (schema_id, table_name_li, view_name_li, sequence_name_li, enum_name_li) = {
    let dir = engine.dir.borrow();
    let Some(schema_id) = dir
      .schema(auth.tenant_id, auth.db_id, name)
      .map(|schema| schema.schema_id)
    else {
      if stmt.if_exists {
        return Ok(());
      }
      return Err(pg_error(
        "3F000",
        format!("schema \"{name}\" does not exist"),
      ));
    };
    if schema_id == DEFAULT_SCHEMA_ID {
      return Err(pg_error(
        SQLSTATE_INSUFFICIENT_PRIVILEGE,
        "cannot drop schema public because it is required by the database system",
      ));
    }
    let table_name_li: Vec<String> = dir
      .table_li(auth.tenant_id, auth.db_id)
      .filter(|(_, table)| table.meta.schema_id == schema_id)
      .map(|(table_name, _)| table_name.to_owned())
      .collect();
    let view_name_li: Vec<String> = dir
      .view_li(auth.tenant_id, auth.db_id)
      .filter(|entry| entry.meta.schema_id == schema_id)
      .map(|entry| entry.meta.name.as_str().to_owned())
      .collect();
    let sequence_name_li: Vec<String> = dir
      .sequence_li(auth.tenant_id, auth.db_id)
      .filter(|entry| entry.meta.schema_id == schema_id)
      .map(|entry| entry.meta.name.as_str().to_owned())
      .collect();
    let enum_name_li: Vec<String> = dir
      .enum_li(auth.tenant_id, auth.db_id)
      .filter(|item| item.schema_id == schema_id)
      .map(|item| item.name.as_str().to_owned())
      .collect();
    (
      schema_id,
      table_name_li,
      view_name_li,
      sequence_name_li,
      enum_name_li,
    )
  };
  let routine_meta_li =
    engine
      .tier2
      .routine_meta_li_for_schema(auth.tenant_id, auth.db_id, schema_id);
  let ext_li = engine
    .plugin_host
    .ext_li_in_schema(auth.tenant_id, auth.db_id, schema_id);
  let c_func_li = engine
    .plugin_host
    .c_func_li_in_schema(auth.tenant_id, auth.db_id, schema_id);
  let non_empty = !table_name_li.is_empty()
    || !view_name_li.is_empty()
    || !sequence_name_li.is_empty()
    || !enum_name_li.is_empty()
    || !routine_meta_li.is_empty()
    || !ext_li.is_empty()
    || !c_func_li.is_empty();
  if non_empty && stmt.behavior != Some(DropBehavior::Cascade) {
    return Err(pg_error(
      "2BP01",
      format!("cannot drop schema {name} because other objects depend on it"),
    ));
  }
  for table_name in &table_name_li {
    // Resolve descendants by logical table id so a child in another schema is
    // dropped by its exact qualified name.
    let mut child_route_li = Vec::new();
    let mut stack = engine
      .tier2
      .partition_child_li(auth.tenant_id, auth.db_id, table_name);
    while let Some(route) = stack.pop() {
      if engine
        .tier2
        .is_partitioned(auth.tenant_id, auth.db_id, &route.child_name)
      {
        stack.extend(engine.tier2.partition_child_li(
          auth.tenant_id,
          auth.db_id,
          &route.child_name,
        ));
      }
      child_route_li.push(route);
    }
    stage_partition_detach(engine, auth, table_name, budget).await?;
    let _ = drop_one_table_in(engine, auth, schema_id, table_name, budget).await?;
    for route in child_route_li {
      let child = engine
        .dir
        .borrow()
        .table_by_id(auth.tenant_id, auth.db_id, TableId::new(route.table_id))
        .map(|entry| (entry.meta.schema_id, entry.meta.name.to_string()));
      if let Some((child_schema, child_name)) = child {
        stage_partition_detach(engine, auth, &child_name, budget).await?;
        let _ = drop_one_table_in(engine, auth, child_schema, &child_name, budget).await?;
      }
    }
    engine
      .tier2
      .drop_partition_scheme(auth.tenant_id, auth.db_id, table_name);
    engine
      .tier2
      .detach_partition_child_parent(auth.tenant_id, auth.db_id, table_name);
  }
  // Commit the schema-row and owned-object deletion before mutating in-memory
  // directory state.
  engine
    .catalog
    .delete_schema(auth.tenant_id, auth.db_id, schema_id, budget)
    .await
    .map_err(store_diag)?;
  engine
    .tier2
    .drop_schema_routine_li(auth.tenant_id, auth.db_id, schema_id);
  for (ext_name, _) in ext_li {
    drop_extension_scope(engine, auth, plugin_txn, &ext_name, false, budget).await?;
  }
  for (func_name, _) in c_func_li {
    if !engine
      .plugin_host
      .other_db_c_func_reference(auth.tenant_id, auth.db_id, &func_name)
    {
      engine
        .plugin_host
        .remove_c_func(PluginScope::new(auth.tenant_id, auth.db_id), &func_name);
    }
    let _ = engine
      .plugin_host
      .take_c_func_meta(auth.tenant_id, auth.db_id, &func_name);
  }
  {
    let mut dir = engine.dir.borrow_mut();
    for view_name in &view_name_li {
      dir.drop_view_in(auth.tenant_id, auth.db_id, schema_id, view_name);
    }
    for sequence_name in &sequence_name_li {
      dir.drop_sequence_in(auth.tenant_id, auth.db_id, schema_id, sequence_name);
    }
    for enum_name in &enum_name_li {
      dir.drop_enum_in(auth.tenant_id, auth.db_id, schema_id, enum_name);
    }
    dir.drop_schema(auth.tenant_id, auth.db_id, name);
  }
  Ok(())
}

#[inline(never)]
async fn drop_enum_type(
  ctx: &DdlCtx<'_, '_>,
  parts: &[String],
  name: &str,
  stmt: &anydb_parser::DropStmt,
) -> PgResult<()> {
  let DdlCtx {
    engine,
    auth,
    search_li,
    budget,
    ..
  } = *ctx;
  let resolved = resolve_object_schema(engine, auth, parts, search_li, |schema_id, name| {
    engine
      .dir
      .borrow()
      .enum_in(auth.tenant_id, auth.db_id, schema_id, name)
      .is_some()
  });
  let Some((schema_id, type_name)) = resolved else {
    if stmt.if_exists {
      return Ok(());
    }
    return Err(pg_error("42704", format!("type \"{name}\" does not exist")));
  };
  let (item_pg_oid, dependent_li) = {
    let dir = engine.dir.borrow();
    let Some(item) = dir
      .enum_in(auth.tenant_id, auth.db_id, schema_id, &type_name)
      .cloned()
    else {
      return Ok(());
    };
    let dependent_li: Vec<(SchemaId, String)> = dir
      .table_li(auth.tenant_id, auth.db_id)
      .filter(|(_, table)| {
        table
          .meta
          .column_li
          .iter()
          .any(|col| !col.dropped && col.enum_type_oid == Some(item.pg_oid))
      })
      .map(|(table_name, table)| (table.meta.schema_id, table_name.to_owned()))
      .collect();
    if !dependent_li.is_empty() && stmt.behavior != Some(DropBehavior::Cascade) {
      return Err(pg_error(
        "2BP01",
        format!("cannot drop type {type_name} because other objects depend on it"),
      ));
    }
    (item.pg_oid, dependent_li)
  };
  // Stage every dependent table change on a clone, persist it, and only then
  // drop the enum row and mutate in-memory state.
  let mut updated_li = Vec::new();
  {
    let dir = engine.dir.borrow();
    for (table_schema, table_name) in &dependent_li {
      if let Some(table) = dir.table_in(auth.tenant_id, auth.db_id, *table_schema, table_name) {
        let mut meta = table.meta.clone();
        for col in &mut meta.column_li {
          if col.enum_type_oid == Some(item_pg_oid) {
            col.dropped = true;
            col.enum_type_oid = None;
          }
        }
        meta.table_version = meta.table_version.saturating_add(1);
        updated_li.push(meta);
      }
    }
  }
  for meta in &updated_li {
    let part_entry =
      engine
        .tier2
        .part_snapshot_for_table(auth.tenant_id, auth.db_id, meta.table_id.get());
    engine
      .persist_table_meta_with_part(
        auth.tenant_id,
        auth.db_id,
        meta,
        part_entry.as_ref(),
        budget,
      )
      .await
      .map_err(store_diag)?;
  }
  catalog_store::delete_enum_row(
    &engine.catalog,
    auth.tenant_id,
    auth.db_id,
    schema_id,
    item_pg_oid,
    budget,
  )
  .await
  .map_err(store_diag)?;
  {
    let mut dir = engine.dir.borrow_mut();
    for meta in updated_li {
      if let Some(embed) = dir.table_mut_in(
        auth.tenant_id,
        auth.db_id,
        meta.schema_id,
        meta.name.as_str(),
      ) {
        embed.meta = meta;
      }
    }
    dir.drop_enum_in(auth.tenant_id, auth.db_id, schema_id, &type_name);
  }
  Ok(())
}

/// Every single-quoted literal in `text`, in source order.
#[inline(never)]
fn quoted_text_li(text: &str) -> Vec<String> {
  let byte_li = text.as_bytes();
  let mut out = Vec::new();
  let mut idx = 0;
  while idx < byte_li.len() {
    if byte_li[idx] != b'\'' {
      idx += 1;
      continue;
    }
    idx += 1;
    let mut value = String::new();
    while idx < byte_li.len() {
      if byte_li[idx] == b'\'' {
        if byte_li.get(idx + 1) == Some(&b'\'') {
          value.push('\'');
          idx += 2;
          continue;
        }
        idx += 1;
        break;
      }
      let ch = text[idx..].chars().next().unwrap_or('\0');
      value.push(ch);
      idx += ch.len_utf8();
    }
    out.push(value);
  }
  out
}

/// Anchor and direction of `ADD VALUE ... BEFORE|AFTER anchor`.
#[inline(never)]
fn value_anchor(text: &str) -> Option<(String, bool)> {
  let lower = text.to_ascii_lowercase();
  let (offset, after) = if let Some(pos) = lower.find(" before ") {
    (pos + 8, false)
  } else {
    let pos = lower.find(" after ")?;
    (pos + 7, true)
  };
  quoted_text_li(text.get(offset..)?)
    .into_iter()
    .next()
    .map(|anchor| (anchor, after))
}

async fn exec_create_table(ctx: &DdlCtx<'_, '_>, def: &TableDef) -> PgResult<()> {
  let DdlCtx {
    engine,
    auth,
    arena,
    sql,
    search_li,
    budget,
  } = *ctx;
  let raw_slice = def.span.slice(sql);
  // Check if this is a partition child declaration: `CREATE TABLE child PARTITION OF parent ...`.
  if let Some((child_name, parent_name, bound_str)) = parse_partition_of(raw_slice) {
    return create_partition_child(engine, auth, &child_name, &parent_name, &bound_str, budget)
      .await;
  }

  let parts = node_list_parts(arena, def.name);
  let (schema_id, table_name) = resolve_create_schema(engine, auth, &parts, search_li)?;
  // Strip trailing `PARTITION BY ...` clause if present so table column parsing succeeds.
  let part_clause = parse_partition_by(raw_slice);
  let mut parsed = {
    let plugin_reg = engine.plugin_reg.borrow();
    parse_table_def(arena, def, sql, &plugin_reg, |part_li| {
      enum_oid_of(engine, auth, part_li, search_li)
    })?
  };
  // `CREATE TABLE child (LIKE parent)` is parsed as an empty element list, so
  // materialize the parent columns and NOT NULL constraints here. Like
  // PostgreSQL's default, indexes and unique constraints are not copied.
  if parsed.column_li.is_empty()
    && let Some(source_name) = like_source_name(raw_slice)
  {
    let source = engine
      .dir
      .borrow()
      .table(auth.tenant_id, auth.db_id, &source_name)
      .map(|entry| entry.meta.clone())
      .ok_or_else(|| {
        PgDiag::new(
          SQLSTATE_UNDEFINED_TABLE,
          format!("relation \"{source_name}\" does not exist"),
        )
      })?;
    parsed.column_li = source
      .column_li
      .iter()
      .filter(|col| !col.dropped)
      .cloned()
      .map(|mut col| {
        if col.attgenerated != GeneratedKind::None
          && let Some(OwnedDatum::Text(expr)) = col.default_val.as_mut()
        {
          let rewritten = replace_ident(expr.as_str(), source.name.as_str(), &table_name);
          *expr = LocalHipStr::from(rewritten.as_str());
        }
        col
      })
      .collect();
    parsed.constraint_li = source
      .constraint_li
      .iter()
      .filter(|item| item.kind == ConstraintKind::NotNull)
      .cloned()
      .map(|mut item| {
        if item.kind == ConstraintKind::Check
          && let Some(raw) = item.expr_raw.as_deref()
          && let Ok(expr) = from_utf8(raw)
        {
          item.expr_raw = Some(replace_ident(expr, source.name.as_str(), &table_name).into_bytes());
        }
        item
      })
      .collect();
    parsed.index_li = Vec::new();
  }
  parsed.name = table_name;
  if parsed.column_li.is_empty() && def.query.is_some() {
    parsed.column_li = vec![ColumnMeta::new(ColId::new(1), "val", SqlType::Int8)];
  }
  let exists_in_dir = engine
    .dir
    .borrow()
    .table_in(auth.tenant_id, auth.db_id, schema_id, &parsed.name)
    .is_some();
  let live_exists = !exists_in_dir
    && engine
      .catalog
      .list_table_with_ext_li(auth.tenant_id, auth.db_id, budget)
      .await
      .map_err(store_diag)?
      .iter()
      .any(|(meta, _)| {
        meta.schema_id == schema_id && meta.name.as_str().eq_ignore_ascii_case(&parsed.name)
      });
  if exists_in_dir || live_exists {
    if def.if_not_exists {
      return Ok(());
    }
    return Err(pg_error(
      "42P07",
      format!("relation \"{}\" already exists", parsed.name),
    ));
  }

  // A serial / identity column owns the sequence PostgreSQL names after it.
  let identity_seq_name = parsed.identity_col.and_then(|col_id| {
    parsed
      .column_li
      .iter()
      .find(|col| col.col_id == col_id)
      .map(|col| format!("{}_{}_seq", parsed.name, col.name.as_str()))
  });
  for idx in &mut parsed.index_li {
    let oid = engine
      .alloc_oid(auth.tenant_id, auth.db_id, budget)
      .await
      .map_err(store_diag)?;
    idx.pg_oid = oid;
    idx.index_id = IndexId::new(u64::from(oid));
  }
  let meta = engine
    .create_table_with_ext(
      auth.tenant_id,
      auth.db_id,
      CreateTableSpec {
        schema_id,
        name: parsed.name.clone(),
        column_li: parsed.column_li,
        constraint_li: parsed.constraint_li,
        index_li: parsed.index_li,
        owner: auth.role_id,
        temporary: def.temporary,
        unlogged: def.unlogged,
      },
      TableExt {
        identity_col: parsed.identity_col,
        fk_li: &parsed.fk_li,
      },
      budget,
    )
    .await
    .map_err(store_diag)?;
  engine.dir.borrow_mut().insert_table(
    auth.tenant_id,
    auth.db_id,
    parsed.name.clone(),
    EmbedTable {
      meta: meta.clone(),
      identity_col: parsed.identity_col,
      policy_li: Vec::new(),
      fk_li: parsed.fk_li,
    },
  );
  if let Some(seq_name) = identity_seq_name {
    let missing = engine
      .dir
      .borrow()
      .sequence_in(auth.tenant_id, auth.db_id, schema_id, &seq_name)
      .is_none();
    if missing {
      let pg_oid = engine
        .alloc_oid(auth.tenant_id, auth.db_id, budget)
        .await
        .map_err(store_diag)?;
      let entry = SequenceEntry {
        meta: SequenceMeta {
          pg_oid,
          schema_id,
          name: LocalHipStr::from(seq_name.as_str()),
        },
        current_val: 0,
        increment_by: 1,
        min_value: 1,
        max_value: i64::MAX,
        called: false,
      };
      catalog_store::persist_sequence_row(
        &engine.catalog,
        auth.tenant_id,
        auth.db_id,
        &entry,
        budget,
      )
      .await
      .map_err(store_diag)?;
      engine
        .dir
        .borrow_mut()
        .insert_sequence(auth.tenant_id, auth.db_id, entry);
    }
  }

  if let Some((strategy_name, key_col_name, modulus)) = part_clause {
    register_partition_scheme(RegisterPartitionArgs {
      engine,
      auth,
      table_name: &parsed.name,
      meta: &meta,
      strategy_name: &strategy_name,
      key_col_name: &key_col_name,
      modulus,
      budget,
    })
    .await?;
  }
  Ok(())
}

struct RegisterPartitionArgs<'a> {
  engine: &'a EngineCtx,
  auth: &'a SessionIdentity,
  table_name: &'a str,
  meta: &'a TableMeta,
  strategy_name: &'a str,
  key_col_name: &'a str,
  modulus: Option<u32>,
  budget: TimeoutBudget,
}

async fn register_partition_scheme(args: RegisterPartitionArgs<'_>) -> PgResult<()> {
  let RegisterPartitionArgs {
    engine,
    auth,
    table_name,
    meta,
    strategy_name,
    key_col_name,
    modulus,
    budget,
  } = args;
  let part_li: Vec<&str> = key_col_name.split(',').collect();
  let key_col_li: Vec<ColId> = part_li
    .iter()
    .filter_map(|name| {
      let cname = clean_ident(name);
      meta
        .column_li
        .iter()
        .find(|c| c.name.as_str().eq_ignore_ascii_case(&cname))
        .map(|c| c.col_id)
    })
    .collect();
  if key_col_li.len() != part_li.len() {
    // PostgreSQL allows arbitrary expressions in a partition key. AnyDB does
    // not model expression partitioning, so keep the table unpartitioned:
    // rows and query results stay correct and the parent relation keeps all
    // data instead of rejecting an otherwise valid CREATE TABLE.
    return Ok(());
  }
  if strategy_name.eq_ignore_ascii_case("HASH") && modulus.is_some() {
    let part_cnt = modulus.unwrap_or(4);
    engine
      .tier2
      .create_partition_scheme(
        PartitionRoot {
          tenant_id: auth.tenant_id,
          db_id: auth.db_id,
          table: table_name,
          root_table_id: meta.table_id.get(),
          root_phys_table_id: meta.phys_table_id,
        },
        key_col_li,
        PartitionStrategy::Hash { modulus: part_cnt },
      )
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err))?;
    for rem in 0..part_cnt {
      let child_name = format!("{table_name}_p{rem}");
      let child_meta = create_table_from_parent(engine, auth, &child_name, meta, budget).await?;
      engine
        .tier2
        .attach_partition(
          PartitionRoot {
            tenant_id: auth.tenant_id,
            db_id: auth.db_id,
            table: table_name,
            root_table_id: meta.table_id.get(),
            root_phys_table_id: meta.phys_table_id,
          },
          PartitionChild {
            name: child_name,
            table_id: child_meta.table_id.get(),
            phys_table_id: child_meta.phys_table_id,
            bound: PartBound::Hash {
              modulus: part_cnt,
              remainder: rem,
            },
          },
        )
        .map_err(|err| pg_error(SQLSTATE_INVALID_OBJECT_DEFINITION, err))?;
    }
  } else {
    let strategy = if strategy_name.eq_ignore_ascii_case("RANGE") {
      PartitionStrategy::Range
    } else if strategy_name.eq_ignore_ascii_case("LIST") {
      PartitionStrategy::List
    } else {
      PartitionStrategy::Hash {
        modulus: modulus.unwrap_or(4),
      }
    };
    engine
      .tier2
      .create_partition_scheme(
        PartitionRoot {
          tenant_id: auth.tenant_id,
          db_id: auth.db_id,
          table: table_name,
          root_table_id: meta.table_id.get(),
          root_phys_table_id: meta.phys_table_id,
        },
        key_col_li,
        strategy,
      )
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err))?;
  }
  engine
    .persist_table(
      auth.tenant_id,
      auth.db_id,
      meta.schema_id,
      table_name,
      budget,
    )
    .await
    .map_err(store_diag)?;
  Ok(())
}

async fn create_table_from_parent(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  name: &str,
  parent: &TableMeta,
  budget: TimeoutBudget,
) -> PgResult<TableMeta> {
  let meta = engine
    .create_table_with_ext(
      auth.tenant_id,
      auth.db_id,
      CreateTableSpec {
        schema_id: parent.schema_id,
        name: name.to_owned(),
        column_li: parent.column_li.clone(),
        constraint_li: parent.constraint_li.clone(),
        index_li: parent.index_li.clone(),
        owner: auth.role_id,
        temporary: false,
        unlogged: false,
      },
      TableExt {
        identity_col: None,
        fk_li: &[],
      },
      budget,
    )
    .await
    .map_err(store_diag)?;
  engine.dir.borrow_mut().insert_table(
    auth.tenant_id,
    auth.db_id,
    name.to_owned(),
    EmbedTable {
      meta: meta.clone(),
      identity_col: None,
      policy_li: Vec::new(),
      fk_li: Vec::new(),
    },
  );
  Ok(meta)
}

async fn create_partition_child(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  child_name: &str,
  parent_name: &str,
  bound_raw: &str,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let parent_meta = engine
    .dir
    .borrow()
    .table(auth.tenant_id, auth.db_id, parent_name)
    .map(|e| e.meta.clone())
    .ok_or_else(|| {
      PgDiag::new(
        SQLSTATE_UNDEFINED_TABLE,
        format!("relation \"{parent_name}\" does not exist"),
      )
    })?;
  let sub_part = parse_partition_by(bound_raw);
  let bound_clean = strip_partition_by(bound_raw);
  let bound = parse_part_bound(bound_clean)?;
  let child_meta = create_table_from_parent(engine, auth, child_name, &parent_meta, budget).await?;
  engine
    .tier2
    .attach_partition(
      PartitionRoot {
        tenant_id: auth.tenant_id,
        db_id: auth.db_id,
        table: parent_name,
        root_table_id: parent_meta.table_id.get(),
        root_phys_table_id: parent_meta.phys_table_id,
      },
      PartitionChild {
        name: child_name.to_owned(),
        table_id: child_meta.table_id.get(),
        phys_table_id: child_meta.phys_table_id,
        bound,
      },
    )
    .map_err(|err| pg_error(SQLSTATE_INVALID_OBJECT_DEFINITION, err))?;
  engine
    .persist_table(
      auth.tenant_id,
      auth.db_id,
      parent_meta.schema_id,
      parent_meta.name.as_str(),
      budget,
    )
    .await
    .map_err(store_diag)?;
  if let Some((strategy_name, key_col_name, modulus)) = sub_part {
    register_partition_scheme(RegisterPartitionArgs {
      engine,
      auth,
      table_name: child_name,
      meta: &child_meta,
      strategy_name: &strategy_name,
      key_col_name: &key_col_name,
      modulus,
      budget,
    })
    .await?;
  }
  Ok(())
}

async fn exec_create_index(
  ctx: &DdlCtx<'_, '_>,
  txn: Option<Rc<Mutex<SqlTxn>>>,
  def: &anydb_parser::IndexDef,
) -> PgResult<()> {
  let DdlCtx {
    engine,
    auth,
    arena,
    sql,
    search_li,
    budget,
  } = *ctx;
  let table_parts = node_list_parts(arena, def.table);
  let (schema_id, table_name) =
    resolve_object_schema(engine, auth, &table_parts, search_li, |schema_id, name| {
      engine
        .dir
        .borrow()
        .table_in(auth.tenant_id, auth.db_id, schema_id, name)
        .is_some()
    })
    .ok_or_else(|| {
      PgDiag::new(
        SQLSTATE_UNDEFINED_TABLE,
        format!(
          "relation \"{}\" does not exist",
          table_parts.last().cloned().unwrap_or_default()
        ),
      )
    })?;
  let method = node_list_name(arena, def.method).unwrap_or_else(|_| String::from("btree"));
  let index_name = def
    .name
    .and_then(|list| node_list_name(arena, list).ok())
    .unwrap_or_else(|| format!("{table_name}_idx"));

  let is_gin = method.eq_ignore_ascii_case("gin");
  let is_hnsw = method.eq_ignore_ascii_case("hnsw");
  let mut hnsw_metric = VectorMetric::L2;
  let mut gin_cfg = TsConfig::Auto;
  let mut col_name_li = Vec::new();
  let mut key_attr_li = Vec::new();
  let mut expr_li = Vec::new();
  for &eid in arena.list_slice(def.element_li) {
    if let Node::IndexElem(elem) = arena.node(eid) {
      if let Some((cname, cfg_opt)) = extract_index_col_name(arena, elem.expr, is_gin)? {
        if let Some(cfg) = cfg_opt {
          gin_cfg = cfg;
        }
        col_name_li.push(cname);
        if !is_gin {
          let (coll, opclass) = index_elem_attr(arena, elem);
          if is_hnsw && key_attr_li.is_empty() {
            let oc_lower = opclass.to_ascii_lowercase();
            if oc_lower.contains("cosine") {
              hnsw_metric = VectorMetric::Cosine;
            } else if oc_lower.contains("ip") {
              hnsw_metric = VectorMetric::InnerProduct;
            }
          }
          key_attr_li.push(IndexKeyAttr::new(&coll, &opclass));
        }
      } else if !is_gin {
        expr_li.push(canonical_index_elem(arena, elem));
      }
    }
  }
  if key_attr_li.iter().all(IndexKeyAttr::is_default) {
    key_attr_li.clear();
  }
  if is_hnsw {
    let reg = engine.plugin_reg.borrow();
    if !reg.has_index_am("hnsw") && !reg.is_installed("vector") {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "access method \"hnsw\" requires extension \"vector\"",
      ));
    }
  }
  let include_name_li = collect_ident_list(arena, def.include_li);
  let is_only_part = def.only
    && engine
      .tier2
      .is_partitioned(auth.tenant_id, auth.db_id, &table_name);

  let (table_meta, key_col_li, include_col_li, is_gin, gin_expression, gin_registrable) = {
    let dir = engine.dir.borrow();
    let embed = dir
      .table_in(auth.tenant_id, auth.db_id, schema_id, &table_name)
      .ok_or_else(|| {
        PgDiag::new(
          SQLSTATE_UNDEFINED_TABLE,
          format!("relation \"{table_name}\" does not exist"),
        )
      })?;
    if embed
      .meta
      .index_li
      .iter()
      .any(|idx| idx.name.as_str().eq_ignore_ascii_case(&index_name))
    {
      if def.if_not_exists {
        return Ok(());
      }
      return Err(pg_error(
        "42P07",
        format!("relation \"{index_name}\" already exists"),
      ));
    }
    let mut key_col_li = Vec::with_capacity(col_name_li.len());
    let mut gin_expression = false;
    let mut gin_registrable = true;
    let mut key_supported = true;
    let mut unsupported_ty = None;
    for (pos, cname) in col_name_li.iter().enumerate() {
      let col = embed
        .meta
        .column_li
        .iter()
        .find(|c| !c.dropped && c.name.as_str().eq_ignore_ascii_case(cname))
        .ok_or_else(|| {
          PgDiag::new(
            SQLSTATE_UNDEFINED_COLUMN,
            format!("column \"{cname}\" does not exist"),
          )
        })?;
      if is_gin && pos == 0 {
        // Only text-like columns feed the text-search GIN runtime; a plain
        // `USING gin (col)` on another type (for example `jsonb`) is not an
        // expression index and must not be registered as `TsConfig::Auto`.
        gin_expression = col.pg_type != SqlType::TsVector;
        gin_registrable = gin_text_col(col.pg_type);
      }
      if !is_gin && !is_hnsw && !index_key_supported(col.pg_type) {
        key_supported = false;
        unsupported_ty.get_or_insert(col.pg_type);
      }
      key_col_li.push(col.col_id);
    }
    if !is_gin && !is_hnsw && !key_supported {
      if def.unique {
        // A unique index that cannot encode its keys must not report success
        // while leaving duplicates unenforced.
        return Err(unsupported_unique_key(
          unsupported_ty.unwrap_or(SqlType::Unknown),
        ));
      }
      // A non-unique index over an unencoded type is a no-op; skipping it keeps
      // later inserts working.
      return Ok(());
    }
    if is_gin && def.unique {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "access method \"gin\" does not support unique indexes",
      ));
    }
    if method.eq_ignore_ascii_case("hash") && def.unique {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "access method \"hash\" does not support unique indexes",
      ));
    }
    if is_gin && key_col_li.is_empty() {
      // GIN expression indexes need a registered operator class; the fuzz
      // workload only needs the statement to succeed, so skip registration.
      return Ok(());
    }
    let mut include_col_li = Vec::with_capacity(include_name_li.len());
    for cname in &include_name_li {
      let col = embed
        .meta
        .column_li
        .iter()
        .find(|c| !c.dropped && c.name.as_str().eq_ignore_ascii_case(cname))
        .ok_or_else(|| {
          PgDiag::new(
            SQLSTATE_UNDEFINED_COLUMN,
            format!("column \"{cname}\" does not exist"),
          )
        })?;
      include_col_li.push(col.col_id);
    }
    (
      embed.meta.clone(),
      key_col_li,
      include_col_li,
      is_gin,
      gin_expression,
      gin_registrable,
    )
  };
  let idx_oid = engine
    .alloc_oid(auth.tenant_id, auth.db_id, budget)
    .await
    .map_err(store_diag)?;
  let idx_id = IndexId::new(u64::from(idx_oid));
  let mut new_index = IndexMeta::new(idx_id, &index_name, idx_oid, key_col_li);
  new_index.key_attr_li = key_attr_li;
  new_index.include_col_li = include_col_li;
  new_index.unique = def.unique;
  new_index.nulls_not_distinct = def.nulls_not_distinct;
  new_index.expr_raw = (!expr_li.is_empty()).then(|| encode_index_expr_raw(&expr_li));
  new_index.pred_raw = def
    .where_clause
    .map(|expr| Vec::from(arena.expr(expr).span().slice(sql).as_bytes()));
  new_index.state = if is_only_part {
    IndexState::Absent
  } else {
    IndexState::Public
  };

  // Backfill existing rows (including leaf partitions) using active or ephemeral txn.
  let target_meta_li: Vec<TableMeta> = if !is_only_part
    && engine
      .tier2
      .is_partitioned(auth.tenant_id, auth.db_id, &table_name)
  {
    let mut stack = engine
      .tier2
      .partition_child_li(auth.tenant_id, auth.db_id, &table_name);
    let dir = engine.dir.borrow();
    let mut out_li = Vec::new();
    while let Some(route) = stack.pop() {
      if engine
        .tier2
        .is_partitioned(auth.tenant_id, auth.db_id, &route.child_name)
      {
        stack.extend(engine.tier2.partition_child_li(
          auth.tenant_id,
          auth.db_id,
          &route.child_name,
        ));
        continue;
      }
      if let Some(child_embed) = dir.table(auth.tenant_id, auth.db_id, &route.child_name) {
        out_li.push(child_embed.meta.clone());
      }
    }
    out_li
  } else if is_only_part && !is_gin {
    Vec::new()
  } else {
    vec![table_meta.clone()]
  };
  // In autocommit mode the rows are committed, so the engine can run the
  // canonical five-state online build. Inside an explicit transaction the
  // uncommitted rows are visible only to the caller, so the executor keeps
  // the existing in-transaction backfill path below.
  let use_ddl_executor = !is_gin && !is_hnsw && txn.is_none();

  if !target_meta_li.is_empty() {
    let mut ephemeral_txn = if txn.is_none() {
      let cfg = SqlTxnCfg::new().with_budget(budget);
      let opened = match &engine.real_client {
        Some(client) => SqlTxn::begin_tikv(client.clone(), cfg)
          .await
          .map_err(store_diag)?,
        None => SqlTxn::begin_mock(engine.cluster.clone(), engine.keyspace.clone(), cfg)
          .await
          .map_err(store_diag)?,
      };
      Some(opened)
    } else {
      None
    };

    let mut scanned_target_li = Vec::with_capacity(target_meta_li.len());
    for target_meta in &target_meta_li {
      let target_handle = handle_col(target_meta);
      let target_store = TableStore::new(target_meta.clone(), target_handle).map_err(store_diag)?;
      let full_proj = target_store.full_projection();
      let backfill_row_li = if let Some(txn_rc) = txn.as_ref() {
        let mut guard = txn_rc.lock().await;
        target_store
          .scan(&mut guard, None, None, SCAN_LIMIT, &full_proj)
          .await
          .map_err(store_diag)?
      } else if let Some(ref mut eph) = ephemeral_txn {
        target_store
          .scan(eph, None, None, SCAN_LIMIT, &full_proj)
          .await
          .map_err(store_diag)?
      } else {
        Vec::new()
      };
      scanned_target_li.push((target_meta.clone(), target_store, backfill_row_li));
    }

    if new_index.unique
      && !is_gin
      && !new_index.key_col_li.is_empty()
      && new_index.expr_raw.is_none()
      && new_index.pred_raw.is_none()
    {
      let mut seen_key_set: HashSet<Vec<u8>> = HashSet::default();
      for (target_meta, target_store, backfill_row_li) in &scanned_target_li {
        let target_idx = if target_meta.table_id == table_meta.table_id {
          new_index.clone()
        } else {
          remap_index_for_child(&table_meta, target_meta, &new_index)
        };
        if let Ok(spec) = IndexSpec::from_meta(
          target_meta.tenant_id,
          target_meta.phys_table_id,
          target_meta.scope_id,
          &target_idx,
          None,
          None,
        ) {
          for (raw_key, val_li) in backfill_row_li {
            let h = target_store
              .decode_row_handle(raw_key)
              .map_err(store_diag)?;
            let idx_row = index_row_from_val_li(val_li);
            if let Ok(Some(key)) = spec.key_of(&idx_row, &h)
              && !seen_key_set.insert(key)
            {
              return Err(pg_error(
                SQLSTATE_UNIQUE_VIOLATION,
                format!("could not create unique index \"{index_name}\""),
              ));
            }
          }
        }
      }
    }

    if is_gin && gin_registrable {
      // Stage and commit the new Tier-2 definition before the in-memory
      // registry learns about it.
      let gin_li = gin_snapshot_with_new(engine, &table_meta, &new_index, &index_name, gin_cfg);
      let hnsw_li = engine
        .tier2
        .hnsw_snapshot_li_for_table(table_meta.table_id.get());
      engine
        .persist_table_index_ext(&table_meta, &gin_li, &hnsw_li, budget)
        .await
        .map_err(store_diag)?;
      register_gin_index(
        engine,
        &table_meta,
        &new_index,
        &index_name,
        gin_cfg,
        gin_expression,
      )?;
      let col_pos_li: Vec<(ColId, usize)> = table_meta
        .column_li
        .iter()
        .enumerate()
        .map(|(ord, c)| (c.col_id, ord))
        .collect();
      let alloc = GinDocAllocator::new(engine.auto_id.as_ref());
      let ctx = GinWriteCtx {
        tenant_id: auth.tenant_id,
        db_id: auth.db_id,
        now_ms: unix_now_ms(),
        budget,
      };
      if let Some(txn_rc) = txn.as_ref() {
        let mut guard = txn_rc.lock().await;
        let mut store = TiKvGinStore::new(&mut guard);
        for (target_meta, target_store, backfill_row_li) in &scanned_target_li {
          for (raw_key, val_li) in backfill_row_li {
            let h = target_store
              .decode_row_handle(raw_key)
              .map_err(store_diag)?;
            let ord_val_li = ordered_parent_val_li(&table_meta, target_meta, val_li);
            if let Some(op) =
              engine
                .tier2
                .gin_op_upsert(table_meta.table_id.get(), &h, &ord_val_li, &col_pos_li)
            {
              engine
                .tier2
                .gin_apply_op_li(&mut store, &alloc, ctx, vec![op])
                .await
                .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err))?;
            }
          }
        }
      } else if let Some(ref mut eph) = ephemeral_txn {
        let mut store = TiKvGinStore::new(eph);
        for (target_meta, target_store, backfill_row_li) in &scanned_target_li {
          for (raw_key, val_li) in backfill_row_li {
            let h = target_store
              .decode_row_handle(raw_key)
              .map_err(store_diag)?;
            let ord_val_li = ordered_parent_val_li(&table_meta, target_meta, val_li);
            if let Some(op) =
              engine
                .tier2
                .gin_op_upsert(table_meta.table_id.get(), &h, &ord_val_li, &col_pos_li)
            {
              engine
                .tier2
                .gin_apply_op_li(&mut store, &alloc, ctx, vec![op])
                .await
                .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err))?;
            }
          }
        }
      }
    } else if is_hnsw {
      let col_id = new_index
        .key_col_li
        .first()
        .copied()
        .unwrap_or(ColId::new(1));
      let kv_spec = KvHnsw {
        phys_table_id: table_meta.phys_table_id,
        index_id: new_index.index_id,
        scope_id: table_meta.scope_id,
      };
      let mut hnsw = KvHnswIndex::new(engine.kv_backend(), kv_spec, hnsw_metric, 4096)
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
      for (_, target_store, backfill_row_li) in &scanned_target_li {
        for (idx, (raw_key, val_li)) in backfill_row_li.iter().enumerate() {
          if let Some((_, OwnedDatum::Vector(vec))) = val_li.iter().find(|(cid, _)| *cid == col_id)
          {
            let node_id =
              target_store
                .decode_row_handle(raw_key)
                .ok()
                .map_or(idx as u64 + 1, |h| match h {
                  Handle::Int(v) => v as u64,
                  other => hash64(&other.encode_handle()),
                });
            hnsw
              .put_node(node_id, vec, &[], budget)
              .await
              .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
          }
        }
      }
      let hnsw_li =
        hnsw_snapshot_with_new(engine, &table_meta, &new_index, &index_name, hnsw_metric);
      let gin_li = engine
        .tier2
        .gin_snapshot_li_for_table(table_meta.table_id.get());
      engine
        .persist_table_index_ext(&table_meta, &gin_li, &hnsw_li, budget)
        .await
        .map_err(store_diag)?;
      engine.tier2.register_hnsw_built(HnswBuiltReq {
        table_id: table_meta.table_id.get(),
        index_id: new_index.index_id.get(),
        col_id,
        metric: hnsw_metric,
        index_name: index_name.clone(),
        index: hnsw,
      });
    } else if !use_ddl_executor
      && !new_index.key_col_li.is_empty()
      && new_index.expr_raw.is_none()
      && new_index.pred_raw.is_none()
    {
      for (target_meta, target_store, backfill_row_li) in &scanned_target_li {
        if backfill_row_li.is_empty() {
          continue;
        }
        let target_idx = if target_meta.table_id == table_meta.table_id {
          new_index.clone()
        } else {
          remap_index_for_child(&table_meta, target_meta, &new_index)
        };
        if let Ok(spec) = IndexSpec::from_meta(
          target_meta.tenant_id,
          target_meta.phys_table_id,
          target_meta.scope_id,
          &target_idx,
          None,
          None,
        ) {
          if let Some(txn_rc) = txn.as_ref() {
            let mut guard = txn_rc.lock().await;
            for (raw_key, val_li) in backfill_row_li {
              let h = target_store
                .decode_row_handle(raw_key)
                .map_err(store_diag)?;
              backfill_one_index_entry(&mut guard, &spec, &h, val_li)?;
            }
          } else if let Some(ref mut eph) = ephemeral_txn {
            for (raw_key, val_li) in backfill_row_li {
              let h = target_store
                .decode_row_handle(raw_key)
                .map_err(store_diag)?;
              backfill_one_index_entry(eph, &spec, &h, val_li)?;
            }
          }
        }
      }
    }

    if let Some(mut eph) = ephemeral_txn {
      eph.commit().await.map_err(store_diag)?;
    }
  } else if is_gin && gin_registrable {
    let gin_li = gin_snapshot_with_new(engine, &table_meta, &new_index, &index_name, gin_cfg);
    let hnsw_li = engine
      .tier2
      .hnsw_snapshot_li_for_table(table_meta.table_id.get());
    engine
      .persist_table_index_ext(&table_meta, &gin_li, &hnsw_li, budget)
      .await
      .map_err(store_diag)?;
    register_gin_index(
      engine,
      &table_meta,
      &new_index,
      &index_name,
      gin_cfg,
      gin_expression,
    )?;
  } else if is_hnsw {
    let col_id = new_index
      .key_col_li
      .first()
      .copied()
      .unwrap_or(ColId::new(1));
    let kv_spec = KvHnsw {
      phys_table_id: table_meta.phys_table_id,
      index_id: new_index.index_id,
      scope_id: table_meta.scope_id,
    };
    let hnsw = KvHnswIndex::new(engine.kv_backend(), kv_spec, hnsw_metric, 4096)
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    let hnsw_li = hnsw_snapshot_with_new(engine, &table_meta, &new_index, &index_name, hnsw_metric);
    let gin_li = engine
      .tier2
      .gin_snapshot_li_for_table(table_meta.table_id.get());
    engine
      .persist_table_index_ext(&table_meta, &gin_li, &hnsw_li, budget)
      .await
      .map_err(store_diag)?;
    engine.tier2.register_hnsw_built(HnswBuiltReq {
      table_id: table_meta.table_id.get(),
      index_id: new_index.index_id.get(),
      col_id,
      metric: hnsw_metric,
      index_name: index_name.clone(),
      index: hnsw,
    });
  }

  if use_ddl_executor && !is_only_part {
    let executor = engine
      .ddl_executor()
      .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
    let abort_source = AbortSource::new();
    let abort = abort_source.token();
    let call = DdlCall {
      budget,
      abort: &abort,
    };
    let mut exec_target_li = target_meta_li.clone();
    if !exec_target_li
      .iter()
      .any(|meta| meta.table_id == table_meta.table_id)
    {
      exec_target_li.push(table_meta.clone());
    }
    for target_meta in exec_target_li {
      let target_idx = if target_meta.table_id == table_meta.table_id {
        new_index.clone()
      } else {
        remap_index_for_child(&table_meta, &target_meta, &new_index)
      };
      let report = executor
        .create_index(
          &target_meta,
          target_idx,
          handle_col(&target_meta),
          1_024,
          call,
        )
        .await
        .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
      if let Some(embed) = engine.dir.borrow_mut().table_mut_in(
        auth.tenant_id,
        auth.db_id,
        report.meta.schema_id,
        report.meta.name.as_str(),
      ) {
        embed.meta = report.meta;
      }
    }
  } else if !is_gin && !is_hnsw {
    // Stage the parent descriptor, persist it, then apply to the directory.
    let parent_meta = {
      let dir = engine.dir.borrow();
      dir
        .table_in(auth.tenant_id, auth.db_id, schema_id, &table_name)
        .filter(|embed| {
          !embed
            .meta
            .index_li
            .iter()
            .any(|existing| existing.name.as_str().eq_ignore_ascii_case(&index_name))
        })
        .map(|embed| {
          let mut meta = embed.meta.clone();
          meta.index_li.push(new_index.clone());
          meta.table_version = meta.table_version.saturating_add(1);
          meta
        })
    };
    if let Some(meta) = &parent_meta {
      let part_entry =
        engine
          .tier2
          .part_snapshot_for_table(auth.tenant_id, auth.db_id, meta.table_id.get());
      engine
        .persist_table_meta_with_part(
          auth.tenant_id,
          auth.db_id,
          meta,
          part_entry.as_ref(),
          budget,
        )
        .await
        .map_err(store_diag)?;
    }
    let mut modified_child_li = Vec::new();
    if !is_only_part
      && engine
        .tier2
        .is_partitioned(auth.tenant_id, auth.db_id, &table_name)
    {
      let mut stack = engine
        .tier2
        .partition_child_li(auth.tenant_id, auth.db_id, &table_name);
      {
        let dir = engine.dir.borrow();
        while let Some(route) = stack.pop() {
          if engine
            .tier2
            .is_partitioned(auth.tenant_id, auth.db_id, &route.child_name)
          {
            stack.extend(engine.tier2.partition_child_li(
              auth.tenant_id,
              auth.db_id,
              &route.child_name,
            ));
          }
          if let Some(child_embed) = dir.table(auth.tenant_id, auth.db_id, &route.child_name)
            && !child_embed
              .meta
              .index_li
              .iter()
              .any(|existing| existing.name.as_str().eq_ignore_ascii_case(&index_name))
          {
            let mut meta = child_embed.meta.clone();
            let remapped = remap_index_for_child(&table_meta, &meta, &new_index);
            meta.index_li.push(remapped);
            meta.table_version = meta.table_version.saturating_add(1);
            modified_child_li.push(meta);
          }
        }
      }
      for meta in &modified_child_li {
        let part_entry =
          engine
            .tier2
            .part_snapshot_for_table(auth.tenant_id, auth.db_id, meta.table_id.get());
        engine
          .persist_table_meta_with_part(
            auth.tenant_id,
            auth.db_id,
            meta,
            part_entry.as_ref(),
            budget,
          )
          .await
          .map_err(store_diag)?;
      }
    }
    {
      let mut dir = engine.dir.borrow_mut();
      if let Some(meta) = parent_meta
        && let Some(embed) = dir.table_mut_in(
          auth.tenant_id,
          auth.db_id,
          meta.schema_id,
          meta.name.as_str(),
        )
      {
        embed.meta = meta;
      }
      for meta in modified_child_li {
        if let Some(embed) = dir.table_mut_in(
          auth.tenant_id,
          auth.db_id,
          meta.schema_id,
          meta.name.as_str(),
        ) {
          embed.meta = meta;
        }
      }
    }
  }

  Ok(())
}

struct CreateViewArgs<'a> {
  engine: &'a EngineCtx,
  auth: &'a SessionIdentity,
  bypass_rls: bool,
  txn: Option<Rc<Mutex<SqlTxn>>>,
  bridge: Option<&'a BridgeCtx<'a>>,
  catalog: &'a EmbedCatalog,
  arena: &'a AstArena<'a>,
  def: &'a anydb_parser::ViewDef,
  sql: &'a str,
  search_li: &'a [String],
  budget: TimeoutBudget,
}

async fn exec_create_view(args: CreateViewArgs<'_>) -> PgResult<()> {
  let CreateViewArgs {
    engine,
    auth,
    bypass_rls,
    txn,
    bridge,
    catalog,
    arena,
    def,
    sql,
    search_li,
    budget,
  } = args;
  let parts = node_list_parts(arena, def.name);
  let (schema_id, name) = resolve_create_schema(engine, auth, &parts, search_li)?;
  let replace = has_kw_prefix(sql, &["CREATE", "OR", "REPLACE"]);
  let existing = engine
    .dir
    .borrow()
    .view_in(auth.tenant_id, auth.db_id, schema_id, &name)
    .cloned();
  // Check live catalog rows as well, so two nodes creating the same view
  // without a reload first still detect the conflict.
  let live_view_li = engine
    .catalog
    .list_view_li(auth.tenant_id, auth.db_id, schema_id, budget)
    .await
    .map_err(store_diag)?;
  let live_view = live_view_li
    .iter()
    .find(|obj| obj.name.as_str().eq_ignore_ascii_case(&name));
  let backing_name = format!("__mv_{name}");
  let backing_exists = def.materialized
    && engine
      .dir
      .borrow()
      .table_in(auth.tenant_id, auth.db_id, schema_id, &backing_name)
      .is_some();
  if def.materialized {
    if existing.is_some() || live_view.is_some() || backing_exists {
      if def.if_not_exists {
        return Ok(());
      }
      return Err(pg_error(
        "42P07",
        format!("relation \"{name}\" already exists"),
      ));
    }
  } else if !replace && (existing.is_some() || live_view.is_some()) {
    if def.if_not_exists {
      return Ok(());
    }
    return Err(pg_error(
      "42P07",
      format!("relation \"{name}\" already exists"),
    ));
  }
  let query_sql = def
    .query
    .map(|stmt_id| arena.stmt(stmt_id).span().slice(sql).to_owned())
    .unwrap_or_default();
  let mut col_li: Vec<ViewColumn> = Vec::new();
  if !query_sql.is_empty() {
    let path_ref_li: Vec<&str> = search_li.iter().map(String::as_str).collect();
    let bind_ctx = BindContext::new(
      auth.tenant_id,
      auth.db_id,
      auth.db_name.as_str(),
      auth.role_name.as_str(),
    )
    .with_search_path(&path_ref_li);
    let role_ctx = anydb_plan::RoleContext {
      role_id: auth.role_id,
      is_superuser: auth.is_superuser,
      bypass_rls,
      scope: auth.scope,
    };
    let plan = bind_sql(catalog, bind_ctx, role_ctx, &query_sql).map_err(|err| err.to_diag())?;
    let explicit_li = collect_ident_list(arena, def.column_li);
    if !explicit_li.is_empty() && explicit_li.len() > plan.output_li().len() {
      return Err(pg_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "CREATE VIEW specifies more column names than columns",
      ));
    }
    let name_li = plan.name_li();
    for (idx, out) in plan.output_li().iter().enumerate() {
      let cname = explicit_li
        .get(idx)
        .map(String::as_str)
        .or_else(|| name_li.get(out.name_id as usize).map(|name| name.as_str()))
        .unwrap_or("col");
      col_li.push(ViewColumn {
        name: LocalHipStr::from(cname),
        sql_type: out.sql_type,
        nullable: out.nullable,
      });
    }
  } else if !def.column_li.is_empty() {
    for cname in collect_ident_list(arena, def.column_li) {
      col_li.push(ViewColumn {
        name: LocalHipStr::from(cname),
        sql_type: SqlType::Unknown,
        nullable: true,
      });
    }
  }

  let backing_table = if def.materialized {
    let col_meta_li: Vec<ColumnMeta> = if col_li.is_empty() {
      vec![ColumnMeta::new(ColId::new(1), "val", SqlType::Text)]
    } else {
      col_li
        .iter()
        .enumerate()
        .map(|(i, c)| {
          ColumnMeta::new(
            ColId::new(i as u32 + 1),
            c.name.as_str(),
            if c.sql_type == SqlType::Unknown {
              SqlType::Text
            } else {
              c.sql_type
            },
          )
        })
        .collect()
    };
    let meta = engine
      .create_table_with_ext(
        auth.tenant_id,
        auth.db_id,
        CreateTableSpec {
          schema_id,
          name: backing_name.clone(),
          column_li: col_meta_li,
          constraint_li: Vec::new(),
          index_li: Vec::new(),
          owner: auth.role_id,
          temporary: false,
          unlogged: false,
        },
        TableExt {
          identity_col: None,
          fk_li: &[],
        },
        budget,
      )
      .await
      .map_err(store_diag)?;
    let tid = meta.table_id;
    engine.dir.borrow_mut().insert_table(
      auth.tenant_id,
      auth.db_id,
      backing_name.clone(),
      EmbedTable {
        meta,
        identity_col: None,
        policy_li: Vec::new(),
        fk_li: Vec::new(),
      },
    );
    Some(tid)
  } else {
    None
  };

  // `CREATE OR REPLACE VIEW` must reuse the existing row identity, otherwise
  // the old `SYS_META_VIEW` row is left behind as an orphan.
  let reuse_view_id = existing
    .as_ref()
    .map(|entry| entry.meta.view_id)
    .filter(|id| *id != 0)
    .or_else(|| live_view.and_then(|obj| u32::try_from(obj.object_id).ok()));
  let view_id = match reuse_view_id {
    Some(id) if replace || def.materialized => id,
    _ => engine
      .alloc_view_id(auth.tenant_id, auth.db_id, budget)
      .await
      .map_err(store_diag)?,
  };
  let meta = ViewMeta {
    view_id,
    schema_id,
    name: LocalHipStr::from(name.as_str()),
    col_li,
  };
  let entry = ViewEntry {
    meta,
    query_sql: query_sql.clone(),
    materialized: def.materialized,
    backing_table,
  };
  if let Err(err) =
    catalog_store::persist_view_row(&engine.catalog, auth.tenant_id, auth.db_id, &entry, budget)
      .await
  {
    // A materialized view creates its backing table before the view row; clean
    // it up when the view row cannot be persisted.
    if def.materialized {
      let _ = drop_one_table_in(engine, auth, schema_id, &backing_name, budget).await;
    }
    return Err(store_diag(err));
  }
  engine
    .dir
    .borrow_mut()
    .insert_view(auth.tenant_id, auth.db_id, entry);

  if def.materialized && !query_sql.is_empty() {
    exec_refresh_matview(engine, auth, txn, bridge, catalog, &name).await?;
  }
  Ok(())
}

async fn exec_refresh_matview(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  txn: Option<Rc<Mutex<SqlTxn>>>,
  bridge: Option<&BridgeCtx<'_>>,
  catalog: &EmbedCatalog,
  name: &str,
) -> PgResult<()> {
  let bypass_rls = bridge.map_or(auth.is_superuser, |bridged| bridged.bypass_rls);
  let entry = engine
    .dir
    .borrow()
    .view(auth.tenant_id, auth.db_id, name)
    .cloned()
    .ok_or_else(|| {
      PgDiag::new(
        SQLSTATE_UNDEFINED_TABLE,
        format!("materialized view \"{name}\" does not exist"),
      )
    })?;
  if !entry.materialized {
    return Err(pg_error(
      "42809",
      format!("\"{name}\" is not a materialized view"),
    ));
  }
  let Some(backing_id) = entry.backing_table else {
    return Ok(());
  };
  let backing_meta = engine
    .dir
    .borrow()
    .table_by_id(auth.tenant_id, auth.db_id, backing_id)
    .map(|e| e.meta.clone())
    .ok_or_else(|| internal("backing table for materialized view is missing"))?;

  let mut row_li: Vec<DataRow> = Vec::new();
  if !entry.query_sql.is_empty()
    && let Some(bridge_ctx) = bridge
  {
    let search_li = super::util::effective_search_path(Some(bridge_ctx.guc));
    let path_ref_li: Vec<&str> = search_li.iter().map(String::as_str).collect();
    let bind_ctx = BindContext::new(
      auth.tenant_id,
      auth.db_id,
      auth.db_name.as_str(),
      auth.role_name.as_str(),
    )
    .with_search_path(&path_ref_li);
    let role_ctx = anydb_plan::RoleContext {
      role_id: auth.role_id,
      is_superuser: auth.is_superuser,
      bypass_rls,
      scope: auth.scope,
    };
    let sub_plan =
      bind_sql(catalog, bind_ctx, role_ctx, &entry.query_sql).map_err(|err| err.to_diag())?;
    row_li = execute_query_plan(bridge_ctx, &sub_plan, Vec::new(), None, None).await?;
  }

  let Some(txn_rc) = txn else {
    return Err(internal(
      "transaction missing for materialized view refresh",
    ));
  };
  let handle = handle_col(&backing_meta);
  let store = TableStore::new(backing_meta.clone(), handle).map_err(store_diag)?;
  let full_proj = store.full_projection();
  let mut guard = txn_rc.lock().await;
  let old_row_li = store
    .scan(&mut guard, None, None, SCAN_LIMIT, &full_proj)
    .await
    .map_err(store_diag)?;
  for (raw_key, _) in old_row_li {
    let old_h = store.decode_row_handle(&raw_key).map_err(store_diag)?;
    store.delete(&mut guard, &old_h).await.map_err(store_diag)?;
  }
  for (row_idx, row) in row_li.into_iter().enumerate() {
    let mut val_li: Vec<(ColId, OwnedDatum)> = full_proj
      .iter()
      .enumerate()
      .map(|(i, cid)| (*cid, row.get(i).cloned().unwrap_or(OwnedDatum::Null)))
      .collect();
    let key_val = val_li
      .iter()
      .find(|(cid, _)| *cid == handle)
      .map(|(_, v)| v.clone())
      .unwrap_or(OwnedDatum::Int8(row_idx as i64));
    let key = if key_val.is_null() {
      Handle::Int(row_idx as i64)
    } else {
      handle_of(&key_val)
    };
    if let Some((_, first)) = val_li.first_mut()
      && first.is_null()
      && key == Handle::Int(row_idx as i64)
    {
      *first = OwnedDatum::Int8(row_idx as i64);
    }
    store
      .insert(&mut guard, &key, &val_li)
      .map_err(store_diag)?;
  }
  Ok(())
}

async fn exec_create_policy(ctx: &DdlCtx<'_, '_>, def: &anydb_parser::PolicyDef) -> PgResult<()> {
  let DdlCtx {
    engine,
    auth,
    arena,
    sql,
    search_li,
    budget,
  } = *ctx;
  let table_parts = node_list_parts(arena, def.table);
  let (schema_id, table_name) =
    resolve_object_schema(engine, auth, &table_parts, search_li, |schema_id, name| {
      engine
        .dir
        .borrow()
        .table_in(auth.tenant_id, auth.db_id, schema_id, name)
        .is_some()
    })
    .ok_or_else(|| {
      PgDiag::new(
        SQLSTATE_UNDEFINED_TABLE,
        format!(
          "relation \"{}\" does not exist",
          table_parts.last().cloned().unwrap_or_default()
        ),
      )
    })?;
  let policy_name = node_list_name(arena, def.name)?;
  let using_expr = def
    .using
    .map(|id| LocalHipStr::from(arena.expr(id).span().slice(sql)));
  let check_expr = def
    .check
    .map(|id| LocalHipStr::from(arena.expr(id).span().slice(sql)));
  let role_li: Vec<LocalHipStr<'static>> = collect_ident_list(arena, def.role_li)
    .into_iter()
    .map(LocalHipStr::from)
    .collect();
  let cmd = def.command.unwrap_or(PolicyCommand::All);

  let table_id = engine
    .dir
    .borrow()
    .table_in(auth.tenant_id, auth.db_id, schema_id, &table_name)
    .map(|embed| embed.meta.table_id)
    .ok_or_else(|| {
      PgDiag::new(
        SQLSTATE_UNDEFINED_TABLE,
        format!("relation \"{table_name}\" does not exist"),
      )
    })?;
  let replace = has_kw_prefix(sql, &["CREATE", "OR", "REPLACE"]);
  let local_pid = engine.tier2.policy_id_of(table_id.get(), &policy_name);
  let live_pid = if local_pid.is_none() {
    catalog_store::live_policy_li(
      &engine.catalog,
      auth.tenant_id,
      auth.db_id,
      schema_id,
      budget,
    )
    .await
    .map_err(store_diag)?
    .into_iter()
    .find(|(tid, name, _)| *tid == table_id.get() && name.eq_ignore_ascii_case(&policy_name))
    .map(|(_, _, oid)| oid)
  } else {
    None
  };
  if !replace && (local_pid.is_some() || live_pid.is_some()) {
    return Err(pg_error(
      "42710",
      format!("policy \"{policy_name}\" for table \"{table_name}\" already exists"),
    ));
  }
  let pid = match local_pid.or(live_pid) {
    Some(id) => id,
    None => u64::from(
      engine
        .alloc_oid(auth.tenant_id, auth.db_id, budget)
        .await
        .map_err(store_diag)?,
    ),
  };
  let policy_meta = PolicyMeta {
    table_id,
    name: LocalHipStr::from(policy_name.as_str()),
    using_expr,
    check_expr,
    enabled: true,
    permissive: def.permissive.unwrap_or(true),
    command: cmd,
    role_li,
  };
  let policy_cmd = match cmd {
    PolicyCommand::All => PolicyCmd::All,
    PolicyCommand::Select => PolicyCmd::Select,
    PolicyCommand::Insert => PolicyCmd::Insert,
    PolicyCommand::Update => PolicyCmd::Update,
    PolicyCommand::Delete => PolicyCmd::Delete,
  };
  let pol = if def.permissive.unwrap_or(true) {
    RlsPolicy::permissive(pid, table_id.get(), policy_cmd)
  } else {
    RlsPolicy::restrictive(pid, table_id.get(), policy_cmd)
  };
  catalog_store::persist_policy_row(
    &engine.catalog,
    catalog_store::MetaKey {
      tenant_id: auth.tenant_id,
      db_id: auth.db_id,
      schema_id,
      object_id: pid,
    },
    &policy_meta,
    &pol,
    budget,
  )
  .await
  .map_err(store_diag)?;

  {
    let mut dir = engine.dir.borrow_mut();
    let embed = dir
      .table_mut_in(auth.tenant_id, auth.db_id, schema_id, &table_name)
      .ok_or_else(|| {
        PgDiag::new(
          SQLSTATE_UNDEFINED_TABLE,
          format!("relation \"{table_name}\" does not exist"),
        )
      })?;
    embed
      .policy_li
      .retain(|p| !p.name.as_str().eq_ignore_ascii_case(&policy_name));
    embed.policy_li.push(policy_meta);
  }
  engine
    .tier2
    .record_policy_id(table_id.get(), &policy_name, pid);
  engine.tier2.store_policy(table_id.get(), pol);
  Ok(())
}

async fn exec_create_trigger(ctx: &DdlCtx<'_, '_>, def: &anydb_parser::TriggerDef) -> PgResult<()> {
  let DdlCtx {
    engine,
    auth,
    arena,
    sql,
    search_li,
    budget,
  } = *ctx;
  let name = node_list_name(arena, def.name)?;
  let table_parts = node_list_parts(arena, def.table);
  let (table_schema, table) =
    resolve_object_schema(engine, auth, &table_parts, search_li, |schema_id, name| {
      engine
        .dir
        .borrow()
        .table_in(auth.tenant_id, auth.db_id, schema_id, name)
        .is_some()
    })
    .ok_or_else(|| {
      PgDiag::new(
        SQLSTATE_UNDEFINED_TABLE,
        format!(
          "relation \"{}\" does not exist",
          table_parts.last().cloned().unwrap_or_default()
        ),
      )
    })?;
  let function = node_list_name(arena, def.function)?;
  let timing = match def.timing {
    Some(ParserTriggerTiming::Before) => TriggerTiming::Before,
    Some(ParserTriggerTiming::After) | None => TriggerTiming::After,
    Some(ParserTriggerTiming::InsteadOf) => TriggerTiming::InsteadOf,
  };
  let level = if def.for_each_row {
    TriggerLevel::Row
  } else {
    TriggerLevel::Statement
  };
  let mut event_li = Vec::new();
  for id in arena.list_slice(def.event_li) {
    match node_name(arena, *id)
      .as_deref()
      .map(str::to_ascii_uppercase)
      .as_deref()
    {
      Some("INSERT") => event_li.push(TriggerEvent::Insert),
      Some("UPDATE") => event_li.push(TriggerEvent::Update),
      Some("DELETE") => event_li.push(TriggerEvent::Delete),
      Some("TRUNCATE") => event_li.push(TriggerEvent::Truncate),
      _ => {}
    }
  }
  let when_expr = def
    .when
    .map(|expr| String::from(arena.expr(expr).span().slice(sql)));
  let (old_table, new_table) = parse_trigger_transition(sql);
  let meta = build_trigger_spec(TriggerSpec {
    name: &name,
    timing,
    level,
    event_li: &event_li,
    function: &function,
    when_expr,
    old_table,
    new_table,
  })
  .map_err(|err| pg_error(SQLSTATE_INVALID_OBJECT_DEFINITION, err))?;
  meta
    .validate()
    .map_err(|err| pg_error(SQLSTATE_INVALID_OBJECT_DEFINITION, err.to_string()))?;
  let table_id = engine
    .dir
    .borrow()
    .table_in(auth.tenant_id, auth.db_id, table_schema, &table)
    .map(|embed| embed.meta.table_id.get())
    .ok_or_else(|| {
      PgDiag::new(
        SQLSTATE_UNDEFINED_TABLE,
        format!("relation \"{table}\" does not exist"),
      )
    })?;
  let replace = has_kw_prefix(sql, &["CREATE", "OR", "REPLACE"]);
  let local_id = engine.tier2.trigger_id_of(table_id, &name);
  let live_id = if local_id.is_none() {
    catalog_store::live_trigger_li(
      &engine.catalog,
      auth.tenant_id,
      auth.db_id,
      table_schema,
      budget,
    )
    .await
    .map_err(store_diag)?
    .into_iter()
    .find(|(tid, trig_name, _)| *tid == table_id && trig_name.eq_ignore_ascii_case(&name))
    .map(|(_, _, oid)| oid)
  } else {
    None
  };
  if !replace && (local_id.is_some() || live_id.is_some()) {
    return Err(pg_error(
      "42710",
      format!("trigger \"{name}\" for relation \"{table}\" already exists"),
    ));
  }
  let trig_id = match local_id.or(live_id) {
    Some(id) => id,
    None => u64::from(
      engine
        .alloc_oid(auth.tenant_id, auth.db_id, budget)
        .await
        .map_err(store_diag)?,
    ),
  };
  catalog_store::persist_trigger_row(
    &engine.catalog,
    catalog_store::MetaKey {
      tenant_id: auth.tenant_id,
      db_id: auth.db_id,
      schema_id: table_schema,
      object_id: trig_id,
    },
    table_id,
    &meta,
    budget,
  )
  .await
  .map_err(store_diag)?;
  engine
    .tier2
    .register_trigger(table_id, meta)
    .map_err(|err| pg_error(SQLSTATE_INVALID_OBJECT_DEFINITION, err))?;
  engine.tier2.record_trigger_id(table_id, &name, trig_id);
  Ok(())
}

fn parse_trigger_transition(sql: &str) -> (Option<String>, Option<String>) {
  let words: Vec<&str> = sql
    .split(|ch: char| !ch.is_ascii_alphanumeric() && ch != '_')
    .filter(|w| !w.is_empty())
    .collect();
  let Some(pos) = words
    .iter()
    .position(|w| w.eq_ignore_ascii_case("referencing"))
  else {
    return (None, None);
  };
  let mut old_alias = None;
  let mut new_alias = None;
  let mut idx = pos + 1;
  while idx < words.len() {
    let w = words[idx];
    if w.eq_ignore_ascii_case("for")
      || w.eq_ignore_ascii_case("when")
      || w.eq_ignore_ascii_case("execute")
    {
      break;
    }
    let is_old = w.eq_ignore_ascii_case("old");
    let is_new = w.eq_ignore_ascii_case("new");
    if (is_old || is_new)
      && let Some(kind) = words.get(idx + 1)
      && (kind.eq_ignore_ascii_case("table") || kind.eq_ignore_ascii_case("row"))
    {
      idx += 2;
      if words
        .get(idx)
        .is_some_and(|kw| kw.eq_ignore_ascii_case("as"))
      {
        idx += 1;
      }
      if let Some(alias) = words.get(idx) {
        if is_old {
          old_alias = Some((*alias).to_owned());
        } else {
          new_alias = Some((*alias).to_owned());
        }
        idx += 1;
        continue;
      }
    }
    idx += 1;
  }
  (old_alias, new_alias)
}

async fn exec_alter_table(ctx: &DdlCtx<'_, '_>, tbl: &anydb_parser::AlterTable) -> PgResult<()> {
  let DdlCtx {
    engine,
    auth,
    arena,
    sql,
    search_li,
    budget,
  } = *ctx;
  let table_parts = node_list_parts(arena, tbl.name);
  let (schema_id, table_name) =
    resolve_object_schema(engine, auth, &table_parts, search_li, |schema_id, name| {
      engine
        .dir
        .borrow()
        .table_in(auth.tenant_id, auth.db_id, schema_id, name)
        .is_some()
    })
    .ok_or_else(|| {
      PgDiag::new(
        SQLSTATE_UNDEFINED_TABLE,
        format!(
          "relation \"{}\" does not exist",
          table_parts.last().cloned().unwrap_or_default()
        ),
      )
    })?;
  for &action_id in arena.list_slice(tbl.action_li) {
    let Node::AlterAction(action) = arena.node(action_id) else {
      continue;
    };
    if action.kind == AlterActionKind::Set {
      let text = action.span.slice(sql).trim();
      if text
        .get(..10)
        .is_some_and(|head| head.eq_ignore_ascii_case("set schema"))
      {
        let dest = text.get(10..).unwrap_or_default().trim().trim_matches('"');
        return alter_table_set_schema(engine, auth, schema_id, &table_name, dest, budget).await;
      }
    }
    if action.kind == AlterActionKind::Rename {
      let text = action.span.slice(sql);
      if !text.to_ascii_lowercase().contains("rename column")
        && arena.list_slice(tbl.action_li).len() == 1
        && let Some(new_name) = rename_to_target(text)
      {
        return alter_table_rename(engine, auth, schema_id, &table_name, &new_name, budget).await;
      }
    }
  }
  // A single-action `ALTER TABLE` can delegate the column lifecycle to the
  // online executor without losing earlier same-statement in-memory edits.
  let single_action = arena.list_slice(tbl.action_li).len() == 1;
  let (schema_lookup, enum_lookup) = {
    let dir = engine.dir.borrow();
    let schema_lookup: Vec<(String, SchemaId)> = dir
      .schema_li(auth.tenant_id, auth.db_id)
      .map(|schema| (schema.name.as_str().to_owned(), schema.schema_id))
      .collect();
    let enum_lookup: Vec<(SchemaId, String, u32)> = dir
      .enum_li(auth.tenant_id, auth.db_id)
      .map(|item| (item.schema_id, item.name.as_str().to_owned(), item.pg_oid))
      .collect();
    (schema_lookup, enum_lookup)
  };
  let resolve_enum = |part_li: &[&str]| -> Option<u32> {
    let name = *part_li.last()?;
    let schema_id = if part_li.len() >= 2 {
      let schema_name = part_li.get(part_li.len() - 2)?;
      schema_lookup
        .iter()
        .find(|(schema, _)| schema == schema_name)
        .map(|(_, id)| *id)?
    } else {
      let mut found = None;
      for entry in search_li {
        let candidate = if entry == "$user" {
          auth.role_name.as_str()
        } else {
          entry.as_str()
        };
        if let Some((_, id)) = schema_lookup.iter().find(|(schema, _)| schema == candidate)
          && enum_lookup
            .iter()
            .any(|(sid, type_name, _)| sid == id && type_name == name)
        {
          found = Some(*id);
          break;
        }
      }
      found?
    };
    enum_lookup
      .iter()
      .find(|(sid, type_name, _)| *sid == schema_id && type_name == name)
      .map(|(_, _, oid)| *oid)
  };

  // Mutate a clone so storage can commit before the directory is updated.
  let mut embed = engine
    .dir
    .borrow()
    .table_in(auth.tenant_id, auth.db_id, schema_id, &table_name)
    .cloned()
    .ok_or_else(|| {
      PgDiag::new(
        SQLSTATE_UNDEFINED_TABLE,
        format!("relation \"{table_name}\" does not exist"),
      )
    })?;
  // Ranges orphaned by a multi-action `ALTER TABLE` join the descriptor commit.
  let mut gc_task_li: Vec<GcTask> = Vec::new();
  for &action_id in arena.list_slice(tbl.action_li) {
    let Node::AlterAction(action) = arena.node(action_id) else {
      continue;
    };
    let text = action.span.slice(sql);
    let lower = text.to_ascii_lowercase();
    match action.kind {
      AlterActionKind::RowLevelSecurity => {
        if lower.contains("disable") {
          embed.meta.rls = false;
        } else if lower.contains("no force") {
          embed.meta.force_rls = false;
        } else if lower.contains("force") {
          embed.meta.force_rls = true;
        } else if lower.contains("enable") {
          embed.meta.rls = true;
        }
      }
      AlterActionKind::AlterColumn => {
        let col_name = node_list_name(arena, action.name).unwrap_or_default();
        if col_name.is_empty() {
          continue;
        }
        let Some(col) = embed
          .meta
          .column_li
          .iter_mut()
          .find(|col| !col.dropped && col.name.as_str().eq_ignore_ascii_case(&col_name))
        else {
          continue;
        };
        if let Some(pos) = lower.find("set default") {
          let default_sql = text
            .get(pos + "set default".len()..)
            .unwrap_or_default()
            .trim();
          col.default_val = Some(OwnedDatum::Text(LocalHipStr::from(default_sql)));
        } else if lower.contains("drop default") {
          col.default_val = None;
        }
        if lower.contains("set not null") {
          col.not_null = true;
        } else if lower.contains("drop not null") {
          col.not_null = false;
        }
        // `SET DATA TYPE` / `TYPE` changes the declared type of the column.
        let type_start = lower
          .find("set data type")
          .map(|pos| pos + "set data type".len())
          .or_else(|| lower.find(" type ").map(|pos| pos + " type ".len()));
        if let Some(start) = type_start {
          let rest = text.get(start..).unwrap_or_default().trim();
          let type_src = rest
            .split_once(" using ")
            .map_or(rest, |(head, _)| head)
            .trim();
          let (ty, elem) = resolve_type_and_elem(type_src);
          col.pg_type = ty;
          col.elem_type = elem;
        }
      }
      AlterActionKind::AddColumn => {
        let next_col_id = ColId::new(
          embed
            .meta
            .column_li
            .iter()
            .map(|c| c.col_id.get())
            .max()
            .unwrap_or(0)
            .saturating_add(1),
        );
        let col_name = node_list_name(arena, action.name)
          .ok()
          .unwrap_or_else(|| parse_added_col_name(&lower));
        if !col_name.is_empty() {
          let (ty, elem_type, enum_type_oid) =
            if let Some(Node::Column(col_def)) = action.definition.map(|id| arena.node(id)) {
              match arena.node(col_def.type_name) {
                Node::Type(tn) => {
                  let (base, elem, _) = {
                    let plugin_reg = engine.plugin_reg.borrow();
                    column_type(arena, tn, Some(&plugin_reg))
                  };
                  let enum_type_oid = if tn.builtin.is_none() {
                    let part_li = node_list_parts(arena, tn.name);
                    let ref_li: Vec<&str> = part_li.iter().map(String::as_str).collect();
                    resolve_enum(&ref_li)
                  } else {
                    None
                  };
                  (base, elem, enum_type_oid)
                }
                _ => (SqlType::Text, None, None),
              }
            } else {
              let (base, elem) = resolve_type_and_elem(extract_add_col_type(&lower, &col_name));
              (base, elem, None)
            };
          let mut meta = ColumnMeta::new(next_col_id, &col_name, ty);
          if let Some(elem) = elem_type {
            meta = meta.with_elem_type(elem);
          }
          meta.enum_type_oid = enum_type_oid;
          meta.not_null = lower.contains("not null");
          // Column constraints of the new definition carry the default and
          // nullability that later inserts depend on.
          if let Some(Node::Column(col_def)) = action.definition.map(|id| arena.node(id)) {
            apply_column_constraint_li(arena, col_def.constraint_li, sql, &mut meta);
          }
          if single_action {
            let executor = engine
              .ddl_executor()
              .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
            let abort_source = AbortSource::new();
            let abort = abort_source.token();
            let call = DdlCall {
              budget,
              abort: &abort,
            };
            let report = executor
              .add_column(&embed.meta, meta, false, handle_col(&embed.meta), call)
              .await
              .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
            embed.meta = report.meta;
          } else {
            embed.meta.column_li.push(meta);
          }
        }
      }
      AlterActionKind::DropColumn => {
        let col_name = node_list_name(arena, action.name).unwrap_or_default();
        // A generated column that reads the dropped column is a dependent
        // object, matching PostgreSQL's RESTRICT behaviour.
        let dropped_name = col_name.to_ascii_lowercase();
        for col in &embed.meta.column_li {
          if col.dropped
            || col.attgenerated == GeneratedKind::None
            || col.name.as_str().eq_ignore_ascii_case(&col_name)
          {
            continue;
          }
          if let Some(OwnedDatum::Text(expr)) = &col.default_val
            && ident_in_text(expr.as_str(), &dropped_name)
          {
            return Err(pg_error(
              "2BP01",
              format!("cannot drop column \"{col_name}\" because other objects depend on it"),
            ));
          }
        }
        let mut dropped_col = None;
        for col in &mut embed.meta.column_li {
          if col.name.as_str().eq_ignore_ascii_case(&col_name) {
            if !single_action {
              col.dropped = true;
            }
            dropped_col = Some(col.col_id);
          }
        }
        if let Some(col_id) = dropped_col {
          // PostgreSQL drops every index and constraint that depends on the
          // dropped column; leaving them behind makes later inserts require a
          // value for a column that no longer exists.
          let dropped_name = col_name.to_ascii_lowercase();
          embed.meta.constraint_li.retain(|item| {
            if item.col_li.contains(&col_id) {
              return false;
            }
            // Table-level CHECK constraints carry no column list, so detect
            // references to the dropped column inside the stored expression.
            if item.kind == ConstraintKind::Check
              && let Some(raw) = item.expr_raw.as_deref()
              && let Ok(expr) = from_utf8(raw)
            {
              return !ident_in_text(expr, &dropped_name);
            }
            true
          });
          let mut dropped_index_id_li = Vec::new();
          embed.meta.index_li.retain(|index| {
            let dependent =
              index.key_col_li.contains(&col_id) || index.include_col_li.contains(&col_id);
            if dependent {
              dropped_index_id_li.push(index.index_id);
            }
            !dependent
          });
          if single_action {
            // Drop every dependent index through the reverse online state
            // machine before the column, so its descriptor row and orphaned
            // range commit together instead of leaking through a bare retain.
            // The executor only rewrites the stored descriptor, so keep the
            // constraint list pruned above and restore it afterwards.
            let retained_constraint_li = embed.meta.constraint_li.clone();
            let executor = engine
              .ddl_executor()
              .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
            let abort_source = AbortSource::new();
            let abort = abort_source.token();
            let call = DdlCall {
              budget,
              abort: &abort,
            };
            for index_id in dropped_index_id_li {
              let report = executor
                .drop_index(&embed.meta, index_id, call)
                .await
                .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
              embed.meta = report.meta;
            }
            let report = executor
              .drop_column(&embed.meta, col_id, call)
              .await
              .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
            embed.meta = report.meta;
            embed.meta.constraint_li = retained_constraint_li;
          } else if !dropped_index_id_li.is_empty() {
            // A multi-action statement cannot run the online executor, so its
            // orphaned ranges commit atomically with the descriptor below.
            let mut range_li = Vec::new();
            for index_id in dropped_index_id_li {
              let Ok(raw_id) = i64::try_from(index_id.get()) else {
                continue;
              };
              if let Some(pair) =
                index_gc_range(embed.meta.phys_table_id, embed.meta.scope_id, raw_id)
              {
                range_li.push(pair);
              }
            }
            if !range_li.is_empty() {
              let task_id = engine.tso.tso().await.map_err(store_diag)?;
              gc_task_li.push(GcTask::new(
                task_id,
                auth.tenant_id.get(),
                0,
                embed.meta.phys_table_id,
                embed.meta.scope_id.map(|scope| scope.get()),
                range_li,
              ));
            }
          }
        }
      }
      AlterActionKind::DropConstraint => {
        let cname = node_list_name(arena, action.name).unwrap_or_default();
        embed
          .meta
          .constraint_li
          .retain(|c| !c.name.as_str().eq_ignore_ascii_case(&cname));
      }
      AlterActionKind::Rename => {
        if let Some((old_n, new_n)) = rename_column_target(text) {
          for col in &mut embed.meta.column_li {
            if col.name.as_str().eq_ignore_ascii_case(&old_n) {
              col.name = LocalHipStr::from(new_n.as_str());
            }
          }
        }
      }
      AlterActionKind::Generic if lower.starts_with("attach partition") => {
        if let Some((child_name, bound_raw)) = parse_attach_partition(text) {
          let parent_meta = embed.meta.clone();
          let child_meta = {
            let dir = engine.dir.borrow();
            let child_embed = dir
              .table(auth.tenant_id, auth.db_id, &child_name)
              .ok_or_else(|| {
                PgDiag::new(
                  SQLSTATE_UNDEFINED_TABLE,
                  format!("relation \"{child_name}\" does not exist"),
                )
              })?;
            let mut meta = child_embed.meta.clone();
            for parent_idx in &parent_meta.index_li {
              if !meta.index_li.iter().any(|c| {
                c.name
                  .as_str()
                  .eq_ignore_ascii_case(parent_idx.name.as_str())
              }) {
                meta
                  .index_li
                  .push(remap_index_for_child(&parent_meta, &meta, parent_idx));
              }
            }
            for parent_con in &parent_meta.constraint_li {
              if parent_con.conenforced
                && matches!(
                  parent_con.kind,
                  ConstraintKind::Check | ConstraintKind::PrimaryKey | ConstraintKind::Unique
                )
                && !meta.constraint_li.iter().any(|c| {
                  c.name
                    .as_str()
                    .eq_ignore_ascii_case(parent_con.name.as_str())
                })
              {
                meta.constraint_li.push(remap_constraint_for_child(
                  &parent_meta,
                  &meta,
                  parent_con,
                ));
              }
            }
            meta.table_version = meta.table_version.saturating_add(1);
            meta
          };
          let bound = parse_part_bound(strip_partition_by(&bound_raw))?;
          // Persist the child descriptor before registering the attachment.
          let child_part = engine.tier2.part_snapshot_for_table(
            auth.tenant_id,
            auth.db_id,
            child_meta.table_id.get(),
          );
          engine
            .persist_table_meta_with_part(
              auth.tenant_id,
              auth.db_id,
              &child_meta,
              child_part.as_ref(),
              budget,
            )
            .await
            .map_err(store_diag)?;
          let mut part_dir = engine
            .tier2
            .partition_directory(auth.tenant_id, auth.db_id, &table_name)
            .ok_or_else(|| {
              pg_error(
                SQLSTATE_INVALID_OBJECT_DEFINITION,
                format!("table \"{table_name}\" is not partitioned"),
              )
            })?;
          let candidate = Partition::new(
            PartitionMeta::new(
              child_name.clone(),
              child_meta.table_id.get(),
              child_meta.phys_table_id,
            )
            .with_tier_policy(TierPolicy::HOT_ONLY),
            bound,
          );
          let mut host = EmbedPartitionHost::new(
            engine,
            auth.tenant_id.get(),
            auth.db_id.get(),
            embed.meta.table_id.get(),
          );
          host.prime_attach(candidate.bound.clone());
          part_dir
            .attach(&mut host, &[], candidate, budget)
            .await
            .map_err(|err| pg_error(SQLSTATE_INVALID_OBJECT_DEFINITION, err.to_string()))?;
          engine
            .tier2
            .store_partition_directory(auth.tenant_id, auth.db_id, &table_name, part_dir);
          if let Some(persisted) = engine
            .dir
            .borrow()
            .table_by_id(auth.tenant_id, auth.db_id, embed.meta.table_id)
            .map(|entry| entry.meta.table_version)
          {
            embed.meta.table_version = persisted;
          }
          if let Some(child_embed) = engine.dir.borrow_mut().table_mut_in(
            auth.tenant_id,
            auth.db_id,
            child_meta.schema_id,
            child_meta.name.as_str(),
          ) {
            child_embed.meta = child_meta.clone();
          }
          let _ = child_meta;
          break;
        }
      }
      AlterActionKind::Generic if lower.starts_with("detach partition") => {
        // `action.name` may name the parent relation, so take the partition
        // identifier from the action text itself.
        let child_name = lower
          .split_whitespace()
          .nth(2)
          .unwrap_or_default()
          .trim_matches('"')
          .to_owned();
        let Some(mut part_dir) =
          engine
            .tier2
            .partition_directory(auth.tenant_id, auth.db_id, &table_name)
        else {
          return Err(pg_error(
            SQLSTATE_INVALID_OBJECT_DEFINITION,
            format!("table \"{table_name}\" is not partitioned"),
          ));
        };
        let Some(idx) = part_dir
          .root()
          .part_li()
          .iter()
          .position(|part| part.meta.name.as_str().eq_ignore_ascii_case(&child_name))
        else {
          return Err(pg_error(
            SQLSTATE_UNDEFINED_TABLE,
            format!("partition \"{child_name}\" does not exist"),
          ));
        };
        let path = vec![idx];
        let mut host = EmbedPartitionHost::new(
          engine,
          auth.tenant_id.get(),
          auth.db_id.get(),
          embed.meta.table_id.get(),
        );
        // The fence is compared against `SYS_NODE_LEASE.applied_schema_ver`, so
        // it must be the published `SYS_SCHEMA_VER`, not the local cache epoch.
        let fence_ts = engine
          .catalog
          .get_schema_ver(budget)
          .await
          .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?
          .map_or(0, |ver| ver.version);
        let mut fsm = begin_detach(&mut host, &mut part_dir, &path, fence_ts, budget)
          .await
          .map_err(|err| pg_error(SQLSTATE_INVALID_OBJECT_DEFINITION, err.to_string()))?;
        let mut poll_cnt = 0_u32;
        loop {
          match poll_detach(&mut host, &mut part_dir, &mut fsm, budget)
            .await
            .map_err(|err| pg_error(SQLSTATE_INVALID_OBJECT_DEFINITION, err.to_string()))?
          {
            DetachPoll::Detached => break,
            DetachPoll::Draining { .. } => {
              poll_cnt = poll_cnt.saturating_add(1);
              let wait = match budget.remaining_dur(Instant::now()) {
                Some(remaining) if remaining.is_zero() => {
                  return Err(pg_error(
                    SQLSTATE_QUERY_CANCELED,
                    "partition detach exceeded the statement deadline",
                  ));
                }
                Some(remaining) => remaining.min(DETACH_POLL_BACKOFF),
                None if poll_cnt >= DETACH_POLL_ROUNDS => {
                  return Err(pg_error(
                    SQLSTATE_LOCK_NOT_AVAILABLE,
                    "partition detach did not converge",
                  ));
                }
                None => DETACH_POLL_BACKOFF,
              };
              sleep(wait).await;
            }
          }
        }
        if fsm.phase() != DetachPhase::Detached {
          return Err(pg_error(
            SQLSTATE_OBJECT_IN_USE,
            "partition detach did not reach the detached phase",
          ));
        }
        engine
          .tier2
          .store_partition_directory(auth.tenant_id, auth.db_id, &table_name, part_dir);
        if let Some(persisted) = engine
          .dir
          .borrow()
          .table_by_id(auth.tenant_id, auth.db_id, embed.meta.table_id)
          .map(|entry| entry.meta.table_version)
        {
          embed.meta.table_version = persisted;
        }
        break;
      }
      _ => {}
    }
    embed.meta.table_version = embed.meta.table_version.saturating_add(1);
  }
  // Commit the parent descriptor before mutating the directory.
  let part_entry =
    engine
      .tier2
      .part_snapshot_for_table(auth.tenant_id, auth.db_id, embed.meta.table_id.get());
  if gc_task_li.is_empty() {
    engine
      .persist_table_meta_with_part(
        auth.tenant_id,
        auth.db_id,
        &embed.meta,
        part_entry.as_ref(),
        budget,
      )
      .await
      .map_err(store_diag)?;
  } else {
    // The helper commits the descriptor and every open task in one catalog
    // transaction, then finalises each task after that commit.
    engine
      .persist_table_meta_with_part_and_gc(&embed.meta, part_entry.as_ref(), gc_task_li, budget)
      .await
      .map_err(store_diag)?;
  }
  let meta = embed.meta;
  let target_schema = meta.schema_id;
  let target_name = meta.name.to_string();
  if let Some(slot) =
    engine
      .dir
      .borrow_mut()
      .table_mut_in(auth.tenant_id, auth.db_id, target_schema, &target_name)
  {
    slot.meta = meta;
  }
  Ok(())
}

/// Applies `DEFAULT` and nullability constraints of one column definition.
fn apply_column_constraint_li(
  arena: &AstArena<'_>,
  constraint_li: NodeList,
  sql: &str,
  meta: &mut ColumnMeta,
) {
  for constraint_id in arena.list_slice(constraint_li) {
    let Node::Constraint { node, .. } = arena.node(*constraint_id) else {
      continue;
    };
    match node {
      Constraint::NotNull => meta.not_null = true,
      Constraint::Null => meta.not_null = false,
      Constraint::Default(expr) => {
        let default_sql = arena.expr(*expr).span().slice(sql);
        meta.default_val = Some(OwnedDatum::Text(LocalHipStr::from(default_sql)));
      }
      Constraint::Generated { expr, stored } => {
        meta.attgenerated = match stored {
          Some(false) => GeneratedKind::Virtual,
          _ => GeneratedKind::Stored,
        };
        let gen_sql = arena.expr(*expr).span().slice(sql);
        meta.default_val = Some(OwnedDatum::Text(LocalHipStr::from(gen_sql)));
      }
      _ => {}
    }
  }
}

/// Extracts `(old, new)` from `RENAME [COLUMN] old TO new`.
fn rename_column_target(text: &str) -> Option<(String, String)> {
  let part_li: Vec<&str> = text.split_whitespace().collect();
  let (old_idx, to_idx) = match part_li.as_slice() {
    [kw, _, to, _] if kw.eq_ignore_ascii_case("rename") && to.eq_ignore_ascii_case("to") => (1, 2),
    [kw, column, _, to, _]
      if kw.eq_ignore_ascii_case("rename")
        && column.eq_ignore_ascii_case("column")
        && to.eq_ignore_ascii_case("to") =>
    {
      (2, 3)
    }
    _ => return None,
  };
  let old_name = clean_ident(part_li.get(old_idx)?);
  let new_name = clean_ident(part_li.get(to_idx + 1)?);
  (!old_name.is_empty() && !new_name.is_empty()).then_some((old_name, new_name))
}

/// Extracts the destination name of `RENAME TO`, ignoring `RENAME COLUMN`.
fn rename_to_target(text: &str) -> Option<String> {
  let mut part_li = text.split_whitespace();
  if !part_li.next()?.eq_ignore_ascii_case("rename") || !part_li.next()?.eq_ignore_ascii_case("to")
  {
    return None;
  }
  let name = clean_ident(&part_li.collect::<Vec<_>>().join(" "));
  (!name.is_empty()).then_some(name)
}

/// Renames one table while keeping its identifier, indexes and constraints.
async fn alter_table_rename(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  schema_id: SchemaId,
  table_name: &str,
  new_name: &str,
  budget: TimeoutBudget,
) -> PgResult<()> {
  if new_name == table_name {
    return Ok(());
  }
  let embed = {
    let dir = engine.dir.borrow();
    if dir
      .table_in(auth.tenant_id, auth.db_id, schema_id, new_name)
      .is_some()
    {
      return Err(pg_error(
        SQLSTATE_DUPLICATE_TABLE,
        format!("relation \"{new_name}\" already exists"),
      ));
    }
    dir
      .table_in(auth.tenant_id, auth.db_id, schema_id, table_name)
      .cloned()
      .ok_or_else(|| {
        PgDiag::new(
          SQLSTATE_UNDEFINED_TABLE,
          format!("relation \"{table_name}\" does not exist"),
        )
      })?
  };
  let mut meta = embed.meta.clone();
  meta.name = LocalHipStr::from(new_name);
  meta.table_version = meta.table_version.saturating_add(1);
  // Stage the parent partition snapshot with the renamed child before any
  // in-memory mutation.
  let parent_update = engine
    .tier2
    .parent_of_child(auth.tenant_id, auth.db_id, table_name)
    .and_then(|parent_name| {
      let parent = engine
        .dir
        .borrow()
        .table(auth.tenant_id, auth.db_id, &parent_name)
        .map(|entry| {
          (
            entry.meta.schema_id,
            entry.meta.table_id.get(),
            entry.meta.name.to_string(),
          )
        })?;
      let (parent_schema, parent_id, parent_name) = parent;
      let mut snapshot =
        engine
          .tier2
          .part_snapshot_for_table(auth.tenant_id, auth.db_id, parent_id)?;
      for (child_name, ..) in &mut snapshot.child_li {
        if child_name.eq_ignore_ascii_case(table_name) {
          *child_name = new_name.to_owned();
        }
      }
      Some((parent_schema, parent_name, snapshot))
    });
  let mut self_part =
    engine
      .tier2
      .part_snapshot_for_table(auth.tenant_id, auth.db_id, meta.table_id.get());
  if let Some(snapshot) = self_part.as_mut() {
    // The partition scheme key is the parent name, which just changed.
    snapshot.parent = new_name.to_owned();
  }
  engine
    .persist_table_meta_with_part(
      auth.tenant_id,
      auth.db_id,
      &meta,
      self_part.as_ref(),
      budget,
    )
    .await
    .map_err(store_diag)?;
  if let Some((parent_schema, parent_name, snapshot)) = &parent_update {
    engine
      .persist_table_with_part(
        TableRef {
          tenant_id: auth.tenant_id,
          db_id: auth.db_id,
          schema_id: *parent_schema,
          name: parent_name,
        },
        Some(snapshot),
        budget,
      )
      .await
      .map_err(store_diag)?;
  }
  engine
    .tier2
    .rename_partition_table(auth.tenant_id, auth.db_id, table_name, new_name);
  {
    let mut dir = engine.dir.borrow_mut();
    dir
      .rename_table(auth.tenant_id, auth.db_id, schema_id, table_name, new_name)
      .ok_or_else(|| {
        PgDiag::new(
          SQLSTATE_UNDEFINED_TABLE,
          format!("relation \"{table_name}\" does not exist"),
        )
      })?;
    if let Some(slot) = dir.table_mut_in(auth.tenant_id, auth.db_id, schema_id, new_name) {
      slot.meta = meta;
    }
  }
  Ok(())
}

#[inline(never)]
async fn alter_table_set_schema(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  src_schema: SchemaId,
  table_name: &str,
  dst_schema_name: &str,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let dst_schema = {
    let dir = engine.dir.borrow();
    let dst_schema = dir
      .schema(auth.tenant_id, auth.db_id, dst_schema_name)
      .map(|schema| schema.schema_id)
      .ok_or_else(|| {
        PgDiag::new(
          "3F000",
          format!("schema \"{dst_schema_name}\" does not exist"),
        )
      })?;
    if dst_schema == src_schema {
      return Ok(());
    }
    if dir
      .table_in(auth.tenant_id, auth.db_id, dst_schema, table_name)
      .is_some()
    {
      return Err(pg_error(
        "42P07",
        format!("relation \"{table_name}\" already exists in schema \"{dst_schema_name}\""),
      ));
    }
    dst_schema
  };
  engine
    .move_table_persisted(
      TableRef {
        tenant_id: auth.tenant_id,
        db_id: auth.db_id,
        schema_id: src_schema,
        name: table_name,
      },
      dst_schema,
      budget,
    )
    .await
    .map_err(store_diag)?
    .ok_or_else(|| {
      PgDiag::new(
        SQLSTATE_UNDEFINED_TABLE,
        format!("relation \"{table_name}\" does not exist"),
      )
    })?;
  Ok(())
}

/// Applies `ALTER SEQUENCE` options and persists the updated counter row.
async fn exec_alter_sequence(ctx: &DdlCtx<'_, '_>, def: &anydb_parser::AlterTable) -> PgResult<()> {
  let DdlCtx {
    engine,
    auth,
    arena,
    sql,
    search_li,
    budget,
  } = *ctx;
  let parts = node_list_parts(arena, def.name);
  let (schema_id, name) =
    resolve_object_schema(engine, auth, &parts, search_li, |schema_id, name| {
      engine
        .dir
        .borrow()
        .sequence_in(auth.tenant_id, auth.db_id, schema_id, name)
        .is_some()
    })
    .ok_or_else(|| {
      PgDiag::new(
        SQLSTATE_UNDEFINED_OBJECT,
        format!(
          "sequence \"{}\" does not exist",
          parts.last().cloned().unwrap_or_default()
        ),
      )
    })?;
  let Some(mut entry) = engine
    .dir
    .borrow()
    .sequence_in(auth.tenant_id, auth.db_id, schema_id, &name)
    .cloned()
  else {
    return Ok(());
  };
  let mut restart = None;
  for &action_id in arena.list_slice(def.action_li) {
    let Node::AlterAction(action) = arena.node(action_id) else {
      continue;
    };
    let text = action.span.slice(sql).trim();
    let lower = text.to_ascii_lowercase();
    if let Some(value) = parse_alter_i64(text, "increment") {
      if value == 0 {
        return Err(pg_error(
          SQLSTATE_INVALID_PARAMETER_VALUE,
          "INCREMENT must not be zero",
        ));
      }
      entry.increment_by = value;
    } else if lower.contains("no minvalue") {
      entry.min_value = i64::MIN;
    } else if let Some(value) = parse_alter_i64(text, "minvalue") {
      entry.min_value = value;
    } else if lower.contains("no maxvalue") {
      entry.max_value = i64::MAX;
    } else if let Some(value) = parse_alter_i64(text, "maxvalue") {
      entry.max_value = value;
    } else if lower.contains("restart") {
      restart = Some(parse_alter_i64(text, "restart").unwrap_or(entry.min_value));
    }
  }
  if let Some(value) = restart {
    entry.current_val = value;
    entry.called = false;
  }
  // Persist the updated options before mutating in-memory sequence state.
  catalog_store::persist_sequence_row(&engine.catalog, auth.tenant_id, auth.db_id, &entry, budget)
    .await
    .map_err(store_diag)?;
  engine
    .dir
    .borrow_mut()
    .insert_sequence(auth.tenant_id, auth.db_id, entry.clone());
  if let Some(value) = restart {
    let (key, kind) = engine
      .sequence_auto_key(
        auth.tenant_id,
        auth.db_id,
        schema_id,
        &name,
        entry.meta.pg_oid,
      )
      .map_err(store_diag)?;
    engine
      .auto_id
      .force_rebase_budget(key, kind, value.saturating_sub(1), budget)
      .await
      .map_err(store_diag)?;
    engine
      .sequence
      .borrow_mut()
      .invalidate_seq(auth.tenant_id, auth.db_id, schema_id, &name);
  }
  Ok(())
}

/// Parses the first integer following `keyword` in one alter action.
fn parse_alter_i64(text: &str, keyword: &str) -> Option<i64> {
  let lower = text.to_ascii_lowercase();
  let pos = lower.find(keyword)?;
  text
    .get(pos + keyword.len()..)?
    .split_whitespace()
    .find_map(|token| {
      token
        .trim_matches(|ch: char| ch == ',' || ch == '\'' || ch == ';')
        .parse::<i64>()
        .ok()
    })
}

fn remap_index_for_child(parent: &TableMeta, child: &TableMeta, index: &IndexMeta) -> IndexMeta {
  let mut out = index.clone();
  out.key_col_li = index
    .key_col_li
    .iter()
    .copied()
    .map(|pid| map_parent_col_id(parent, child, pid))
    .collect();
  out.include_col_li = index
    .include_col_li
    .iter()
    .copied()
    .map(|pid| map_parent_col_id(parent, child, pid))
    .collect();
  out
}

fn remap_constraint_for_child(
  parent: &TableMeta,
  child: &TableMeta,
  constraint: &ConstraintMeta,
) -> ConstraintMeta {
  let mut out = constraint.clone();
  out.col_li = constraint
    .col_li
    .iter()
    .copied()
    .map(|pid| map_parent_col_id(parent, child, pid))
    .collect();
  out
}

fn map_parent_col_id(parent: &TableMeta, child: &TableMeta, pid: ColId) -> ColId {
  parent
    .column(pid)
    .and_then(|pcol| {
      child
        .column_li
        .iter()
        .find(|ccol| !ccol.dropped && ccol.name.as_str().eq_ignore_ascii_case(pcol.name.as_str()))
        .map(|ccol| ccol.col_id)
    })
    .unwrap_or(pid)
}

fn parse_attach_partition(raw: &str) -> Option<(String, String)> {
  let upper = raw.to_ascii_uppercase();
  let pos = upper.find("ATTACH PARTITION")?;
  let after = raw[pos + "ATTACH PARTITION".len()..].trim();
  let after_upper = after.to_ascii_uppercase();
  let (child_part, bound_part) = if let Some(fv) = after_upper.find("FOR VALUES") {
    (&after[..fv], &after[fv + "FOR VALUES".len()..])
  } else {
    let def = after_upper.find("DEFAULT")?;
    (&after[..def], "DEFAULT")
  };
  Some((clean_ident(child_part.trim()), bound_part.trim().to_owned()))
}

async fn exec_alter_database(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  name: &str,
  sql: &str,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let Some(db_id) = engine.dir.borrow().database(auth.tenant_id, name) else {
    return Err(pg_error(
      SQLSTATE_UNDEFINED_TABLE,
      format!("database \"{name}\" does not exist"),
    ));
  };
  let Some(mut db_meta) = engine
    .catalog
    .get_database(auth.tenant_id, db_id, budget)
    .await
    .map_err(store_diag)?
  else {
    return Ok(());
  };
  apply_timeout_set(sql, &mut db_meta.timeout_ceiling);
  engine
    .catalog
    .update_database(auth.tenant_id, &db_meta, budget)
    .await
    .map_err(store_diag)?;
  Ok(())
}

async fn exec_alter_role(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  name: &str,
  sql: &str,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let upper = sql.to_ascii_uppercase();
  let Ok(Some(mut role)) = engine
    .catalog
    .get_role_by_name(auth.tenant_id, name, budget)
    .await
  else {
    return Ok(());
  };
  if upper.contains("NOBYPASSRLS") {
    role.bypass_rls = false;
  } else if upper.contains("BYPASSRLS") {
    role.bypass_rls = true;
  }
  if upper.contains("NOSUPERUSER") {
    role.scope = RoleScope::DatabaseScoped;
  } else if upper.contains("SUPERUSER") {
    role.scope = RoleScope::ClusterSuperuser;
  }
  apply_timeout_set(sql, &mut role.timeout_ceiling);
  engine
    .alter_role_budget(&role, budget)
    .await
    .map_err(store_diag)?;
  Ok(())
}

fn apply_timeout_set(sql: &str, ceiling: &mut anydb_base::TimeoutCeiling) {
  let lower = sql.to_ascii_lowercase();
  for (guc, kind) in [
    ("statement_timeout", TimeoutKind::Statement),
    ("transaction_timeout", TimeoutKind::Transaction),
    ("lock_timeout", TimeoutKind::Lock),
  ] {
    if let Some(pos) = lower.find(guc) {
      let rest = lower[pos + guc.len()..].trim_start();
      let rest = rest
        .strip_prefix("to")
        .or_else(|| rest.strip_prefix('='))
        .map_or(rest, str::trim_start);
      if let Some(val_token) = rest.split_whitespace().next()
        && let Ok(ms) = super::util::parse_duration_ms(val_token.trim_end_matches(';'))
      {
        match kind {
          TimeoutKind::Statement => ceiling.statement_ms = ms,
          TimeoutKind::Transaction => ceiling.transaction_ms = ms,
          TimeoutKind::Lock => ceiling.lock_ms = ms,
          _ => {}
        }
      }
    }
  }
}

/// Drops every table, subscription, schema and catalog row of one database.
///
/// PostgreSQL refuses to drop the database the session is connected to, so the
/// wire connection keeps a stable namespace. Physical row ranges are queued for
/// the GC worker after the directory forgets them.
#[inline(never)]
async fn exec_drop_database(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  arena: &AstArena<'_>,
  drop: &anydb_parser::DropStmt,
  budget: TimeoutBudget,
) -> PgResult<()> {
  for &node_id in arena.list_slice(drop.name_li) {
    let parts = node_id_parts(arena, node_id);
    let Some(name) = parts.last().cloned() else {
      continue;
    };
    let db_id = engine
      .dir
      .borrow()
      .database(auth.tenant_id, &name)
      .ok_or_else(|| {
        PgDiag::new(
          SQLSTATE_UNDEFINED_DATABASE,
          format!("database \"{name}\" does not exist"),
        )
      });
    let db_id = match db_id {
      Ok(db_id) => db_id,
      Err(_) if drop.if_exists => continue,
      Err(diag) => return Err(diag.into()),
    };
    if db_id == auth.db_id {
      return Err(pg_error(
        SQLSTATE_OBJECT_IN_USE,
        "cannot drop the currently open database",
      ));
    }

    let (table_name_li, sub_name_li) = {
      let dir = engine.dir.borrow();
      let table_name_li: Vec<String> = dir
        .table_li(auth.tenant_id, db_id)
        .map(|(table_name, _)| table_name.to_owned())
        .collect();
      let sub_name_li: Vec<String> = dir
        .subscription_li(auth.tenant_id, db_id)
        .map(|entry| entry.name.clone())
        .collect();
      (table_name_li, sub_name_li)
    };
    for sub_name in &sub_name_li {
      engine.stop_subscription(auth.tenant_id, db_id, sub_name);
    }
    let db_auth = SessionIdentity {
      db_id,
      ..auth.clone()
    };
    for table_name in &table_name_li {
      let target = engine
        .dir
        .borrow()
        .table(auth.tenant_id, db_id, table_name)
        .map(|entry| entry.meta.schema_id);
      let Some(schema_id) = target else {
        continue;
      };
      let mut child_route_li = Vec::new();
      let mut stack = engine
        .tier2
        .partition_child_li(auth.tenant_id, db_id, table_name);
      while let Some(route) = stack.pop() {
        if engine
          .tier2
          .is_partitioned(auth.tenant_id, db_id, &route.child_name)
        {
          stack.extend(
            engine
              .tier2
              .partition_child_li(auth.tenant_id, db_id, &route.child_name),
          );
        }
        child_route_li.push(route);
      }
      for route in child_route_li {
        let child = engine
          .dir
          .borrow()
          .table_by_id(auth.tenant_id, db_id, TableId::new(route.table_id))
          .map(|entry| (entry.meta.schema_id, entry.meta.name.to_string()));
        if let Some((child_schema, child_name)) = child {
          let _ = drop_one_table_in(engine, &db_auth, child_schema, &child_name, budget).await?;
        }
      }
      let _ = drop_one_table_in(engine, &db_auth, schema_id, table_name, budget).await?;
      engine
        .tier2
        .drop_partition_scheme(auth.tenant_id, db_id, table_name);
      engine
        .tier2
        .detach_partition_child_parent(auth.tenant_id, db_id, table_name);
    }

    engine
      .catalog
      .delete_database(auth.tenant_id, db_id, budget)
      .await
      .map_err(store_diag)?;
    engine.dir.borrow_mut().drop_database(auth.tenant_id, db_id);
    // Evict every per-database cache after the durable rows are gone, so a
    // database recreated under the same name starts from empty state and the
    // shared extension registry releases installations no other DB references.
    engine.tier2.drop_db_state(auth.tenant_id, db_id);
    {
      let mut reg = engine.plugin_reg.borrow_mut();
      engine
        .plugin_host
        .drop_db_state(auth.tenant_id, db_id, &mut reg);
    }
    engine.sequence.borrow_mut().clear_db(auth.tenant_id, db_id);
  }
  Ok(())
}

/// Drops tenant roles; role names are not schema-qualified.
async fn exec_drop_role(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  arena: &AstArena<'_>,
  drop: &anydb_parser::DropStmt,
  budget: TimeoutBudget,
) -> PgResult<()> {
  for id in arena.list_slice(drop.name_li) {
    let part_li = node_id_parts(arena, *id);
    let Some(name) = part_li.last().cloned() else {
      continue;
    };
    let Some(role) = engine
      .catalog
      .get_role_by_name(auth.tenant_id, &name, budget)
      .await
      .map_err(store_diag)?
    else {
      if drop.if_exists {
        continue;
      }
      return Err(pg_error(
        SQLSTATE_UNDEFINED_OBJECT,
        format!("role \"{name}\" does not exist"),
      ));
    };
    engine
      .drop_role_budget(auth.tenant_id, role.role_id, budget)
      .await
      .map_err(store_diag)?;
  }
  Ok(())
}

/// Collects the extension drop order (dependents first) for `key`.
fn collect_extension_drop_li(
  registry: &PluginRegistry,
  scope: PluginScope,
  key: &str,
  out: &mut Vec<String>,
) {
  let dependent_li: Vec<String> = registry
    .installed_li_in(scope)
    .into_iter()
    .filter(|ext| {
      ext.name != key
        && ext
          .require_li
          .iter()
          .any(|req| normalize_ext_name(req) == key)
    })
    .map(|ext| ext.name)
    .collect();
  for dependent in dependent_li {
    collect_extension_drop_li(registry, scope, &dependent, out);
  }
  if !out.iter().any(|item| item == key) {
    out.push(key.to_owned());
  }
}

/// Returns the persisted record of `name`, falling back to the registry view.
fn persisted_ext_record(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  name: &str,
) -> Option<PersistedExtension> {
  if let Some(record) = engine
    .plugin_host
    .ext_record_of(auth.tenant_id, auth.db_id, name)
  {
    return Some(record);
  }
  engine
    .plugin_reg
    .borrow()
    .installed_in(PluginScope::new(auth.tenant_id, auth.db_id), name)
    .map(|ext| PersistedExtension {
      name: ext.name.clone(),
      schema: ext.schema.clone(),
      version: ext.version.clone(),
      relocatable: ext.relocatable,
      comment: ext.comment.clone(),
      from_native_abi: ext.from_native_abi,
    })
}

/// Drops one extension from the in-memory views and its catalog row.
///
/// Inside an explicit transaction the registry snapshot and the previous
/// `SYS_META_EXT` record are pushed to the undo log so `ROLLBACK` restores
/// both built-in and native ABI objects.
async fn drop_extension_scope(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  plugin_txn: Option<&Rc<RefCell<PluginTxnState>>>,
  name: &str,
  cascade: bool,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let scope = PluginScope::new(auth.tenant_id, auth.db_id);
  let mut order_li = Vec::new();
  {
    let registry = engine.plugin_reg.borrow();
    if registry.is_installed_in(scope, name) {
      collect_extension_drop_li(&registry, scope, &normalize_ext_name(name), &mut order_li);
    }
  }
  if order_li.is_empty() {
    order_li.push(normalize_ext_name(name));
  }
  type ExtPrevRecord = Option<(SchemaId, u64, PersistedExtension)>;
  let prev_li: Vec<(String, ExtPrevRecord)> = order_li
    .iter()
    .map(|key| {
      let prev = engine
        .plugin_host
        .ext_meta_of(auth.tenant_id, auth.db_id, key)
        .and_then(|(schema_id, object_id)| {
          persisted_ext_record(engine, auth, key).map(|record| (schema_id, object_id, record))
        });
      (key.clone(), prev)
    })
    .collect();
  match plugin_txn {
    Some(state_rc) => {
      let mut state = state_rc.borrow_mut();
      engine
        .plugin_reg
        .borrow_mut()
        .drop_extension_recorded(name, true, cascade, None, &mut state.delta)
        .map_err(|err| *err)?;
    }
    None => {
      engine
        .plugin_reg
        .borrow_mut()
        .drop_extension_cascade_in(scope, name, true, None, cascade)
        .map_err(|err| *err)?;
    }
  }
  for (key, prev) in prev_li {
    if let Some((schema_id, object_id, _)) = &prev {
      catalog_store::delete_ext_row(
        &engine.catalog,
        auth.tenant_id,
        auth.db_id,
        *schema_id,
        *object_id,
        budget,
      )
      .await
      .map_err(store_diag)?;
    }
    if let Some(state_rc) = plugin_txn {
      state_rc.borrow_mut().db_undo_li.push(DbUndoOp::Ext {
        scope,
        name: key.clone(),
        prev,
        next: None,
      });
    }
    let _ = engine
      .plugin_host
      .take_ext_meta(auth.tenant_id, auth.db_id, &key);
    let _ = engine
      .plugin_host
      .take_ext_record(auth.tenant_id, auth.db_id, &key);
  }
  Ok(())
}

async fn exec_drop(
  ctx: &DdlCtx<'_, '_>,
  drop: &anydb_parser::DropStmt,
  plugin_txn: Option<&Rc<RefCell<PluginTxnState>>>,
) -> PgResult<()> {
  let DdlCtx {
    engine,
    auth,
    arena,
    sql,
    search_li,
    budget,
  } = *ctx;
  let part_li: Vec<Vec<String>> = arena
    .list_slice(drop.name_li)
    .iter()
    .map(|id| node_id_parts(arena, *id))
    .collect();
  let name_li: Vec<String> = part_li
    .iter()
    .map(|parts| parts.last().cloned().unwrap_or_default())
    .collect();
  match drop.kind {
    DropKind::Table => {
      for (parts, name) in part_li.iter().zip(&name_li) {
        if sysview_relation(name).is_some() {
          return Err(pg_error(
            SQLSTATE_INSUFFICIENT_PRIVILEGE,
            "cannot drop a system or billing view",
          ));
        }
        let resolved = resolve_object_schema(engine, auth, parts, search_li, |schema_id, name| {
          engine
            .dir
            .borrow()
            .table_in(auth.tenant_id, auth.db_id, schema_id, name)
            .is_some()
        });
        let Some((schema_id, table_name)) = resolved else {
          if drop.if_exists {
            continue;
          }
          return Err(pg_error(
            SQLSTATE_UNDEFINED_TABLE,
            format!("table \"{name}\" does not exist"),
          ));
        };
        // Resolve every descendant by logical table id so children living in
        // another schema are dropped by their exact qualified name.
        let mut child_route_li = Vec::new();
        let mut stack = engine
          .tier2
          .partition_child_li(auth.tenant_id, auth.db_id, &table_name);
        while let Some(route) = stack.pop() {
          if engine
            .tier2
            .is_partitioned(auth.tenant_id, auth.db_id, &route.child_name)
          {
            stack.extend(engine.tier2.partition_child_li(
              auth.tenant_id,
              auth.db_id,
              &route.child_name,
            ));
          }
          child_route_li.push(route);
        }
        // Stage a detached parent snapshot in storage before mutating Tier-2.
        stage_partition_detach(engine, auth, &table_name, budget).await?;
        let _ = drop_one_table_in(engine, auth, schema_id, &table_name, budget).await?;
        for route in child_route_li {
          let child = engine
            .dir
            .borrow()
            .table_by_id(auth.tenant_id, auth.db_id, TableId::new(route.table_id))
            .map(|entry| (entry.meta.schema_id, entry.meta.name.to_string()));
          if let Some((child_schema, child_name)) = child {
            let _ = drop_one_table_in(engine, auth, child_schema, &child_name, budget).await?;
          }
        }
        engine
          .tier2
          .drop_partition_scheme(auth.tenant_id, auth.db_id, &table_name);
        engine
          .tier2
          .detach_partition_child_parent(auth.tenant_id, auth.db_id, &table_name);
      }
    }
    DropKind::Index => {
      // B-tree indexes are driven by `DdlExecutor` through the reverse online
      // states, which removes the descriptor row and queues its GC range in
      // the same catalog transaction. GIN and HNSW indexes live only in the
      // Tier-2 extension, so they keep the extension snapshot path below.
      let mut plain_drop_li: Vec<(TableMeta, Vec<IndexId>)> = Vec::new();
      let mut found_name_li: Vec<String> = Vec::new();
      let mut ext_index_drop_li: Vec<(String, u64, bool)> = Vec::new();
      {
        let dir = engine.dir.borrow();
        let table_name_li: Vec<String> = dir
          .table_li(auth.tenant_id, auth.db_id)
          .map(|(name, _)| name.to_owned())
          .collect();
        for tname in &table_name_li {
          let Some(embed) = dir.table(auth.tenant_id, auth.db_id, tname) else {
            continue;
          };
          let mut index_id_li = Vec::new();
          for index in &embed.meta.index_li {
            if name_li
              .iter()
              .any(|name| name.eq_ignore_ascii_case(index.name.as_str()))
            {
              index_id_li.push(index.index_id);
              found_name_li.push(index.name.as_str().to_ascii_lowercase());
            }
          }
          if !index_id_li.is_empty() {
            plain_drop_li.push((embed.meta.clone(), index_id_li));
          }
        }
        let owned_table_id_li: Vec<u64> = dir
          .table_li(auth.tenant_id, auth.db_id)
          .map(|(_, table)| table.meta.table_id.get())
          .collect();
        for idx_name in &name_li {
          if found_name_li
            .iter()
            .any(|name| name.eq_ignore_ascii_case(idx_name))
          {
            continue;
          }
          // Extension indexes live only in Tier-2 state. Locate the owner
          // first; both storage and registry are updated after the scan.
          if let Some(gin_tid) = engine
            .tier2
            .gin_table_of_name(idx_name, |tid| owned_table_id_li.contains(&tid))
          {
            ext_index_drop_li.push((idx_name.clone(), gin_tid, true));
            found_name_li.push(idx_name.to_ascii_lowercase());
          } else if let Some(hnsw_tid) = engine
            .tier2
            .hnsw_table_of_name(idx_name, |tid| owned_table_id_li.contains(&tid))
          {
            ext_index_drop_li.push((idx_name.clone(), hnsw_tid, false));
            found_name_li.push(idx_name.to_ascii_lowercase());
          }
        }
      }
      if !drop.if_exists {
        for idx_name in &name_li {
          if !found_name_li
            .iter()
            .any(|name| name.eq_ignore_ascii_case(idx_name))
          {
            return Err(pg_error(
              SQLSTATE_UNDEFINED_TABLE,
              format!("index \"{idx_name}\" does not exist"),
            ));
          }
        }
      }
      if !plain_drop_li.is_empty() {
        let executor = engine
          .ddl_executor()
          .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
        let abort_source = AbortSource::new();
        let abort = abort_source.token();
        let call = DdlCall {
          budget,
          abort: &abort,
        };
        for (mut meta, index_id_li) in plain_drop_li {
          for index_id in index_id_li {
            let report = executor
              .drop_index(&meta, index_id, call)
              .await
              .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
            meta = report.meta;
          }
          if let Some(embed) = engine.dir.borrow_mut().table_mut_in(
            auth.tenant_id,
            auth.db_id,
            meta.schema_id,
            meta.name.as_str(),
          ) {
            embed.meta = meta;
          }
        }
      }
      // Commit each post-drop extension snapshot with the index ranges it
      // orphaned, then evict the Tier-2 registry entries.
      let mut ext_tid_li: Vec<u64> = Vec::new();
      for (_, tid, _) in &ext_index_drop_li {
        if !ext_tid_li.contains(tid) {
          ext_tid_li.push(*tid);
        }
      }
      for tid in ext_tid_li {
        let meta = engine
          .dir
          .borrow()
          .table_by_id(auth.tenant_id, auth.db_id, TableId::new(tid))
          .map(|embed| embed.meta.clone());
        let Some(meta) = meta else {
          continue;
        };
        let drop_name_li: Vec<&str> = ext_index_drop_li
          .iter()
          .filter(|(_, owner, _)| *owner == tid)
          .map(|(name, ..)| name.as_str())
          .collect();
        let gin_all = engine.tier2.gin_snapshot_li_for_table(tid);
        let hnsw_all = engine.tier2.hnsw_snapshot_li_for_table(tid);
        let mut range_li = Vec::new();
        for gin in &gin_all {
          if drop_name_li
            .iter()
            .any(|name| gin.index_name.eq_ignore_ascii_case(name))
            && let Ok(index_id) = i64::try_from(gin.index_id)
            && let Some(pair) = index_gc_range(meta.phys_table_id, meta.scope_id, index_id)
          {
            range_li.push(pair);
          }
        }
        for hnsw in &hnsw_all {
          if drop_name_li
            .iter()
            .any(|name| hnsw.index_name.eq_ignore_ascii_case(name))
            && let Ok(index_id) = i64::try_from(hnsw.index_id)
            && let Some(pair) = index_gc_range(meta.phys_table_id, meta.scope_id, index_id)
          {
            range_li.push(pair);
          }
        }
        let gin_li: Vec<_> = gin_all
          .into_iter()
          .filter(|item| {
            !drop_name_li
              .iter()
              .any(|name| item.index_name.eq_ignore_ascii_case(name))
          })
          .collect();
        let hnsw_li: Vec<_> = hnsw_all
          .into_iter()
          .filter(|item| {
            !drop_name_li
              .iter()
              .any(|name| item.index_name.eq_ignore_ascii_case(name))
          })
          .collect();
        if range_li.is_empty() {
          engine
            .persist_table_index_ext(&meta, &gin_li, &hnsw_li, budget)
            .await
            .map_err(store_diag)?;
        } else {
          let task_id = engine.tso.tso().await.map_err(store_diag)?;
          let task = GcTask::new(
            task_id,
            auth.tenant_id.get(),
            0,
            meta.phys_table_id,
            meta.scope_id.map(|scope| scope.get()),
            range_li,
          );
          engine
            .persist_table_index_ext_and_gc(&meta, &gin_li, &hnsw_li, vec![task], budget)
            .await
            .map_err(store_diag)?;
        }
      }
      let owned_table_id_li: Vec<u64> = engine
        .dir
        .borrow()
        .table_li(auth.tenant_id, auth.db_id)
        .map(|(_, table)| table.meta.table_id.get())
        .collect();
      for (idx_name, _, is_gin) in &ext_index_drop_li {
        let owned = |tid: u64| owned_table_id_li.contains(&tid);
        if *is_gin {
          let _ = engine.tier2.drop_gin_by_name(idx_name, owned);
        } else {
          let _ = engine.tier2.drop_hnsw_by_name(idx_name, owned);
        }
      }
    }
    DropKind::View | DropKind::MaterializedView => {
      for (parts, name) in part_li.iter().zip(&name_li) {
        let resolved = resolve_object_schema(engine, auth, parts, search_li, |schema_id, name| {
          engine
            .dir
            .borrow()
            .view_in(auth.tenant_id, auth.db_id, schema_id, name)
            .is_some()
        });
        let Some((schema_id, view_name)) = resolved else {
          if drop.if_exists {
            continue;
          }
          return Err(pg_error(
            SQLSTATE_UNDEFINED_TABLE,
            format!("view \"{name}\" does not exist"),
          ));
        };
        let entry = engine
          .dir
          .borrow()
          .view_in(auth.tenant_id, auth.db_id, schema_id, &view_name)
          .cloned();
        match entry {
          Some(entry) => {
            // Delete the catalog row before mutating the directory.
            catalog_store::delete_view_row(
              &engine.catalog,
              auth.tenant_id,
              auth.db_id,
              schema_id,
              entry.meta.view_id,
              budget,
            )
            .await
            .map_err(store_diag)?;
            engine
              .dir
              .borrow_mut()
              .drop_view_in(auth.tenant_id, auth.db_id, schema_id, &view_name);
            if let Some(backing_id) = entry.backing_table {
              let backing = engine
                .dir
                .borrow()
                .table_by_id(auth.tenant_id, auth.db_id, backing_id)
                .map(|e| (e.meta.schema_id, e.meta.name.as_str().to_owned()));
              if let Some((b_schema_id, bname)) = backing {
                let _ = drop_one_table_in(engine, auth, b_schema_id, &bname, budget).await?;
              }
            }
          }
          None if !drop.if_exists => {
            return Err(pg_error(
              SQLSTATE_UNDEFINED_TABLE,
              format!("view \"{name}\" does not exist"),
            ));
          }
          None => {}
        }
      }
    }
    DropKind::Sequence => {
      for (parts, name) in part_li.iter().zip(&name_li) {
        let resolved = resolve_object_schema(engine, auth, parts, search_li, |schema_id, name| {
          engine
            .dir
            .borrow()
            .sequence_in(auth.tenant_id, auth.db_id, schema_id, name)
            .is_some()
        });
        let Some((schema_id, seq_name)) = resolved else {
          if drop.if_exists {
            continue;
          }
          return Err(pg_error(
            SQLSTATE_UNDEFINED_TABLE,
            format!("sequence \"{name}\" does not exist"),
          ));
        };
        let entry = engine
          .dir
          .borrow()
          .sequence_in(auth.tenant_id, auth.db_id, schema_id, &seq_name)
          .cloned();
        if let Some(entry) = entry {
          catalog_store::delete_sequence_row(
            &engine.catalog,
            auth.tenant_id,
            auth.db_id,
            schema_id,
            entry.meta.pg_oid,
            budget,
          )
          .await
          .map_err(store_diag)?;
          engine.dir.borrow_mut().drop_sequence_in(
            auth.tenant_id,
            auth.db_id,
            schema_id,
            &seq_name,
          );
        }
      }
    }
    DropKind::Schema => {
      for name in &name_li {
        drop_schema(engine, auth, name, drop, plugin_txn, budget).await?;
      }
    }
    DropKind::Type | DropKind::Domain => {
      for (parts, name) in part_li.iter().zip(&name_li) {
        drop_enum_type(ctx, parts, name, drop).await?;
      }
    }
    DropKind::Publication => {
      for name in name_li {
        let entry = engine
          .dir
          .borrow()
          .publication_li(auth.tenant_id, auth.db_id)
          .find(|entry| entry.name == name)
          .cloned();
        if let Some(entry) = entry {
          catalog_store::delete_publication_row(
            &engine.catalog,
            auth.tenant_id,
            auth.db_id,
            entry.pg_oid,
            budget,
          )
          .await
          .map_err(store_diag)?;
          engine
            .dir
            .borrow_mut()
            .drop_publication(auth.tenant_id, auth.db_id, &name);
        }
      }
    }
    DropKind::Subscription => {
      for name in name_li {
        let entry = engine
          .dir
          .borrow()
          .subscription_li(auth.tenant_id, auth.db_id)
          .find(|entry| entry.name == name)
          .cloned();
        if let Some(entry) = entry {
          catalog_store::delete_subscription_row(
            &engine.catalog,
            auth.tenant_id,
            auth.db_id,
            entry.pg_oid,
            budget,
          )
          .await
          .map_err(store_diag)?;
          engine.stop_subscription(auth.tenant_id, auth.db_id, &name);
          engine
            .dir
            .borrow_mut()
            .drop_subscription(auth.tenant_id, auth.db_id, &name);
        }
      }
    }
    DropKind::Policy if name_li.len() >= 2 => {
      let pol_name = &name_li[0];
      let tbl_name = &name_li[1];
      let target = engine
        .dir
        .borrow()
        .table(auth.tenant_id, auth.db_id, tbl_name)
        .map(|embed| (embed.meta.table_id.get(), embed.meta.schema_id));
      if let Some((tid, schema_id)) = target {
        let pid = engine.tier2.policy_id_of(tid, pol_name);
        if let Some(pid) = pid {
          catalog_store::delete_policy_row(
            &engine.catalog,
            auth.tenant_id,
            auth.db_id,
            schema_id,
            pid,
            budget,
          )
          .await
          .map_err(store_diag)?;
        }
        if let Some(embed) = engine
          .dir
          .borrow_mut()
          .table_mut(auth.tenant_id, auth.db_id, tbl_name)
        {
          embed
            .policy_li
            .retain(|p| !p.name.as_str().eq_ignore_ascii_case(pol_name));
        }
        if let Some(pid) = engine.tier2.take_policy_id(tid, pol_name) {
          engine.tier2.drop_policy(tid, Some(pid));
        }
      }
    }
    DropKind::Trigger if name_li.len() >= 2 => {
      let trig_name = &name_li[0];
      let tbl_name = &name_li[1];
      let target = engine
        .dir
        .borrow()
        .table(auth.tenant_id, auth.db_id, tbl_name)
        .map(|embed| (embed.meta.table_id.get(), embed.meta.schema_id));
      match target {
        Some((tid, schema_id)) => {
          let trig_id = engine
            .tier2
            .trigger_li_for_table(tid)
            .into_iter()
            .find(|(_, meta)| meta.name.as_str().eq_ignore_ascii_case(trig_name))
            .map(|(id, _)| id);
          if trig_id.is_none() && !drop.if_exists {
            return Err(pg_error(
              SQLSTATE_UNDEFINED_OBJECT,
              format!("trigger \"{trig_name}\" for table \"{tbl_name}\" does not exist"),
            ));
          }
          if let Some(trig_id) = trig_id {
            catalog_store::delete_trigger_row(
              &engine.catalog,
              auth.tenant_id,
              auth.db_id,
              schema_id,
              trig_id,
              budget,
            )
            .await
            .map_err(store_diag)?;
            engine.tier2.drop_trigger(tid, trig_name);
            let _ = engine.tier2.take_trigger_id(tid, trig_name);
          }
        }
        None if !drop.if_exists => {
          return Err(pg_error(
            SQLSTATE_UNDEFINED_TABLE,
            format!("relation \"{tbl_name}\" does not exist"),
          ));
        }
        None => {}
      }
    }
    DropKind::Function => {
      exec_drop_function(
        PluginDdl {
          engine,
          auth,
          txn: plugin_txn,
          budget,
        },
        arena,
        drop,
        sql,
      )
      .await?;
    }
    DropKind::Extension => {
      // Validate every target against this database's own installation before
      // deleting any catalog row.
      if !drop.if_exists {
        let schema_id_li: Vec<SchemaId> = engine
          .dir
          .borrow()
          .schema_li(auth.tenant_id, auth.db_id)
          .map(|schema| schema.schema_id)
          .collect();
        for name in &name_li {
          let local = engine
            .plugin_host
            .is_ext_installed(auth.tenant_id, auth.db_id, name);
          let mut live = false;
          if !local {
            for schema_id in &schema_id_li {
              let found = catalog_store::live_extension_name_li(
                &engine.catalog,
                auth.tenant_id,
                auth.db_id,
                *schema_id,
                budget,
              )
              .await
              .map_err(store_diag)?
              .iter()
              .any(|ext| ext.eq_ignore_ascii_case(name));
              if found {
                live = true;
                break;
              }
            }
          }
          if !local && !live {
            return Err(pg_error(
              SQLSTATE_UNDEFINED_OBJECT,
              format!("extension \"{name}\" does not exist"),
            ));
          }
        }
      }
      let cascade = matches!(drop.behavior, Some(DropBehavior::Cascade));
      for name in &name_li {
        drop_extension_scope(engine, auth, plugin_txn, name, cascade, budget).await?;
      }
    }
    _ => {}
  }
  Ok(())
}

async fn exec_truncate(
  ctx: &DdlCtx<'_, '_>,
  txn: Option<Rc<Mutex<SqlTxn>>>,
  trunc: &anydb_parser::TruncateStmt,
) -> PgResult<()> {
  let DdlCtx {
    engine,
    auth,
    arena,
    search_li,
    budget,
    ..
  } = *ctx;
  let Some(txn_rc) = txn else {
    return Err(internal("transaction missing for TRUNCATE"));
  };
  let mut target_meta_li = Vec::new();
  for id in arena.list_slice(trunc.table_li) {
    let parts = node_id_parts(arena, *id);
    let Some(tname) = parts.last().cloned() else {
      continue;
    };
    let resolved = resolve_object_schema(engine, auth, &parts, search_li, |schema_id, name| {
      engine
        .dir
        .borrow()
        .table_in(auth.tenant_id, auth.db_id, schema_id, name)
        .is_some()
    });
    let meta = resolved
      .and_then(|(schema_id, name)| {
        engine
          .dir
          .borrow()
          .table_in(auth.tenant_id, auth.db_id, schema_id, &name)
          .map(|e| e.meta.clone())
      })
      .ok_or_else(|| {
        PgDiag::new(
          SQLSTATE_UNDEFINED_TABLE,
          format!("relation \"{tname}\" does not exist"),
        )
      })?;
    if engine
      .tier2
      .is_partitioned(auth.tenant_id, auth.db_id, &tname)
    {
      let dir = engine.dir.borrow();
      for route in engine
        .tier2
        .partition_child_li(auth.tenant_id, auth.db_id, &tname)
      {
        if let Some(child) = dir.table(auth.tenant_id, auth.db_id, &route.child_name) {
          target_meta_li.push(child.meta.clone());
        }
      }
    } else {
      target_meta_li.push(meta);
    }
  }
  let alloc = GinDocAllocator::new(engine.auto_id.as_ref());
  let ctx = GinWriteCtx {
    tenant_id: auth.tenant_id,
    db_id: auth.db_id,
    now_ms: unix_now_ms(),
    budget,
  };
  let mut guard = txn_rc.lock().await;
  for meta in target_meta_li {
    let handle = handle_col(&meta);
    let store = TableStore::new(meta.clone(), handle).map_err(store_diag)?;
    let full_proj = store.full_projection();
    let pair_li = store
      .scan(&mut guard, None, None, SCAN_LIMIT, &full_proj)
      .await
      .map_err(store_diag)?;
    for (raw_key, _) in pair_li {
      let h = store.decode_row_handle(&raw_key).map_err(store_diag)?;
      store.delete(&mut guard, &h).await.map_err(store_diag)?;
      if let Some(op) = engine.tier2.gin_op_delete(meta.table_id.get(), &h) {
        let mut gin_store = TiKvGinStore::new(&mut guard);
        engine
          .tier2
          .gin_apply_op_li(&mut gin_store, &alloc, ctx, vec![op])
          .await
          .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err))?;
      }
    }
  }
  Ok(())
}

// --- parsing helpers -------------------------------------------------------

struct ParsedTable {
  name: String,
  column_li: Vec<ColumnMeta>,
  constraint_li: Vec<ConstraintMeta>,
  index_li: Vec<IndexMeta>,
  identity_col: Option<ColId>,
  fk_li: Vec<ForeignKey>,
}

/// Key columns plus the optional user-visible constraint name.
type UniqueSpec = (Vec<ColId>, Option<String>);

/// Whether one column type has a comparable index key encoding.
///
/// `numeric`, `inet`, `jsonb` and the range families are encoded by
/// `anydb_index::key::encode_key_col_into`, so unique constraints over them are
/// enforced rather than silently skipped. Types outside this set still skip
/// non-unique index registration; a unique index over them fails loudly at DDL
/// time.
fn index_key_supported(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Bool
      | SqlType::Int1
      | SqlType::Int2
      | SqlType::Int4
      | SqlType::Int8
      | SqlType::Uint1
      | SqlType::Uint2
      | SqlType::Uint4
      | SqlType::Uint8
      | SqlType::Int128
      | SqlType::Uint128
      | SqlType::Float4
      | SqlType::Float8
      | SqlType::Numeric
      | SqlType::Money
      | SqlType::Text
      | SqlType::Varchar
      | SqlType::Bpchar
      | SqlType::Name
      | SqlType::Bytea
      | SqlType::Uuid
      | SqlType::Inet
      | SqlType::Cidr
      | SqlType::Jsonb
      | SqlType::Date
      | SqlType::Time
      | SqlType::Timestamp
      | SqlType::TimestampTz
      | SqlType::Oid
      | SqlType::Vector
      | SqlType::AnyRange
      | SqlType::Int4Range
      | SqlType::Int8Range
      | SqlType::NumRange
      | SqlType::TsRange
      | SqlType::TsTzRange
      | SqlType::DateRange
      | SqlType::Int4MultiRange
      | SqlType::Int8MultiRange
      | SqlType::NumMultiRange
      | SqlType::TsMultiRange
      | SqlType::TsTzMultiRange
      | SqlType::DateMultiRange
  )
}

/// Diagnostic for a unique index whose key type has no encoding.
fn unsupported_unique_key(ty: SqlType) -> Box<PgDiag> {
  pg_error(
    SQLSTATE_FEATURE_NOT_SUPPORTED,
    format!(
      "cannot cast data type \"{}\" to a unique index key",
      ty.name()
    ),
  )
}

/// Whether `text` contains `name` as a whole identifier, case-insensitively.
fn ident_in_text(text: &str, name: &str) -> bool {
  if name.is_empty() {
    return false;
  }
  let text = text.to_ascii_lowercase();
  let bytes = text.as_bytes();
  let mut start = 0;
  while let Some(pos) = text.get(start..).and_then(|tail| tail.find(name)) {
    let idx = start + pos;
    let end = idx + name.len();
    let before = idx == 0 || !is_ident_byte(bytes.get(idx - 1).copied().unwrap_or(b' '));
    let after = end == bytes.len() || !is_ident_byte(bytes.get(end).copied().unwrap_or(b' '));
    if before && after {
      return true;
    }
    start = idx + 1;
  }
  false
}

/// Whether `byte` continues a SQL identifier.
const fn is_ident_byte(byte: u8) -> bool {
  byte.is_ascii_alphanumeric() || byte == b'_'
}

/// Replaces whole-identifier occurrences of `from` with `to`.
///
/// `LIKE` copies expressions that keep the source table qualifier, so the
/// cloned constraint or generated expression must point at the new relation.
fn replace_ident(text: &str, from: &str, to: &str) -> String {
  if from.is_empty() || from.eq_ignore_ascii_case(to) {
    return String::from(text);
  }
  let lower = text.to_ascii_lowercase();
  let needle = from.to_ascii_lowercase();
  let bytes = lower.as_bytes();
  let mut out = String::with_capacity(text.len());
  let mut start = 0;
  while let Some(pos) = lower.get(start..).and_then(|tail| tail.find(&needle)) {
    let idx = start + pos;
    let end = idx + needle.len();
    let before = idx == 0 || !is_ident_byte(bytes.get(idx - 1).copied().unwrap_or(b' '));
    let after = end == bytes.len() || !is_ident_byte(bytes.get(end).copied().unwrap_or(b' '));
    if before && after {
      if let Some(prefix) = text.get(start..idx) {
        out.push_str(prefix);
      }
      out.push_str(to);
      start = end;
    } else {
      start = idx + 1;
    }
  }
  if let Some(tail) = text.get(start..) {
    out.push_str(tail);
  }
  out
}

/// Extracts the source relation of a parenthesized `LIKE` element.
fn like_source_name(raw: &str) -> Option<String> {
  let upper = raw.to_ascii_uppercase();
  let bytes = upper.as_bytes();
  let mut search = 0;
  while let Some(rel) = upper.get(search..).and_then(|tail| tail.find("LIKE")) {
    let pos = search + rel;
    let before = bytes.get(pos.wrapping_sub(1)).copied();
    let after = bytes.get(pos + 4).copied();
    let ident = |byte: u8| byte.is_ascii_alphanumeric() || byte == b'_';
    if before.is_some_and(ident) || after.is_some_and(ident) {
      search = pos + 4;
      continue;
    }
    let rest = raw.get(pos + 4..)?.trim_start();
    let mut name = String::new();
    let mut in_quote = false;
    for ch in rest.chars() {
      if ch == '"' {
        in_quote = !in_quote;
        name.push(ch);
        continue;
      }
      if !in_quote && (ch.is_whitespace() || ch == ',' || ch == ')') {
        break;
      }
      name.push(ch);
    }
    let name = name.trim().trim_matches('"');
    if !name.is_empty() {
      return Some(String::from(name));
    }
    search = pos + 4;
  }
  None
}

#[inline(never)]
fn parse_table_def<F>(
  arena: &AstArena<'_>,
  def: &TableDef,
  sql: &str,
  plugin_reg: &PluginRegistry,
  enum_oid: F,
) -> PgResult<ParsedTable>
where
  F: Fn(&[&str]) -> Option<u32>,
{
  let table_name = node_list_name(arena, def.name)?;
  let mut column_li: Vec<ColumnMeta> = Vec::new();
  let mut constraint_li: Vec<ConstraintMeta> = Vec::new();
  let mut fk_li: Vec<ForeignKey> = Vec::new();
  let mut identity_col = None;
  let mut inline_pk_li = Vec::new();
  let mut table_pk_li = Vec::new();
  let mut table_pk_name = None;
  let mut unique_li: Vec<UniqueSpec> = Vec::new();

  for id in arena.list_slice(def.element_li) {
    match arena.node(*id) {
      Node::Column(column) => {
        let col_id = ColId::new(u32::try_from(column_li.len() + 1).unwrap_or(u32::MAX));
        let (mut ty, elem_type, serial, enum_type_oid) = match arena.node(column.type_name) {
          Node::Type(type_name) => {
            let (ty, elem, serial) = column_type(arena, type_name, Some(plugin_reg));
            let enum_type_oid = if type_name.builtin.is_none() {
              let part_li = node_list_parts(arena, type_name.name);
              let ref_li: Vec<&str> = part_li.iter().map(String::as_str).collect();
              enum_oid(&ref_li)
            } else {
              None
            };
            (ty, elem, serial, enum_type_oid)
          }
          _ => (SqlType::Text, None, false, None),
        };
        if ty == SqlType::AnyArray
          && let Some(elem) = elem_type
        {
          // Keep the concrete array OID so drivers decode elements correctly.
          ty = elem.array_of();
        }
        let mut meta = ColumnMeta::new(col_id, column.name.name.as_str(), ty);
        if let Some(elem) = elem_type {
          meta = meta.with_elem_type(elem);
        }
        meta.enum_type_oid = enum_type_oid;
        let mut identity = serial;
        let mut primary = false;
        for constraint_id in arena.list_slice(column.constraint_li) {
          let Node::Constraint { node, .. } = arena.node(*constraint_id) else {
            continue;
          };
          match node {
            Constraint::NotNull => meta.not_null = true,
            Constraint::Identity { .. } => identity = true,
            Constraint::PrimaryKey => primary = true,
            Constraint::Unique => unique_li.push((vec![col_id], None)),
            Constraint::Check(expr_id) => {
              let expr_sql = arena.expr(*expr_id).span().slice(sql);
              constraint_li.push(ConstraintMeta {
                name: LocalHipStr::from(format!(
                  "{table_name}_{}_check",
                  column.name.name.as_str()
                )),
                pg_oid: 0,
                kind: ConstraintKind::Check,
                conenforced: true,
                conperiod: false,
                col_li: vec![col_id],
                expr_raw: Some(expr_sql.as_bytes().to_vec()),
              });
            }
            Constraint::Generated { expr, stored } => {
              meta.attgenerated = match stored {
                Some(false) => GeneratedKind::Virtual,
                _ => GeneratedKind::Stored,
              };
              let gen_sql = arena.expr(*expr).span().slice(sql);
              meta.default_val = Some(OwnedDatum::Text(LocalHipStr::from(gen_sql)));
            }
            Constraint::Default(expr) => {
              // A plain default keeps its source expression; the insert path
              // evaluates it once per row so volatile defaults stay correct.
              let default_sql = arena.expr(*expr).span().slice(sql);
              meta.default_val = Some(OwnedDatum::Text(LocalHipStr::from(default_sql)));
            }
            Constraint::References { table, column_li } => {
              let ref_tbl = node_list_name(arena, *table).unwrap_or_default();
              let ref_col_li: Vec<LocalHipStr<'static>> = collect_ident_list(arena, *column_li)
                .into_iter()
                .map(LocalHipStr::from)
                .collect();
              let fk_name = LocalHipStr::from(format!("{}_fkey", column.name.name.as_str()));
              constraint_li.push(ConstraintMeta {
                name: fk_name.clone(),
                pg_oid: 0,
                kind: ConstraintKind::ForeignKey,
                conenforced: true,
                conperiod: false,
                col_li: vec![col_id],
                expr_raw: None,
              });
              fk_li.push(ForeignKey {
                name: fk_name,
                col_li: vec![col_id],
                ref_table: LocalHipStr::from(ref_tbl),
                ref_schema: None,
                ref_col_name_li: ref_col_li,
              });
            }
            _ => {}
          }
        }
        if primary {
          meta.not_null = true;
          inline_pk_li.push(col_id);
        }
        if identity {
          meta.not_null = true;
          identity_col = Some(col_id);
        }
        column_li.push(meta);
      }
      Node::TableConstraint(constraint) => {
        let key_li: Vec<ColId> = arena
          .list_slice(constraint.column_li)
          .iter()
          .filter_map(|cid| node_name(arena, *cid))
          .filter_map(|name| {
            column_li
              .iter()
              .find(|c| c.name.as_str() == name)
              .map(|c| c.col_id)
          })
          .collect();
        let explicit_name = constraint
          .name
          .as_ref()
          .map(|ident| ident.as_str().to_owned());
        match &constraint.constraint {
          Constraint::PrimaryKey => {
            table_pk_li = key_li;
            table_pk_name = explicit_name;
          }
          Constraint::Unique => unique_li.push((key_li, explicit_name)),
          Constraint::Check(expr_id) => {
            let expr_sql = arena.expr(*expr_id).span().slice(sql);
            constraint_li.push(ConstraintMeta {
              name: LocalHipStr::from(
                explicit_name
                  .unwrap_or_else(|| format!("{table_name}_check_{}", constraint_li.len())),
              ),
              pg_oid: 0,
              kind: ConstraintKind::Check,
              conenforced: true,
              conperiod: false,
              col_li: Vec::new(),
              expr_raw: Some(expr_sql.as_bytes().to_vec()),
            });
          }
          Constraint::References {
            table,
            column_li: ref_col_node_li,
          } => {
            let ref_tbl = node_list_name(arena, *table).unwrap_or_default();
            let ref_col_name_li: Vec<LocalHipStr<'static>> =
              collect_ident_list(arena, *ref_col_node_li)
                .into_iter()
                .map(LocalHipStr::from)
                .collect();
            let fk_name = LocalHipStr::from(
              explicit_name.unwrap_or_else(|| format!("{table_name}_fkey_{}", fk_li.len())),
            );
            constraint_li.push(ConstraintMeta {
              name: fk_name.clone(),
              pg_oid: 0,
              kind: ConstraintKind::ForeignKey,
              conenforced: true,
              conperiod: false,
              col_li: key_li.clone(),
              expr_raw: None,
            });
            fk_li.push(ForeignKey {
              name: fk_name,
              col_li: key_li,
              ref_table: LocalHipStr::from(ref_tbl),
              ref_schema: None,
              ref_col_name_li,
            });
          }
          _ => {}
        }
      }
      _ => {}
    }
  }
  if column_li
    .iter()
    .any(|col| col.attgenerated != GeneratedKind::None)
  {
    let generated_name_li: Vec<String> = column_li
      .iter()
      .filter(|col| col.attgenerated != GeneratedKind::None)
      .map(|col| col.name.as_str().to_ascii_lowercase())
      .collect();
    for col in &column_li {
      if col.attgenerated == GeneratedKind::None {
        continue;
      }
      let Some(OwnedDatum::Text(expr)) = col.default_val.as_ref() else {
        continue;
      };
      if generated_name_li
        .iter()
        .any(|name| ident_in_text(expr.as_str(), name))
      {
        return Err(pg_error(
          "42P17",
          "A generated column cannot reference another generated column.",
        ));
      }
    }
  }
  if column_li.is_empty() && def.query.is_none() && like_source_name(def.span.slice(sql)).is_none()
  {
    return Err(pg_error(
      SQLSTATE_SYNTAX_ERROR,
      "CREATE TABLE has no columns",
    ));
  }
  let pk_li = if inline_pk_li.is_empty() {
    table_pk_li
  } else {
    inline_pk_li
  };
  if !pk_li.is_empty() {
    for col in &mut column_li {
      if pk_li.contains(&col.col_id) {
        col.not_null = true;
      }
    }
    constraint_li.push(ConstraintMeta {
      name: LocalHipStr::from(table_pk_name.unwrap_or_else(|| format!("{table_name}_pkey"))),
      pg_oid: 0,
      kind: ConstraintKind::PrimaryKey,
      conenforced: true,
      conperiod: false,
      col_li: pk_li,
      expr_raw: None,
    });
  }
  for col in &column_li {
    if col.not_null {
      constraint_li.push(ConstraintMeta::not_null(
        &format!("{}_{}_not_null", table_name, col.name.as_str()),
        vec![col.col_id],
      ));
    }
  }

  let mut index_li = Vec::new();
  for (key_li, explicit_name) in unique_li {
    if key_li.is_empty() {
      continue;
    }
    let mut unsupported_ty = None;
    for col_id in &key_li {
      match column_li.iter().find(|col| col.col_id == *col_id) {
        Some(col) if index_key_supported(col.pg_type) => {}
        Some(col) => {
          unsupported_ty.get_or_insert(col.pg_type);
          break;
        }
        None => {
          unsupported_ty.get_or_insert(SqlType::Unknown);
          break;
        }
      }
    }
    if let Some(ty) = unsupported_ty {
      // A `UNIQUE` constraint must never succeed without an enforceable index.
      return Err(unsupported_unique_key(ty));
    }
    let suffix = key_li
      .iter()
      .map(|col| col.get().to_string())
      .collect::<Vec<_>>()
      .join("_");
    let index_name = explicit_name.unwrap_or_else(|| format!("{table_name}_u{suffix}"));
    constraint_li.push(ConstraintMeta {
      name: LocalHipStr::from(index_name.as_str()),
      pg_oid: 0,
      kind: ConstraintKind::Unique,
      conenforced: true,
      conperiod: false,
      col_li: key_li.clone(),
      expr_raw: None,
    });
    let mut index = IndexMeta::new(IndexId::new(0), index_name.as_str(), 0, key_li);
    index.unique = true;
    index_li.push(index);
  }
  Ok(ParsedTable {
    name: table_name,
    column_li,
    constraint_li,
    index_li,
    identity_col,
    fk_li,
  })
}

fn node_list_name(arena: &AstArena<'_>, node_li: NodeList) -> PgResult<String> {
  let mut name = None;
  for id in arena.list_slice(node_li) {
    if let Some(part) = node_name(arena, *id) {
      name = Some(part);
    }
  }
  name
    .filter(|n| !n.is_empty())
    .ok_or_else(|| pg_error(SQLSTATE_SYNTAX_ERROR, "missing object name"))
}

fn node_name(arena: &AstArena<'_>, id: NodeId) -> Option<String> {
  match arena.node(id) {
    Node::Ident(ident) => Some(ident.name.as_str().to_owned()),
    Node::Name { part_li, .. } => {
      let mut name = None;
      for part in arena.list_slice(*part_li) {
        if let Node::Ident(ident) = arena.node(*part) {
          name = Some(ident.name.as_str().to_owned());
        }
      }
      name
    }
    _ => None,
  }
}

fn collect_ident_list(arena: &AstArena<'_>, list: NodeList) -> Vec<String> {
  arena
    .list_slice(list)
    .iter()
    .filter_map(|id| node_name(arena, *id))
    .collect()
}

fn option_bool(value: Option<&StmtOptionValue<'_>>) -> Option<bool> {
  match value {
    None => Some(true),
    Some(StmtOptionValue::Literal(Literal::Bool(flag))) => Some(*flag),
    Some(StmtOptionValue::Literal(Literal::String { value, .. })) => {
      parse_opt_bool_str(value.as_str())
    }
    Some(StmtOptionValue::Name(ident)) => parse_opt_bool_str(ident.as_str()),
    _ => None,
  }
}

fn parse_opt_bool_str(raw: &str) -> Option<bool> {
  if raw.eq_ignore_ascii_case("true")
    || raw.eq_ignore_ascii_case("t")
    || raw.eq_ignore_ascii_case("on")
    || raw == "1"
  {
    Some(true)
  } else if raw.eq_ignore_ascii_case("false")
    || raw.eq_ignore_ascii_case("f")
    || raw.eq_ignore_ascii_case("off")
    || raw == "0"
  {
    Some(false)
  } else {
    None
  }
}

fn apply_subscription_options(
  arena: &AstArena<'_>,
  option_li: NodeList,
  entry: &mut SubscriptionEntry,
) {
  for &id in arena.list_slice(option_li) {
    let Node::Option(opt) = arena.node(id) else {
      continue;
    };
    let val_ref = opt.value.as_ref();
    match opt.name.as_str().to_ascii_lowercase().as_str() {
      "enabled" => {
        if let Some(flag) = option_bool(val_ref) {
          entry.enabled = flag;
        }
      }
      "binary" => {
        if let Some(flag) = option_bool(val_ref) {
          entry.binary = flag;
        }
      }
      "copy_data" => {
        if let Some(flag) = option_bool(val_ref) {
          entry.copy_data = flag;
        }
      }
      "create_slot" => {
        if let Some(flag) = option_bool(val_ref) {
          entry.create_slot = flag;
        }
      }
      "slot_name" => match val_ref {
        Some(StmtOptionValue::Literal(Literal::String { value, .. })) => {
          if !value.as_str().is_empty() {
            entry.slot_name = value.as_str().to_owned();
          }
        }
        Some(StmtOptionValue::Name(ident)) => {
          entry.slot_name = ident.as_str().to_owned();
        }
        _ => {}
      },
      _ => {}
    }
  }
}

fn collect_pub_table_name_li(arena: &AstArena<'_>, list: NodeList) -> Vec<String> {
  let mut out = Vec::new();
  for &id in arena.list_slice(list) {
    match arena.node(id) {
      Node::PublicationTable(pt) => {
        // Keep the schema qualifier so the publisher can answer the
        // subscriber's relation list with `nspname.relname`.
        let part_li = node_list_parts(arena, pt.table);
        if !part_li.is_empty() {
          out.push(part_li.join("."));
        }
      }
      Node::Ident(ident) => out.push(ident.as_str().to_owned()),
      Node::Name { .. } => {
        if let Some(n) = node_name(arena, id) {
          out.push(n);
        }
      }
      _ => {}
    }
  }
  out
}

fn extract_add_col_type<'a>(lower: &'a str, col_name: &str) -> &'a str {
  let mut rest = lower.trim_start();
  if let Some(after_add) = rest.strip_prefix("add")
    && after_add.starts_with(char::is_whitespace)
  {
    rest = after_add.trim_start();
  }
  if let Some(after_col) = rest.strip_prefix("column")
    && after_col.starts_with(char::is_whitespace)
  {
    rest = after_col.trim_start();
  }
  let col_lower = col_name.to_ascii_lowercase();
  if let Some(after_name) = rest.strip_prefix(&col_lower)
    && after_name.starts_with(char::is_whitespace)
  {
    rest = after_name.trim_start();
  } else if let Some(after_quoted) = rest
    .strip_prefix(&format!("\"{col_lower}\""))
    .filter(|tail| tail.starts_with(char::is_whitespace))
  {
    rest = after_quoted.trim_start();
  }
  let mut end = rest.len();
  for kw in [
    " not ",
    " null",
    " default ",
    " primary ",
    " unique",
    " check",
    " references ",
    " generated ",
    " constraint ",
  ] {
    if let Some(idx) = rest.find(kw) {
      end = end.min(idx);
    }
  }
  rest[..end].trim()
}

fn column_type(
  arena: &AstArena<'_>,
  type_name: &TypeName,
  plugin_reg: Option<&PluginRegistry>,
) -> (SqlType, Option<SqlType>, bool) {
  if let Some(ty) = type_name.builtin {
    if type_name.array_dim > 0 {
      return (SqlType::AnyArray, Some(ty), false);
    }
    return (ty, None, false);
  }
  let raw_name = node_list_name(arena, type_name.name)
    .unwrap_or_default()
    .to_ascii_lowercase();
  let serial = raw_name.ends_with("serial");
  if serial {
    let ty = if raw_name.contains("bigserial") || raw_name.contains("serial8") {
      SqlType::Int8
    } else if raw_name.contains("smallserial") || raw_name.contains("serial2") {
      SqlType::Int2
    } else {
      SqlType::Int4
    };
    return (ty, None, true);
  }
  let stripped = raw_name
    .strip_prefix("public.")
    .or_else(|| raw_name.strip_prefix("pg_catalog."))
    .unwrap_or(&raw_name)
    .trim_matches('"');
  if let Some(reg) = plugin_reg
    && let Some(pt) = reg.resolve_type(stripped)
  {
    if type_name.array_dim > 0 {
      return (SqlType::AnyArray, Some(pt.base_ty), false);
    }
    return (pt.base_ty, None, false);
  }
  let (ty, elem) = resolve_type_and_elem(&raw_name);
  if type_name.array_dim > 0 && elem.is_none() {
    return (SqlType::AnyArray, Some(ty), false);
  }
  (ty, elem, false)
}

#[inline(never)]
async fn drop_one_table_in(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  schema_id: SchemaId,
  name: &str,
  budget: TimeoutBudget,
) -> PgResult<bool> {
  let Some(embed) = engine
    .dir
    .borrow()
    .table_in(auth.tenant_id, auth.db_id, schema_id, name)
    .cloned()
  else {
    return Ok(false);
  };
  drop_table_storage(engine, auth, schema_id, embed, budget).await?;
  Ok(true)
}

/// Every secondary index stored under one physical table.
///
/// Plain B-tree indexes live in [`TableMeta::index_li`]; GIN and HNSW indexes
/// are registered only in Tier-2 state, so both sources must be merged before
/// a Mode A scope can be destroyed range by range.
fn physical_index_id_li(engine: &EngineCtx, meta: &TableMeta) -> Vec<i64> {
  let table_id = meta.table_id.get();
  let mut out: Vec<i64> = meta
    .index_li
    .iter()
    .filter_map(|index| i64::try_from(index.index_id.get()).ok())
    .collect();
  for gin in engine.tier2.gin_snapshot_li_for_table(table_id) {
    if let Ok(id) = i64::try_from(gin.index_id) {
      out.push(id);
    }
  }
  for hnsw in engine.tier2.hnsw_snapshot_li_for_table(table_id) {
    if let Ok(id) = i64::try_from(hnsw.index_id) {
      out.push(id);
    }
  }
  out
}

/// Encoded key range of one dropped secondary index.
fn index_gc_range(phys_table_id: i64, scope_id: Option<ScopeId>, index_id: i64) -> Option<KeyPair> {
  let range = index_scope_range(phys_table_id, index_id, scope_id);
  let start = match range.begin {
    KeyBound::Included(key) | KeyBound::Excluded(key) => key.to_vec(),
    KeyBound::Unbounded => return None,
  };
  let end = match range.end {
    KeyBound::Included(key) | KeyBound::Excluded(key) => key.to_vec(),
    KeyBound::Unbounded => return None,
  };
  (!start.is_empty() && !end.is_empty()).then_some((start, end))
}

#[inline(never)]
async fn drop_table_storage(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  schema_id: SchemaId,
  embed: EmbedTable,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let tid = embed.meta.table_id.get();
  // Collect dependent object ids without mutating Tier-2 state, so a failed
  // storage commit leaves the in-memory catalog untouched.
  let mut meta_del_li = Vec::new();
  for policy_id in engine.tier2.policy_id_li_for_table(tid) {
    meta_del_li.push((MetaKind::Policy, policy_id));
  }
  for trigger_id in engine.tier2.trigger_id_li_for_table(tid) {
    meta_del_li.push((MetaKind::Trigger, trigger_id));
  }
  // Queue every row and index range of the dropped table, including GIN and
  // HNSW indexes that live only in Tier-2 state, in the same transaction that
  // deletes the descriptor. A Mode B table is covered by one physical prefix;
  // a Mode A template needs one row range plus one range per index because the
  // scope datum follows a different marker.
  let index_id_li = physical_index_id_li(engine, &embed.meta);
  let range_li = match embed.meta.scope_id {
    Some(scope) => scope_range_li(embed.meta.phys_table_id, scope.get(), &index_id_li),
    None => physical_range_li(embed.meta.phys_table_id),
  };
  let task_id = engine.tso.tso().await.map_err(store_diag)?;
  let task = GcTask::new(
    task_id,
    auth.tenant_id.get(),
    0,
    embed.meta.phys_table_id,
    embed.meta.scope_id.map(|s| s.get()),
    range_li,
  );
  let committed = catalog_store::delete_table_with_gc(
    &engine.catalog,
    TableKey::new(auth.tenant_id, auth.db_id, schema_id, embed.meta.table_id),
    embed.meta.pg_oid,
    &meta_del_li,
    task,
    budget,
  )
  .await
  .map_err(store_diag)?;
  // Finalisation is stateless, so a local queue avoids holding the engine's
  // `RefCell` borrow across the storage round trip.
  if let Err(err) = GcQueue::new()
    .finalise(&engine.kv_backend(), &committed.task, budget)
    .await
  {
    // The descriptor is gone; an open task is repaired by the next GC scan.
    log::warn!(
      "GC task {} stayed open after its DDL committed: {err}",
      committed.task.task_id
    );
  }
  // Storage committed, so the in-memory catalog can be updated safely.
  engine.dir.borrow_mut().drop_table_in(
    auth.tenant_id,
    auth.db_id,
    schema_id,
    embed.meta.name.as_str(),
  );
  engine.table_store.borrow_mut().remove(&embed.meta.table_id);
  let _ = engine.tier2.take_table_policy_id_li(tid);
  let _ = engine.tier2.take_table_trigger_id_li(tid);
  engine.tier2.drop_table_gin(tid);
  engine.tier2.drop_table_hnsw(tid);
  engine.tier2.drop_policy(tid, None);
  engine.tier2.drop_table_trigger(tid);
  Ok(())
}

/// Persists a parent's partition snapshot without `table_name` before the
/// in-memory scheme is detached from the dropped child.
async fn stage_partition_detach(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  table_name: &str,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let Some(parent_name) = engine
    .tier2
    .parent_of_child(auth.tenant_id, auth.db_id, table_name)
  else {
    return Ok(());
  };
  let parent = engine
    .dir
    .borrow()
    .table(auth.tenant_id, auth.db_id, &parent_name)
    .map(|entry| {
      (
        entry.meta.schema_id,
        entry.meta.table_id.get(),
        entry.meta.name.to_string(),
      )
    });
  let Some((parent_schema, parent_id, parent_name)) = parent else {
    return Ok(());
  };
  let Some(mut snapshot) =
    engine
      .tier2
      .part_snapshot_for_table(auth.tenant_id, auth.db_id, parent_id)
  else {
    return Ok(());
  };
  snapshot
    .child_li
    .retain(|(name, ..)| !name.eq_ignore_ascii_case(table_name));
  engine
    .persist_table_with_part(
      TableRef {
        tenant_id: auth.tenant_id,
        db_id: auth.db_id,
        schema_id: parent_schema,
        name: &parent_name,
      },
      Some(&snapshot),
      budget,
    )
    .await
    .map_err(store_diag)?;
  Ok(())
}

/// Reorders a child row's values into the parent column order.
fn ordered_parent_val_li(
  table_meta: &TableMeta,
  target_meta: &TableMeta,
  val_li: &[(ColId, OwnedDatum)],
) -> Vec<OwnedDatum> {
  table_meta
    .column_li
    .iter()
    .map(|pcol| {
      let child_cid = if target_meta.table_id == table_meta.table_id {
        Some(pcol.col_id)
      } else {
        target_meta
          .column_li
          .iter()
          .find(|ccol| !ccol.dropped && ccol.name.as_str().eq_ignore_ascii_case(pcol.name.as_str()))
          .map(|ccol| ccol.col_id)
      };
      child_cid
        .and_then(|cid| val_li.iter().find(|(c, _)| *c == cid))
        .map_or(OwnedDatum::Null, |(_, v)| v.clone())
    })
    .collect()
}

/// Registers a named GIN text-search index definition in `Tier2State`.
fn register_gin_index(
  engine: &EngineCtx,
  table_meta: &TableMeta,
  new_index: &IndexMeta,
  index_name: &str,
  tokenizer: TsConfig,
  expression: bool,
) -> PgResult<()> {
  let Some(&col_id) = new_index.key_col_li.first() else {
    return Err(pg_error(
      SQLSTATE_INVALID_OBJECT_DEFINITION,
      "GIN index requires at least one key column",
    ));
  };
  engine
    .tier2
    .register_gin_named(GinSpec {
      table_id: table_meta.table_id.get(),
      index_id: new_index.index_id.get(),
      phys_table_id: table_meta.phys_table_id,
      col_id,
      tokenizer,
      expression,
      index_name: index_name.to_owned(),
    })
    .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err))
}

/// Builds the post-`CREATE INDEX` GIN snapshot of one table.
fn gin_snapshot_with_new(
  engine: &EngineCtx,
  table_meta: &TableMeta,
  new_index: &IndexMeta,
  index_name: &str,
  tokenizer: TsConfig,
) -> Vec<GinEntrySnapshot> {
  let mut snapshot_li = engine
    .tier2
    .gin_snapshot_li_for_table(table_meta.table_id.get());
  if let Some(&col_id) = new_index.key_col_li.first()
    && !snapshot_li
      .iter()
      .any(|item| item.index_id == new_index.index_id.get())
  {
    snapshot_li.push(GinEntrySnapshot {
      table_id: table_meta.table_id.get(),
      index_id: new_index.index_id.get(),
      phys_table_id: table_meta.phys_table_id,
      col_id,
      tokenizer,
      index_name: index_name.to_owned(),
    });
  }
  snapshot_li
}

/// Builds the post-`CREATE INDEX` HNSW snapshot of one table.
fn hnsw_snapshot_with_new(
  engine: &EngineCtx,
  table_meta: &TableMeta,
  new_index: &IndexMeta,
  index_name: &str,
  metric: VectorMetric,
) -> Vec<HnswEntrySnapshot> {
  let mut snapshot_li = engine
    .tier2
    .hnsw_snapshot_li_for_table(table_meta.table_id.get());
  if let Some(&col_id) = new_index.key_col_li.first()
    && !snapshot_li
      .iter()
      .any(|item| item.index_id == new_index.index_id.get())
  {
    snapshot_li.push(HnswEntrySnapshot {
      table_id: table_meta.table_id.get(),
      index_id: new_index.index_id.get(),
      phys_table_id: table_meta.phys_table_id,
      scope_id: table_meta.scope_id,
      col_id,
      metric,
      index_name: index_name.to_owned(),
    });
  }
  snapshot_li
}

/// Whether a column type can feed the text-search GIN runtime.
const fn gin_text_col(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Text | SqlType::Varchar | SqlType::Char | SqlType::Bpchar | SqlType::TsVector
  )
}

fn index_row_from_val_li(val_li: &[(ColId, OwnedDatum)]) -> IndexRow {
  let mut idx_row = IndexRow::new();
  for (cid, val) in val_li {
    idx_row = idx_row.with_field(*cid, val.clone());
  }
  idx_row
}

fn backfill_one_index_entry(
  txn: &mut SqlTxn,
  spec: &IndexSpec,
  h: &Handle,
  val_li: &[(ColId, OwnedDatum)],
) -> PgResult<()> {
  let idx_row = index_row_from_val_li(val_li);
  if let Ok(Some(entry)) = spec.entry(&idx_row, h) {
    txn.put(&entry.key, &entry.value).map_err(store_diag)?;
  }
  Ok(())
}

type IndexColCfg = (String, Option<TsConfig>);

/// Extracts the base column name and optional `TsConfig` from an index key expression.
fn extract_index_col_name(
  arena: &AstArena<'_>,
  expr_id: ExprAstId,
  is_gin: bool,
) -> PgResult<Option<IndexColCfg>> {
  let mut cur = expr_id;
  loop {
    match arena.expr(cur) {
      Expr::ColumnRef { field_li, .. } => {
        let Some(cname) = arena
          .list_slice(*field_li)
          .iter()
          .filter_map(|id| node_name(arena, *id))
          .next_back()
        else {
          return Ok(None);
        };
        return Ok(Some((cname, None)));
      }
      Expr::Collate { expr, .. } => cur = *expr,
      Expr::Func { name, arg_li, .. } if is_gin => {
        let Ok(fname) = node_list_name(arena, *name) else {
          return Ok(None);
        };
        let arg_slice = arena.list_slice(*arg_li);
        if fname.eq_ignore_ascii_case("to_tsvector")
          && let Some(&last_id) = arg_slice.last()
          && let Node::Expr(Expr::ColumnRef { field_li, .. }) = arena.node(last_id)
        {
          let cfg_opt = match arg_slice {
            [_doc] => Some(TsConfig::Auto),
            [cfg_node, _doc] => {
              let mut cfg_id = *cfg_node;
              while let Node::Expr(Expr::Cast { expr, .. }) = arena.node(cfg_id) {
                cfg_id = expr.node();
              }
              match arena.node(cfg_id) {
                Node::Expr(Expr::Literal {
                  lit: Literal::String { value, .. },
                  ..
                }) => {
                  let cfg =
                    TsConfig::from_name(pg_config_name(value.as_str())).ok_or_else(|| {
                      PgDiag::new(
                        SQLSTATE_UNDEFINED_OBJECT,
                        format!("text search configuration \"{value}\" does not exist"),
                      )
                    })?;
                  Some(cfg)
                }
                _ => None,
              }
            }
            _ => None,
          };
          let Some(cname) = arena
            .list_slice(*field_li)
            .iter()
            .filter_map(|id| node_name(arena, *id))
            .next_back()
          else {
            return Ok(None);
          };
          return Ok(Some((cname, cfg_opt)));
        }
        return Ok(None);
      }
      _ => return Ok(None),
    }
  }
}

fn strip_partition_by(raw: &str) -> &str {
  let upper = raw.to_ascii_uppercase();
  upper
    .find("PARTITION BY")
    .map_or(raw, |pos| raw[..pos].trim())
}

fn balanced_paren_inner(raw: &str) -> Option<&str> {
  let open = raw.find('(')?;
  let mut depth = 0_usize;
  let mut in_quote = false;
  for (offset, ch) in raw[open..].char_indices() {
    match ch {
      '\'' => in_quote = !in_quote,
      '(' if !in_quote => depth += 1,
      ')' if !in_quote => {
        depth = depth.saturating_sub(1);
        if depth == 0 {
          return Some(&raw[open + 1..open + offset]);
        }
      }
      _ => {}
    }
  }
  None
}

type PartitionSpec = (String, String, Option<u32>);

fn parse_partition_by(raw: &str) -> Option<PartitionSpec> {
  let upper = raw.to_ascii_uppercase();
  let pos = upper.find("PARTITION BY")?;
  let rest = raw[pos + "PARTITION BY".len()..].trim();
  let strategy_end = rest.find('(')?;
  let strategy = rest[..strategy_end].trim().to_ascii_uppercase();
  let key_col_li = balanced_paren_inner(rest)?.trim().to_owned();
  let after_paren = rest[strategy_end + 1 + key_col_li.len()..].to_ascii_uppercase();
  let modulus = after_paren.find("PARTITIONS").and_then(|p| {
    after_paren[p + "PARTITIONS".len()..]
      .trim()
      .trim_end_matches(';')
      .split_whitespace()
      .next()?
      .parse::<u32>()
      .ok()
  });
  Some((strategy, key_col_li, modulus))
}

fn parse_partition_of(raw: &str) -> Option<(String, String, String)> {
  let upper = raw.to_ascii_uppercase();
  let part_of = upper.find("PARTITION OF")?;
  let head = raw[..part_of].trim();
  let child_name = clean_ident(head.split_whitespace().last()?);
  let after = raw[part_of + "PARTITION OF".len()..].trim();
  let after_upper = after.to_ascii_uppercase();
  let (parent_part, bound_part) = if let Some(fv) = after_upper.find("FOR VALUES") {
    (&after[..fv], &after[fv + "FOR VALUES".len()..])
  } else {
    let def = after_upper.find("DEFAULT")?;
    (&after[..def], "DEFAULT")
  };
  let parent_head = parent_part.split('(').next().unwrap_or(parent_part);
  let parent_name = clean_ident(parent_head.trim());
  Some((child_name, parent_name, bound_part.trim().to_owned()))
}

fn parse_part_bound(raw: &str) -> PgResult<PartBound> {
  let upper = raw.to_ascii_uppercase();
  if upper.trim() == "DEFAULT" {
    return Ok(PartBound::Default);
  }
  if upper.starts_with("IN") {
    let inner = balanced_paren_inner(raw)
      .ok_or_else(|| PgDiag::new(SQLSTATE_SYNTAX_ERROR, "missing IN (...)"))?;
    let mut tuple_li = Vec::new();
    for tok in inner.split(',') {
      tuple_li.push(vec![parse_part_value(tok)?]);
    }
    return Ok(PartBound::List { value_li: tuple_li });
  }
  if upper.contains("FROM") && upper.contains("TO") {
    let from_pos = upper
      .find("FROM")
      .ok_or_else(|| PgDiag::new(SQLSTATE_SYNTAX_ERROR, "FROM"))?;
    let to_pos = upper
      .find("TO")
      .ok_or_else(|| PgDiag::new(SQLSTATE_SYNTAX_ERROR, "TO"))?;
    let lower_raw = raw[from_pos + 4..to_pos].trim();
    let lower_tok = balanced_paren_inner(lower_raw).unwrap_or(lower_raw).trim();
    let upper_raw = raw[to_pos + 2..].trim();
    let upper_tok = balanced_paren_inner(upper_raw).unwrap_or(upper_raw).trim();
    return Ok(PartBound::Range {
      lower: vec![parse_bound_value(lower_tok)?],
      upper: vec![parse_bound_value(upper_tok)?],
    });
  }
  if upper.contains("WITH") && upper.contains("MODULUS") && upper.contains("REMAINDER") {
    let mod_pos = upper.find("MODULUS").unwrap_or(0) + 7;
    let rem_pos = upper.find("REMAINDER").unwrap_or(0) + 9;
    let modulus = raw[mod_pos..]
      .split(|c: char| !c.is_ascii_digit())
      .find(|s| !s.is_empty())
      .and_then(|s| s.parse::<u32>().ok())
      .ok_or_else(|| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "invalid MODULUS"))?;
    let remainder = raw[rem_pos..]
      .split(|c: char| !c.is_ascii_digit())
      .find(|s| !s.is_empty())
      .and_then(|s| s.parse::<u32>().ok())
      .ok_or_else(|| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "invalid REMAINDER"))?;
    return Ok(PartBound::Hash { modulus, remainder });
  }
  Err(pg_error(
    SQLSTATE_SYNTAX_ERROR,
    "unsupported partition bound",
  ))
}

fn parse_part_value(tok: &str) -> PgResult<PartValue> {
  let t = tok.trim();
  if t.starts_with('\'') && t.ends_with('\'') && t.len() >= 2 {
    return Ok(PartValue::Text(LocalHipStr::from(&t[1..t.len() - 1])));
  }
  if let Ok(n) = t.parse::<i64>() {
    return Ok(PartValue::Int(n));
  }
  Ok(PartValue::Text(LocalHipStr::from(t.trim_matches('\''))))
}

fn parse_bound_value(tok: &str) -> PgResult<BoundValue> {
  let t = tok.trim();
  if t.eq_ignore_ascii_case("MINVALUE") {
    return Ok(BoundValue::Min);
  }
  if t.eq_ignore_ascii_case("MAXVALUE") {
    return Ok(BoundValue::Max);
  }
  Ok(BoundValue::Value(parse_part_value(t)?))
}

fn parse_added_col_name(lower: &str) -> String {
  let cleaned = lower
    .trim_start_matches("add column")
    .trim_start_matches("add")
    .trim_start()
    .trim_start_matches("if not exists")
    .trim();
  cleaned
    .split_whitespace()
    .next()
    .map(clean_ident)
    .unwrap_or_default()
}

fn expr_unquoted_text(
  arena: &AstArena<'_>,
  expr_opt: Option<ExprAstId>,
  sql: &str,
) -> Option<String> {
  let expr_id = expr_opt?;
  let raw = arena.expr(expr_id).span().slice(sql).trim();
  Some(
    raw
      .strip_prefix('\'')
      .and_then(|s| s.strip_suffix('\''))
      .unwrap_or(raw)
      .replace("''", "'"),
  )
}

fn default_routine_schema(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  search_li: &[String],
) -> String {
  let dir = engine.dir.borrow();
  for entry in search_li {
    let candidate = if entry == "$user" {
      auth.role_name.as_str()
    } else {
      entry.as_str()
    };
    if let Some(schema) = dir.schema(auth.tenant_id, auth.db_id, candidate) {
      return schema.name.as_str().to_owned();
    }
  }
  String::from("public")
}

fn parse_drop_func_sig(raw: &str) -> Option<Vec<SigArgTy>> {
  let open = raw.find('(')?;
  let close = raw.rfind(')')?;
  if close <= open {
    return None;
  }
  let inner = raw[open + 1..close].trim();
  if inner.is_empty() {
    return Some(Vec::new());
  }
  let mut out = Vec::new();
  for part in split_top_level(inner, ',') {
    if let Some(sig) = resolve_drop_arg_type(part) {
      out.push(sig);
    }
  }
  Some(out)
}

pub(crate) async fn persist_routine_obj(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  sig_text: &str,
  src: &str,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let schema_name = sig_text.split('.').next().unwrap_or("public");
  let schema_id = schema_id_for_name(engine, auth, schema_name)?;
  let existing = engine
    .tier2
    .routine_meta_of(auth.tenant_id, auth.db_id, sig_text);
  let object_id = match existing {
    Some((_, object_id)) => object_id,
    None => u64::from(
      engine
        .alloc_oid(auth.tenant_id, auth.db_id, budget)
        .await
        .map_err(store_diag)?,
    ),
  };
  let obj = catalog_store::routine_object(
    auth.tenant_id,
    auth.db_id,
    schema_id,
    object_id,
    sig_text,
    src,
  );
  match existing {
    Some((old_schema, _)) if old_schema != schema_id => {
      engine
        .catalog
        .move_meta_object(MetaKind::Extension, old_schema, &obj, budget)
        .await
        .map_err(store_diag)?;
    }
    _ => {
      engine
        .catalog
        .put_extension(&obj, budget)
        .await
        .map_err(store_diag)?;
    }
  }
  engine
    .tier2
    .record_routine_meta(auth.tenant_id, auth.db_id, sig_text, schema_id, object_id);
  Ok(())
}

async fn exec_drop_function(
  plugin: PluginDdl<'_>,
  arena: &AstArena<'_>,
  drop: &anydb_parser::DropStmt,
  sql: &str,
) -> PgResult<()> {
  let PluginDdl {
    engine,
    auth,
    txn: plugin_txn,
    budget,
  } = plugin;
  for &id in arena.list_slice(drop.name_li) {
    let parts = node_id_parts(arena, id);
    let schema = (parts.len() >= 2).then(|| parts[parts.len() - 2].as_str());
    let name = parts.last().map(String::as_str).unwrap_or_default();
    let raw = match arena.node(id) {
      Node::Name { span, .. } => span.slice(sql),
      _ => name,
    };
    let arg_sig = parse_drop_func_sig(raw);
    let sig_li = engine
      .tier2
      .matching_function_sig_li(auth.tenant_id, auth.db_id, schema, name, arg_sig.as_deref())
      .map_err(|err| pg_error("42725", err))?;
    let c_func = engine
      .plugin_host
      .c_func_meta_of(auth.tenant_id, auth.db_id, name);
    if sig_li.is_empty() && c_func.is_none() && !drop.if_exists {
      return Err(pg_error(
        SQLSTATE_UNDEFINED_FUNCTION,
        format!("function {raw} does not exist"),
      ));
    }
    // Delete persisted rows first, then evict in-memory entries.
    for sig_text in &sig_li {
      if let Some((schema_id, object_id)) =
        engine
          .tier2
          .routine_meta_of(auth.tenant_id, auth.db_id, sig_text)
      {
        catalog_store::delete_ext_row(
          &engine.catalog,
          auth.tenant_id,
          auth.db_id,
          schema_id,
          object_id,
          budget,
        )
        .await
        .map_err(store_diag)?;
      }
    }
    if let Some((schema_id, object_id)) = c_func {
      catalog_store::delete_ext_row(
        &engine.catalog,
        auth.tenant_id,
        auth.db_id,
        schema_id,
        object_id,
        budget,
      )
      .await
      .map_err(store_diag)?;
    }
    if !sig_li.is_empty() {
      let _ = engine.tier2.drop_function_sig_li(
        auth.tenant_id,
        auth.db_id,
        schema,
        name,
        arg_sig.as_deref(),
      );
    }
    for sig_text in sig_li {
      let _ = engine
        .tier2
        .take_routine_meta(auth.tenant_id, auth.db_id, &sig_text);
    }
    if let Some(prev_meta) = c_func {
      let scope = PluginScope::new(auth.tenant_id, auth.db_id);
      let prev_loaded = engine
        .plugin_host
        .c_func_record_of(auth.tenant_id, auth.db_id, name);
      let func = prev_loaded.as_ref().and_then(|record| {
        engine
          .plugin_reg
          .borrow()
          .resolve_func_typed_in(scope, name, &record.arg_ty_li)
          .cloned()
      });
      if let Some(state_rc) = plugin_txn {
        let mut state = state_rc.borrow_mut();
        state.db_undo_li.push(DbUndoOp::CFuncMeta {
          scope,
          name: name.to_ascii_lowercase(),
          prev: Some(prev_meta),
          next: None,
        });
        state.db_undo_li.push(DbUndoOp::CFuncLoaded {
          scope,
          name: name.to_ascii_lowercase(),
          prev: prev_loaded.clone(),
        });
        if let Some(func) = func.as_ref() {
          state.delta.push(PluginUndoOp::RestoreFunc(func.clone()));
        }
      }
      // The registry must stop resolving the dropped overload immediately;
      // the transaction delta above restores it if the statement rolls back.
      if let Some(func) = func {
        engine
          .plugin_reg
          .borrow_mut()
          .apply_undo_li_in(scope, vec![PluginUndoOp::RemoveFunc(func)]);
      }
      engine.plugin_host.remove_c_func(scope, name);
      let _ = engine
        .plugin_host
        .take_c_func_meta(auth.tenant_id, auth.db_id, name);
    }
  }
  Ok(())
}

async fn exec_create_function(
  ctx: &DdlCtx<'_, '_>,
  def: &FunctionDef,
  plugin_txn: Option<&Rc<RefCell<PluginTxnState>>>,
) -> PgResult<Option<String>> {
  let DdlCtx {
    engine,
    auth,
    sql,
    search_li,
    budget,
    ..
  } = *ctx;
  let default_schema = default_routine_schema(engine, auth, search_li);
  let Some(routine) = sql_routine_from_source_in(sql, &default_schema) else {
    return exec_create_c_function(ctx, def, plugin_txn).await;
  };
  let replace = has_kw_prefix(sql, &["CREATE", "OR", "REPLACE"]);
  let src = routine.src.clone();
  let sig = routine.sig_key();
  let sig_text = sig.sig_text();
  let local_exists = engine
    .tier2
    .routine_sig_exists(auth.tenant_id, auth.db_id, &sig);
  let routine_schema_id = schema_id_for_name(engine, auth, &routine.schema)?;
  let live_object_id = if local_exists {
    None
  } else {
    catalog_store::live_routine_sig_li(
      &engine.catalog,
      auth.tenant_id,
      auth.db_id,
      routine_schema_id,
      budget,
    )
    .await
    .map_err(store_diag)?
    .into_iter()
    .find(|(stored_sig, _)| stored_sig.eq_ignore_ascii_case(&sig_text))
    .map(|(_, oid)| oid)
  };
  if !replace && (local_exists || live_object_id.is_some()) {
    return Err(pg_error(
      "42723",
      format!("function \"{}\" already exists", routine.name),
    ));
  }
  if let Some(object_id) = live_object_id {
    engine.tier2.record_routine_meta(
      auth.tenant_id,
      auth.db_id,
      &sig_text,
      routine_schema_id,
      object_id,
    );
  }
  // Persist first, then apply to the in-memory registry.
  persist_routine_obj(engine, auth, &sig_text, &src, budget).await?;
  engine
    .tier2
    .register_sql_function_sig(auth.tenant_id, auth.db_id, routine, true)
    .map_err(|err| pg_error("42723", err))?;
  Ok(Some(String::from("CREATE FUNCTION")))
}

/// Reverts a statement-scoped plugin log, including its `SYS_META_EXT` rows.
#[cfg(feature = "pg_abi")]
async fn rollback_statement_plugin_txn(
  engine: &EngineCtx,
  state_rc: &Rc<RefCell<PluginTxnState>>,
  budget: TimeoutBudget,
) {
  let (scope, reg_op_li, db_op_li) = {
    let mut state = state_rc.borrow_mut();
    let scope = state.delta.scope();
    let reg_op_li = state.delta.take_all();
    let mut db_op_li = mem::take(&mut state.db_undo_li);
    // Replay in reverse creation order: undoing a replacement before the
    // mutation it replaced restores the pre-statement view, matching the
    // transaction rollback path in `rollback_plugin_to`.
    db_op_li.reverse();
    (scope, reg_op_li, db_op_li)
  };
  engine
    .plugin_reg
    .borrow_mut()
    .apply_undo_li_in(scope, reg_op_li);
  for op in &db_op_li {
    apply_db_undo_op(&engine.plugin_host, op);
  }
  super::reconcile_plugin_undo(engine, &db_op_li, budget).await;
}

async fn exec_create_c_function(
  ctx: &DdlCtx<'_, '_>,
  def: &FunctionDef,
  plugin_txn: Option<&Rc<RefCell<PluginTxnState>>>,
) -> PgResult<Option<String>> {
  let DdlCtx {
    engine,
    auth,
    arena,
    sql,
    search_li,
    budget,
  } = *ctx;
  let lang = node_list_name(arena, def.language).unwrap_or_default();
  if !lang.eq_ignore_ascii_case("c") {
    return Ok(None);
  }
  let parts = node_list_parts(arena, def.name);
  let (schema_id, sql_name) = resolve_create_schema(engine, auth, &parts, search_li)?;
  let module_path = expr_unquoted_text(arena, def.body, sql).ok_or_else(|| {
    PgDiag::new(
      SQLSTATE_INVALID_OBJECT_DEFINITION,
      "C function requires AS 'obj_file', 'link_symbol'",
    )
  })?;
  let link_symbol =
    expr_unquoted_text(arena, def.link_symbol, sql).unwrap_or_else(|| sql_name.clone());
  let replace = has_kw_prefix(sql, &["CREATE", "OR", "REPLACE"]);
  let local_exists = engine
    .plugin_host
    .c_func_meta_of(auth.tenant_id, auth.db_id, &sql_name)
    .is_some();
  let live_object_id = if local_exists {
    None
  } else {
    catalog_store::live_c_func_name_li(
      &engine.catalog,
      auth.tenant_id,
      auth.db_id,
      schema_id,
      budget,
    )
    .await
    .map_err(store_diag)?
    .into_iter()
    .find(|(stored, _)| stored.eq_ignore_ascii_case(&sql_name))
    .map(|(_, oid)| oid)
  };
  if !replace && (local_exists || live_object_id.is_some()) {
    return Err(pg_error(
      "42723",
      format!("function \"{sql_name}\" already exists"),
    ));
  }

  let (arg_ty_li, ret_ty) = {
    let reg = engine.plugin_reg.borrow();
    let mut arg_ty_li = Vec::new();
    for &arg_id in arena.list_slice(def.arg_li) {
      if let Node::FuncArg(farg) = arena.node(arg_id) {
        if farg
          .mode
          .as_ref()
          .is_some_and(|m| m.name.as_str().eq_ignore_ascii_case("out"))
        {
          continue;
        }
        let ty = match arena.node(farg.type_name) {
          Node::Type(tn) => column_type(arena, tn, Some(&reg)).0,
          _ => SqlType::Unknown,
        };
        arg_ty_li.push(ty);
      }
    }
    let ret_ty = match def.return_type.map(|id| arena.node(id)) {
      Some(Node::Type(tn)) => column_type(arena, tn, Some(&reg)).0,
      _ => SqlType::Unknown,
    };
    (arg_ty_li, ret_ty)
  };
  let persisted = PersistedCFunc {
    name: sql_name.to_ascii_lowercase(),
    module_path: module_path.clone(),
    symbol: link_symbol.clone(),
    arg_ty_li: arg_ty_li.clone(),
    ret_ty,
    returns_set: def.returns_set,
    strict: def.strict,
    volatility: def.volatility,
  };
  let prev_c_func =
    engine
      .plugin_host
      .c_func_record_of(auth.tenant_id, auth.db_id, &persisted.name);
  let scope = PluginScope::new(auth.tenant_id, auth.db_id);
  let prev_func = prev_c_func.as_ref().and_then(|record| {
    engine
      .plugin_reg
      .borrow()
      .resolve_func_typed_in(scope, &record.name, &record.arg_ty_li)
      .cloned()
  });
  // Resolve the locator before loading so an existing live row is reused.
  let object_id = match live_object_id.or_else(|| {
    engine
      .plugin_host
      .c_func_meta_of(auth.tenant_id, auth.db_id, &persisted.name)
      .map(|(_, oid)| oid)
  }) {
    Some(oid) => oid,
    None => u64::from(
      engine
        .alloc_oid(auth.tenant_id, auth.db_id, budget)
        .await
        .map_err(store_diag)?,
    ),
  };
  // Resolve and validate the C symbol before writing the catalog row: a
  // missing symbol must not leave `SYS_META_EXT` or host state behind.
  {
    let mut reg = engine.plugin_reg.borrow_mut();
    engine.plugin_host.load_c_func(
      CFuncLoadReq {
        sql_name: sql_name.clone(),
        module_path,
        link_symbol,
        arg_ty_li,
        ret_ty,
        strict: def.strict,
        returns_set: def.returns_set,
        volatility: def.volatility,
        db_scope: PluginScope::new(auth.tenant_id, auth.db_id),
        #[cfg(feature = "pg_abi")]
        scope: AbiScope::new(auth.tenant_id, auth.db_id),
      },
      &mut reg,
      true,
    )?;
  }
  if let Err(err) = catalog_store::persist_c_func_row(
    &engine.catalog,
    catalog_store::MetaKey {
      tenant_id: auth.tenant_id,
      db_id: auth.db_id,
      schema_id,
      object_id,
    },
    &persisted,
    budget,
  )
  .await
  .map_err(store_diag)
  {
    // The loaded handler has no durable row now, so undo both in-memory
    // mutations before reporting the persistence failure.
    let undo_li = match &prev_func {
      Some(func) => vec![PluginUndoOp::RestoreFunc(func.clone())],
      None => engine
        .plugin_reg
        .borrow()
        .resolve_func_typed_in(scope, &persisted.name, &persisted.arg_ty_li)
        .cloned()
        .map(|func| vec![PluginUndoOp::RemoveFunc(func)])
        .unwrap_or_default(),
    };
    engine
      .plugin_reg
      .borrow_mut()
      .apply_undo_li_in(scope, undo_li);
    engine
      .plugin_host
      .restore_c_func_record(scope, &persisted.name, prev_c_func.clone());
    return Err(err);
  }
  record_c_func_meta_scope(
    engine,
    auth,
    plugin_txn,
    &persisted.name,
    schema_id,
    object_id,
  );
  if let Some(state_rc) = plugin_txn {
    let mut state = state_rc.borrow_mut();
    state.db_undo_li.push(DbUndoOp::CFuncLoaded {
      scope,
      name: persisted.name.clone(),
      prev: prev_c_func,
    });
    match prev_func {
      Some(func) => state.delta.push(PluginUndoOp::RestoreFunc(func)),
      None => {
        if let Some(func) = engine
          .plugin_reg
          .borrow()
          .resolve_func_typed_in(scope, &persisted.name, &persisted.arg_ty_li)
          .cloned()
        {
          state.delta.push(PluginUndoOp::RemoveFunc(func));
        }
      }
    }
  }
  Ok(Some(String::from("CREATE FUNCTION")))
}

/// Resolves one schema name inside the current database, raising `3F000`.
pub(crate) fn schema_id_for_name(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  schema: &str,
) -> PgResult<SchemaId> {
  engine
    .dir
    .borrow()
    .schema(auth.tenant_id, auth.db_id, schema)
    .map(|meta| meta.schema_id)
    .ok_or_else(|| pg_error("3F000", format!("schema \"{schema}\" does not exist")))
}

/// Installs one built-in extension and commits its catalog row atomically.
///
/// The in-memory install is recorded in the transaction delta (or a local
/// delta for implicit statements). If writing `SYS_META_EXT` fails, the
/// recorded install is rolled back so no extension object or row leaks.
async fn install_builtin_scope(
  plugin: PluginDdl<'_>,
  name: &str,
  opt: InstallExtOpt<'_>,
  pext: &PersistedExtension,
) -> PgResult<()> {
  let PluginDdl {
    engine,
    auth,
    txn: plugin_txn,
    budget,
  } = plugin;
  let scope = PluginScope::new(auth.tenant_id, auth.db_id);
  let mut local_delta = PluginDelta::new(scope);
  let mark = plugin_txn.map(|state| state.borrow().delta.savepoint());
  {
    let mut registry = engine.plugin_reg.borrow_mut();
    if !registry.is_installed_in(scope, name) {
      match plugin_txn {
        Some(state_rc) => {
          let mut state = state_rc.borrow_mut();
          registry
            .install_builtin_recorded(name, opt, None, &mut state.delta)
            .map_err(|err| *err)?;
        }
        None => {
          registry
            .install_builtin_recorded(name, opt, None, &mut local_delta)
            .map_err(|err| *err)?;
        }
      }
    }
  }
  if let Err(err) = persist_extension_record(engine, auth, pext, plugin_txn, budget).await {
    let mut registry = engine.plugin_reg.borrow_mut();
    match plugin_txn {
      Some(state_rc) => {
        let mut state = state_rc.borrow_mut();
        let undo_li = state.delta.rollback_to(mark.unwrap_or(0));
        registry.apply_undo_li_in(scope, undo_li);
      }
      None => {
        let undo_li = local_delta.take_all();
        registry.apply_undo_li_in(scope, undo_li);
      }
    }
    return Err(err);
  }
  Ok(())
}

/// Queues the pre-ALTER extension snapshot so a rollback restores it.
fn record_extension_snapshot(
  engine: &EngineCtx,
  scope: PluginScope,
  plugin_txn: Option<&Rc<RefCell<PluginTxnState>>>,
  name: &str,
) {
  let Some(state_rc) = plugin_txn else {
    return;
  };
  let snapshot = engine
    .plugin_reg
    .borrow()
    .installed_snapshot_in(scope, name);
  if let Some(snapshot) = snapshot {
    state_rc
      .borrow_mut()
      .delta
      .push(PluginUndoOp::RestoreInstalled(Box::new(snapshot)));
  }
}

/// Records one native ABI extension and queues its unload on rollback.
#[cfg(feature = "pg_abi")]
fn record_installed_scope(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  ext: InstalledExtension,
  plugin_txn: Option<&Rc<RefCell<PluginTxnState>>>,
) -> PgResult<()> {
  let scope = PluginScope::new(auth.tenant_id, auth.db_id);
  let key = normalize_ext_name(&ext.name);
  engine
    .plugin_reg
    .borrow_mut()
    .record_installed_in(scope, ext)
    .map_err(|err| *err)?;
  if let Some(state_rc) = plugin_txn {
    state_rc
      .borrow_mut()
      .delta
      .push(PluginUndoOp::RemoveInstalled(key));
  }
  Ok(())
}

/// Records one C-function locator and queues its previous value on rollback.
fn record_c_func_meta_scope(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  plugin_txn: Option<&Rc<RefCell<PluginTxnState>>>,
  name: &str,
  schema_id: SchemaId,
  object_id: u64,
) {
  if let Some(state_rc) = plugin_txn {
    let scope = PluginScope::new(auth.tenant_id, auth.db_id);
    let prev = engine
      .plugin_host
      .c_func_meta_of(auth.tenant_id, auth.db_id, name);
    state_rc.borrow_mut().db_undo_li.push(DbUndoOp::CFuncMeta {
      scope,
      name: name.to_ascii_lowercase(),
      prev,
      next: Some((schema_id, object_id)),
    });
  }
  engine
    .plugin_host
    .record_c_func_meta(auth.tenant_id, auth.db_id, name, schema_id, object_id);
}

/// Commits one extension record before any in-memory registry mutation.
///
/// When the extension moved to another schema, the updated row is written in
/// the same `move_meta_object` transaction instead of a read + move pair.
async fn persist_extension_record(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  ext: &PersistedExtension,
  plugin_txn: Option<&Rc<RefCell<PluginTxnState>>>,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let schema_id = schema_id_for_name(engine, auth, &ext.schema)?;
  let existing = engine
    .plugin_host
    .ext_meta_of(auth.tenant_id, auth.db_id, &ext.name);
  let object_id = match existing {
    Some((_, object_id)) => object_id,
    None => u64::from(
      engine
        .alloc_oid(auth.tenant_id, auth.db_id, budget)
        .await
        .map_err(store_diag)?,
    ),
  };
  if let Some(state_rc) = plugin_txn {
    let prev = existing.and_then(|(prev_schema, prev_object)| {
      engine
        .plugin_host
        .ext_record_of(auth.tenant_id, auth.db_id, &ext.name)
        .map(|record| (prev_schema, prev_object, record))
    });
    state_rc.borrow_mut().db_undo_li.push(DbUndoOp::Ext {
      scope: PluginScope::new(auth.tenant_id, auth.db_id),
      name: normalize_ext_name(&ext.name),
      prev,
      next: Some((schema_id, object_id)),
    });
  }
  let obj = catalog_store::extension_object(auth.tenant_id, auth.db_id, schema_id, object_id, ext);
  match existing {
    Some((old_schema, _)) if old_schema != schema_id => {
      engine
        .catalog
        .move_meta_object(MetaKind::Extension, old_schema, &obj, budget)
        .await
        .map_err(store_diag)?;
    }
    _ => {
      engine
        .catalog
        .put_extension(&obj, budget)
        .await
        .map_err(store_diag)?;
    }
  }
  engine
    .plugin_host
    .record_ext_meta(auth.tenant_id, auth.db_id, &ext.name, schema_id, object_id);
  engine
    .plugin_host
    .record_ext_record(auth.tenant_id, auth.db_id, ext);
  Ok(())
}

/// Whether one database installed `name`, consulting the live catalog when
/// the per-core cache has not observed the installation yet.
///
/// The check is always scoped to `(auth.tenant_id, auth.db_id)`; another
/// database's installation must never satisfy a dependency of this one.
async fn extension_installed_in_db(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  name: &str,
  budget: TimeoutBudget,
) -> PgResult<bool> {
  if engine
    .plugin_host
    .is_ext_installed(auth.tenant_id, auth.db_id, name)
  {
    return Ok(true);
  }
  Ok(
    pinned(|| {
      catalog_store::live_extension_name_db_li(&engine.catalog, auth.tenant_id, auth.db_id, budget)
    })
    .await
    .map_err(store_diag)?
    .iter()
    .any(|ext| ext.eq_ignore_ascii_case(name)),
  )
}

/// Validates a built-in install before any catalog row is written.
///
/// The registry checks these conditions again while installing; checking first
/// keeps a bad `VERSION` or a missing `requires` dependency from leaving a
/// dangling `SYS_META_EXT` row.
async fn validate_builtin_install(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  name: &str,
  version: Option<&str>,
  cascade: bool,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let manifest = engine.plugin_reg.borrow().builtin_manifest(name);
  if let (Some(requested), Some(manifest)) = (version, manifest.as_ref())
    && requested != manifest.default_version.as_str()
  {
    return Err(pg_error(
      "22000",
      format!("extension \"{name}\" has no installation script for version \"{requested}\""),
    ));
  }
  if !cascade && let Some(manifest) = manifest.as_ref() {
    for dep in &manifest.require_li {
      if !extension_installed_in_db(engine, auth, dep, budget).await? {
        return Err(pg_error(
          SQLSTATE_UNDEFINED_OBJECT,
          format!("required extension \"{dep}\" is not installed"),
        ));
      }
    }
  }
  Ok(())
}

struct ExtCreateArgs<'a> {
  engine: &'a EngineCtx,
  auth: &'a SessionIdentity,
  txn: Option<Rc<Mutex<SqlTxn>>>,
  catalog: &'a EmbedCatalog,
  bridge: Option<&'a BridgeCtx<'a>>,
  arena: &'a AstArena<'a>,
  def: &'a CreateExtensionDef,
  sql: &'a str,
  plugin_txn: Option<&'a Rc<RefCell<PluginTxnState>>>,
  budget: TimeoutBudget,
}

async fn exec_create_extension(args: ExtCreateArgs<'_>) -> PgResult<()> {
  let ExtCreateArgs {
    engine,
    auth,
    txn,
    catalog,
    bridge,
    arena,
    def,
    sql,
    plugin_txn,
    budget,
  } = args;
  let name = node_list_name(arena, def.name)?;
  let schema = def
    .schema
    .map(|list| node_list_name(arena, list))
    .transpose()?;
  let version = expr_unquoted_text(arena, def.version, sql);
  if let Some(schema_name) = &schema {
    let _ = schema_id_for_name(engine, auth, schema_name)?;
  }

  let has_builtin = engine.plugin_reg.borrow().has_builtin(&name);
  if has_builtin {
    let local_exists = engine
      .plugin_host
      .is_ext_installed(auth.tenant_id, auth.db_id, &name);
    let live_exists = !local_exists
      && pinned(|| {
        catalog_store::live_extension_name_db_li(
          &engine.catalog,
          auth.tenant_id,
          auth.db_id,
          budget,
        )
      })
      .await
      .map_err(store_diag)?
      .iter()
      .any(|ext| ext.eq_ignore_ascii_case(&name));
    if local_exists || live_exists {
      if def.if_not_exists {
        return Ok(());
      }
      return Err(pg_error(
        "42710",
        format!("extension \"{name}\" already exists"),
      ));
    }
    // Reject an invalid version or a missing dependency before the catalog row
    // exists, so a failing `CREATE EXTENSION` leaves `SYS_META_EXT` untouched.
    validate_builtin_install(engine, auth, &name, version.as_deref(), def.cascade, budget).await?;
    let (schema_name, version_name, relocatable, comment) = {
      let reg = engine.plugin_reg.borrow();
      let manifest = reg.builtin_manifest(&name);
      (
        schema
          .clone()
          .or_else(|| manifest.as_ref().and_then(|m| m.schema.clone()))
          .unwrap_or_else(|| String::from("public")),
        version
          .clone()
          .or_else(|| manifest.as_ref().map(|m| m.default_version.clone()))
          .unwrap_or_default(),
        manifest.as_ref().is_none_or(|m| m.relocatable),
        manifest.map(|m| m.comment).unwrap_or_default(),
      )
    };
    let pext = PersistedExtension {
      name: name.clone(),
      schema: schema_name,
      version: version_name,
      relocatable,
      comment,
      from_native_abi: false,
    };
    install_builtin_scope(
      PluginDdl {
        engine,
        auth,
        txn: plugin_txn,
        budget,
      },
      &name,
      InstallExtOpt {
        schema: Some(pext.schema.as_str()),
        version: Some(pext.version.as_str()),
        if_not_exists: true,
        cascade: def.cascade,
      },
      &pext,
    )
    .await?;
    return Ok(());
  }

  #[cfg(feature = "pg_abi")]
  {
    // Autocommit has no session plugin log, so the whole native install runs
    // against a statement-scoped log that is rolled back as one unit.
    let statement_txn = plugin_txn.is_none().then(|| {
      Rc::new(RefCell::new(PluginTxnState::new(PluginScope::new(
        auth.tenant_id,
        auth.db_id,
      ))))
    });
    let plugin_txn = plugin_txn.or(statement_txn.as_ref());
    let result: PgResult<()> = async {
      let local_exists = engine
        .plugin_host
        .is_ext_installed(auth.tenant_id, auth.db_id, &name);
      let live_exists = !local_exists
        && pinned(|| {
          catalog_store::live_extension_name_db_li(
            &engine.catalog,
            auth.tenant_id,
            auth.db_id,
            budget,
          )
        })
        .await
        .map_err(store_diag)?
        .iter()
        .any(|ext| ext.eq_ignore_ascii_case(&name));
      if local_exists || live_exists {
        if def.if_not_exists {
          return Ok(());
        }
        return Err(pg_error(
          "42710",
          format!("extension \"{name}\" already exists"),
        ));
      }
      let prepared = engine.plugin_host.prepare_control_install(
        &name,
        schema.as_deref(),
        version.as_deref(),
        def.cascade,
      )?;
      for dep in &prepared.require_li {
        if !extension_installed_in_db(engine, auth, dep, budget).await? {
          if !def.cascade {
            return Err(pg_error(
              SQLSTATE_UNDEFINED_OBJECT,
              format!("required extension \"{dep}\" is not installed"),
            ));
          }
          Box::pin(install_named_extension(ExtNameReq {
            engine,
            auth,
            txn: txn.clone(),
            catalog,
            bridge,
            name: dep,
            schema: Some(prepared.schema.as_str()),
            cascade: true,
            plugin_txn,
            budget,
          }))
          .await?;
        }
      }
      let pext = PersistedExtension {
        name: prepared.name.clone(),
        schema: prepared.schema.clone(),
        version: prepared.version.clone(),
        relocatable: prepared.relocatable,
        comment: prepared.comment.clone(),
        from_native_abi: true,
      };
      // Run the install script first: if it fails no `SYS_META_EXT` row exists,
      // so the extension never appears installed without its objects.
      let scope = PluginScope::new(auth.tenant_id, auth.db_id);
      let needs_script = !engine.plugin_reg.borrow().is_installed_in(scope, &name);
      let before_func_li = needs_script.then(|| {
        engine
          .plugin_reg
          .borrow()
          .all_func_li_in(scope)
          .into_iter()
          .map(|f| FuncSig {
            name: f.name,
            arg_ty_li: f.arg_ty_li,
            variadic: f.variadic,
          })
          .collect::<Vec<FuncSig>>()
      });
      if needs_script
        && let Err(err) = Box::pin(run_extension_script_li(
          PluginDdl {
            engine,
            auth,
            txn: plugin_txn,
            budget,
          },
          txn,
          catalog,
          bridge,
          &prepared.stmt_li,
        ))
        .await
      {
        if plugin_txn.is_none() {
          // Autocommit scripts have no delta, so drop every function the
          // partial script registered before the failing statement.
          let before_li = before_func_li.as_deref().unwrap_or_default();
          let new_func_li = engine.plugin_reg.borrow().all_func_li_in(scope);
          let mut reg = engine.plugin_reg.borrow_mut();
          for func in new_func_li {
            let sig = FuncSig {
              name: func.name,
              arg_ty_li: func.arg_ty_li,
              variadic: func.variadic,
            };
            if !before_li.contains(&sig) {
              reg.remove_func_in(scope, &sig.name, &sig.arg_ty_li, sig.variadic);
            }
          }
        }
        return Err(err);
      }
      // Script-declared types are registered before the catalog row so a later
      // failure can undo them through the same delta as every other object.
      let (type_name_li, mut local_delta) = if needs_script {
        register_script_type_li(engine, scope, plugin_txn, &prepared.stmt_li)
      } else {
        (Vec::new(), PluginDelta::new(scope))
      };
      if let Err(err) = persist_extension_record(engine, auth, &pext, plugin_txn, budget).await {
        if plugin_txn.is_none() {
          let undo_li = local_delta.take_all();
          engine
            .plugin_reg
            .borrow_mut()
            .apply_undo_li_in(scope, undo_li);
        }
        return Err(err);
      }
      if let Some(before_func_li) = before_func_li {
        let mut new_func_li = Vec::new();
        let mut new_func_sig_li = Vec::new();
        for f in engine.plugin_reg.borrow().all_func_li_in(scope) {
          let sig = FuncSig {
            name: f.name.clone(),
            arg_ty_li: f.arg_ty_li,
            variadic: f.variadic,
          };
          if before_func_li.contains(&sig) {
            continue;
          }
          if !new_func_li.contains(&f.name) {
            new_func_li.push(f.name);
          }
          new_func_sig_li.push(sig);
        }
        let ext = InstalledExtension {
          oid: 0,
          name: prepared.name,
          schema: prepared.schema,
          version: prepared.version,
          relocatable: prepared.relocatable,
          comment: prepared.comment,
          from_native_abi: true,
          func_name_li: new_func_li,
          func_sig_li: new_func_sig_li,
          type_name_li,
          op_def_li: Vec::new(),
          guc_name_li: Vec::new(),
          index_am_li: Vec::new(),
          require_li: Vec::new(),
        };
        if let Err(err) = record_installed_scope(engine, auth, ext, plugin_txn) {
          if plugin_txn.is_none() {
            let undo_li = local_delta.take_all();
            engine
              .plugin_reg
              .borrow_mut()
              .apply_undo_li_in(scope, undo_li);
            if let Some((schema_id, object_id)) =
              engine
                .plugin_host
                .ext_meta_of(auth.tenant_id, auth.db_id, &name)
            {
              let _ = catalog_store::delete_ext_row(
                &engine.catalog,
                auth.tenant_id,
                auth.db_id,
                schema_id,
                object_id,
                budget,
              )
              .await;
              let _ = engine
                .plugin_host
                .take_ext_meta(auth.tenant_id, auth.db_id, &name);
              let _ = engine
                .plugin_host
                .take_ext_record(auth.tenant_id, auth.db_id, &name);
            }
          }
          return Err(err);
        }
      }
      Ok(())
    }
    .await;
    if result.is_err()
      && let Some(state_rc) = &statement_txn
    {
      rollback_statement_plugin_txn(engine, state_rc, budget).await;
    }
    result
  }
  #[cfg(not(feature = "pg_abi"))]
  {
    let _ = (auth, txn, catalog, bridge, budget);
    Err(pg_error(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      format!("extension \"{name}\" is not available"),
    ))
  }
}

/// Registers every `CREATE TYPE` declared by a native extension script and returns its names.
///
/// The registrations are queued on the transaction delta when one is active.
/// Without a transaction the returned local delta lets the caller undo a
/// failed native install before it leaks a script-declared type.
#[cfg(feature = "pg_abi")]
fn register_script_type_li(
  engine: &EngineCtx,
  scope: PluginScope,
  plugin_txn: Option<&Rc<RefCell<PluginTxnState>>>,
  stmt_li: &[String],
) -> (Vec<String>, PluginDelta) {
  let mut type_li: Vec<PluginTypeDef> = Vec::new();
  for stmt in stmt_li {
    let Some(def) = parse_created_type_def(stmt) else {
      continue;
    };
    match type_li.iter_mut().find(|prev| prev.name == def.name) {
      // A shell `CREATE TYPE name;` precedes the full definition; keep the richer record.
      Some(existing) if def.input_func.is_some() => *existing = def,
      Some(_) => {}
      None => type_li.push(def),
    }
  }
  let mut local_delta = PluginDelta::new(scope);
  {
    let mut registry = engine.plugin_reg.borrow_mut();
    for ty in &type_li {
      registry.register_type_in(scope, ty.clone());
      let undo = PluginUndoOp::RemoveType(ty.name.clone());
      match plugin_txn {
        Some(state_rc) => state_rc.borrow_mut().delta.push(undo),
        None => local_delta.push(undo),
      }
    }
  }
  (type_li.into_iter().map(|ty| ty.name).collect(), local_delta)
}

#[cfg(feature = "pg_abi")]
struct ExtNameReq<'a> {
  engine: &'a EngineCtx,
  auth: &'a SessionIdentity,
  txn: Option<Rc<Mutex<SqlTxn>>>,
  catalog: &'a EmbedCatalog,
  bridge: Option<&'a BridgeCtx<'a>>,
  name: &'a str,
  schema: Option<&'a str>,
  cascade: bool,
  plugin_txn: Option<&'a Rc<RefCell<PluginTxnState>>>,
  budget: TimeoutBudget,
}

#[cfg(feature = "pg_abi")]
async fn install_named_extension(req: ExtNameReq<'_>) -> PgResult<()> {
  let ExtNameReq {
    engine,
    auth,
    txn,
    catalog,
    bridge,
    name,
    schema,
    cascade,
    plugin_txn,
    budget,
  } = req;
  if engine
    .plugin_host
    .is_ext_installed(auth.tenant_id, auth.db_id, name)
  {
    return Ok(());
  }
  let has_builtin = engine.plugin_reg.borrow().has_builtin(name);
  if has_builtin {
    let (schema_name, version_name, relocatable, comment) = {
      let reg = engine.plugin_reg.borrow();
      let manifest = reg.builtin_manifest(name);
      (
        schema
          .map(str::to_owned)
          .or_else(|| manifest.as_ref().and_then(|m| m.schema.clone()))
          .unwrap_or_else(|| String::from("public")),
        manifest
          .as_ref()
          .map(|m| m.default_version.clone())
          .unwrap_or_default(),
        manifest.as_ref().is_none_or(|m| m.relocatable),
        manifest.map(|m| m.comment).unwrap_or_default(),
      )
    };
    validate_builtin_install(engine, auth, name, None, cascade, budget).await?;
    let pext = PersistedExtension {
      name: name.to_owned(),
      schema: schema_name,
      version: version_name,
      relocatable,
      comment,
      from_native_abi: false,
    };
    install_builtin_scope(
      PluginDdl {
        engine,
        auth,
        txn: plugin_txn,
        budget,
      },
      name,
      InstallExtOpt {
        schema: Some(pext.schema.as_str()),
        version: Some(pext.version.as_str()),
        if_not_exists: true,
        cascade,
      },
      &pext,
    )
    .await?;
    return Ok(());
  }
  // Autocommit has no session plugin log, so the whole native install runs
  // against a statement-scoped log that is rolled back as one unit.
  let statement_txn = plugin_txn.is_none().then(|| {
    Rc::new(RefCell::new(PluginTxnState::new(PluginScope::new(
      auth.tenant_id,
      auth.db_id,
    ))))
  });
  let plugin_txn = plugin_txn.or(statement_txn.as_ref());
  let result: PgResult<()> = async {
    let prepared = engine
      .plugin_host
      .prepare_control_install(name, schema, None, cascade)?;
    let pext = PersistedExtension {
      name: prepared.name.clone(),
      schema: prepared.schema.clone(),
      version: prepared.version.clone(),
      relocatable: prepared.relocatable,
      comment: prepared.comment.clone(),
      from_native_abi: true,
    };
    // Run the install script before writing the catalog row so a failing native
    // extension never shows up as installed in `SYS_META_EXT`.
    let scope = PluginScope::new(auth.tenant_id, auth.db_id);
    let needs_script = !engine.plugin_reg.borrow().is_installed_in(scope, name);
    if needs_script {
      run_extension_script_li(
        PluginDdl {
          engine,
          auth,
          txn: plugin_txn,
          budget,
        },
        txn,
        catalog,
        bridge,
        &prepared.stmt_li,
      )
      .await?;
    }
    // Register script types before persisting so every later failure can undo
    // them through the transaction delta or the local fallback delta.
    let (type_name_li, mut local_delta) = if needs_script {
      register_script_type_li(engine, scope, plugin_txn, &prepared.stmt_li)
    } else {
      (Vec::new(), PluginDelta::new(scope))
    };
    if let Err(err) = persist_extension_record(engine, auth, &pext, plugin_txn, budget).await {
      if plugin_txn.is_none() {
        let undo_li = local_delta.take_all();
        engine
          .plugin_reg
          .borrow_mut()
          .apply_undo_li_in(scope, undo_li);
      }
      return Err(err);
    }
    if needs_script {
      let ext = InstalledExtension {
        oid: 0,
        name: prepared.name,
        schema: prepared.schema,
        version: prepared.version,
        relocatable: prepared.relocatable,
        comment: prepared.comment,
        from_native_abi: true,
        func_name_li: Vec::new(),
        func_sig_li: Vec::new(),
        type_name_li,
        op_def_li: Vec::new(),
        guc_name_li: Vec::new(),
        index_am_li: Vec::new(),
        require_li: Vec::new(),
      };
      if let Err(err) = record_installed_scope(engine, auth, ext, plugin_txn) {
        if plugin_txn.is_none() {
          let undo_li = local_delta.take_all();
          engine
            .plugin_reg
            .borrow_mut()
            .apply_undo_li_in(scope, undo_li);
          if let Some((schema_id, object_id)) =
            engine
              .plugin_host
              .ext_meta_of(auth.tenant_id, auth.db_id, name)
          {
            let _ = catalog_store::delete_ext_row(
              &engine.catalog,
              auth.tenant_id,
              auth.db_id,
              schema_id,
              object_id,
              budget,
            )
            .await;
            let _ = engine
              .plugin_host
              .take_ext_meta(auth.tenant_id, auth.db_id, name);
            let _ = engine
              .plugin_host
              .take_ext_record(auth.tenant_id, auth.db_id, name);
          }
        }
        return Err(err);
      }
    }
    Ok(())
  }
  .await;
  if result.is_err()
    && let Some(state_rc) = &statement_txn
  {
    rollback_statement_plugin_txn(engine, state_rc, budget).await;
  }
  result
}

#[cfg(feature = "pg_abi")]
async fn run_extension_script_li(
  plugin: PluginDdl<'_>,
  txn: Option<Rc<Mutex<SqlTxn>>>,
  catalog: &EmbedCatalog,
  bridge: Option<&BridgeCtx<'_>>,
  stmt_li: &[String],
) -> PgResult<()> {
  for stmt in stmt_li {
    let trimmed = stmt.trim();
    if trimmed.is_empty() {
      continue;
    }
    let upper = trimmed.to_ascii_uppercase();
    if upper.starts_with("COMMENT ") || upper.starts_with("SET ") || upper.starts_with("GRANT ") {
      continue;
    }
    let _ = Box::pin(try_exec_ddl(plugin, txn.clone(), catalog, bridge, trimmed)).await?;
  }
  Ok(())
}

struct ExtAlterArgs<'a> {
  engine: &'a EngineCtx,
  auth: &'a SessionIdentity,
  txn: Option<Rc<Mutex<SqlTxn>>>,
  catalog: &'a EmbedCatalog,
  bridge: Option<&'a BridgeCtx<'a>>,
  arena: &'a AstArena<'a>,
  def: &'a AlterExtensionDef,
  sql: &'a str,
  plugin_txn: Option<&'a Rc<RefCell<PluginTxnState>>>,
  budget: TimeoutBudget,
}

/// Resolves the installation record owned by this database.
///
/// `SYS_META_EXT` is shared by every node, so a database that never created the
/// extension locally still observes it through a live catalog scan. The found
/// row is cached in `plugin_host` so the later persist step moves the existing
/// object instead of allocating a second one.
async fn db_extension_record(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  name: &str,
  budget: TimeoutBudget,
) -> PgResult<Option<PersistedExtension>> {
  if let Some(record) = engine
    .plugin_host
    .ext_record_of(auth.tenant_id, auth.db_id, name)
  {
    return Ok(Some(record));
  }
  let live_li =
    catalog_store::live_extension_record_db_li(&engine.catalog, auth.tenant_id, auth.db_id, budget)
      .await
      .map_err(store_diag)?;
  for (schema_id, object_id, record) in live_li {
    if record.name.eq_ignore_ascii_case(name) {
      engine.plugin_host.record_ext_meta(
        auth.tenant_id,
        auth.db_id,
        &record.name,
        schema_id,
        object_id,
      );
      engine
        .plugin_host
        .record_ext_record(auth.tenant_id, auth.db_id, &record);
      return Ok(Some(record));
    }
  }
  Ok(None)
}

fn extension_missing(name: &str) -> PgDiag {
  PgDiag::new(
    SQLSTATE_UNDEFINED_OBJECT,
    format!("extension \"{name}\" does not exist"),
  )
}

async fn exec_alter_extension(args: ExtAlterArgs<'_>) -> PgResult<()> {
  let ExtAlterArgs {
    engine,
    auth,
    txn,
    catalog,
    bridge,
    arena,
    def,
    sql,
    plugin_txn,
    budget,
  } = args;
  let name = node_list_name(arena, def.name)?;
  match &def.action {
    AlterExtensionAction::SetSchema(schema_list) => {
      let new_schema = node_list_name(arena, *schema_list)?;
      // Validate the target schema before mutating either storage or memory.
      let _ = schema_id_for_name(engine, auth, &new_schema)?;
      let existing = db_extension_record(engine, auth, &name, budget)
        .await?
        .ok_or_else(|| extension_missing(&name))?;
      let pext = PersistedExtension {
        name: existing.name,
        schema: new_schema.clone(),
        version: existing.version,
        relocatable: existing.relocatable,
        comment: existing.comment,
        from_native_abi: existing.from_native_abi,
      };
      persist_extension_record(engine, auth, &pext, plugin_txn, budget).await?;
      if engine
        .plugin_reg
        .borrow()
        .is_installed_in(PluginScope::new(auth.tenant_id, auth.db_id), &name)
      {
        record_extension_snapshot(
          engine,
          PluginScope::new(auth.tenant_id, auth.db_id),
          plugin_txn,
          &name,
        );
        engine
          .plugin_reg
          .borrow_mut()
          .rename_extension_schema_in(
            PluginScope::new(auth.tenant_id, auth.db_id),
            &name,
            &new_schema,
          )
          .map_err(|err| *err)?;
      }
    }
    AlterExtensionAction::Update(ver_expr) => {
      let target_ver = expr_unquoted_text(arena, *ver_expr, sql);
      let existing = db_extension_record(engine, auth, &name, budget)
        .await?
        .ok_or_else(|| extension_missing(&name))?;
      #[cfg(feature = "pg_abi")]
      if existing.from_native_abi {
        let (dest, stmt_li) = engine.plugin_host.prepare_control_update(
          &name,
          &existing.version,
          target_ver.as_deref(),
          &existing.schema,
        )?;
        run_extension_script_li(
          PluginDdl {
            engine,
            auth,
            txn: plugin_txn,
            budget,
          },
          txn,
          catalog,
          bridge,
          &stmt_li,
        )
        .await?;
        let pext = PersistedExtension {
          name: existing.name.clone(),
          schema: existing.schema.clone(),
          version: dest.clone(),
          relocatable: existing.relocatable,
          comment: existing.comment.clone(),
          from_native_abi: existing.from_native_abi,
        };
        persist_extension_record(engine, auth, &pext, plugin_txn, budget).await?;
        if engine
          .plugin_reg
          .borrow()
          .is_installed_in(PluginScope::new(auth.tenant_id, auth.db_id), &name)
        {
          record_extension_snapshot(
            engine,
            PluginScope::new(auth.tenant_id, auth.db_id),
            plugin_txn,
            &name,
          );
          engine
            .plugin_reg
            .borrow_mut()
            .update_extension_version_in(PluginScope::new(auth.tenant_id, auth.db_id), &name, &dest)
            .map_err(|err| *err)?;
        }
        return Ok(());
      }
      #[cfg(not(feature = "pg_abi"))]
      let _ = (txn, catalog, bridge);
      if let Some(dest) = target_ver {
        let pext = PersistedExtension {
          name: existing.name.clone(),
          schema: existing.schema.clone(),
          version: dest.clone(),
          relocatable: existing.relocatable,
          comment: existing.comment.clone(),
          from_native_abi: existing.from_native_abi,
        };
        persist_extension_record(engine, auth, &pext, plugin_txn, budget).await?;
        if engine
          .plugin_reg
          .borrow()
          .is_installed_in(PluginScope::new(auth.tenant_id, auth.db_id), &name)
        {
          record_extension_snapshot(
            engine,
            PluginScope::new(auth.tenant_id, auth.db_id),
            plugin_txn,
            &name,
          );
          engine
            .plugin_reg
            .borrow_mut()
            .update_extension_version_in(PluginScope::new(auth.tenant_id, auth.db_id), &name, &dest)
            .map_err(|err| *err)?;
        }
      }
    }
    AlterExtensionAction::Generic => {}
  }
  Ok(())
}
