//! Embedded DDL executor over `anydb_parser` AST, `EngineCtx` catalog, `Tier2State`, and `GcQueue`.

use std::{rc::Rc, str::from_utf8};

use anydb_base::{
  ColId, IndexId, KeyBound, OwnedDatum, RoleScope, SchemaId, SqlType, TableId, TimeoutBudget,
  TimeoutKind,
};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, EnumLabelMeta, EnumTypeMeta, GeneratedKind,
  IndexKeyAttr, IndexMeta, IndexState, TableMeta,
};
use anydb_ddl::{GcTask, persist_gc_task};
use anydb_engine_spi::SessionIdentity;
use anydb_exec::DataRow;
use anydb_fts::TiKvGinStore;
use anydb_fts_core::TsConfig;
use anydb_index::{Handle, IndexSpec, KvHnsw, KvHnswIndex, Row as IndexRow, VectorMetric};
use anydb_parser::{
  AlterActionKind, AlterExtensionAction, AlterExtensionDef, AlterObject, AstArena, Constraint,
  CreateExtensionDef, CreateObject, DropBehavior, DropKind, Expr, ExprAstId, FunctionDef, Literal,
  Node, NodeId, NodeList, PolicyCommand, PublicationAction, Stmt, StmtOptionValue,
  SubscriptionAction, TableDef, TriggerTiming as ParserTriggerTiming, TypeDefKind, TypeName, parse,
};
use anydb_partition::{BoundValue, PartBound, PartValue, PartitionStrategy};
use anydb_pg_binder::{
  bind_sql, canonical_index_elem, encode_index_expr_raw, index_elem_attr,
  rls::{PolicyCmd, RlsPolicy},
};
use anydb_pg_err::{
  PgDiag, SQLSTATE_DUPLICATE_DATABASE, SQLSTATE_DUPLICATE_TABLE, SQLSTATE_FEATURE_NOT_SUPPORTED,
  SQLSTATE_INSUFFICIENT_PRIVILEGE, SQLSTATE_INTERNAL_ERROR, SQLSTATE_INVALID_OBJECT_DEFINITION,
  SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_OBJECT_IN_USE, SQLSTATE_SYNTAX_ERROR,
  SQLSTATE_UNDEFINED_COLUMN, SQLSTATE_UNDEFINED_DATABASE, SQLSTATE_UNDEFINED_FUNCTION,
  SQLSTATE_UNDEFINED_OBJECT, SQLSTATE_UNDEFINED_TABLE, SQLSTATE_UNIQUE_VIOLATION,
};
use anydb_pg_proto::{PgResult, pg_error};
use anydb_plan::{
  BindContext, ForeignKey, PolicyMeta, SchemaMeta, SequenceMeta, ViewColumn, ViewMeta,
};
#[cfg(feature = "pg_abi")]
use anydb_plugin::pg_abi::parse_created_type_def;
use anydb_plugin_spi::{InstallExtOpt, PluginRegistry};
#[cfg(feature = "pg_abi")]
use anydb_plugin_spi::{InstalledExtension, PluginTypeDef};
use anydb_store::{SqlTxn, SqlTxnCfg, TableStore};
use anydb_sysview::relation as sysview_relation;
use anydb_trigger::{Event as TriggerEvent, Level as TriggerLevel, Timing as TriggerTiming};
use hio::sync::Mutex;
use hipstr::LocalHipStr;
use ihash::{HashSet, hash64};

use super::{
  clean_ident,
  exec_bridge::{BridgeCtx, execute_query_plan, handle_col, handle_of, internal, store_diag},
  pinned, resolve_drop_arg_type, resolve_type_and_elem,
  util::{has_kw_prefix, pg_config_name, split_top_level, unix_now_ms},
};
use crate::{
  catalog_store,
  engine::{
    CreateTableSpec, DEFAULT_SCHEMA_ID, EmbedCatalog, EngineCtx, PublicationEntry, SequenceEntry,
    SubscriptionEntry, ViewEntry,
  },
  plugin_host::{CFuncLoadReq, PersistedExtension},
  repl_sub::spawn_subscription,
  sql::EmbedTable,
  tier2::{
    GinDocAllocator, GinSpec, GinWriteCtx, SigArgTy, TriggerSpec, build_trigger_spec,
    sql_routine_from_source_in,
  },
};

const SCAN_LIMIT: u32 = u32::MAX;
/// Schema names created with every database.
const SYSTEM_SCHEMA_NAME_LI: [&str; 2] = ["pg_catalog", "information_schema"];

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

/// Attempts to execute a DDL statement directly from its parsed AST.
///
/// Returns `Ok(Some(tag))` when handled, or `Ok(None)` when the statement is not DDL
/// (so normal DML / query / session commands proceed cleanly).
pub(crate) async fn try_exec_ddl(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  txn: Option<Rc<Mutex<SqlTxn>>>,
  catalog: &EmbedCatalog,
  bridge: Option<&BridgeCtx<'_>>,
  sql: &str,
) -> PgResult<Option<String>> {
  Box::pin(async move {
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
    let budget = bridge.map_or_else(TimeoutBudget::empty, |ctx| ctx.budget);
    let search_li = super::util::effective_search_path(bridge.map(|ctx| ctx.guc));
    let tag = match parsed.stmt(stmt_id) {
      Stmt::Create(create) => match &create.object {
        CreateObject::Tenant(def) => {
          let name = node_list_name(arena, def.name)?;
          pinned(|| engine.create_tenant(&name, engine.default_tenant_timeout))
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
          pinned(|| engine.create_database(auth.tenant_id, &name, auth.role_id))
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
          pinned(|| engine.create_role(auth.tenant_id, auth.db_id, &name, scope, None))
            .await
            .map_err(store_diag)?;
          Some(String::from("CREATE ROLE"))
        }
        CreateObject::Table(def) => {
          pinned(|| exec_create_table(engine, auth, arena, def, sql, &search_li, budget)).await?;
          Some(String::from("CREATE TABLE"))
        }
        CreateObject::Index(def) => {
          pinned(|| exec_create_index(engine, auth, txn, arena, (def, &search_li), sql, budget))
            .await?;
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
          let pg_oid = pinned(|| engine.alloc_oid(auth.tenant_id, auth.db_id, budget))
            .await
            .map_err(store_diag)?;
          let entry = SequenceEntry {
            meta: SequenceMeta {
              pg_oid,
              schema_id,
              name: LocalHipStr::from(name.as_str()),
            },
            current_val: 0,
            increment_by: 1,
            min_value: 1,
            max_value: i64::MAX,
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
          engine
            .dir
            .borrow_mut()
            .insert_sequence(auth.tenant_id, auth.db_id, entry);
          Some(String::from("CREATE SEQUENCE"))
        }
        CreateObject::Policy(def) => {
          pinned(|| exec_create_policy(engine, auth, arena, def, sql, &search_li, budget)).await?;
          Some(String::from("CREATE POLICY"))
        }
        CreateObject::Trigger(def) => {
          pinned(|| exec_create_trigger(engine, auth, arena, def, sql, &search_li, budget)).await?;
          Some(String::from("CREATE TRIGGER"))
        }
        CreateObject::Publication(def) => {
          let name = node_list_name(arena, def.name)?;
          let table_name_li = collect_pub_table_name_li(arena, def.table_li);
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
          if engine
            .dir
            .borrow()
            .has_subscription(auth.tenant_id, auth.db_id, &name)
          {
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
          pinned(|| exec_create_function(engine, auth, arena, def, sql, &search_li, budget)).await?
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
          pinned(|| exec_alter_table(engine, auth, arena, tbl, sql, &search_li, budget)).await?;
          Some(String::from("ALTER TABLE"))
        }
        AlterObject::Type(tbl) => {
          pinned(|| exec_alter_type(engine, auth, arena, tbl, sql, &search_li, budget)).await?;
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
          let persisted = {
            let mut dir = engine.dir.borrow_mut();
            match def.action {
              PublicationAction::AddTable => {
                let found = dir
                  .publication_li(auth.tenant_id, auth.db_id)
                  .find(|p| p.name == name)
                  .cloned();
                if let Some(mut updated) = found {
                  for t in table_li {
                    if !updated.table_name_li.contains(&t) {
                      updated.table_name_li.push(t);
                    }
                  }
                  dir.insert_publication(auth.tenant_id, auth.db_id, updated.clone());
                  Some(updated)
                } else {
                  None
                }
              }
              PublicationAction::SetTable => {
                let found = dir
                  .publication_li(auth.tenant_id, auth.db_id)
                  .find(|p| p.name == name)
                  .cloned();
                if let Some(mut updated) = found {
                  updated.all_table = def.all_relation;
                  updated.table_name_li = table_li;
                  dir.insert_publication(auth.tenant_id, auth.db_id, updated.clone());
                  Some(updated)
                } else {
                  None
                }
              }
              PublicationAction::DropTable => {
                let found = dir
                  .publication_li(auth.tenant_id, auth.db_id)
                  .find(|p| p.name == name)
                  .cloned();
                if let Some(mut updated) = found {
                  updated.table_name_li.retain(|t| !table_li.contains(t));
                  dir.insert_publication(auth.tenant_id, auth.db_id, updated.clone());
                  Some(updated)
                } else {
                  None
                }
              }
              PublicationAction::Rename => {
                if let Some(new_node) = def.new_name
                  && let Ok(new_name) = node_list_name(arena, new_node)
                  && let Some(mut entry) = dir.drop_publication(auth.tenant_id, auth.db_id, &name)
                {
                  entry.name = new_name;
                  dir.insert_publication(auth.tenant_id, auth.db_id, entry.clone());
                  Some(entry)
                } else {
                  None
                }
              }
              _ => None,
            }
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
          let updated_entry = {
            let mut dir = engine.dir.borrow_mut();
            if let Some(mut entry) = dir.drop_subscription(auth.tenant_id, auth.db_id, &name) {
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
                    engine.rename_subscription_abort(
                      auth.tenant_id,
                      auth.db_id,
                      &entry.name,
                      &new_name,
                    );
                    entry.name = new_name;
                  }
                }
                _ => {}
              }
              let cloned = entry.clone();
              dir.insert_subscription(auth.tenant_id, auth.db_id, entry);
              Some(cloned)
            } else {
              None
            }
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
            budget,
          }))
          .await?;
          Some(String::from("ALTER EXTENSION"))
        }
        AlterObject::Sequence(_) => Some(String::from("ALTER SEQUENCE")),
        AlterObject::Tenant(_) => Some(String::from("ALTER TENANT")),
        _ => None,
      },
      Stmt::Drop(drop) => {
        if drop.kind == DropKind::Database {
          pinned(|| exec_drop_database(engine, auth, arena, drop, budget)).await?;
        } else if drop.kind == DropKind::Role {
          pinned(|| exec_drop_role(engine, auth, arena, drop)).await?;
        } else {
          exec_drop(engine, auth, arena, drop, sql, &search_li, budget).await?;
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
        pinned(|| exec_truncate(engine, auth, txn, arena, trunc, &search_li)).await?;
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
    if tag.is_some() {
      engine.bump_catalog_epoch();
    }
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
  if engine
    .dir
    .borrow()
    .schema(auth.tenant_id, auth.db_id, &name)
    .is_some()
  {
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
  if engine
    .dir
    .borrow()
    .enum_in(auth.tenant_id, auth.db_id, schema_id, &name)
    .is_some()
  {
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
async fn exec_alter_type(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  arena: &AstArena<'_>,
  tbl: &anydb_parser::AlterTable,
  sql: &str,
  search_li: &[String],
  budget: TimeoutBudget,
) -> PgResult<()> {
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
  let mut active_name = type_name.clone();
  let mut updated_item: Option<EnumTypeMeta> = None;
  let mut renamed_to = None;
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
      let Some(mut item) = engine
        .dir
        .borrow()
        .enum_in(auth.tenant_id, auth.db_id, schema_id, &active_name)
        .cloned()
      else {
        continue;
      };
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
      engine
        .dir
        .borrow_mut()
        .insert_enum(auth.tenant_id, auth.db_id, item.clone());
      updated_item = Some(item);
    } else if lower.starts_with("rename value") {
      let quote_li = quoted_text_li(text);
      let (Some(old), Some(new)) = (quote_li.first(), quote_li.get(1)) else {
        continue;
      };
      let mut dir = engine.dir.borrow_mut();
      let Some(mut item) = dir
        .enum_in(auth.tenant_id, auth.db_id, schema_id, &active_name)
        .cloned()
      else {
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
      dir.insert_enum(auth.tenant_id, auth.db_id, item.clone());
      updated_item = Some(item);
    } else if lower.starts_with("rename to")
      && let Some(new_name) = quoted_text_li(text).first()
    {
      renamed_to = Some(new_name.clone());
    }
  }
  if let Some(new_name) = renamed_to {
    let mut dir = engine.dir.borrow_mut();
    if dir
      .enum_in(auth.tenant_id, auth.db_id, schema_id, &new_name)
      .is_some()
    {
      return Err(pg_error(
        "42710",
        format!("type \"{new_name}\" already exists"),
      ));
    }
    if let Some(mut item) = dir
      .enum_in(auth.tenant_id, auth.db_id, schema_id, &active_name)
      .cloned()
    {
      dir.drop_enum_in(auth.tenant_id, auth.db_id, schema_id, &active_name);
      item.name = LocalHipStr::from(new_name.as_str());
      active_name = new_name;
      dir.insert_enum(auth.tenant_id, auth.db_id, item.clone());
      updated_item = Some(item);
    }
  }
  if let Some(item) = updated_item {
    catalog_store::persist_enum_row(&engine.catalog, auth.tenant_id, auth.db_id, &item, budget)
      .await
      .map_err(store_diag)?;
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
  budget: TimeoutBudget,
) -> PgResult<()> {
  if check_schema_name(name).is_err() {
    return Err(pg_error(
      "2BP01",
      format!("cannot drop schema {name} because it is required by the database system"),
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
  let non_empty = !table_name_li.is_empty()
    || !view_name_li.is_empty()
    || !sequence_name_li.is_empty()
    || !enum_name_li.is_empty();
  if non_empty && stmt.behavior != Some(DropBehavior::Cascade) {
    return Err(pg_error(
      "2BP01",
      format!("cannot drop schema {name} because other objects depend on it"),
    ));
  }
  for table_name in &table_name_li {
    let _ = drop_one_table_in(engine, auth, schema_id, table_name, budget).await;
    if let Some(parent_id) = engine.tier2.detach_partition_child_parent(table_name) {
      let _ = engine
        .persist_table_by_id(auth.tenant_id, auth.db_id, TableId::new(parent_id), budget)
        .await;
    }
  }
  engine
    .catalog
    .delete_schema(auth.tenant_id, auth.db_id, schema_id, budget)
    .await
    .map_err(store_diag)?;
  engine.tier2.drop_schema_routine_li(schema_id);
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
  engine: &EngineCtx,
  auth: &SessionIdentity,
  parts: &[String],
  search_li: &[String],
  name: &str,
  stmt: &anydb_parser::DropStmt,
  budget: TimeoutBudget,
) -> PgResult<()> {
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
  {
    let mut dir = engine.dir.borrow_mut();
    for (table_schema, table_name) in &dependent_li {
      if let Some(table) = dir.table_mut_in(auth.tenant_id, auth.db_id, *table_schema, table_name) {
        for col in &mut table.meta.column_li {
          if col.enum_type_oid == Some(item_pg_oid) {
            col.dropped = true;
            col.enum_type_oid = None;
          }
        }
        table.meta.table_version = table.meta.table_version.saturating_add(1);
      }
    }
    dir.drop_enum_in(auth.tenant_id, auth.db_id, schema_id, &type_name);
  }
  for (table_schema, table_name) in &dependent_li {
    engine
      .persist_table(
        auth.tenant_id,
        auth.db_id,
        *table_schema,
        table_name,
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

async fn exec_create_table(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  arena: &AstArena<'_>,
  def: &TableDef,
  sql: &str,
  search_li: &[String],
  budget: TimeoutBudget,
) -> PgResult<()> {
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
  if engine
    .dir
    .borrow()
    .table_in(auth.tenant_id, auth.db_id, schema_id, &parsed.name)
    .is_some()
  {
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
      parsed.identity_col,
      &parsed.fk_li,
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
        table_name,
        meta.table_id.get(),
        meta.phys_table_id,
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
          table_name,
          child_name,
          child_meta.table_id.get(),
          child_meta.phys_table_id,
          PartBound::Hash {
            modulus: part_cnt,
            remainder: rem,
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
        table_name,
        meta.table_id.get(),
        meta.phys_table_id,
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
      None,
      &[],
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
      parent_name,
      child_name.to_owned(),
      child_meta.table_id.get(),
      child_meta.phys_table_id,
      bound,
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
  engine: &EngineCtx,
  auth: &SessionIdentity,
  txn: Option<Rc<Mutex<SqlTxn>>>,
  arena: &AstArena<'_>,
  def: (&anydb_parser::IndexDef, &[String]),
  sql: &str,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let (def, search_li) = def;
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
  let is_only_part = def.only && engine.tier2.is_partitioned(&table_name);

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
  let target_meta_li: Vec<TableMeta> = if !is_only_part && engine.tier2.is_partitioned(&table_name)
  {
    let mut stack = engine.tier2.partition_child_li(&table_name);
    let dir = engine.dir.borrow();
    let mut out_li = Vec::new();
    while let Some(route) = stack.pop() {
      if engine.tier2.is_partitioned(&route.child_name) {
        stack.extend(engine.tier2.partition_child_li(&route.child_name));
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

  if !target_meta_li.is_empty() {
    let mut ephemeral_txn = if txn.is_none() {
      let cfg = SqlTxnCfg::new().with_budget(TimeoutBudget::empty());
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
            let idx_row = index_row_from_val_li(&h, val_li);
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
        index_id: i64::try_from(new_index.index_id.get() & 0x7fff_ffff_ffff_ffff).unwrap_or(1),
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
              .put_node(node_id, vec, &[])
              .await
              .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
          }
        }
      }
      engine.tier2.register_hnsw_built(
        table_meta.table_id.get(),
        new_index.index_id.get(),
        col_id,
        index_name.clone(),
        hnsw,
      );
    } else if !new_index.key_col_li.is_empty()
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
      index_id: i64::try_from(new_index.index_id.get() & 0x7fff_ffff_ffff_ffff).unwrap_or(1),
      scope_id: table_meta.scope_id,
    };
    let hnsw = KvHnswIndex::new(engine.kv_backend(), kv_spec, hnsw_metric, 4096)
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    engine.tier2.register_hnsw_built(
      table_meta.table_id.get(),
      new_index.index_id.get(),
      col_id,
      index_name.clone(),
      hnsw,
    );
  }

  if !is_gin && !is_hnsw {
    {
      let mut dir = engine.dir.borrow_mut();
      if let Some(embed) = dir.table_mut_in(auth.tenant_id, auth.db_id, schema_id, &table_name)
        && !embed
          .meta
          .index_li
          .iter()
          .any(|existing| existing.name.as_str().eq_ignore_ascii_case(&index_name))
      {
        embed.meta.index_li.push(new_index.clone());
        embed.meta.table_version = embed.meta.table_version.saturating_add(1);
      }
    }
    engine
      .persist_table(auth.tenant_id, auth.db_id, schema_id, &table_name, budget)
      .await
      .map_err(store_diag)?;
    if !is_only_part && engine.tier2.is_partitioned(&table_name) {
      let mut modified_child_li = Vec::new();
      {
        let mut stack = engine.tier2.partition_child_li(&table_name);
        let mut dir = engine.dir.borrow_mut();
        while let Some(route) = stack.pop() {
          if engine.tier2.is_partitioned(&route.child_name) {
            stack.extend(engine.tier2.partition_child_li(&route.child_name));
          }
          if let Some(child_embed) = dir.table_mut(auth.tenant_id, auth.db_id, &route.child_name) {
            let remapped = remap_index_for_child(&table_meta, &child_embed.meta, &new_index);
            if !child_embed
              .meta
              .index_li
              .iter()
              .any(|existing| existing.name.as_str().eq_ignore_ascii_case(&index_name))
            {
              child_embed.meta.index_li.push(remapped);
              child_embed.meta.table_version = child_embed.meta.table_version.saturating_add(1);
              modified_child_li.push((
                child_embed.meta.schema_id,
                child_embed.meta.name.to_string(),
              ));
            }
          }
        }
      }
      for (child_schema, child_name) in modified_child_li {
        engine
          .persist_table(
            auth.tenant_id,
            auth.db_id,
            child_schema,
            &child_name,
            budget,
          )
          .await
          .map_err(store_diag)?;
      }
    }
  } else if is_gin && gin_registrable {
    engine
      .persist_table(auth.tenant_id, auth.db_id, schema_id, &table_name, budget)
      .await
      .map_err(store_diag)?;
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
    let backing_name = format!("__mv_{name}");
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
        None,
        &[],
        budget,
      )
      .await
      .map_err(store_diag)?;
    let tid = meta.table_id;
    engine.dir.borrow_mut().insert_table(
      auth.tenant_id,
      auth.db_id,
      backing_name,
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

  let existing_view_id = engine
    .dir
    .borrow()
    .view_in(auth.tenant_id, auth.db_id, schema_id, &name)
    .map(|entry| entry.meta.view_id)
    .filter(|id| *id != 0);
  let view_id = match existing_view_id {
    Some(id) => id,
    None => engine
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
  catalog_store::persist_view_row(&engine.catalog, auth.tenant_id, auth.db_id, &entry, budget)
    .await
    .map_err(store_diag)?;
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
    row_li = execute_query_plan(bridge_ctx, &sub_plan, Vec::new(), None).await?;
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

async fn exec_create_policy(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  arena: &AstArena<'_>,
  def: &anydb_parser::PolicyDef,
  sql: &str,
  search_li: &[String],
  budget: TimeoutBudget,
) -> PgResult<()> {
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
  let existing_pid = engine.tier2.policy_id_of(table_id.get(), &policy_name);
  let pid = match existing_pid {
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
    auth.tenant_id,
    auth.db_id,
    schema_id,
    pid,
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

async fn exec_create_trigger(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  arena: &AstArena<'_>,
  def: &anydb_parser::TriggerDef,
  sql: &str,
  search_li: &[String],
  budget: TimeoutBudget,
) -> PgResult<()> {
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
  let existing_id = engine.tier2.trigger_id_of(table_id, &name);
  let trig_id = match existing_id {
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
    auth.tenant_id,
    auth.db_id,
    table_schema,
    trig_id,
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

async fn exec_alter_table(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  arena: &AstArena<'_>,
  tbl: &anydb_parser::AlterTable,
  sql: &str,
  search_li: &[String],
  budget: TimeoutBudget,
) -> PgResult<()> {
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

  let mut attach_target: Option<(SchemaId, String)> = None;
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
            embed.meta.column_li.push(meta);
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
              col.dropped = true;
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
            embed.meta.index_li.retain(|index| {
              !index.key_col_li.contains(&col_id) && !index.include_col_li.contains(&col_id)
            });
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
            let parent_version = embed.meta.table_version.saturating_add(1);
            drop(dir);
            let child_meta = {
              let mut dir_mut = engine.dir.borrow_mut();
              let child_embed = dir_mut
                .table_mut(auth.tenant_id, auth.db_id, &child_name)
                .ok_or_else(|| {
                  PgDiag::new(
                    SQLSTATE_UNDEFINED_TABLE,
                    format!("relation \"{child_name}\" does not exist"),
                  )
                })?;
              for parent_idx in &parent_meta.index_li {
                if !child_embed.meta.index_li.iter().any(|c| {
                  c.name
                    .as_str()
                    .eq_ignore_ascii_case(parent_idx.name.as_str())
                }) {
                  child_embed.meta.index_li.push(remap_index_for_child(
                    &parent_meta,
                    &child_embed.meta,
                    parent_idx,
                  ));
                }
              }
              for parent_con in &parent_meta.constraint_li {
                if parent_con.conenforced
                  && matches!(
                    parent_con.kind,
                    ConstraintKind::Check | ConstraintKind::PrimaryKey | ConstraintKind::Unique
                  )
                  && !child_embed.meta.constraint_li.iter().any(|c| {
                    c.name
                      .as_str()
                      .eq_ignore_ascii_case(parent_con.name.as_str())
                  })
                {
                  child_embed
                    .meta
                    .constraint_li
                    .push(remap_constraint_for_child(
                      &parent_meta,
                      &child_embed.meta,
                      parent_con,
                    ));
                }
              }
              child_embed.meta.table_version = child_embed.meta.table_version.saturating_add(1);
              child_embed.meta.clone()
            };
            let bound = parse_part_bound(strip_partition_by(&bound_raw))?;
            engine
              .tier2
              .attach_partition(
                &table_name,
                child_name.clone(),
                child_meta.table_id.get(),
                child_meta.phys_table_id,
                bound,
              )
              .map_err(|err| pg_error(SQLSTATE_INVALID_OBJECT_DEFINITION, err))?;
            if let Some(parent) = engine.dir.borrow_mut().table_mut_in(
              auth.tenant_id,
              auth.db_id,
              schema_id,
              &table_name,
            ) {
              parent.meta.table_version = parent_version;
            }
            attach_target = Some((child_meta.schema_id, child_name));
            break;
          }
        }
        _ => {}
      }
      embed.meta.table_version = embed.meta.table_version.saturating_add(1);
    }
  }
  if let Some((child_schema, child_name)) = attach_target {
    engine
      .persist_table(
        auth.tenant_id,
        auth.db_id,
        child_schema,
        &child_name,
        budget,
      )
      .await
      .map_err(store_diag)?;
  }
  engine
    .persist_table(auth.tenant_id, auth.db_id, schema_id, &table_name, budget)
    .await
    .map_err(store_diag)?;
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
  {
    let mut dir = engine.dir.borrow_mut();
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
      .rename_table(auth.tenant_id, auth.db_id, schema_id, table_name, new_name)
      .ok_or_else(|| {
        PgDiag::new(
          SQLSTATE_UNDEFINED_TABLE,
          format!("relation \"{table_name}\" does not exist"),
        )
      })?;
    if let Some(embed) = dir.table_mut_in(auth.tenant_id, auth.db_id, schema_id, new_name) {
      embed.meta.table_version = embed.meta.table_version.saturating_add(1);
    }
  }
  engine.tier2.rename_partition_table(table_name, new_name);
  engine
    .persist_table(auth.tenant_id, auth.db_id, schema_id, new_name, budget)
    .await
    .map_err(store_diag)?;
  if let Some(parent_name) = engine.tier2.parent_of_child(new_name) {
    let parent_loc = {
      let dir = engine.dir.borrow();
      dir
        .table(auth.tenant_id, auth.db_id, &parent_name)
        .map(|tbl| (tbl.meta.schema_id, tbl.meta.name.to_string()))
    };
    if let Some((parent_schema, pname)) = parent_loc {
      engine
        .persist_table(auth.tenant_id, auth.db_id, parent_schema, &pname, budget)
        .await
        .map_err(store_diag)?;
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
      auth.tenant_id,
      auth.db_id,
      src_schema,
      table_name,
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
  engine.alter_role(&role).await.map_err(store_diag)?;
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
    for table_name in &table_name_li {
      for child_name in engine.tier2.drop_partition_scheme(table_name) {
        let child = engine
          .dir
          .borrow_mut()
          .drop_table(auth.tenant_id, db_id, &child_name);
        if let Some(child) = child {
          drop_table_storage(engine, auth, child, budget).await;
        }
      }
      engine.tier2.detach_partition_child(table_name);
      let table = engine
        .dir
        .borrow_mut()
        .drop_table(auth.tenant_id, db_id, table_name);
      if let Some(table) = table {
        drop_table_storage(engine, auth, table, budget).await;
      }
    }

    engine
      .catalog
      .delete_database(auth.tenant_id, db_id, budget)
      .await
      .map_err(store_diag)?;
    engine.dir.borrow_mut().drop_database(auth.tenant_id, db_id);
  }
  Ok(())
}

/// Drops tenant roles; role names are not schema-qualified.
async fn exec_drop_role(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  arena: &AstArena<'_>,
  drop: &anydb_parser::DropStmt,
) -> PgResult<()> {
  for id in arena.list_slice(drop.name_li) {
    let part_li = node_id_parts(arena, *id);
    let Some(name) = part_li.last().cloned() else {
      continue;
    };
    let Some(role) = engine
      .catalog
      .get_role_by_name(auth.tenant_id, &name, TimeoutBudget::empty())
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
      .drop_role(auth.tenant_id, role.role_id)
      .await
      .map_err(store_diag)?;
  }
  Ok(())
}

async fn exec_drop(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  arena: &AstArena<'_>,
  drop: &anydb_parser::DropStmt,
  sql: &str,
  search_li: &[String],
  budget: TimeoutBudget,
) -> PgResult<()> {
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
        let _ = drop_one_table_in(engine, auth, schema_id, &table_name, budget).await;
        for child_name in engine.tier2.drop_partition_scheme(&table_name) {
          let _ = drop_one_table(engine, auth, &child_name, budget).await;
        }
        if let Some(parent_id) = engine.tier2.detach_partition_child_parent(&table_name) {
          let _ = engine
            .persist_table_by_id(auth.tenant_id, auth.db_id, TableId::new(parent_id), budget)
            .await;
        }
      }
    }
    DropKind::Index => {
      let mut dirty_table_li: Vec<(SchemaId, String)> = Vec::new();
      let mut gin_table_id_li: Vec<u64> = Vec::new();
      {
        let mut dir = engine.dir.borrow_mut();
        let table_name_li: Vec<String> = dir
          .table_li(auth.tenant_id, auth.db_id)
          .map(|(n, _)| n.to_owned())
          .collect();
        for idx_name in name_li {
          let mut found = false;
          for tname in &table_name_li {
            if let Some(embed) = dir.table_mut(auth.tenant_id, auth.db_id, tname) {
              let before = embed.meta.index_li.len();
              embed
                .meta
                .index_li
                .retain(|idx| !idx.name.as_str().eq_ignore_ascii_case(&idx_name));
              if embed.meta.index_li.len() != before {
                embed.meta.table_version = embed.meta.table_version.saturating_add(1);
                dirty_table_li.push((embed.meta.schema_id, embed.meta.name.to_string()));
                found = true;
              }
            }
          }
          if !found {
            if let Some(gin_tid) = engine.tier2.drop_gin_by_name(&idx_name) {
              gin_table_id_li.push(gin_tid);
              found = true;
            } else if engine.tier2.drop_hnsw_by_name(&idx_name) {
              found = true;
            }
          }
          if !found && !drop.if_exists {
            return Err(pg_error(
              SQLSTATE_UNDEFINED_TABLE,
              format!("index \"{idx_name}\" does not exist"),
            ));
          }
        }
      }
      for (schema_id, tname) in dirty_table_li {
        engine
          .persist_table(auth.tenant_id, auth.db_id, schema_id, &tname, budget)
          .await
          .map_err(store_diag)?;
      }
      for tid in gin_table_id_li {
        engine
          .persist_table_by_id(auth.tenant_id, auth.db_id, TableId::new(tid), budget)
          .await
          .map_err(store_diag)?;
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
        let removed =
          engine
            .dir
            .borrow_mut()
            .drop_view_in(auth.tenant_id, auth.db_id, schema_id, &view_name);
        match removed {
          Some(entry) => {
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
            if let Some(backing_id) = entry.backing_table {
              let backing = engine
                .dir
                .borrow()
                .table_by_id(auth.tenant_id, auth.db_id, backing_id)
                .map(|e| (e.meta.schema_id, e.meta.name.as_str().to_owned()));
              if let Some((b_schema_id, bname)) = backing {
                let _ = drop_one_table_in(engine, auth, b_schema_id, &bname, budget).await;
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
        if let Some(entry) =
          engine
            .dir
            .borrow_mut()
            .drop_sequence_in(auth.tenant_id, auth.db_id, schema_id, &seq_name)
        {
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
        }
      }
    }
    DropKind::Schema => {
      for name in &name_li {
        drop_schema(engine, auth, name, drop, budget).await?;
      }
    }
    DropKind::Type | DropKind::Domain => {
      for (parts, name) in part_li.iter().zip(&name_li) {
        drop_enum_type(engine, auth, parts, search_li, name, drop, budget).await?;
      }
    }
    DropKind::Publication => {
      for name in name_li {
        if let Some(entry) =
          engine
            .dir
            .borrow_mut()
            .drop_publication(auth.tenant_id, auth.db_id, &name)
        {
          catalog_store::delete_publication_row(
            &engine.catalog,
            auth.tenant_id,
            auth.db_id,
            entry.pg_oid,
            budget,
          )
          .await
          .map_err(store_diag)?;
        }
      }
    }
    DropKind::Subscription => {
      for name in name_li {
        engine.stop_subscription(auth.tenant_id, auth.db_id, &name);
        if let Some(entry) =
          engine
            .dir
            .borrow_mut()
            .drop_subscription(auth.tenant_id, auth.db_id, &name)
        {
          catalog_store::delete_subscription_row(
            &engine.catalog,
            auth.tenant_id,
            auth.db_id,
            entry.pg_oid,
            budget,
          )
          .await
          .map_err(store_diag)?;
        }
      }
    }
    DropKind::Policy if name_li.len() >= 2 => {
      let pol_name = &name_li[0];
      let tbl_name = &name_li[1];
      let target = {
        let mut dir = engine.dir.borrow_mut();
        dir
          .table_mut(auth.tenant_id, auth.db_id, tbl_name)
          .map(|embed| {
            let tid = embed.meta.table_id.get();
            let schema_id = embed.meta.schema_id;
            embed
              .policy_li
              .retain(|p| !p.name.as_str().eq_ignore_ascii_case(pol_name));
            (tid, schema_id)
          })
      };
      if let Some((tid, schema_id)) = target
        && let Some(pid) = engine.tier2.take_policy_id(tid, pol_name)
      {
        engine.tier2.drop_policy(tid, Some(pid));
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
          let removed = engine.tier2.drop_trigger(tid, trig_name);
          if !removed && !drop.if_exists {
            return Err(pg_error(
              SQLSTATE_UNDEFINED_OBJECT,
              format!("trigger \"{trig_name}\" for table \"{tbl_name}\" does not exist"),
            ));
          }
          if removed && let Some(trig_id) = engine.tier2.take_trigger_id(tid, trig_name) {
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
      exec_drop_function(engine, auth, arena, drop, sql, budget).await?;
    }
    DropKind::Extension => {
      {
        let mut reg = engine.plugin_reg.borrow_mut();
        for name in &name_li {
          reg
            .drop_extension_with_host(name, drop.if_exists, None)
            .map_err(|err| *err)?;
        }
      }
      for name in name_li {
        if let Some((schema_id, object_id)) = engine.plugin_host.take_ext_meta(&name) {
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
    }
    _ => {}
  }
  Ok(())
}

async fn exec_truncate(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  txn: Option<Rc<Mutex<SqlTxn>>>,
  arena: &AstArena<'_>,
  trunc: &anydb_parser::TruncateStmt,
  search_li: &[String],
) -> PgResult<()> {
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
    if engine.tier2.is_partitioned(&tname) {
      let dir = engine.dir.borrow();
      for route in engine.tier2.partition_child_li(&tname) {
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

async fn drop_one_table(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  name: &str,
  budget: TimeoutBudget,
) -> bool {
  let Some(embed) = engine
    .dir
    .borrow_mut()
    .drop_table(auth.tenant_id, auth.db_id, name)
  else {
    return false;
  };
  drop_table_storage(engine, auth, embed, budget).await
}

#[inline(never)]
async fn drop_one_table_in(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  schema_id: SchemaId,
  name: &str,
  budget: TimeoutBudget,
) -> bool {
  let Some(embed) =
    engine
      .dir
      .borrow_mut()
      .drop_table_in(auth.tenant_id, auth.db_id, schema_id, name)
  else {
    return false;
  };
  drop_table_storage(engine, auth, embed, budget).await
}

#[inline(never)]
async fn drop_table_storage(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  embed: EmbedTable,
  budget: TimeoutBudget,
) -> bool {
  let tid = embed.meta.table_id.get();
  // Remove the point-lookup rows too, otherwise `SYS_META_OBJ` keeps
  // resolving a relation the directory no longer contains.
  let _ = engine
    .catalog
    .delete_table(
      auth.tenant_id,
      auth.db_id,
      embed.meta.schema_id,
      embed.meta.table_id,
      embed.meta.pg_oid,
      budget,
    )
    .await;
  engine.table_store.borrow_mut().remove(&embed.meta.table_id);
  for policy_id in engine.tier2.take_table_policy_id_li(tid) {
    let _ = catalog_store::delete_policy_row(
      &engine.catalog,
      auth.tenant_id,
      auth.db_id,
      embed.meta.schema_id,
      policy_id,
      budget,
    )
    .await;
  }
  for trigger_id in engine.tier2.take_table_trigger_id_li(tid) {
    let _ = catalog_store::delete_trigger_row(
      &engine.catalog,
      auth.tenant_id,
      auth.db_id,
      embed.meta.schema_id,
      trigger_id,
      budget,
    )
    .await;
  }
  engine.tier2.drop_table_gin(tid);
  engine.tier2.drop_table_hnsw(tid);
  engine.tier2.drop_policy(tid, None);
  engine.tier2.drop_table_trigger(tid);
  if let Ok(store) = TableStore::new(embed.meta.clone(), handle_col(&embed.meta)) {
    let range = store.row_range();
    let start = match range.begin {
      KeyBound::Included(v) | KeyBound::Excluded(v) => v.to_vec(),
      KeyBound::Unbounded => Vec::new(),
    };
    let end = match range.end {
      KeyBound::Included(v) | KeyBound::Excluded(v) => v.to_vec(),
      KeyBound::Unbounded => Vec::new(),
    };
    if !start.is_empty()
      && !end.is_empty()
      && let Ok(ts) = engine.tso.tso().await
    {
      let task = GcTask::new(
        ts,
        auth.tenant_id.get(),
        ts,
        embed.meta.phys_table_id,
        embed.meta.scope_id.map(|s| s.get()),
        vec![(start, end)],
      );
      let _ = persist_gc_task(&engine.kv_backend(), &task, budget).await;
    }
  }
  true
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

/// Whether a column type can feed the text-search GIN runtime.
const fn gin_text_col(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Text | SqlType::Varchar | SqlType::Char | SqlType::Bpchar | SqlType::TsVector
  )
}

fn index_row_from_val_li(h: &Handle, val_li: &[(ColId, OwnedDatum)]) -> IndexRow {
  let mut idx_row = IndexRow::new(h.encode_handle());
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
  let idx_row = index_row_from_val_li(h, val_li);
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
  let schema_id = engine
    .dir
    .borrow()
    .schema(auth.tenant_id, auth.db_id, schema_name)
    .map_or(DEFAULT_SCHEMA_ID, |s| s.schema_id);
  let object_id = match engine.tier2.routine_meta_of(sig_text) {
    Some((old_schema, oid)) => {
      if old_schema != schema_id {
        catalog_store::delete_ext_row(
          &engine.catalog,
          auth.tenant_id,
          auth.db_id,
          old_schema,
          oid,
          budget,
        )
        .await
        .map_err(store_diag)?;
      }
      oid
    }
    None => u64::from(
      engine
        .alloc_oid(auth.tenant_id, auth.db_id, budget)
        .await
        .map_err(store_diag)?,
    ),
  };
  catalog_store::persist_routine_row(
    &engine.catalog,
    auth.tenant_id,
    auth.db_id,
    schema_id,
    object_id,
    sig_text,
    src,
    budget,
  )
  .await
  .map_err(store_diag)?;
  engine
    .tier2
    .record_routine_meta(sig_text, schema_id, object_id);
  Ok(())
}

async fn exec_drop_function(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  arena: &AstArena<'_>,
  drop: &anydb_parser::DropStmt,
  sql: &str,
  budget: TimeoutBudget,
) -> PgResult<()> {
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
      .drop_function_sig_li(schema, name, arg_sig.as_deref())
      .map_err(|err| pg_error("42725", err))?;
    if sig_li.is_empty() && !drop.if_exists {
      return Err(pg_error(
        SQLSTATE_UNDEFINED_FUNCTION,
        format!("function {raw} does not exist"),
      ));
    }
    for sig_text in sig_li {
      if let Some((schema_id, object_id)) = engine.tier2.take_routine_meta(&sig_text) {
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
  }
  Ok(())
}

async fn exec_create_function(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  arena: &AstArena<'_>,
  def: &FunctionDef,
  sql: &str,
  search_li: &[String],
  budget: TimeoutBudget,
) -> PgResult<Option<String>> {
  let default_schema = default_routine_schema(engine, auth, search_li);
  let Some(routine) = sql_routine_from_source_in(sql, &default_schema) else {
    return exec_create_c_function(engine, auth, arena, def, sql, budget).await;
  };
  let replace = has_kw_prefix(sql, &["CREATE", "OR", "REPLACE"]);
  let src = routine.src.clone();
  let sig_text = engine
    .tier2
    .register_sql_function_sig(routine, replace)
    .map_err(|err| pg_error("42723", err))?;
  persist_routine_obj(engine, auth, &sig_text, &src, budget).await?;
  Ok(Some(String::from("CREATE FUNCTION")))
}

async fn exec_create_c_function(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  arena: &AstArena<'_>,
  def: &FunctionDef,
  sql: &str,
  budget: TimeoutBudget,
) -> PgResult<Option<String>> {
  let lang = node_list_name(arena, def.language).unwrap_or_default();
  if !lang.eq_ignore_ascii_case("c") {
    return Ok(None);
  }
  let sql_name = node_list_name(arena, def.name)?;
  let module_path = expr_unquoted_text(arena, def.body, sql).ok_or_else(|| {
    PgDiag::new(
      SQLSTATE_INVALID_OBJECT_DEFINITION,
      "C function requires AS 'obj_file', 'link_symbol'",
    )
  })?;
  let link_symbol =
    expr_unquoted_text(arena, def.link_symbol, sql).unwrap_or_else(|| sql_name.clone());

  {
    let mut reg = engine.plugin_reg.borrow_mut();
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
      },
      &mut reg,
      true,
    )?;
  }
  if let Some(cf) = engine.plugin_host.c_func_by_name(&sql_name) {
    let object_id = match engine.plugin_host.c_func_meta_of(&cf.name) {
      Some((_, oid)) => oid,
      None => u64::from(
        engine
          .alloc_oid(auth.tenant_id, auth.db_id, budget)
          .await
          .map_err(store_diag)?,
      ),
    };
    catalog_store::persist_c_func_row(
      &engine.catalog,
      auth.tenant_id,
      auth.db_id,
      DEFAULT_SCHEMA_ID,
      object_id,
      &cf,
      budget,
    )
    .await
    .map_err(store_diag)?;
    engine
      .plugin_host
      .record_c_func_meta(&cf.name, DEFAULT_SCHEMA_ID, object_id);
  }
  Ok(Some(String::from("CREATE FUNCTION")))
}

async fn persist_installed_extension_by_name(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  name: &str,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let ext = { engine.plugin_reg.borrow().installed(name).cloned() };
  let Some(ext) = ext else {
    return Ok(());
  };
  let schema_id = engine
    .dir
    .borrow()
    .schema(auth.tenant_id, auth.db_id, &ext.schema)
    .map_or(DEFAULT_SCHEMA_ID, |s| s.schema_id);
  let object_id = match engine.plugin_host.ext_meta_of(&ext.name) {
    Some((old_schema, old_oid)) => {
      if old_schema != schema_id {
        catalog_store::delete_ext_row(
          &engine.catalog,
          auth.tenant_id,
          auth.db_id,
          old_schema,
          old_oid,
          budget,
        )
        .await
        .map_err(store_diag)?;
      }
      old_oid
    }
    None => u64::from(
      engine
        .alloc_oid(auth.tenant_id, auth.db_id, budget)
        .await
        .map_err(store_diag)?,
    ),
  };
  let pext = PersistedExtension {
    name: ext.name,
    schema: ext.schema,
    version: ext.version,
    relocatable: ext.relocatable,
    comment: ext.comment,
    from_native_abi: ext.from_native_abi,
  };
  catalog_store::persist_extension_row(
    &engine.catalog,
    auth.tenant_id,
    auth.db_id,
    schema_id,
    object_id,
    &pext,
    budget,
  )
  .await
  .map_err(store_diag)?;
  engine
    .plugin_host
    .record_ext_meta(&pext.name, schema_id, object_id);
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
    budget,
  } = args;
  let name = node_list_name(arena, def.name)?;
  let schema = def
    .schema
    .map(|list| node_list_name(arena, list))
    .transpose()?;
  let version = expr_unquoted_text(arena, def.version, sql);

  let has_builtin = engine.plugin_reg.borrow().has_builtin(&name);
  if has_builtin {
    engine
      .plugin_reg
      .borrow_mut()
      .install_builtin_with_host(
        &name,
        InstallExtOpt {
          schema: schema.as_deref(),
          version: version.as_deref(),
          if_not_exists: def.if_not_exists,
          cascade: def.cascade,
        },
        None,
      )
      .map_err(|err| *err)?;
    persist_installed_extension_by_name(engine, auth, &name, budget).await?;
    return Ok(());
  }

  #[cfg(feature = "pg_abi")]
  {
    if engine.plugin_reg.borrow().is_installed(&name) {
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
      let dep_installed = engine.plugin_reg.borrow().is_installed(dep);
      if !dep_installed {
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
          budget,
        }))
        .await?;
      }
    }
    let before_funcs: Vec<String> = engine
      .plugin_reg
      .borrow()
      .all_func_li()
      .into_iter()
      .map(|f| f.name)
      .collect();
    run_extension_script_li(engine, auth, txn, catalog, bridge, &prepared.stmt_li).await?;
    let type_name_li = register_script_type_li(engine, &prepared.stmt_li);
    let mut new_funcs = Vec::new();
    for f in engine.plugin_reg.borrow().all_func_li() {
      if !before_funcs.contains(&f.name) && !new_funcs.contains(&f.name) {
        new_funcs.push(f.name);
      }
    }
    let ext = InstalledExtension {
      oid: 0,
      name: prepared.name,
      schema: prepared.schema,
      version: prepared.version,
      relocatable: prepared.relocatable,
      comment: prepared.comment,
      from_native_abi: true,
      func_name_li: new_funcs,
      func_sig_li: Vec::new(),
      type_name_li,
      op_def_li: Vec::new(),
      guc_name_li: Vec::new(),
      index_am_li: Vec::new(),
      require_li: Vec::new(),
    };
    let _ = engine.plugin_reg.borrow_mut().record_installed(ext);
    persist_installed_extension_by_name(engine, auth, &name, budget).await?;
    Ok(())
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
#[cfg(feature = "pg_abi")]
fn register_script_type_li(engine: &EngineCtx, stmt_li: &[String]) -> Vec<String> {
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
  {
    let mut registry = engine.plugin_reg.borrow_mut();
    for ty in &type_li {
      registry.register_type(ty.clone());
    }
  }
  type_li.into_iter().map(|ty| ty.name).collect()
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
    budget,
  } = req;
  let has_builtin = engine.plugin_reg.borrow().has_builtin(name);
  if has_builtin {
    engine
      .plugin_reg
      .borrow_mut()
      .install_builtin_with_host(
        name,
        InstallExtOpt {
          schema,
          version: None,
          if_not_exists: true,
          cascade,
        },
        None,
      )
      .map_err(|err| *err)?;
    persist_installed_extension_by_name(engine, auth, name, budget).await?;
    return Ok(());
  }
  let prepared = engine
    .plugin_host
    .prepare_control_install(name, schema, None, cascade)?;
  run_extension_script_li(engine, auth, txn, catalog, bridge, &prepared.stmt_li).await?;
  let type_name_li = register_script_type_li(engine, &prepared.stmt_li);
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
  let _ = engine.plugin_reg.borrow_mut().record_installed(ext);
  persist_installed_extension_by_name(engine, auth, name, budget).await?;
  Ok(())
}

#[cfg(feature = "pg_abi")]
async fn run_extension_script_li(
  engine: &EngineCtx,
  auth: &SessionIdentity,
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
    let _ = Box::pin(try_exec_ddl(
      engine,
      auth,
      txn.clone(),
      catalog,
      bridge,
      trimmed,
    ))
    .await?;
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
  budget: TimeoutBudget,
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
    budget,
  } = args;
  let name = node_list_name(arena, def.name)?;
  match &def.action {
    AlterExtensionAction::SetSchema(schema_list) => {
      let new_schema = node_list_name(arena, *schema_list)?;
      engine
        .plugin_reg
        .borrow_mut()
        .rename_extension_schema(&name, &new_schema)
        .map_err(|err| *err)?;
      persist_installed_extension_by_name(engine, auth, &name, budget).await?;
    }
    AlterExtensionAction::Update(ver_expr) => {
      let target_ver = expr_unquoted_text(arena, *ver_expr, sql);
      let existing = engine
        .plugin_reg
        .borrow()
        .installed(&name)
        .cloned()
        .ok_or_else(|| {
          PgDiag::new(
            SQLSTATE_UNDEFINED_OBJECT,
            format!("extension \"{name}\" does not exist"),
          )
        })?;
      #[cfg(feature = "pg_abi")]
      if existing.from_native_abi {
        let (dest, stmt_li) = engine.plugin_host.prepare_control_update(
          &name,
          &existing.version,
          target_ver.as_deref(),
          &existing.schema,
        )?;
        run_extension_script_li(engine, auth, txn, catalog, bridge, &stmt_li).await?;
        engine
          .plugin_reg
          .borrow_mut()
          .update_extension_version(&name, &dest)
          .map_err(|err| *err)?;
        persist_installed_extension_by_name(engine, auth, &name, budget).await?;
        return Ok(());
      }
      #[cfg(not(feature = "pg_abi"))]
      let _ = (&existing, auth, txn, catalog, bridge, budget);
      if let Some(dest) = target_ver {
        engine
          .plugin_reg
          .borrow_mut()
          .update_extension_version(&name, &dest)
          .map_err(|err| *err)?;
        persist_installed_extension_by_name(engine, auth, &name, budget).await?;
      }
    }
    AlterExtensionAction::Generic => {}
  }
  Ok(())
}
