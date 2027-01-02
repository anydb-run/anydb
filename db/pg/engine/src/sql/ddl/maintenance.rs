//! Heap-maintenance and catalog-utility statements the planner does not model.
//!
//! Storage MVCC garbage collection and secondary-index maintenance run online, so
//! `VACUUM`, `REINDEX` and `CLUSTER` have no local heap to rewrite. These
//! commands still parse and validate their targets against the live catalog,
//! and `VACUUM ANALYZE` collects statistics through the regular analyze path.

use anydb_base::DatabaseId;
use anydb_pg_err::SQLSTATE_UNDEFINED_DATABASE;
use anydb_pg_parser::ReindexKind;
use anydb_spi_kv::KvStore;
use hio_sync::AbortToken;

use super::{context::resolve_object_schema, prelude::*};
use crate::{
  engine::{OrgCatalog, OrgId, RoleId},
  sql::{
    EmbedSqlSession,
    maintenance::{analyze_spec_li, resolve_relation_meta},
  },
};

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> EmbedSqlSession<B, P> {
  /// Accepts maintenance and catalog-utility statements the planner does not
  /// model.
  ///
  /// Storage MVCC garbage collection and secondary-index maintenance run online,
  /// so there is no heap to rewrite and no index to rebuild. Each command
  /// still parses and validates its target against the live catalog before it
  /// is acknowledged, instead of returning a tag blindly.
  pub(crate) async fn exec_maintenance(
    &mut self,
    text: &str,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<Option<&'static str>> {
    let Ok(parsed) = parse(text) else {
      return Ok(None);
    };
    let Some(&stmt_id) = parsed.stmt_li.first() else {
      return Ok(None);
    };
    match parsed.stmt(stmt_id) {
      Stmt::Vacuum(_) => {
        self.exec_vacuum(text, budget, abort).await?;
        Ok(Some("VACUUM"))
      }
      Stmt::Reindex(_) => {
        self.check_reindex(text, budget).await?;
        Ok(Some("REINDEX"))
      }
      Stmt::Cluster(_) => {
        self.check_cluster(text, budget).await?;
        Ok(Some("CLUSTER"))
      }
      Stmt::Comment(_) => {
        self.check_comment(text)?;
        Ok(Some("COMMENT"))
      }
      _ => Ok(None),
    }
  }

  /// Validates `VACUUM` targets and collects statistics for `VACUUM ANALYZE`.
  async fn exec_vacuum(
    &mut self,
    text: &str,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<()> {
    if abort.is_aborted() {
      return Err(pg_error(SQLSTATE_QUERY_CANCELED, "canceling statement"));
    }
    let parsed = parse(text).map_err(|err| pg_error(SQLSTATE_SYNTAX_ERROR, err.to_string()))?;
    let Some(&stmt_id) = parsed.stmt_li.first() else {
      return Ok(());
    };
    let Stmt::Vacuum(vacuum) = parsed.stmt(stmt_id) else {
      return Ok(());
    };
    let analyze = has_analyze_option(&parsed.arena, vacuum.option_li);
    let spec_li = analyze_spec_li(&parsed.arena, vacuum.table_li);
    if analyze {
      let target_li = self.analyze_target_li(&spec_li)?;
      if !target_li.is_empty() {
        self.run_analyze_targets(&target_li, budget, abort).await?;
      }
    } else if !spec_li.is_empty() {
      self.validate_target_li(&spec_li)?;
    }
    Ok(())
  }

  /// Validates one `REINDEX` target.
  async fn check_reindex(&self, text: &str, budget: TimeoutBudget) -> PgResult<()> {
    let parsed = parse(text).map_err(|err| pg_error(SQLSTATE_SYNTAX_ERROR, err.to_string()))?;
    let Some(&stmt_id) = parsed.stmt_li.first() else {
      return Ok(());
    };
    let Stmt::Reindex(reindex) = parsed.stmt(stmt_id) else {
      return Err(pg_error(SQLSTATE_SYNTAX_ERROR, "REINDEX requires a target"));
    };
    let part_li = ident_name_li(&parsed.arena, reindex.target);
    match reindex.kind {
      ReindexKind::Database => self.check_database_target(&part_li, budget).await?,
      ReindexKind::Schema => {
        self
          .check_schema_target(&part_li, "REINDEX", budget)
          .await?;
      }
      ReindexKind::Table => self.check_table_target(&part_li, "REINDEX", budget).await?,
      ReindexKind::Index => self.check_index_target(&part_li, budget).await?,
      ReindexKind::System => {
        if !self.identity.auth.is_superuser && !self.identity.auth.is_system {
          return Err(pg_error(
            SQLSTATE_INSUFFICIENT_PRIVILEGE,
            "permission denied to reindex system catalogs",
          ));
        }
        self.check_database_target(&part_li, budget).await?;
      }
    }
    Ok(())
  }

  /// Validates one `CLUSTER` target, if any.
  async fn check_cluster(&self, text: &str, budget: TimeoutBudget) -> PgResult<()> {
    let parsed = parse(text).map_err(|err| pg_error(SQLSTATE_SYNTAX_ERROR, err.to_string()))?;
    let Some(&stmt_id) = parsed.stmt_li.first() else {
      return Ok(());
    };
    let Stmt::Cluster(cluster) = parsed.stmt(stmt_id) else {
      return Ok(());
    };
    let part_li = ident_name_li(&parsed.arena, cluster.table);
    if part_li.is_empty() {
      return Ok(());
    }
    let search_li = effective_search_path(Some(&self.guc.map));
    let Some(meta) = resolve_relation_meta(&self.engine, &self.identity.auth, &part_li, &search_li)
    else {
      return Err(pg_error(
        SQLSTATE_UNDEFINED_TABLE,
        format!("relation \"{}\" does not exist", part_li.join(".")),
      ));
    };
    self.require_owner(&meta, budget).await?;
    if let Some(index_list) = cluster.index {
      let index_part_li = ident_name_li(&parsed.arena, index_list);
      let index_name = index_part_li.last().map(String::as_str).unwrap_or_default();
      if index_name.is_empty() {
        return Err(pg_error(
          SQLSTATE_SYNTAX_ERROR,
          "CLUSTER index name is empty",
        ));
      }
      let in_meta = meta
        .index_li
        .iter()
        .any(|index| index.name.as_str() == index_name);
      if !in_meta {
        return Err(pg_error(
          SQLSTATE_UNDEFINED_OBJECT,
          format!("index \"{index_name}\" does not exist"),
        ));
      }
    }
    Ok(())
  }

  /// Validates one `COMMENT ON` target.
  fn check_comment(&self, text: &str) -> PgResult<()> {
    let parsed = parse(text).map_err(|err| pg_error(SQLSTATE_SYNTAX_ERROR, err.to_string()))?;
    let Some(&stmt_id) = parsed.stmt_li.first() else {
      return Ok(());
    };
    let Stmt::Comment(comment) = parsed.stmt(stmt_id) else {
      return Ok(());
    };
    let arena = &parsed.arena;
    let kind = ident_name_li(arena, comment.kind)
      .into_iter()
      .map(|word| word.to_ascii_lowercase())
      .collect::<Vec<_>>()
      .join(" ");
    if arena.list_slice(comment.object).is_empty() {
      return Err(pg_error(SQLSTATE_SYNTAX_ERROR, "COMMENT target is empty"));
    }
    let object_part_li = comment_object_part_li(arena, comment.object);
    if matches!(
      kind.as_str(),
      "table"
        | "foreign table"
        | "view"
        | "materialized view"
        | "index"
        | "schema"
        | "database"
        | "column"
    ) && object_part_li.is_empty()
    {
      return Err(pg_error(SQLSTATE_SYNTAX_ERROR, "COMMENT target is empty"));
    }
    let search_li = effective_search_path(Some(&self.guc.map));
    let dir = self.engine.catalog.dir.borrow();
    match kind.as_str() {
      "table" | "foreign table" => {
        if resolve_relation_meta(
          &self.engine,
          &self.identity.auth,
          &object_part_li,
          &search_li,
        )
        .is_none()
        {
          return Err(pg_error(
            SQLSTATE_UNDEFINED_TABLE,
            format!("relation \"{}\" does not exist", object_part_li.join(".")),
          ));
        }
      }
      "view" | "materialized view" => {
        if !view_exists(
          &self.engine,
          &self.identity.auth,
          &object_part_li,
          &search_li,
        ) {
          return Err(pg_error(
            SQLSTATE_UNDEFINED_TABLE,
            format!("relation \"{}\" does not exist", object_part_li.join(".")),
          ));
        }
      }
      "index" => {
        let index_name = object_part_li
          .last()
          .map(String::as_str)
          .unwrap_or_default();
        if self.find_index_owner_table(&dir, &object_part_li).is_none() {
          return Err(pg_error(
            SQLSTATE_UNDEFINED_OBJECT,
            format!("index \"{index_name}\" does not exist"),
          ));
        }
      }
      "schema" => {
        let schema = object_part_li
          .last()
          .map(String::as_str)
          .unwrap_or_default();
        if dir
          .schema(
            OrgId::new(self.identity.auth.tenant_id.get()),
            DatabaseId::new(self.identity.auth.db_id.get()),
            schema,
          )
          .is_none()
        {
          return Err(pg_error(
            "3F000",
            format!("schema \"{schema}\" does not exist"),
          ));
        }
      }
      "database" => {
        let name = object_part_li
          .last()
          .map(String::as_str)
          .unwrap_or_default();
        if !dir
          .database_name(
            OrgId::new(self.identity.auth.tenant_id.get()),
            DatabaseId::new(self.identity.auth.db_id.get()),
          )
          .is_some_and(|db_name| db_name == name)
        {
          return Err(pg_error(
            SQLSTATE_UNDEFINED_DATABASE,
            format!("database \"{name}\" does not exist"),
          ));
        }
      }
      "column" => {
        let Some((column, table_part_li)) = object_part_li.split_last() else {
          return Err(pg_error(
            SQLSTATE_SYNTAX_ERROR,
            "COMMENT column target is empty",
          ));
        };
        let Some(meta) =
          resolve_relation_meta(&self.engine, &self.identity.auth, table_part_li, &search_li)
        else {
          return Err(pg_error(
            SQLSTATE_UNDEFINED_TABLE,
            format!("relation \"{}\" does not exist", table_part_li.join(".")),
          ));
        };
        if !meta
          .column_li
          .iter()
          .any(|col| !col.dropped && col.name.as_str() == column.as_str())
        {
          return Err(pg_error(
            SQLSTATE_UNDEFINED_COLUMN,
            format!("column \"{column}\" does not exist"),
          ));
        }
      }
      _ => {}
    }
    Ok(())
  }

  /// Validates a `REINDEX DATABASE` target.
  async fn check_database_target(&self, part_li: &[String], budget: TimeoutBudget) -> PgResult<()> {
    let Some(name) = part_li.last() else {
      return Ok(());
    };
    let org_id = OrgId::new(self.identity.auth.tenant_id.get());
    let db_id = DatabaseId::new(self.identity.auth.db_id.get());
    let db_owner = {
      let dir = self.engine.catalog.dir.borrow();
      if !dir
        .database_name(org_id, db_id)
        .is_some_and(|db_name| db_name == name.as_str())
      {
        return Err(pg_error(
          SQLSTATE_UNDEFINED_DATABASE,
          format!("database \"{name}\" does not exist"),
        ));
      }
      dir.database_meta(org_id, db_id).map(|m| m.owner_role_id)
    };
    let owner_id = match db_owner {
      Some(id) => id,
      None => RoleId::new(0),
    };
    super::acl_check::require_owner_or_inherited(
      &self.engine,
      &self.identity.auth,
      owner_id,
      "database",
      name,
      budget,
    )
    .await
  }

  /// Validates a `REINDEX SCHEMA` target.
  async fn check_schema_target(
    &self,
    part_li: &[String],
    command: &str,
    budget: TimeoutBudget,
  ) -> PgResult<()> {
    let Some(schema) = part_li.last() else {
      return Err(pg_error(
        SQLSTATE_SYNTAX_ERROR,
        format!("{command} schema name is empty"),
      ));
    };
    let owner_id = {
      let dir = self.engine.catalog.dir.borrow();
      dir
        .schema(
          OrgId::new(self.identity.auth.tenant_id.get()),
          DatabaseId::new(self.identity.auth.db_id.get()),
          schema,
        )
        .map(|s| s.owner_role_id)
    }
    .ok_or_else(|| PgDiag::new("3F000", format!("schema \"{schema}\" does not exist")))?;
    super::acl_check::require_owner_or_inherited(
      &self.engine,
      &self.identity.auth,
      owner_id,
      "schema",
      schema,
      budget,
    )
    .await
  }

  /// Validates a `REINDEX TABLE` target.
  async fn check_table_target(
    &self,
    part_li: &[String],
    command: &str,
    budget: TimeoutBudget,
  ) -> PgResult<()> {
    if part_li.is_empty() {
      return Err(pg_error(
        SQLSTATE_SYNTAX_ERROR,
        format!("{command} table name is empty"),
      ));
    }
    let search_li = effective_search_path(Some(&self.guc.map));
    let Some(meta) = resolve_relation_meta(&self.engine, &self.identity.auth, part_li, &search_li)
    else {
      return Err(pg_error(
        SQLSTATE_UNDEFINED_TABLE,
        format!("relation \"{}\" does not exist", part_li.join(".")),
      ));
    };
    self.require_owner(&meta, budget).await
  }

  /// Validates a `REINDEX INDEX` target.
  async fn check_index_target(&self, part_li: &[String], budget: TimeoutBudget) -> PgResult<()> {
    let Some(index_name) = part_li.last() else {
      return Err(pg_error(
        SQLSTATE_SYNTAX_ERROR,
        "REINDEX index name is empty",
      ));
    };
    let owner_meta = {
      let dir = self.engine.catalog.dir.borrow();
      self.find_index_owner_table(&dir, part_li)
    }
    .ok_or_else(|| {
      PgDiag::new(
        SQLSTATE_UNDEFINED_OBJECT,
        format!("index \"{index_name}\" does not exist"),
      )
    })?;
    self.require_owner(&owner_meta, budget).await
  }

  /// Enforces superuser or table-owner privilege on a maintenance target.
  async fn require_owner(&self, meta: &TableMeta, budget: TimeoutBudget) -> PgResult<()> {
    super::acl_check::require_owner_or_inherited(
      &self.engine,
      &self.identity.auth,
      meta.owner,
      "table",
      meta.name.as_str(),
      budget,
    )
    .await
  }

  /// Finds the owning table metadata for an index path in the table descriptor.
  fn find_index_owner_table(&self, dir: &OrgCatalog, part_li: &[String]) -> Option<TableMeta> {
    let index_name = part_li.last().map(String::as_str)?;
    if index_name.is_empty() {
      return None;
    }
    let schema_filter = if part_li.len() >= 2 {
      let schema_name = part_li.get(part_li.len() - 2)?;
      Some(
        dir
          .schema(
            OrgId::new(self.identity.auth.tenant_id.get()),
            DatabaseId::new(self.identity.auth.db_id.get()),
            schema_name,
          )?
          .schema_id,
      )
    } else {
      None
    };
    dir
      .table_li(
        OrgId::new(self.identity.auth.tenant_id.get()),
        DatabaseId::new(self.identity.auth.db_id.get()),
      )
      .find(|(_, embed)| {
        schema_filter.is_none_or(|sid| embed.meta.schema_id == sid)
          && embed
            .meta
            .index_li
            .iter()
            .any(|index| index.name.as_str() == index_name)
      })
      .map(|(_, embed)| embed.meta.clone())
  }
}

/// Collects the identifiers of one flat node list.
fn ident_name_li(arena: &AstArena<'_>, node_li: NodeList) -> Vec<String> {
  arena
    .list_slice(node_li)
    .iter()
    .filter_map(|&id| match arena.node(id) {
      Node::Ident(ident) => Some(ident.name.as_str().to_owned()),
      _ => None,
    })
    .collect()
}

/// Collects dotted name parts from one `COMMENT ON` object node list.
///
/// Routine signatures, type nodes and literal expressions carry their target
/// under nested nodes; flattening only the identifier parts keeps validation
/// for table-like targets while leaving signature kinds non-empty.
fn comment_object_part_li(arena: &AstArena<'_>, node_li: NodeList) -> Vec<String> {
  let mut out = Vec::new();
  for &id in arena.list_slice(node_li) {
    collect_comment_object_part(arena, id, &mut out);
  }
  out
}

/// Appends one `COMMENT ON` object node's identifier parts.
fn collect_comment_object_part(arena: &AstArena<'_>, id: NodeId, out: &mut Vec<String>) {
  match arena.node(id) {
    Node::Ident(ident) => out.push(ident.name.as_str().to_owned()),
    Node::Name { part_li, .. } | Node::RoutineName { part_li, .. } => {
      for &part_id in arena.list_slice(*part_li) {
        collect_comment_object_part(arena, part_id, out);
      }
    }
    Node::Type(ty) => {
      for &part_id in arena.list_slice(ty.name) {
        collect_comment_object_part(arena, part_id, out);
      }
    }
    _ => {}
  }
}

/// Whether a `VACUUM` option list requests statistics collection.
fn has_analyze_option(arena: &AstArena<'_>, option_li: NodeList) -> bool {
  arena.list_slice(option_li).iter().any(|&id| {
    matches!(arena.node(id), Node::Option(opt)
      if opt.name.as_str().eq_ignore_ascii_case("analyze")
        || opt.name.as_str().eq_ignore_ascii_case("analyse"))
  })
}

/// Whether one relation path names a registered view.
fn view_exists<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
  auth: &SessionIdentity,
  part_li: &[String],
  search_li: &[String],
) -> bool {
  resolve_object_schema(engine, auth, part_li, search_li, |schema_id, name| {
    engine
      .catalog
      .dir
      .borrow()
      .view_in(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        schema_id,
        name,
      )
      .is_some()
  })
  .is_some()
}
