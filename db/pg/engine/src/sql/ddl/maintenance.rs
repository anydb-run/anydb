//! Heap-maintenance and catalog-utility statements the planner does not model.
//!
//! TiKV MVCC garbage collection and secondary-index maintenance run online, so
//! `VACUUM`, `REINDEX` and `CLUSTER` have no local heap to rewrite. These
//! commands still parse and validate their targets against the live catalog,
//! and `VACUUM ANALYZE` collects statistics through the regular analyze path.

use anydb_base::{DatabaseId, TenantId};
use anydb_kv::KvClient;
use anydb_parser::VacuumStmt;
use anydb_pg_err::SQLSTATE_UNDEFINED_DATABASE;
use hio_sync::AbortToken;

use super::prelude::*;
use crate::{
  engine::TenantCatalog,
  sql::{
    EmbedSqlSession,
    exec_bridge::{AnalyzeTarget, execute_analyze},
    maintenance::{analyze_ident_part_li, analyze_relation, analyze_target},
    text::command_starts,
  },
};

impl<B: KvClient> EmbedSqlSession<B> {
  /// Accepts maintenance and catalog-utility statements the planner does not
  /// model.
  ///
  /// TiKV MVCC garbage collection and secondary-index maintenance run online,
  /// so there is no heap to rewrite and no index to rebuild. Each command
  /// still parses and validates its target against the live catalog before it
  /// is acknowledged, instead of returning a tag blindly.
  pub(crate) async fn exec_maintenance(
    &mut self,
    text: &str,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<Option<&'static str>> {
    if command_starts(text, "VACUUM") {
      self.exec_vacuum(text, budget, abort).await?;
      return Ok(Some("VACUUM"));
    }
    if command_starts(text, "REINDEX") {
      self.check_reindex(text)?;
      return Ok(Some("REINDEX"));
    }
    if command_starts(text, "CLUSTER") {
      self.check_cluster(text)?;
      return Ok(Some("CLUSTER"));
    }
    if command_starts(text, "COMMENT") {
      self.check_comment(text)?;
      return Ok(Some("COMMENT"));
    }
    Ok(None)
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
    let target_li = self.vacuum_target_li(&parsed.arena, vacuum, analyze)?;
    if !analyze || target_li.is_empty() {
      return Ok(());
    }
    // Statistics are maintenance data, so they commit through an auxiliary
    // transaction even inside an explicit transaction.
    let txn_rc = Rc::new(Mutex::new(
      self
        .engine
        .begin_aux_txn(budget)
        .await
        .map_err(store_diag)?,
    ));
    match execute_analyze(&self.engine, Rc::clone(&txn_rc), &target_li, budget, abort).await {
      Ok(()) => {
        let mut txn = txn_rc.lock().await;
        txn.commit().await.map_err(store_diag)?;
        Ok(())
      }
      Err(err) => {
        let mut txn = txn_rc.lock().await;
        let _ = txn.rollback().await;
        Err(err)
      }
    }
  }

  /// Resolves the relations named by one `VACUUM`.
  fn vacuum_target_li(
    &self,
    arena: &AstArena<'_>,
    vacuum: &VacuumStmt,
    analyze: bool,
  ) -> PgResult<Vec<AnalyzeTarget>> {
    let dir = self.engine.dir.borrow();
    let node_li = arena.list_slice(vacuum.table_li);
    if node_li.is_empty() {
      if !analyze {
        return Ok(Vec::new());
      }
      let mut out = Vec::new();
      for (_, embed) in dir.table_li(self.auth.tenant_id, self.auth.db_id) {
        if self.auth.is_superuser || embed.meta.owner == self.auth.role_id {
          out.push(analyze_target(embed.meta.clone(), &[])?);
        }
      }
      return Ok(out);
    }
    let mut out = Vec::with_capacity(node_li.len());
    for &id in node_li {
      let part_li = name_part_li(arena, id);
      let Some(embed) = analyze_relation(&dir, self.auth.tenant_id, self.auth.db_id, &part_li)
      else {
        return Err(pg_error(
          SQLSTATE_UNDEFINED_TABLE,
          format!("relation \"{}\" does not exist", part_li.join(".")),
        ));
      };
      if !self.auth.is_superuser && embed.meta.owner != self.auth.role_id {
        return Err(pg_error(
          SQLSTATE_INSUFFICIENT_PRIVILEGE,
          format!("must be owner of table {}", embed.meta.name.as_str()),
        ));
      }
      if analyze {
        out.push(analyze_target(embed.meta.clone(), &[])?);
      }
    }
    Ok(out)
  }

  /// Validates one `REINDEX` target.
  fn check_reindex(&self, text: &str) -> PgResult<()> {
    let rest = strip_paren_option(text.get("REINDEX".len()..).unwrap_or_default());
    let (kind_raw, tail) = split_word(rest);
    if kind_raw.is_empty() {
      return Err(pg_error(SQLSTATE_SYNTAX_ERROR, "REINDEX requires a target"));
    }
    let name = strip_word(tail, "CONCURRENTLY");
    match kind_raw.to_ascii_lowercase().as_str() {
      "database" => self.check_database_target(name)?,
      "schema" => self.check_schema_target(name, "REINDEX")?,
      "table" => self.check_table_target(name, "REINDEX")?,
      "index" => self.check_index_target(name)?,
      "system" => {}
      other => {
        return Err(pg_error(
          SQLSTATE_SYNTAX_ERROR,
          format!("unrecognized REINDEX target type \"{other}\""),
        ));
      }
    }
    Ok(())
  }

  /// Validates one `CLUSTER` target, if any.
  fn check_cluster(&self, text: &str) -> PgResult<()> {
    let rest = strip_paren_option(text.get("CLUSTER".len()..).unwrap_or_default());
    let rest = strip_word(rest, "VERBOSE");
    if rest.is_empty() {
      return Ok(());
    }
    let lower = rest.to_ascii_lowercase();
    let (table_raw, index_raw) = match lower.find(" using ") {
      Some(idx) => (rest[..idx].trim(), Some(rest[idx + 7..].trim())),
      None => (rest.trim(), None),
    };
    let part_li = analyze_ident_part_li(table_raw)
      .ok_or_else(|| pg_error(SQLSTATE_SYNTAX_ERROR, "CLUSTER table name is empty"))?;
    let dir = self.engine.dir.borrow();
    let Some(embed) = analyze_relation(&dir, self.auth.tenant_id, self.auth.db_id, &part_li) else {
      return Err(pg_error(
        SQLSTATE_UNDEFINED_TABLE,
        format!("relation \"{table_raw}\" does not exist"),
      ));
    };
    self.require_owner(&embed.meta)?;
    if let Some(raw) = index_raw {
      let index_part_li = analyze_ident_part_li(raw)
        .ok_or_else(|| pg_error(SQLSTATE_SYNTAX_ERROR, "CLUSTER index name is empty"))?;
      let index_name = index_part_li.last().map(String::as_str).unwrap_or_default();
      let tid = embed.meta.table_id.get();
      let in_meta = embed
        .meta
        .index_li
        .iter()
        .any(|index| index.name.as_str().eq_ignore_ascii_case(index_name));
      let in_gin = self
        .engine
        .tier2
        .gin_snapshot_li_for_table(tid)
        .iter()
        .any(|index| index.index_name.eq_ignore_ascii_case(index_name));
      let in_hnsw = self
        .engine
        .tier2
        .hnsw_snapshot_li_for_table(tid)
        .iter()
        .any(|index| index.index_name.eq_ignore_ascii_case(index_name));
      if !in_meta && !in_gin && !in_hnsw {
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
    let mut kind = ident_name_li(arena, comment.kind)
      .into_iter()
      .next()
      .map(|word| word.to_ascii_lowercase())
      .unwrap_or_default();
    let mut object_part_li = ident_name_li(arena, comment.object);
    if kind == "materialized"
      && object_part_li
        .first()
        .is_some_and(|part| part.eq_ignore_ascii_case("view"))
    {
      kind = String::from("materialized view");
      object_part_li.remove(0);
    }
    if object_part_li.is_empty() {
      return Err(pg_error(SQLSTATE_SYNTAX_ERROR, "COMMENT target is empty"));
    }
    let search_li = effective_search_path(Some(&self.guc));
    let dir = self.engine.dir.borrow();
    match kind.as_str() {
      "table" | "foreign table" => {
        if analyze_relation(&dir, self.auth.tenant_id, self.auth.db_id, &object_part_li).is_none() {
          return Err(pg_error(
            SQLSTATE_UNDEFINED_TABLE,
            format!("relation \"{}\" does not exist", object_part_li.join(".")),
          ));
        }
      }
      "view" | "materialized view" => {
        if !view_exists(
          &dir,
          self.auth.tenant_id,
          self.auth.db_id,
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
          .schema(self.auth.tenant_id, self.auth.db_id, schema)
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
          .database_name(self.auth.tenant_id, self.auth.db_id)
          .is_some_and(|db_name| db_name.eq_ignore_ascii_case(name))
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
        let Some(embed) =
          analyze_relation(&dir, self.auth.tenant_id, self.auth.db_id, table_part_li)
        else {
          return Err(pg_error(
            SQLSTATE_UNDEFINED_TABLE,
            format!("relation \"{}\" does not exist", table_part_li.join(".")),
          ));
        };
        if !embed
          .meta
          .column_li
          .iter()
          .any(|col| !col.dropped && col.name.as_str().eq_ignore_ascii_case(column))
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
  fn check_database_target(&self, name: &str) -> PgResult<()> {
    let dir = self.engine.dir.borrow();
    if !name.is_empty()
      && !dir
        .database_name(self.auth.tenant_id, self.auth.db_id)
        .is_some_and(|db_name| db_name.eq_ignore_ascii_case(name))
    {
      return Err(pg_error(
        SQLSTATE_UNDEFINED_DATABASE,
        format!("database \"{name}\" does not exist"),
      ));
    }
    Ok(())
  }

  /// Validates a `REINDEX SCHEMA` target.
  fn check_schema_target(&self, name: &str, command: &str) -> PgResult<()> {
    let part_li = analyze_ident_part_li(name).ok_or_else(|| {
      pg_error(
        SQLSTATE_SYNTAX_ERROR,
        format!("{command} schema name is empty"),
      )
    })?;
    let schema = part_li.last().map(String::as_str).unwrap_or_default();
    let dir = self.engine.dir.borrow();
    if dir
      .schema(self.auth.tenant_id, self.auth.db_id, schema)
      .is_none()
    {
      return Err(pg_error(
        "3F000",
        format!("schema \"{schema}\" does not exist"),
      ));
    }
    Ok(())
  }

  /// Validates a `REINDEX TABLE` target.
  fn check_table_target(&self, name: &str, command: &str) -> PgResult<()> {
    let part_li = analyze_ident_part_li(name).ok_or_else(|| {
      pg_error(
        SQLSTATE_SYNTAX_ERROR,
        format!("{command} table name is empty"),
      )
    })?;
    let dir = self.engine.dir.borrow();
    let Some(embed) = analyze_relation(&dir, self.auth.tenant_id, self.auth.db_id, &part_li) else {
      return Err(pg_error(
        SQLSTATE_UNDEFINED_TABLE,
        format!("relation \"{name}\" does not exist"),
      ));
    };
    self.require_owner(&embed.meta)
  }

  /// Validates a `REINDEX INDEX` target.
  fn check_index_target(&self, name: &str) -> PgResult<()> {
    let part_li = analyze_ident_part_li(name)
      .ok_or_else(|| pg_error(SQLSTATE_SYNTAX_ERROR, "REINDEX index name is empty"))?;
    let index_name = part_li.last().map(String::as_str).unwrap_or_default();
    let dir = self.engine.dir.borrow();
    let Some(owner_meta) = self.find_index_owner_table(&dir, &part_li) else {
      return Err(pg_error(
        SQLSTATE_UNDEFINED_OBJECT,
        format!("index \"{index_name}\" does not exist"),
      ));
    };
    self.require_owner(&owner_meta)
  }

  /// Enforces superuser or table-owner privilege on a maintenance target.
  fn require_owner(&self, meta: &TableMeta) -> PgResult<()> {
    if !self.auth.is_superuser && meta.owner != self.auth.role_id {
      return Err(pg_error(
        SQLSTATE_INSUFFICIENT_PRIVILEGE,
        format!("must be owner of table {}", meta.name.as_str()),
      ));
    }
    Ok(())
  }

  /// Finds the owning table metadata for an index path across B-tree, GIN, and HNSW registries.
  fn find_index_owner_table(&self, dir: &TenantCatalog, part_li: &[String]) -> Option<TableMeta> {
    let index_name = part_li.last().map(String::as_str)?;
    if index_name.is_empty() {
      return None;
    }
    let schema_filter = if part_li.len() >= 2 {
      let schema_name = part_li.get(part_li.len() - 2)?;
      Some(
        dir
          .schema(self.auth.tenant_id, self.auth.db_id, schema_name)?
          .schema_id,
      )
    } else {
      None
    };
    if let Some((_, embed)) =
      dir
        .table_li(self.auth.tenant_id, self.auth.db_id)
        .find(|(_, embed)| {
          schema_filter.is_none_or(|sid| embed.meta.schema_id == sid)
            && embed
              .meta
              .index_li
              .iter()
              .any(|index| index.name.as_str().eq_ignore_ascii_case(index_name))
        })
    {
      return Some(embed.meta.clone());
    }
    let matches_scope = |tid: u64| {
      dir
        .table_by_id(self.auth.tenant_id, self.auth.db_id, TableId::new(tid))
        .is_some_and(|embed| schema_filter.is_none_or(|sid| embed.meta.schema_id == sid))
    };
    let ext_tid = self
      .engine
      .tier2
      .gin_table_of_name(index_name, matches_scope)
      .or_else(|| {
        self
          .engine
          .tier2
          .hnsw_table_of_name(index_name, matches_scope)
      })?;
    dir
      .table_by_id(self.auth.tenant_id, self.auth.db_id, TableId::new(ext_tid))
      .map(|embed| embed.meta.clone())
  }
}

/// Splits one parsed name node into its identifier parts.
fn name_part_li(arena: &AstArena<'_>, id: NodeId) -> Vec<String> {
  match arena.node(id) {
    Node::Ident(ident) => vec![ident.name.as_str().to_owned()],
    Node::Name { part_li, .. } => ident_name_li(arena, *part_li),
    _ => Vec::new(),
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

/// Whether a `VACUUM` option list requests statistics collection.
fn has_analyze_option(arena: &AstArena<'_>, option_li: NodeList) -> bool {
  arena.list_slice(option_li).iter().any(|&id| {
    matches!(arena.node(id), Node::Option(opt)
      if opt.name.as_str().eq_ignore_ascii_case("analyze")
        || opt.name.as_str().eq_ignore_ascii_case("analyse"))
  })
}

/// Drops a leading parenthesized option list from a command tail.
fn strip_paren_option(text: &str) -> &str {
  let text = text.trim_start();
  let Some(rest) = text.strip_prefix('(') else {
    return text;
  };
  rest
    .find(')')
    .map_or(text, |idx| rest[idx + 1..].trim_start())
}

/// Drops a leading keyword from a command tail.
fn strip_word<'a>(text: &'a str, kw: &str) -> &'a str {
  let text = text.trim_start();
  text
    .get(..kw.len())
    .filter(|head| head.eq_ignore_ascii_case(kw))
    .map_or(text, |_| text[kw.len()..].trim_start())
}

/// Splits the first whitespace-delimited word from the remaining tail.
fn split_word(text: &str) -> (&str, &str) {
  let text = text.trim_start();
  let end = text
    .as_bytes()
    .iter()
    .position(u8::is_ascii_whitespace)
    .unwrap_or(text.len());
  (&text[..end], text[end..].trim_start())
}

/// Whether one relation path names a registered view.
fn view_exists(
  dir: &TenantCatalog,
  tenant_id: TenantId,
  db_id: DatabaseId,
  part_li: &[String],
  search_li: &[String],
) -> bool {
  let Some(name) = part_li.last() else {
    return false;
  };
  if part_li.len() < 2 {
    return search_li.iter().any(|schema_name| {
      dir
        .schema(tenant_id, db_id, schema_name)
        .is_some_and(|schema| {
          dir
            .view_in(tenant_id, db_id, schema.schema_id, name)
            .is_some()
        })
    });
  }
  let Some(schema_name) = part_li.get(part_li.len() - 2) else {
    return false;
  };
  let Some(schema) = dir.schema(tenant_id, db_id, schema_name) else {
    return false;
  };
  dir
    .view_in(tenant_id, db_id, schema.schema_id, name)
    .is_some()
}
