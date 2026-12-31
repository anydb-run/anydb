//! ALTER rename, schema move and sequence option DDL.

use core::num::NonZeroU32;

use anydb_base::DatabaseId;
use anydb_pg_parser::{Lexer, Tag, Token, TokenKind, word};
use anydb_spi_kv::KvStore;

use super::{
  CatalogEffect,
  acl_object::effective_obj_owner,
  acl_owner_to::{AlterObjOwnerTarget, exec_alter_obj_owner, require_object_owner},
  context::{DdlCtx, node_list_part_li, resolve_object_schema},
  database_role::require_table_owner,
  index_expr::remap_expr_raw,
  parse_util::node_list_name,
  prelude::*,
};
use crate::engine::{ObjAclKind, OrgId};

/// Lexes up to the five tokens of one RENAME clause, skipping SQL comments.
fn lex_rename_tok_li(text: &str) -> Option<Vec<Token<'_>>> {
  let mut lexer = Lexer::new(text);
  let mut tok_li = Vec::new();
  loop {
    let tok = lexer.next_token().ok()?;
    if matches!(tok.tag(), Tag::Eof | Tag::Semicolon) {
      break;
    }
    if tok_li.len() == 5 {
      return None;
    }
    tok_li.push(tok);
  }
  Some(tok_li)
}

/// Whether `tok` is the unquoted word `want`.
pub(super) fn is_unquoted_word(tok: &Token<'_>, want: &str) -> bool {
  match &tok.kind {
    TokenKind::Keyword { text, .. } => *text == want,
    TokenKind::Ident {
      name,
      quoted: false,
    } => name.as_str() == want,
    _ => false,
  }
}

/// Whether `tok` is one of the unquoted structural words in `word_li`.
fn is_unquoted_any(tok: &Token<'_>, word_li: &[&str]) -> bool {
  word_li.iter().any(|want| is_unquoted_word(tok, want))
}

/// Extracts the normalized identifier name from an identifier token.
fn ident_name<'a>(tok: &'a Token<'_>) -> Option<&'a str> {
  match &tok.kind {
    TokenKind::Ident { name, .. } => Some(name.as_str()),
    TokenKind::Keyword { text, .. } => Some(*text),
    _ => None,
  }
}

/// Extracts `(old, new)` from `RENAME [COLUMN] old TO new`.
pub(super) fn rename_column_target(text: &str) -> Option<(String, String)> {
  let tok_li = lex_rename_tok_li(text)?;
  let [first, ..] = tok_li.as_slice() else {
    return None;
  };
  if !is_unquoted_word(first, word::RENAME) {
    return None;
  }
  let (old_tok, new_tok) = match tok_li.as_slice() {
    [_, column, old, to, new]
      if is_unquoted_word(column, word::COLUMN) && is_unquoted_word(to, word::TO) =>
    {
      (old, new)
    }
    [_, old, to, new]
      if !is_unquoted_any(old, &[word::TO, word::COLUMN, word::CONSTRAINT])
        && is_unquoted_word(to, word::TO) =>
    {
      (old, new)
    }
    _ => return None,
  };
  let old_name = ident_name(old_tok)?;
  let new_name = ident_name(new_tok)?;
  (!old_name.is_empty() && !new_name.is_empty()).then(|| (old_name.to_owned(), new_name.to_owned()))
}

/// Extracts `(old, new)` from `RENAME CONSTRAINT old TO new`.
pub(super) fn rename_constraint_target(text: &str) -> Option<(String, String)> {
  let tok_li = lex_rename_tok_li(text)?;
  let [first, constraint, old, to, new] = tok_li.as_slice() else {
    return None;
  };
  if !is_unquoted_word(first, word::RENAME)
    || !is_unquoted_word(constraint, word::CONSTRAINT)
    || !is_unquoted_word(to, word::TO)
  {
    return None;
  }
  let old_name = ident_name(old)?;
  let new_name = ident_name(new)?;
  (!old_name.is_empty() && !new_name.is_empty()).then(|| (old_name.to_owned(), new_name.to_owned()))
}

/// Extracts the destination name of `RENAME TO`, ignoring `RENAME COLUMN`.
pub(super) fn rename_to_target(text: &str) -> Option<String> {
  let tok_li = lex_rename_tok_li(text)?;
  let [first, to, name_tok] = tok_li.as_slice() else {
    return None;
  };
  if !is_unquoted_word(first, word::RENAME) || !is_unquoted_word(to, word::TO) {
    return None;
  }
  let name = ident_name(name_tok)?;
  (!name.is_empty()).then(|| name.to_owned())
}

/// Whether `text` starts with a `RENAME COLUMN` clause rather than `RENAME TO`.
fn is_rename_column_clause(text: &str) -> bool {
  rename_column_target(text).is_some()
    || lex_rename_tok_li(text).is_some_and(|tok_li| {
      matches!(tok_li.as_slice(), [first, column, ..]
        if is_unquoted_word(first, word::RENAME) && is_unquoted_word(column, word::COLUMN))
    })
}

/// Whether `new_c` collides with a relation or primary-key name in `schema_id`.
fn constraint_rel_taken<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  ctx: &DdlCtx<'_, '_, B, P>,
  schema_id: SchemaId,
  embed: &EmbedTable,
  backing_idx: Option<usize>,
  new_c: &str,
) -> bool {
  let auth = ctx.auth;
  let engine = ctx.engine;
  let org = OrgId::new(auth.tenant_id.get());
  let db = DatabaseId::new(auth.db_id.get());
  let dir = engine.catalog.dir.borrow();
  embed
    .meta
    .index_li
    .iter()
    .enumerate()
    .any(|(pos, idx)| Some(pos) != backing_idx && idx.name.as_str() == new_c)
    || dir.table_in(org, db, schema_id, new_c).is_some()
    || dir.view_in(org, db, schema_id, new_c).is_some()
    || dir.sequence_in(org, db, schema_id, new_c).is_some()
    || dir.table_li(org, db).any(|(_, tbl)| {
      let meta = &tbl.meta;
      meta.schema_id == schema_id
        && meta.table_id != embed.meta.table_id
        && (meta.index_li.iter().any(|i| i.name.as_str() == new_c)
          || meta
            .constraint_li
            .iter()
            .any(|c| c.kind == ConstraintKind::PrimaryKey && c.name.as_str() == new_c))
    })
}

/// Applies one exact-name constraint rename; returns `true` for a self rename.
pub(super) fn rename_constraint_in<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  ctx: &DdlCtx<'_, '_, B, P>,
  schema_id: SchemaId,
  table_name: &str,
  embed: &mut EmbedTable,
  old_c: &str,
  new_c: &str,
) -> PgResult<bool> {
  let con_li = &embed.meta.constraint_li;
  let Some(con_idx) = con_li.iter().position(|c| c.name.as_str() == old_c) else {
    return Err(pg_error(
      SQLSTATE_UNDEFINED_OBJECT,
      format!("constraint \"{old_c}\" of relation \"{table_name}\" does not exist"),
    ));
  };
  if old_c == new_c {
    return Ok(true);
  }
  if con_li.iter().any(|c| c.name.as_str() == new_c) {
    return Err(pg_error(
      SQLSTATE_DUPLICATE_OBJECT,
      format!("constraint \"{new_c}\" for relation \"{table_name}\" already exists"),
    ));
  }
  let con_kind = con_li[con_idx].kind;
  let indexed = con_kind == ConstraintKind::Unique || con_kind == ConstraintKind::PrimaryKey;
  let backing_idx = if indexed {
    embed
      .meta
      .index_li
      .iter()
      .position(|idx| idx.unique && idx.name.as_str() == old_c)
  } else {
    None
  };
  if indexed && constraint_rel_taken(ctx, schema_id, embed, backing_idx, new_c) {
    return Err(pg_error(
      "42P07",
      format!("relation \"{new_c}\" already exists"),
    ));
  }
  embed.meta.constraint_li[con_idx].name = LocalHipStr::from(new_c);
  if let Some(idx_pos) = backing_idx {
    embed.meta.index_li[idx_pos].name = LocalHipStr::from(new_c);
  }
  if con_kind == ConstraintKind::ForeignKey {
    for fk in &mut embed.meta.foreign_key_li {
      if fk.name.as_str() == old_c {
        fk.name = LocalHipStr::from(new_c);
      }
    }
    for fk in &mut embed.fk_li {
      if fk.name.as_str() == old_c {
        fk.name = LocalHipStr::from(new_c);
      }
    }
  }
  Ok(false)
}

/// Applies the modelled `ALTER VIEW` / `ALTER MATERIALIZED VIEW` actions.
pub(super) async fn exec_alter_view<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  ctx: &DdlCtx<'_, '_, B, P>,
  tbl: &AlterTable,
  if_exists: bool,
) -> PgResult<()> {
  let DdlCtx {
    engine,
    auth,
    arena,
    sql,
    search_li,
    budget,
    temp_owner: _,
  } = *ctx;
  let org = OrgId::new(auth.tenant_id.get());
  let db = DatabaseId::new(auth.db_id.get());
  let part_li = node_list_part_li(arena, tbl.name);
  let Some((schema_id, view_name)) =
    resolve_object_schema(engine, auth, &part_li, search_li, |schema_id, name| {
      engine
        .catalog
        .dir
        .borrow()
        .view_in(org, db, schema_id, name)
        .is_some()
    })
  else {
    if if_exists {
      return Ok(());
    }
    return Err(Box::new(PgDiag::new(
      SQLSTATE_UNDEFINED_TABLE,
      format!(
        "view \"{}\" does not exist",
        part_li.last().cloned().unwrap_or_default()
      ),
    )));
  };
  for &action_id in arena.list_slice(tbl.action_li) {
    let Node::AlterAction(action) = arena.node(action_id) else {
      continue;
    };
    if action.kind == AlterActionKind::Owner {
      let AlterActionDetail::Owner(role_li) = &action.detail else {
        continue;
      };
      let owner_name = node_list_name(arena, *role_li)?;
      let view_meta = engine
        .catalog
        .dir
        .borrow()
        .view_in(org, db, schema_id, &view_name)
        .map(|v| (v.meta.view_id, v.backing_table));
      let Some((view_id, backing)) = view_meta else {
        return Ok(());
      };
      exec_alter_obj_owner(
        engine,
        auth,
        AlterObjOwnerTarget {
          kind: ObjAclKind::View,
          obj_id: u64::from(view_id),
          schema_id,
          name: &view_name,
          backing_table: backing,
        },
        &owner_name,
        budget,
      )
      .await?;
      return Ok(());
    }
    if action.kind != AlterActionKind::Rename {
      continue;
    }
    let text = action.span.slice(sql);
    if is_rename_column_clause(text) {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "ALTER VIEW RENAME COLUMN",
      ));
    }
    let Some(new_name) = rename_to_target(text) else {
      continue;
    };
    if new_name == view_name {
      return Ok(());
    }
    let mut entry = {
      let dir = engine.catalog.dir.borrow();
      if dir.view_in(org, db, schema_id, &new_name).is_some()
        || dir.table_in(org, db, schema_id, &new_name).is_some()
      {
        return Err(pg_error(
          SQLSTATE_DUPLICATE_TABLE,
          format!("relation \"{new_name}\" already exists"),
        ));
      }
      dir
        .view_in(org, db, schema_id, &view_name)
        .cloned()
        .ok_or_else(|| {
          PgDiag::new(
            SQLSTATE_UNDEFINED_TABLE,
            format!("view \"{view_name}\" does not exist"),
          )
        })?
    };
    // Renaming a view requires its view owner (or schema owner when unset);
    // a materialized view also requires the owner of the backing table.
    let view_owner = effective_obj_owner(
      engine,
      org,
      db,
      ObjAclKind::View,
      u64::from(entry.meta.view_id),
      schema_id,
    )
    .ok_or_else(|| {
      PgDiag::new(
        "3F000",
        format!("schema of object \"{view_name}\" does not exist"),
      )
    })?;
    require_object_owner(auth, view_owner, &view_name)?;
    if let Some(backing_id) = entry.backing_table {
      let backing = engine
        .catalog
        .dir
        .borrow()
        .table_by_id(org, db, backing_id)
        .map(|table| (table.meta.owner, table.meta.name.to_string()));
      if let Some((owner, backing_name)) = backing {
        require_table_owner(auth, owner, &backing_name, "alter materialized view")?;
      }
    }
    entry.meta.name = LocalHipStr::from(new_name.as_str());
    catalog_store::delete_view_row(
      &engine.catalog.kv,
      org,
      db,
      schema_id,
      entry.meta.view_id,
      budget,
    )
    .await
    .map_err(store_diag)?;
    catalog_store::persist_view_row(&engine.catalog.kv, org, db, &entry, budget)
      .await
      .map_err(store_diag)?;
    let mut dir = engine.catalog.dir.borrow_mut();
    dir.drop_view_in(org, db, schema_id, &view_name);
    dir.insert_view(org, db, entry);
    return Ok(());
  }
  if arena.list_slice(tbl.action_li).is_empty() {
    return Ok(());
  }
  Err(pg_error(
    SQLSTATE_FEATURE_NOT_SUPPORTED,
    "ALTER VIEW action",
  ))
}

/// Renames one table while keeping its identifier, indexes and constraints.
pub(super) async fn alter_table_rename<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  engine: &EngineCtx<B, P>,
  auth: &SessionIdentity,
  schema_id: SchemaId,
  table_name: &str,
  new_name: &str,
  budget: TimeoutBudget,
) -> PgResult<CatalogEffect> {
  if new_name == table_name {
    return Ok(CatalogEffect::Unchanged);
  }
  let embed = {
    let dir = engine.catalog.dir.borrow();
    if dir
      .table_in(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        schema_id,
        new_name,
      )
      .is_some()
    {
      return Err(pg_error(
        SQLSTATE_DUPLICATE_TABLE,
        format!("relation \"{new_name}\" already exists"),
      ));
    }
    dir
      .table_in(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        schema_id,
        table_name,
      )
      .cloned()
      .ok_or_else(|| {
        PgDiag::new(
          SQLSTATE_UNDEFINED_TABLE,
          format!("relation \"{table_name}\" does not exist"),
        )
      })?
  };
  require_table_owner(auth, embed.meta.owner, table_name, "alter table")?;
  let mut meta = embed.meta.clone();
  meta.name = LocalHipStr::from(new_name);
  meta.table_version = meta.table_version.saturating_add(1);
  // Stage the parent partition snapshot with the renamed child before any
  // in-memory mutation.
  let parent_update = engine
    .tier2
    .parent_of_child(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      meta.table_id,
    )
    .and_then(|parent_id| {
      let parent = engine
        .catalog
        .dir
        .borrow()
        .table_by_id(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          parent_id,
        )
        .map(|entry| (entry.meta.schema_id, entry.meta.name.to_string()))?;
      let (parent_schema, parent_name) = parent;
      let mut snapshot = engine.tier2.part_snapshot_for_table(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        parent_id.get(),
      )?;
      for (child_name, child_meta, _) in &mut snapshot.child_li {
        if child_meta.table_id == meta.table_id.get() {
          *child_name = new_name.to_owned();
          child_meta.name = LocalHipStr::from(new_name);
        }
      }
      Some((parent_schema, parent_name, snapshot))
    });
  let mut self_part = engine.tier2.part_snapshot_for_table(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    meta.table_id.get(),
  );
  if let Some(snapshot) = self_part.as_mut() {
    snapshot.parent = new_name.to_owned();
  }
  engine
    .persist_table_meta_with_part(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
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
          org_id: OrgId::new(auth.tenant_id.get()),
          db_id: DatabaseId::new(auth.db_id.get()),
          schema_id: *parent_schema,
          name: parent_name,
        },
        Some(snapshot),
        budget,
      )
      .await
      .map_err(store_diag)?;
  }
  engine.tier2.rename_partition_table(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    meta.table_id,
    new_name,
  );
  {
    let mut dir = engine.catalog.dir.borrow_mut();
    dir
      .rename_table(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        schema_id,
        table_name,
        new_name,
      )
      .ok_or_else(|| {
        PgDiag::new(
          SQLSTATE_UNDEFINED_TABLE,
          format!("relation \"{table_name}\" does not exist"),
        )
      })?;
    if let Some(slot) = dir.table_mut_in(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      schema_id,
      new_name,
    ) {
      slot.meta = meta;
    }
  }
  Ok(CatalogEffect::Shared)
}

#[inline(never)]
pub(super) async fn alter_table_set_schema<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  engine: &EngineCtx<B, P>,
  auth: &SessionIdentity,
  src_schema: SchemaId,
  table_name: &str,
  dst_schema_name: &str,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let (dst_schema, dst_owner, src_owner) = {
    let dir = engine.catalog.dir.borrow();
    let (dst_schema, dst_owner) = dir
      .schema(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        dst_schema_name,
      )
      .map(|schema| (schema.schema_id, schema.owner_role_id))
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
      .table_in(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        dst_schema,
        table_name,
      )
      .is_some()
    {
      return Err(pg_error(
        "42P07",
        format!("relation \"{table_name}\" already exists in schema \"{dst_schema_name}\""),
      ));
    }
    let src_owner = dir
      .table_in(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        src_schema,
        table_name,
      )
      .map(|table| table.meta.owner)
      .ok_or_else(|| {
        PgDiag::new(
          SQLSTATE_UNDEFINED_TABLE,
          format!("relation \"{table_name}\" does not exist"),
        )
      })?;
    (dst_schema, dst_owner, src_owner)
  };
  require_table_owner(auth, src_owner, table_name, "alter table")?;
  require_object_owner(
    auth,
    dst_owner,
    format!("schema {dst_schema_name}").as_str(),
  )?;
  engine
    .move_table_persisted(
      TableRef {
        org_id: OrgId::new(auth.tenant_id.get()),
        db_id: DatabaseId::new(auth.db_id.get()),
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

/// Allocates a monotonic `IndexId` and fresh `pg_oid` strictly above existing
/// index IDs on `child_meta` so `TableMeta::index_li` remains binary-search sorted.
pub(super) async fn alloc_child_index_id<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  engine: &EngineCtx<B, P>,
  auth: &SessionIdentity,
  child_meta: &TableMeta,
  min_after_id: u64,
  budget: TimeoutBudget,
) -> PgResult<(IndexId, u32)> {
  let max_existing = child_meta
    .index_li
    .iter()
    .map(|idx| idx.index_id.get())
    .max()
    .unwrap_or(0)
    .max(min_after_id);
  let mut pg_oid = engine
    .alloc_oid(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      budget,
    )
    .await
    .map_err(store_diag)?;
  if u64::from(pg_oid) <= max_existing {
    for _ in 0..8 {
      let next = engine
        .alloc_oid(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          budget,
        )
        .await
        .map_err(store_diag)?;
      pg_oid = next;
      if u64::from(pg_oid) > max_existing {
        break;
      }
    }
  }
  let idx_id = IndexId::new(u64::from(pg_oid).max(max_existing.saturating_add(1)));
  Ok((idx_id, pg_oid))
}

pub(super) fn remap_index_for_child(
  parent: &TableMeta,
  child: &TableMeta,
  index: &IndexMeta,
  id_override: Option<(IndexId, u32)>,
) -> PgResult<IndexMeta> {
  let mut out = index.clone();
  if let Some((index_id, pg_oid)) = id_override {
    out.index_id = index_id;
    out.pg_oid = pg_oid;
  }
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
  // Binary expression payloads address columns by parent slot, so a child
  // descriptor needs the slots rewritten to its own column layout.
  if let Some(raw) = &index.expr_raw {
    out.expr_raw = Some(remap_expr_raw(parent, child, raw)?);
  }
  if let Some(raw) = &index.pred_raw {
    out.pred_raw = Some(remap_expr_raw(parent, child, raw)?);
  }
  // A child copy never owns the Tier-2 registry entry; the parent descriptor
  // is the single registrable definition.
  out.kind = match &index.kind {
    IndexKind::Gin { raw } => {
      catalog_store::decode_gin_kind_raw(raw)
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
      IndexKind::Gin {
        raw: catalog_store::encode_gin_kind_raw(catalog_store::GinKindDecoded::NonRegistrable),
      }
    }
    IndexKind::Hnsw { raw } => {
      let config = match catalog_store::decode_hnsw_kind_raw(raw)
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?
      {
        catalog_store::HnswKindDecoded::Registered(config)
        | catalog_store::HnswKindDecoded::NonRegistrable(config) => config,
      };
      IndexKind::Hnsw {
        raw: catalog_store::encode_hnsw_kind_raw(catalog_store::HnswKindDecoded::NonRegistrable(
          config,
        )),
      }
    }
    IndexKind::BTree => IndexKind::BTree,
  };
  Ok(out)
}

/// Copies a parent constraint onto a partition child under a fresh OID.
pub(super) fn remap_constraint_for_child(
  parent: &TableMeta,
  child: &TableMeta,
  constraint: &ConstraintMeta,
  pg_oid: NonZeroU32,
) -> ConstraintMeta {
  let mut out = constraint.clone();
  out.pg_oid = pg_oid;
  out.col_li = constraint
    .col_li
    .iter()
    .copied()
    .map(|pid| map_parent_col_id(parent, child, pid))
    .collect();
  out
}

pub(super) fn map_parent_col_id(parent: &TableMeta, child: &TableMeta, pid: ColId) -> ColId {
  parent
    .column(pid)
    .and_then(|pcol| {
      child
        .column_li
        .iter()
        .find(|ccol| !ccol.dropped && ccol.name.as_str() == pcol.name.as_str())
        .map(|ccol| ccol.col_id)
    })
    .unwrap_or(pid)
}
