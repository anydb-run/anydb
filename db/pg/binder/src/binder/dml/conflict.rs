//! `ON CONFLICT` target inference and action binding.

use core::{mem::size_of, str::from_utf8};
use std::{cell::RefCell, rc::Rc};

use anydb_base::{ColId, DatabaseId, IndexId, OrgId, TableId};
use anydb_catalog::{ConstraintKind, IndexMeta};
use anydb_index::{compile_expr, deparse_expr, is_binary_expr};
use anydb_pg_parser::{
  AstArena, ConflictAction as AstConflictAction, ConflictTarget, Expr, Node, OnConflict, SetExpr,
  Stmt, parse,
};
use anydb_plan::{
  CorruptIndexMetaError, Error, Result,
  catalog::{CatalogView, TableSnapshot},
  conflict_constraint,
  ir::{ConflictAction, OnConflictPlan},
  shared::deferred_auto_id_col_li,
};
use anydb_sql_ir::{NullOrder, PolicyCommand, SortDir};
use wsieve::WSieve;

use super::{
  ArbiterSpec, Binder, CanonicalIndexElem, ConflictOut, RelationBinding, Scope,
  canonical_expr_bytes, canonical_index_elem, canonical_index_expr, canonical_pred_conjunct_li,
  conflict_priv, decode_index_expr_raw_exact, elem_matches, expr_collation, index_elem_attr,
  name_text, plain_col_name, same_col_li,
};

impl<'c, C: CatalogView> Binder<'c, C> {
  pub(super) fn bind_on_conflict(
    &mut self,
    arena: &AstArena<'_>,
    on_conflict: Option<&OnConflict>,
    table: &TableSnapshot,
    alias: &str,
    insert_col_li: &[ColId],
  ) -> Result<ConflictOut> {
    let Some(on_conflict) = on_conflict else {
      return Ok((None, Vec::new()));
    };
    let action_name = match &on_conflict.action {
      AstConflictAction::Update { .. } => "UPDATE",
      AstConflictAction::Select { .. } => "SELECT",
      AstConflictAction::Nothing => "NOTHING",
    };
    let mut target_col_attr_li: Vec<(String, String, String)> = Vec::new();
    let mut target_expr_li = Vec::new();
    let mut constraint_col_li = None;
    let mut has_expr = false;
    match &on_conflict.target {
      ConflictTarget::Column(list) => {
        for &node_id in arena.list_slice(*list) {
          match arena.node(node_id) {
            Node::Expr(Expr::ColumnRef { field_li, .. }) => {
              let field_names = name_text(arena, *field_li);
              let name = field_names
                .last()
                .ok_or(Error::Internal("ON CONFLICT target column has no name"))?;
              target_col_attr_li.push((String::from(*name), String::new(), String::new()));
            }
            Node::Expr(
              collate_expr @ Expr::Collate {
                expr, collation, ..
              },
            ) => {
              let coll = name_text(arena, *collation)
                .last()
                .map_or_else(|| expr_collation(arena, *expr), |s| s.to_ascii_lowercase());
              if let Some(name) = plain_col_name(arena, *expr) {
                target_col_attr_li.push((String::from(name), coll, String::new()));
              } else {
                has_expr = true;
                target_expr_li.push(CanonicalIndexElem {
                  expr: canonical_expr_bytes(arena, collate_expr),
                  collation: coll,
                  opclass: String::new(),
                });
              }
            }
            Node::Expr(expr) => {
              has_expr = true;
              target_expr_li.push(CanonicalIndexElem {
                expr: canonical_expr_bytes(arena, expr),
                collation: String::new(),
                opclass: String::new(),
              });
            }
            Node::Ident(ident) => {
              target_col_attr_li.push((String::from(ident.as_str()), String::new(), String::new()));
            }
            Node::IndexElem(element) => {
              if element.dir != SortDir::Default {
                return Err(Error::OnConflictOrderNotAllowed);
              }
              if element.null_order != NullOrder::Default {
                return Err(Error::OnConflictNullsNotAllowed);
              }
              let (coll, opclass) = index_elem_attr(arena, element);
              if let Some(name) = plain_col_name(arena, element.expr) {
                target_col_attr_li.push((String::from(name), coll, opclass));
              } else {
                has_expr = true;
                target_expr_li.push(canonical_index_elem(arena, element));
              }
            }
            _ => {}
          }
        }
      }
      ConflictTarget::Constraint(list) => {
        let name = name_text(arena, *list)
          .last()
          .copied()
          .ok_or(Error::Internal("ON CONFLICT target constraint has no name"))?;
        let constraint = conflict_constraint(table, name)?;
        if constraint.kind == ConstraintKind::Exclusion
          && matches!(
            &on_conflict.action,
            AstConflictAction::Update { .. } | AstConflictAction::Select { .. }
          )
        {
          return Err(Error::OnConflictExclusion {
            action: action_name,
          });
        }
        if !matches!(
          constraint.kind,
          ConstraintKind::PrimaryKey | ConstraintKind::Unique | ConstraintKind::Exclusion
        ) {
          return Err(Error::OnConflictNoMatchingConstraint);
        }
        constraint_col_li = Some(constraint.col_li.clone());
      }
      ConflictTarget::None => {
        if matches!(
          &on_conflict.action,
          AstConflictAction::Update { .. } | AstConflictAction::Select { .. }
        ) {
          return Err(Error::OnConflictMissingArbiter {
            action: action_name,
          });
        }
      }
    }
    let mut resolved_attr_li = Vec::with_capacity(target_col_attr_li.len());
    let mut target_index_li = if let Some(col_li) = constraint_col_li {
      col_li
    } else {
      let mut col_li = Vec::with_capacity(target_col_attr_li.len());
      for (name, coll, opclass) in target_col_attr_li {
        let col = table
          .col_by_name(&name)
          .ok_or_else(|| Error::UndefinedColumn { name: name.into() })?;
        col_li.push(col.col_id);
        resolved_attr_li.push((col.col_id, coll, opclass));
      }
      col_li
    };
    let has_target = !matches!(on_conflict.target, ConflictTarget::None);
    let arbiter_pred_li = on_conflict
      .where_clause
      .map(|expr| canonical_pred_conjunct_li(arena, expr))
      .unwrap_or_default();
    let arbiter_index_li = if has_target {
      self.check_arbiter(
        table,
        &ArbiterSpec {
          target_col_li: &target_index_li,
          target_attr_li: &resolved_attr_li,
          target_expr_li: &target_expr_li,
          has_expr,
          arbiter_pred_li: &arbiter_pred_li,
          action: action_name,
        },
      )?
    } else {
      Vec::new()
    };
    for col_id in &target_index_li {
      if table.col_by_id(*col_id).is_none() {
        return Err(Error::Internal("arbiter column vanished"));
      }
    }
    // PostgreSQL's inference allows repeated arbiter columns; plan keys stay
    // deduplicated while the deparsed target keeps the user's spelling.
    target_index_li.sort_unstable();
    target_index_li.dedup();
    let target_start = self.plan.mark_col_ref();
    for col_id in &target_index_li {
      self.plan.push_col_ref(*col_id)?;
    }
    let target_li = self.plan.col_range_tail(target_start)?;
    let deferred_auto_id_li = deferred_auto_id_col_li(
      &table.auto_id_col_li,
      insert_col_li,
      &target_index_li,
      has_target,
    );
    let target_bound_li = Self::table_col_li(table);
    let col_len = u32::try_from(target_bound_li.len())
      .map_err(|_| Error::Internal("target column count overflow"))?;
    let mut excluded_li = target_bound_li.clone();
    for col in &mut excluded_li {
      col.slot = col.slot.saturating_add(col_len);
      // PostgreSQL resolves unqualified `ON CONFLICT` references against the
      // target row; `excluded` is only reachable through its qualifier.
      col.hidden = true;
    }
    let mut scope_col_li = target_bound_li;
    scope_col_li.extend(excluded_li);
    let relation_li = vec![
      Self::target_relation(table, alias),
      RelationBinding {
        alias: String::from("excluded"),
        table_name: Some(String::from("excluded")),
        col_start: col_len,
        col_len,
        table_id: None,
      },
    ];
    self.push_scope(Scope::new(scope_col_li, relation_li, self.query_level));
    let where_clause = match on_conflict.where_clause {
      Some(expr) => {
        let pred = self.bind_expr(arena, expr)?;
        Some(self.coerce_bool(pred)?)
      }
      None => None,
    };
    let action = match &on_conflict.action {
      AstConflictAction::Nothing => ConflictAction::Nothing,
      AstConflictAction::Update {
        set_li,
        where_clause,
      } => {
        let start = self.plan.mark_assignment();
        for &node_id in arena.list_slice(*set_li) {
          let Node::Assign(assign) = arena.node(node_id) else {
            continue;
          };
          self.bind_assignment(arena, assign, table)?;
        }
        let set_li = self.plan.assignment_range_tail(start)?;
        let where_clause = match where_clause {
          Some(expr) => {
            let pred = self.bind_expr(arena, *expr)?;
            Some(self.coerce_bool(pred)?)
          }
          None => None,
        };
        ConflictAction::Update {
          set_li,
          where_clause,
        }
      }
      AstConflictAction::Select {
        lock_mode,
        where_clause,
      } => {
        let where_clause = match where_clause {
          Some(expr) => {
            let pred = self.bind_expr(arena, *expr)?;
            Some(self.coerce_bool(pred)?)
          }
          None => None,
        };
        ConflictAction::Select {
          lock_mode: *lock_mode,
          where_clause,
        }
      }
    };
    let (using_filter, check) = match action {
      ConflictAction::Update { .. } => {
        let col_li = Self::table_col_li(table);
        let rls_select = self.rls_using_pred(table, &col_li, PolicyCommand::Select)?;
        let rls_update = self.rls_using_pred(table, &col_li, PolicyCommand::Update)?;
        let rls_check = self.rls_check_pred(table, &col_li, PolicyCommand::Update)?;
        (
          self.combine_and(rls_update, rls_select)?,
          self.combine_and(rls_check, rls_select)?,
        )
      }
      ConflictAction::Select { .. } => (
        self.rls_using_pred(table, &Self::table_col_li(table), PolicyCommand::Select)?,
        None,
      ),
      ConflictAction::Nothing => (None, None),
    };
    let required_priv = conflict_priv(&action);
    self.pop_scope()?;
    Ok((
      Some(OnConflictPlan {
        target_li,
        arbiter_index_li,
        where_clause,
        using_filter,
        check,
        action,
        required_priv,
      }),
      deferred_auto_id_li,
    ))
  }

  /// Rejects an arbiter that no unique or exclusion object can enforce.
  ///
  /// Returns the unique indexes an expression arbiter inferred, so the
  /// executor probes exactly those indexes and never a different expression
  /// key. A plain column arbiter returns an empty list and is described by
  /// `target_li` alone.
  pub(super) fn check_arbiter(
    &self,
    table: &TableSnapshot,
    spec: &ArbiterSpec<'_>,
  ) -> Result<Vec<IndexId>> {
    let ArbiterSpec {
      target_col_li,
      target_attr_li,
      target_expr_li,
      has_expr,
      arbiter_pred_li,
      action,
    } = spec;
    let has_expr = *has_expr;
    let has_custom_attr = target_attr_li
      .iter()
      .any(|(_, coll, opclass)| !coll.is_empty() || !opclass.is_empty());
    let action = *action;
    let mut target_li = target_col_li.to_vec();
    target_li.sort_unstable();
    target_li.dedup();
    let mut found = false;
    let mut matched_index_li = Vec::new();
    // A plain column arbiter can never infer an expression index, and bare
    // table constraints never carry an explicit custom collation or operator class.
    if !has_expr && !has_custom_attr {
      for constraint in &table.meta.constraint_li {
        if !matches!(
          constraint.kind,
          ConstraintKind::PrimaryKey | ConstraintKind::Unique | ConstraintKind::Exclusion
        ) {
          continue;
        }
        if !same_col_li(&constraint.col_li, &target_li) {
          continue;
        }
        if constraint.kind == ConstraintKind::Exclusion {
          if action != "NOTHING" {
            return Err(Error::OnConflictExclusion { action });
          }
          found = true;
          continue;
        }
        found = true;
      }
    }
    for index in &table.meta.index_li {
      if !index.unique || !index.state.is_public() {
        continue;
      }
      if let Some(pred_byte_li) = &index.pred_raw {
        if arbiter_pred_li.is_empty() {
          continue;
        }
        let idx_conjunct_li = cached_pred_conjunct_li(table, index, pred_byte_li)?;
        if idx_conjunct_li.is_empty()
          || !idx_conjunct_li
            .iter()
            .all(|conj| arbiter_pred_li.contains(conj))
        {
          continue;
        }
      }
      if !has_expr && index.expr_raw.is_some() {
        continue;
      }
      if has_expr && index.expr_raw.is_none() {
        continue;
      }
      if has_expr && let Some(raw) = &index.expr_raw {
        let idx_elem_li = cached_index_expr_li(table, index, raw)?;
        let all_idx_matched = idx_elem_li.iter().all(|idx_e| {
          target_expr_li
            .iter()
            .any(|arb_e| elem_matches(idx_e, arb_e))
        });
        let all_arb_matched = target_expr_li
          .iter()
          .all(|arb_e| idx_elem_li.iter().any(|idx_e| elem_matches(idx_e, arb_e)));
        if !all_idx_matched || !all_arb_matched {
          continue;
        }
      }
      let attr_match = target_attr_li
        .iter()
        .all(|(arb_col, arb_coll, arb_opclass)| {
          if arb_coll.is_empty() && arb_opclass.is_empty() {
            return true;
          }
          index.key_col_li.iter().enumerate().any(|(pos, col_id)| {
            if *col_id != *arb_col {
              return false;
            }
            let (idx_coll, idx_opclass) = index.key_attr_li.get(pos).map_or(("", ""), |attr| {
              (attr.collation.as_str(), attr.opclass.as_str())
            });
            (arb_coll.is_empty() || idx_coll == arb_coll.as_str())
              && (arb_opclass.is_empty() || idx_opclass == arb_opclass.as_str())
          })
        });
      if attr_match && same_col_li(&index.key_col_li, &target_li) {
        found = true;
        if has_expr {
          matched_index_li.push(index.index_id);
        }
      }
    }
    if found {
      Ok(matched_index_li)
    } else {
      Err(Error::OnConflictNoMatchingConstraint)
    }
  }
}

// Per-thread cache of canonical partial-index predicates and expression keys.
// Keyed by `(org_id, db_id, table_id, table_version, index_id, is_expr)` and
// validated against the raw bytes so neither cross-org/db OID collisions nor
// `ALTER TABLE ... RENAME COLUMN` can serve stale column names.
#[derive(Clone)]
enum CachedArbiterItems {
  Pred(Rc<[Vec<u8>]>),
  Expr(Rc<[CanonicalIndexElem]>),
}

type PredCacheKey = (OrgId, DatabaseId, TableId, u64, IndexId, bool);
type PredCache = WSieve<PredCacheKey, (Vec<u8>, CachedArbiterItems)>;

thread_local! {
  static PRED_CACHE: RefCell<Option<PredCache>> = const { RefCell::new(None) };
}

/// Upper bound of cached partial-index predicates per thread.
const PRED_CACHE_LIMIT: usize = 256;
/// Byte budget of cached partial-index predicates per thread.
const PRED_CACHE_BYTE_LIMIT: usize = 1 << 20;

fn pred_cache_key(table: &TableSnapshot, index_id: IndexId, is_expr: bool) -> PredCacheKey {
  (
    table.meta.org_id,
    table.meta.db_id,
    table.meta.table_id,
    table.meta.table_version,
    index_id,
    is_expr,
  )
}

fn pred_entry_weight(raw_len: usize, items: &CachedArbiterItems) -> usize {
  let item_bytes: usize = match items {
    CachedArbiterItems::Pred(li) => li
      .iter()
      .map(|item| size_of::<Vec<u8>>().saturating_add(item.capacity()))
      .sum(),
    CachedArbiterItems::Expr(li) => li
      .iter()
      .map(|item| {
        size_of::<CanonicalIndexElem>()
          .saturating_add(item.expr.capacity())
          .saturating_add(item.collation.capacity())
          .saturating_add(item.opclass.capacity())
      })
      .sum(),
  };
  size_of::<PredCacheKey>()
    .saturating_add(size_of::<(Vec<u8>, CachedArbiterItems)>())
    .saturating_add(raw_len)
    .saturating_add(item_bytes)
}

fn pred_cache_get(key: &PredCacheKey, raw_bytes: &[u8]) -> Option<CachedArbiterItems> {
  PRED_CACHE.with(|slot| {
    let mut slot = slot.borrow_mut();
    let cache = slot.as_mut()?;
    let (cached_raw, item_li) = cache.get(key)?;
    (cached_raw.as_slice() == raw_bytes).then(|| item_li.clone())
  })
}

fn pred_cache_insert(
  key: PredCacheKey,
  raw_bytes: &[u8],
  items: &CachedArbiterItems,
) -> Result<()> {
  let weight = pred_entry_weight(raw_bytes.len(), items);
  PRED_CACHE.with(|slot| {
    let mut slot = slot.borrow_mut();
    let cache = match slot.as_mut() {
      Some(cache) => cache,
      None => {
        let created = WSieve::try_new(PRED_CACHE_LIMIT, PRED_CACHE_BYTE_LIMIT)
          .map_err(|_| Error::Internal("ON CONFLICT predicate cache setup failed"))?;
        slot.insert(created)
      }
    };
    if weight > cache.max_weight() {
      cache.remove(&key);
      return Ok(());
    }
    cache
      .insert_on_evict(
        key,
        (raw_bytes.to_vec(), items.clone()),
        weight,
        |_, _, _| {},
      )
      .map(|_| ())
      .map_err(|_| Error::Internal("ON CONFLICT predicate cache insert failed"))
  })
}

fn corrupt_index_meta(index: &IndexMeta, reason: impl Into<Box<str>>) -> Error {
  Error::CorruptIndexMeta(Box::new(CorruptIndexMetaError {
    index: Box::from(index.name.as_str()),
    reason: reason.into(),
  }))
}

fn cached_pred_conjunct_li(
  table: &TableSnapshot,
  index: &IndexMeta,
  pred_raw: &[u8],
) -> Result<Rc<[Vec<u8>]>> {
  let key = pred_cache_key(table, index.index_id, false);
  if let Some(CachedArbiterItems::Pred(conjunct_li)) = pred_cache_get(&key, pred_raw) {
    return Ok(conjunct_li);
  }
  let conjunct_li = parse_pred_conjunct_li(table, index, pred_raw)?;
  pred_cache_insert(
    key,
    pred_raw,
    &CachedArbiterItems::Pred(Rc::clone(&conjunct_li)),
  )?;
  Ok(conjunct_li)
}

fn cached_index_expr_li(
  table: &TableSnapshot,
  index: &IndexMeta,
  expr_raw: &[u8],
) -> Result<Rc<[CanonicalIndexElem]>> {
  let key = pred_cache_key(table, index.index_id, true);
  if let Some(CachedArbiterItems::Expr(expr_li)) = pred_cache_get(&key, expr_raw) {
    return Ok(expr_li);
  }
  let expr_li: Rc<[CanonicalIndexElem]> = canonical_index_expr_li(table, index, expr_raw)?.into();
  pred_cache_insert(
    key,
    expr_raw,
    &CachedArbiterItems::Expr(Rc::clone(&expr_li)),
  )?;
  Ok(expr_li)
}

fn decode_binary_expr_sql(
  table: &TableSnapshot,
  index: &IndexMeta,
  raw: &[u8],
) -> Result<Option<String>> {
  if !is_binary_expr(raw) {
    return Ok(None);
  }
  let slot_col_li = table
    .meta
    .column_li
    .iter()
    .filter(|col| !col.dropped && col.state.is_public())
    .map(|col| col.col_id)
    .collect();
  let plan = compile_expr(raw, slot_col_li)
    .map_err(|err| corrupt_index_meta(index, format!("binary expression compile failed: {err}")))?;
  let sql = deparse_expr(&plan, |col_id| {
    table
      .col_by_id(col_id)
      .map(|col| String::from(col.name.as_str()))
  })
  .map_err(|err| corrupt_index_meta(index, format!("binary expression deparse failed: {err}")))?;
  Ok(Some(sql))
}

fn canonical_index_expr_li(
  table: &TableSnapshot,
  index: &IndexMeta,
  raw: &[u8],
) -> Result<Vec<CanonicalIndexElem>> {
  if let Some(sql) = decode_binary_expr_sql(table, index, raw)? {
    let query = format!("SELECT {sql}");
    let parsed = parse(&query)
      .map_err(|err| corrupt_index_meta(index, format!("index expression parse failed: {err}")))?;
    let &stmt_id = parsed
      .stmt_li
      .first()
      .ok_or_else(|| corrupt_index_meta(index, "empty parsed index expression"))?;
    let Stmt::Select(sel) = parsed.arena.stmt(stmt_id) else {
      return Err(corrupt_index_meta(
        index,
        "index expression did not parse as SELECT",
      ));
    };
    let Node::SetExpr(SetExpr::Select(core)) = parsed.arena.node(sel.body) else {
      return Err(corrupt_index_meta(
        index,
        "index expression missing SELECT core",
      ));
    };
    let &target_id = parsed
      .arena
      .list_slice(core.target_li)
      .first()
      .ok_or_else(|| corrupt_index_meta(index, "index expression missing target item"))?;
    let Node::Target(target) = parsed.arena.node(target_id) else {
      return Err(corrupt_index_meta(
        index,
        "index expression missing target node",
      ));
    };
    let (coll, opclass) = index.key_attr_li.first().map_or(("", ""), |attr| {
      (attr.collation.as_str(), attr.opclass.as_str())
    });
    return Ok(vec![CanonicalIndexElem {
      expr: canonical_index_expr(&parsed.arena, target.expr),
      collation: coll.to_owned(),
      opclass: opclass.to_owned(),
    }]);
  }
  decode_index_expr_raw_exact(raw).map_err(|err| corrupt_index_meta(index, err))
}

fn parse_pred_conjunct_li(
  table: &TableSnapshot,
  index: &IndexMeta,
  pred_raw: &[u8],
) -> Result<Rc<[Vec<u8>]>> {
  let pred_sql = match decode_binary_expr_sql(table, index, pred_raw)? {
    Some(sql) => format!("SELECT 1 WHERE {sql}"),
    None => {
      let pred_text = from_utf8(pred_raw)
        .map_err(|err| corrupt_index_meta(index, format!("non-UTF-8 partial predicate: {err}")))?;
      format!("SELECT 1 WHERE {pred_text}")
    }
  };
  let parsed = parse(&pred_sql)
    .map_err(|err| corrupt_index_meta(index, format!("partial predicate parse failed: {err}")))?;
  let &stmt_id = parsed
    .stmt_li
    .first()
    .ok_or_else(|| corrupt_index_meta(index, "empty parsed partial predicate"))?;
  let Stmt::Select(sel) = parsed.arena.stmt(stmt_id) else {
    return Err(corrupt_index_meta(
      index,
      "partial predicate did not parse as SELECT",
    ));
  };
  let Node::SetExpr(SetExpr::Select(core)) = parsed.arena.node(sel.body) else {
    return Err(corrupt_index_meta(
      index,
      "partial predicate missing SELECT core",
    ));
  };
  let pred_expr = core
    .where_clause
    .ok_or_else(|| corrupt_index_meta(index, "partial predicate missing WHERE clause"))?;
  Ok(canonical_pred_conjunct_li(&parsed.arena, pred_expr).into())
}
