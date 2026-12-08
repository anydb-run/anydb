//! Query scopes and column resolution.

use anydb_parser::{AstArena, NodeList};
use anydb_plan::{Error, Result, catalog::CatalogView, ir::PlanId};

use super::{Binder, BoundColumn, OutCol, ResolvedColumn, Scope, name_text};

impl<C: CatalogView> Binder<'_, C> {
  pub(super) fn lookup_cte(&self, name: &str) -> Option<(PlanId, Vec<OutCol>)> {
    for level in self.cte_level_li.iter().rev() {
      if let Some(cte) = level.iter().rev().find(|cte| cte.name == name) {
        return Some((cte.plan, cte.col_li.clone()));
      }
    }
    None
  }

  // --- scopes -------------------------------------------------------------

  pub(super) fn push_scope(&mut self, scope: Scope) {
    self.scope_li.push(scope);
  }

  pub(super) fn pop_scope(&mut self) -> Result<Scope> {
    self
      .scope_li
      .pop()
      .ok_or(Error::Internal("scope stack underflow"))
  }

  pub(super) fn current_scope(&self) -> Option<&Scope> {
    self.scope_li.last()
  }

  /// Resolves a column reference through the current scope and its parents.
  pub(crate) fn resolve_column(
    &self,
    arena: &AstArena<'_>,
    field_li: NodeList,
  ) -> Result<ResolvedColumn> {
    let text_li = name_text(arena, field_li);
    if text_li.is_empty() || text_li.iter().any(|text| text.is_empty()) {
      return Err(Error::UndefinedColumn {
        name: String::from("?"),
      });
    }
    let col_name = *text_li.last().unwrap_or(&"");
    let qualifier = if text_li.len() >= 2 {
      Some(*text_li.get(text_li.len() - 2).unwrap_or(&""))
    } else {
      None
    };
    let mut qualifier_seen = false;
    for scope in self.scope_li.iter().rev() {
      let mut hit_li = Vec::new();
      if let Some(qualifier) = qualifier {
        for relation in &scope.relation_li {
          if relation.alias != qualifier && relation.table_name.as_deref() != Some(qualifier) {
            continue;
          }
          qualifier_seen = true;
          let start = relation.col_start as usize;
          let end = start.saturating_add(relation.col_len as usize);
          for col in scope.col_li.get(start..end).unwrap_or(&[]) {
            if col.name.as_str() == col_name {
              hit_li.push(col.clone());
            }
          }
        }
      } else {
        for col in &scope.col_li {
          if !col.hidden && col.name.as_str() == col_name {
            hit_li.push(col.clone());
          }
        }
      }
      match hit_li.len() {
        0 => continue,
        1 => {
          let col = hit_li.pop().ok_or(Error::Internal("column hit vanished"))?;
          // Scopes of one query share a level; every enclosing query adds one.
          let depth = self.query_level.saturating_sub(scope.query_level);
          return Ok(ResolvedColumn {
            name: col.name,
            sql_type: col.sql_type,
            typmod: col.typmod,
            nullable: col.nullable,
            slot: col.slot,
            depth: u16::try_from(depth).map_err(|_| Error::Internal("scope depth exceeds u16"))?,
            system: col.system,
          });
        }
        _ => {
          return Err(Error::AmbiguousColumn {
            name: String::from(col_name),
          });
        }
      }
    }
    if let Some(qualifier) = qualifier
      && !qualifier_seen
    {
      return Err(Error::MissingFromEntry {
        table: String::from(qualifier),
      });
    }
    Err(Error::UndefinedColumn {
      name: String::from(col_name),
    })
  }

  pub(super) fn column_name(&self, slot: u32) -> String {
    for scope in self.scope_li.iter().rev() {
      if let Some(col) = scope.col_li.iter().find(|col| col.slot == slot) {
        return String::from(col.name.as_str());
      }
    }
    String::from("column")
  }

  /// Expands `*` or `alias.*` against the current scope.
  pub(crate) fn expand_star(&self, qualifier: Option<&str>) -> Result<Vec<BoundColumn>> {
    let Some(scope) = self.current_scope() else {
      return Err(Error::Unsupported("star expansion without a FROM clause"));
    };
    let mut out = Vec::new();
    if let Some(qualifier) = qualifier {
      let mut found = None;
      for relation in &scope.relation_li {
        if relation.alias == qualifier || relation.table_name.as_deref() == Some(qualifier) {
          if found.is_some() {
            return Err(Error::AmbiguousColumn {
              name: String::from(qualifier),
            });
          }
          found = Some(relation);
        }
      }
      let relation = found.ok_or_else(|| Error::UndefinedTable {
        name: String::from(qualifier),
      })?;
      let start = relation.col_start as usize;
      let end = start.saturating_add(relation.col_len as usize);
      for col in scope.col_li.get(start..end).unwrap_or(&[]) {
        if !col.system {
          out.push(col.clone());
        }
      }
    } else {
      for col in &scope.col_li {
        if !col.hidden && !col.system {
          out.push(col.clone());
        }
      }
    }
    Ok(out)
  }
}
