//! Aggregate/window scope stacks and `FROM` aliases.

use anydb_base::SqlType;
use anydb_parser::{Alias, AstArena, Node, NodeId, TypeName};
use anydb_plan::{Error, Result, catalog::CatalogView};
use hipstr::LocalHipStr;

use super::{Binder, FromOut, RelationBinding, name_text};
use crate::resolve_type_text;

impl<C: CatalogView> Binder<'_, C> {
  // --- aggregate and window scopes ---------------------------------------

  pub(crate) fn push_agg_scope(&mut self) {
    self.agg_scope_li.push(Vec::new());
  }

  pub(crate) fn pop_agg_scope(&mut self) -> Vec<u32> {
    self.agg_scope_li.pop().unwrap_or_default()
  }

  pub(crate) fn record_agg(&mut self, index: u32) -> Result<()> {
    let level = self.agg_scope_li.last_mut().ok_or(Error::Grouping {
      name: String::from("aggregate"),
    })?;
    level.push(index);
    Ok(())
  }

  pub(crate) fn push_window_scope(&mut self) {
    self.window_scope_li.push(Vec::new());
  }

  pub(crate) fn pop_window_scope(&mut self) -> Vec<u32> {
    self.window_scope_li.pop().unwrap_or_default()
  }

  pub(crate) fn record_window(&mut self, index: u32) -> Result<()> {
    let level = self.window_scope_li.last_mut().ok_or(Error::Grouping {
      name: String::from("window"),
    })?;
    level.push(index);
    Ok(())
  }

  // --- aliases ------------------------------------------------------------

  pub(crate) fn apply_alias_with(
    &mut self,
    out: &mut FromOut,
    alias: Option<&Alias<'_>>,
    arena: &AstArena<'_>,
  ) {
    let Some(alias) = alias else {
      return;
    };
    let alias_name = String::from(alias.name.as_str());
    let name_li = name_text(arena, alias.column_li);
    let mut name_iter = name_li.iter();
    if !alias.col_type_li.is_empty() {
      let mut type_iter = arena.list_slice(alias.col_type_li).iter();
      for col in out
        .col_li
        .iter_mut()
        .filter(|col| !col.hidden && !col.system)
      {
        let Some(type_id) = type_iter.next() else {
          break;
        };
        if let Some(sql_type) = alias_column_type(arena, *type_id) {
          col.sql_type = sql_type;
          col.typmod = -1;
        }
      }
    }
    for col in out
      .col_li
      .iter_mut()
      .filter(|col| !col.hidden && !col.system)
    {
      if let Some(name) = name_iter.next() {
        col.name = LocalHipStr::from(String::from(*name));
      }
    }
    // Aliasing a single base table keeps its identity so qualified system
    // columns such as `t.xmin` still resolve through the relation binding.
    let table_id = match out.relation_li.as_slice() {
      [relation] => relation.table_id,
      _ => None,
    };
    out.relation_li.clear();
    out.relation_li.push(RelationBinding {
      alias: alias_name.clone(),
      table_name: Some(alias_name),
      col_start: 0,
      col_len: u32::try_from(out.col_li.len()).unwrap_or(u32::MAX),
      table_id,
    });
  }
}

/// Resolves one column-definition type from an alias list.
fn alias_column_type(arena: &AstArena<'_>, id: NodeId) -> Option<SqlType> {
  let Node::Type(TypeName {
    builtin,
    name,
    array_dim,
    ..
  }) = arena.node(id)
  else {
    return None;
  };
  let name_li = name_text(arena, *name);
  let sql_type = builtin
    .as_ref()
    .copied()
    .or_else(|| resolve_type_text(&name_li.join(".")))?;
  Some(if *array_dim > 0 {
    sql_type.array_of()
  } else {
    sql_type
  })
}
