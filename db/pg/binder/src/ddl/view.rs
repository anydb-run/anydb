//! `CREATE VIEW` materialization.

use anydb_base::SqlType;
use anydb_parser::{Expr, Node, Parsed, SetExpr, StmtId, ViewDef};
use anydb_plan::{Result, ViewColumn, ViewMeta};

use super::{Builder, hip, name_text};

impl Builder {
  pub(super) fn create_view(&mut self, parsed: &Parsed<'_>, def: &ViewDef) -> Result<()> {
    let part_li = name_text(parsed, def.name);
    let (schema_id, view_name) = self.resolve_schema(&part_li)?;
    let col_li = if !def.column_li.is_empty() {
      name_text(parsed, def.column_li)
        .into_iter()
        .map(|name| ViewColumn {
          name: hip(name),
          sql_type: SqlType::Unknown,
          nullable: true,
        })
        .collect()
    } else {
      def
        .query
        .map(|query| view_column_li(parsed, query))
        .unwrap_or_default()
    };
    let view_id = self.next_view;
    self.next_view = self.next_view.saturating_add(1);
    self.view_li.push(ViewMeta {
      view_id,
      schema_id,
      name: hip(&view_name),
      col_li,
    });
    Ok(())
  }
}

pub(super) fn view_column_li(parsed: &Parsed<'_>, query: StmtId) -> Vec<ViewColumn> {
  let stmt = parsed.arena.stmt(query);
  let Some(select) = stmt.as_select() else {
    return Vec::new();
  };
  let Node::SetExpr(SetExpr::Select(core)) = parsed.arena.node(select.body) else {
    return Vec::new();
  };
  parsed
    .arena
    .list_slice(core.target_li)
    .iter()
    .filter_map(|&id| {
      let Node::Target(target) = parsed.arena.node(id) else {
        return None;
      };
      let name = if let Some(alias) = &target.alias {
        alias.as_str().to_owned()
      } else {
        match parsed.arena.expr(target.expr) {
          Expr::ColumnRef { field_li, .. } => name_text(parsed, *field_li)
            .into_iter()
            .last()
            .unwrap_or("?column?")
            .to_owned(),
          Expr::Func { name, .. } => name_text(parsed, *name)
            .into_iter()
            .last()
            .unwrap_or("?column?")
            .to_owned(),
          _ => String::from("?column?"),
        }
      };
      Some(ViewColumn {
        name: hip(&name),
        sql_type: SqlType::Unknown,
        nullable: true,
      })
    })
    .collect()
}
