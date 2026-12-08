//! Output target lists and their names.

use anydb_base::SqlType;
use anydb_expr::{CastContext, ExprId, ExprNode};
use anydb_parser::{AstArena, Expr, ExprAstId, Node, NodeList};
use anydb_plan::{
  Error, Result,
  catalog::CatalogView,
  ir::{ExprTy, ProjectItem},
};

use super::{Binder, OutCol, TargetOut, name_text};

impl<C: CatalogView> Binder<'_, C> {
  pub(crate) fn bind_target_li(
    &mut self,
    arena: &AstArena<'_>,
    target_li: NodeList,
  ) -> Result<TargetOut> {
    let mut item_li = Vec::new();
    let mut col_li = Vec::new();
    let mut expr_li = Vec::new();
    let mut name_li = Vec::new();
    for &target_id in arena.list_slice(target_li) {
      let Node::Target(target) = arena.node(target_id) else {
        continue;
      };
      if let Some(qualifier) = star_qualifier(arena, target.expr) {
        if self.deny_excluded && qualifier == Some("excluded") {
          return Err(Error::ExcludedInReturning);
        }
        for col in self.expand_star(qualifier)? {
          let name_id = self.make_name(col.name.as_str())?;
          let expr = self.make_expr(
            ExprNode::Column(col.slot),
            ExprTy {
              sql_type: col.sql_type,
              nullable: col.nullable,
            },
          )?;
          item_li.push(ProjectItem { expr, name_id });
          col_li.push(OutCol {
            name_id,
            sql_type: col.sql_type,
            typmod: col.typmod,
            nullable: col.nullable,
          });
          expr_li.push(expr);
          name_li.push(String::from(col.name.as_str()));
        }
        continue;
      }
      let mut expr = self.bind_expr(arena, target.expr)?;
      // A bare `unknown` output has no wire type; PostgreSQL reports `text`.
      if self.ty_of(expr).sql_type == SqlType::Unknown {
        expr = self.cast_expr(expr, SqlType::Text, CastContext::Assignment)?;
      }
      let ty = self.ty_of(expr);
      let name = target_name(arena, target);
      let name_id = self.make_name(&name)?;
      item_li.push(ProjectItem { expr, name_id });
      col_li.push(OutCol {
        name_id,
        sql_type: ty.sql_type,
        typmod: self.expr_typmod(expr),
        nullable: ty.nullable,
      });
      expr_li.push(expr);
      name_li.push(name);
    }
    Ok((item_li, col_li, expr_li, name_li))
  }

  /// Type modifier visible on one projected expression.
  fn expr_typmod(&self, expr: ExprId) -> i32 {
    match self.plan.expr_node_li.get(expr.index()) {
      Some(ExprNode::Column(slot)) => self
        .scope_li
        .iter()
        .rev()
        .flat_map(|scope| &scope.col_li)
        .find(|col| col.slot == *slot)
        .map_or(-1, |col| col.typmod),
      Some(ExprNode::Cast { type_mod, .. }) => *type_mod,
      _ => -1,
    }
  }
}

pub(super) fn star_qualifier<'p>(
  arena: &'p AstArena<'_>,
  expr: ExprAstId,
) -> Option<Option<&'p str>> {
  let Expr::ColumnRef { field_li, .. } = arena.expr(expr) else {
    return None;
  };
  let slice = arena.list_slice(*field_li);
  let last = slice.last()?;
  if !matches!(arena.node(*last), Node::Star(_)) {
    return None;
  }
  if slice.len() >= 2 {
    match arena.node(slice[slice.len() - 2]) {
      Node::Ident(ident) => Some(Some(ident.as_str())),
      _ => Some(None),
    }
  } else {
    Some(None)
  }
}

pub(super) fn target_name(arena: &AstArena<'_>, target: &anydb_parser::SelectTarget<'_>) -> String {
  if let Some(alias) = &target.alias {
    return String::from(alias.as_str());
  }
  match arena.expr(target.expr) {
    Expr::ColumnRef { field_li, .. } => name_text(arena, *field_li)
      .into_iter()
      .last()
      .map(String::from)
      .unwrap_or_else(|| String::from("?column?")),
    Expr::Func { name, .. } => name_text(arena, *name)
      .into_iter()
      .last()
      .map(String::from)
      .unwrap_or_else(|| String::from("?column?")),
    _ => String::from("?column?"),
  }
}
