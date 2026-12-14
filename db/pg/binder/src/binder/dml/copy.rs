//! `COPY` binding.

use anydb_parser::{AstArena, CopyDirection, CopyStmt};
use anydb_plan::{
  Error, Result,
  catalog::CatalogView,
  ir::{CopyNode, PlanId, PlanNode},
};

use super::{Binder, OutCol, ResolvedRelation, column_name_text, name_text};

impl<'c, C: CatalogView> Binder<'c, C> {
  pub(crate) fn bind_copy(
    &mut self,
    arena: &AstArena<'_>,
    copy: &CopyStmt,
  ) -> Result<(PlanId, Vec<OutCol>)> {
    let mut table_id = None;
    let mut schema_sig = 0;
    let mut scope_id = None;
    let mut col_range = 0..0;
    if let Some(name_li) = copy.relation {
      let part_li = name_text(arena, name_li);
      let relation = self.resolve_relation(&part_li)?;
      match self.relation_of(&relation)? {
        ResolvedRelation::Table(table) => {
          if self.role_subject_to_rls(table) {
            return Err(Error::Unsupported(
              "COPY of a table protected by row-level security",
            ));
          }
          table_id = Some(table.meta.table_id);
          schema_sig = table.meta.table_version;
          scope_id = table.meta.scope_id;
          self.push_target_source(table);
          let col_start = self.plan.mark_col_ref();
          if copy.column_li.is_empty() {
            for col in table.active_col_li() {
              self.plan.push_col_ref(col.col_id)?;
            }
          } else {
            for name in column_name_text(arena, copy.column_li) {
              self.plan.push_col_ref(Self::target_col_id(table, name)?)?;
            }
          }
          col_range = self.plan.col_range_tail(col_start)?;
        }
        ResolvedRelation::Virtual(table) => {
          return Err(Error::InsufficientPrivilege(Box::new(
            anydb_plan::InsufficientPrivilegeError {
              relation: table.meta.name.clone(),
              reason: "COPY may not target a system or billing view",
            },
          )));
        }
        ResolvedRelation::View(_) => {
          return Err(Error::Unsupported("COPY of a non-table relation"));
        }
      }
    }
    let query = match copy.query {
      Some(stmt_id) => Some(self.bind_query_stmt(arena, stmt_id)?.plan),
      None => None,
    };
    let plan = self.make_node(PlanNode::Copy(Box::new(CopyNode {
      table_id,
      schema_sig,
      scope_id,
      col_li: col_range,
      query,
      from_stdin: matches!(copy.direction, CopyDirection::From),
    })))?;
    Ok((plan, Vec::new()))
  }
}
