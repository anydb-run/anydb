//! Dictionary relations that synthesize extra rows beyond the static table.

use anydb_base::OwnedDatum;

use super::{
  Lookup, MetaSource, Row, Scope, State, SysContext,
  oid_state::static_type_row_li,
  type_row::{enum_type_row_li, proc_row, routine_row},
};
use crate::{dict::PROC_LI, relation::DictKind};

/// Builds the row state of `pg_type` and `pg_proc`, which append derived rows
/// to their static dictionaries.
pub(super) fn dict_state<S: MetaSource>(
  source: &S,
  ctx: &SysContext,
  scope_li: &[Scope],
  lookup: &Lookup,
  kind: DictKind,
) -> Option<State> {
  let mut row_li: Vec<Row> = match kind {
    DictKind::Type => {
      let mut row_li = static_type_row_li();
      row_li.extend(enum_type_row_li(source, scope_li));
      row_li.extend(super::composite_row::composite_type_row_li(
        source, ctx, scope_li,
      ));
      row_li
    }
    DictKind::Proc => {
      let mut row_li: Vec<Row> = PROC_LI.iter().map(proc_row).collect();
      for scope in scope_li {
        row_li.extend(
          source
            .routine_li(scope.tenant, scope.db)
            .iter()
            .map(routine_row),
        );
      }
      row_li
    }
    _ => return None,
  };
  if let Some(oid) = lookup.oid {
    row_li.retain(|row| matches!(row.first(), Some(OwnedDatum::Oid(value)) if *value == oid));
  }
  Some(State::Buffer { row_li, next: 0 })
}
