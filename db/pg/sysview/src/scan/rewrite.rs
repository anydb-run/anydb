//! Synthetic `pg_rewrite` rows for view definitions.
//!
//! PostgreSQL stores a view as an `ON SELECT DO INSTEAD` rule whose
//! `ev_action` is a serialized `Query` node tree. Introspection clients such
//! as PostgREST read the `targetList` entries to recover view column
//! dependencies, so the synthesized tree exposes one `TARGETENTRY` per column.

use core::fmt::Write as _;

use anydb_base::OwnedDatum;
use anydb_plan::ViewMeta;

use super::{MetaSource, Row, Scope};
use crate::{datum, oid::derived_rule_oid};

/// Every visible view's `_RETURN` rule row.
pub(super) fn view_rule_row_li<S: MetaSource>(source: &S, scope_li: &[Scope]) -> Vec<Row> {
  let mut row_li = Vec::new();
  for scope in scope_li {
    let mut index = 0;
    while let Some(view) = source.view_at(scope.tenant, scope.db, index) {
      row_li.push(view_rule_row(&view, derived_rule_oid(view.view_id)));
      index += 1;
    }
  }
  row_li
}

/// One `pg_rewrite` row.
fn view_rule_row(view: &ViewMeta, oid: u32) -> Row {
  vec![
    datum::oid(oid),
    datum::text("_RETURN"),
    datum::oid(view.view_id),
    datum::text("1"),
    datum::text("O"),
    datum::boolean(true),
    OwnedDatum::Null,
    datum::text(view_action(view)),
  ]
}

/// Renders the minimal `Query` node tree read by schema introspection.
fn view_action(view: &ViewMeta) -> String {
  let mut target_list = String::new();
  for (index, _) in view.col_li.iter().enumerate() {
    if index != 0 {
      target_list.push(' ');
    }
    let _ = write!(
      target_list,
      "{{TARGETENTRY :resno {} :resorigtbl 0 :resorigcol 0}}",
      index + 1
    );
  }
  let target_list = if target_list.is_empty() {
    String::from("<>")
  } else {
    format!("({target_list})")
  };
  format!(
    "{{QUERY :commandType 1 :querySource 0 :canSetTag true :resultRelation 0 \
     :hasAggs false :hasWindowFuncs false :hasTargetSRFs false :hasSubLinks false \
     :hasDistinctOn false :hasRecursive false :cteList <> :rtable <> :jointree <> \
     :targetList {target_list} :onConflict <> :returningList <> :groupClause <> \
     :groupDistinct false :groupingSets <> :havingQual <> :windowClause <> \
     :distinctClause <> :sortClause <> :limitOffset <> :limitCount <> \
     :limitOption 0 :rowMarks <> :setOperations <> :constraintDeps <> \
     :withCheckOptions <> :stmt_location 0 :stmt_len 0}}"
  )
}
