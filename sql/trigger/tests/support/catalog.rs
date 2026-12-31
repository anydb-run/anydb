//! Catalog and trigger descriptors shared by the dispatch and transition tests.

use anydb_catalog::{ColumnMeta, TableMeta};
use anydb_trigger::TransitionName;
use hipstr::LocalHipStr;

use crate::support::table_with;

/// Builds a constraint-free, index-free table.
pub fn table_meta(column_li: Vec<ColumnMeta>) -> TableMeta {
  table_with(column_li, Vec::new(), Vec::new())
}

/// Builds transition aliases.
pub fn transition_alias(old: Option<&str>, new: Option<&str>) -> TransitionName {
  TransitionName {
    old: old.map(LocalHipStr::from),
    new: new.map(LocalHipStr::from),
  }
}
