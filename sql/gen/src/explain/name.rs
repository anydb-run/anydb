//! Catalog lookups the text and JSON renderers need.

use anydb_base::{IndexId, TableId};
use ihash::HashMap;

/// Schema and relation names used by the plan output.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationName {
  /// Schema owning the relation.
  pub schema: String,
  /// Relation name.
  pub name: String,
  /// Range-table alias.
  pub alias: String,
}

impl RelationName {
  /// Builds a name with the alias equal to the relation name.
  pub fn new(schema: impl Into<String>, name: impl Into<String>) -> Self {
    let name = name.into();
    Self {
      schema: schema.into(),
      alias: name.clone(),
      name,
    }
  }
}

/// Catalog lookups the text and JSON renderers need.
pub trait ExplainName {
  /// Resolves a base table.
  fn relation(&self, table_id: TableId) -> Option<&RelationName>;
  /// Resolves an index name.
  fn index_name(&self, index_id: IndexId) -> Option<&str>;
  /// Resolves a synthesized view by OID.
  fn view(&self, view_oid: u32) -> Option<&RelationName>;
}

impl ExplainName for () {
  fn relation(&self, _table_id: TableId) -> Option<&RelationName> {
    None
  }
  fn index_name(&self, _index_id: IndexId) -> Option<&str> {
    None
  }
  fn view(&self, _view_oid: u32) -> Option<&RelationName> {
    None
  }
}

/// Name table for tests and single-snapshot callers.
#[derive(Debug, Clone, Default)]
pub struct NamedExplain {
  relation_li: HashMap<TableId, RelationName>,
  index_li: HashMap<IndexId, String>,
  view_li: HashMap<u32, RelationName>,
}

impl NamedExplain {
  /// Registers one base table.
  #[must_use]
  pub fn with_relation(mut self, table_id: TableId, name: RelationName) -> Self {
    self.relation_li.insert(table_id, name);
    self
  }

  /// Registers one index.
  #[must_use]
  pub fn with_index(mut self, index_id: IndexId, name: impl Into<String>) -> Self {
    self.index_li.insert(index_id, name.into());
    self
  }

  /// Registers one synthesized view.
  #[must_use]
  pub fn with_view(mut self, view_oid: u32, name: RelationName) -> Self {
    self.view_li.insert(view_oid, name);
    self
  }
}

impl ExplainName for NamedExplain {
  fn relation(&self, table_id: TableId) -> Option<&RelationName> {
    self.relation_li.get(&table_id)
  }
  fn index_name(&self, index_id: IndexId) -> Option<&str> {
    self.index_li.get(&index_id).map(String::as_str)
  }
  fn view(&self, view_oid: u32) -> Option<&RelationName> {
    self.view_li.get(&view_oid)
  }
}
