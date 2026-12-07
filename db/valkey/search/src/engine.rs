//! Registry of `FT.*` indexes and their command-level entry points.

use std::collections::BTreeMap;

use anydb_base::{DatabaseId, TenantId};
use anydb_valkey_store::ValkeyKeyspace;

use crate::{
  aggregate::{AggPipeline, AggregateReply, aggregate},
  document::Document,
  error::{Error, Result},
  index::SearchIndex,
  param::ParamBag,
  schema::IndexSchema,
  search::{SearchOption, SearchReply, search},
};

/// Summary returned by `FT.INFO`.
#[derive(Debug, Clone, PartialEq)]
pub struct IndexInfo {
  /// Registered schema.
  pub schema: IndexSchema,
  /// Indexed document count.
  pub doc_cnt: usize,
  /// Persisted row count.
  pub row_cnt: usize,
}

/// Owner of every `FT.*` index bound to one Valkey keyspace.
#[derive(Debug)]
pub struct SearchEngine {
  keyspace: ValkeyKeyspace,
  tenant_id: TenantId,
  db_id: DatabaseId,
  version: u64,
  next_index_id: u64,
  index_map: BTreeMap<Box<str>, SearchIndex>,
}

impl SearchEngine {
  /// Binds the engine to a keyspace with the default tenant scope.
  #[must_use]
  pub fn new(keyspace: ValkeyKeyspace) -> Self {
    Self::with_scope(keyspace, TenantId::new(1), DatabaseId::new(0), 1)
  }

  /// Binds the engine to an explicit tenant, database and container version.
  #[must_use]
  pub fn with_scope(
    keyspace: ValkeyKeyspace,
    tenant_id: TenantId,
    db_id: DatabaseId,
    version: u64,
  ) -> Self {
    Self {
      keyspace,
      tenant_id,
      db_id,
      version,
      next_index_id: 1,
      index_map: BTreeMap::new(),
    }
  }

  /// Registers one schema.
  pub fn create_index(&mut self, schema: IndexSchema) -> Result<()> {
    if self.index_map.contains_key(&schema.name) {
      return Err(Error::IndexExists(schema.name.clone()));
    }
    let index_id = self.next_index_id;
    self.next_index_id = self.next_index_id.saturating_add(1);
    let index = SearchIndex::new(
      schema.clone(),
      self.keyspace.clone(),
      self.tenant_id,
      self.db_id,
      self.version,
      index_id,
    )?;
    self.index_map.insert(schema.name.clone(), index);
    Ok(())
  }

  /// `FT.CREATE` argument parser.
  pub fn ft_create(&mut self, arg_li: &[&str]) -> Result<()> {
    let schema = IndexSchema::parse_create(arg_li)?;
    self.create_index(schema)
  }

  /// Removes one index. Document rows live inside the index state, so both
  /// `FT.DROPINDEX` forms discard them; `DD` additionally clears the mirrored
  /// rows before the index is released.
  pub fn drop_index(&mut self, name: &str, delete_document: bool) -> Result<()> {
    let Some(mut index) = self.index_map.remove(name) else {
      return Err(Error::IndexMissing(Box::from(name)));
    };
    if delete_document {
      index.row_map.clear();
      index.doc_map.clear();
    }
    Ok(())
  }

  /// `FT.DROPINDEX` argument parser; an optional `DD` flag is accepted and
  /// every other trailing argument is rejected.
  pub fn ft_dropindex(&mut self, arg_li: &[&str]) -> Result<()> {
    let (name, flag_li) = arg_li
      .split_first()
      .ok_or_else(|| Error::InvalidArg(Box::from("missing index name")))?;
    let delete_document = match flag_li {
      [] => false,
      [flag] if flag.eq_ignore_ascii_case("DD") => true,
      _ => return Err(Error::InvalidArg(Box::from("unknown FT.DROPINDEX flag"))),
    };
    self.drop_index(name, delete_document)
  }

  /// `FT._LIST`: registered index names in lexical order.
  #[must_use]
  pub fn ft_list(&self) -> Vec<Box<str>> {
    self.index_map.keys().cloned().collect()
  }

  /// `FT.INFO`: schema and row statistics.
  pub fn ft_info(&self, name: &str) -> Result<IndexInfo> {
    let index = self.index(name)?;
    Ok(IndexInfo {
      schema: index.schema().clone(),
      doc_cnt: index.doc_cnt(),
      row_cnt: index.row_cnt(),
    })
  }

  /// Borrows one registered index.
  pub fn index(&self, name: &str) -> Result<&SearchIndex> {
    self
      .index_map
      .get(name)
      .ok_or_else(|| Error::IndexMissing(Box::from(name)))
  }

  fn index_mut(&mut self, name: &str) -> Result<&mut SearchIndex> {
    self
      .index_map
      .get_mut(name)
      .ok_or_else(|| Error::IndexMissing(Box::from(name)))
  }

  /// Inserts or replaces one document.
  pub fn add_document(&mut self, name: &str, doc: Document) -> Result<()> {
    self.index_mut(name)?.add(doc)
  }

  /// Removes one document.
  pub fn remove_document(&mut self, name: &str, doc_id: u64) -> Result<bool> {
    Ok(self.index_mut(name)?.remove(doc_id))
  }

  /// Executes one typed search.
  pub fn search(
    &self,
    name: &str,
    raw: &str,
    opt: &SearchOption,
    param_bag: &ParamBag,
  ) -> Result<SearchReply> {
    search(self.index(name)?, raw, opt, param_bag)
  }

  /// `FT.SEARCH` option-tail parser.
  pub fn ft_search(
    &self,
    name: &str,
    raw: &str,
    opt_arg_li: &[&str],
    param_bag: &ParamBag,
  ) -> Result<SearchReply> {
    let opt = SearchOption::parse(opt_arg_li)?;
    self.search(name, raw, &opt, param_bag)
  }

  /// Executes one parsed aggregate pipeline.
  pub fn aggregate(&self, name: &str, raw: &str, pipeline: &AggPipeline) -> Result<AggregateReply> {
    aggregate(self.index(name)?, raw, pipeline)
  }

  /// `FT.AGGREGATE` pipeline-tail parser.
  pub fn ft_aggregate(&self, name: &str, raw: &str, arg_li: &[&str]) -> Result<AggregateReply> {
    let pipeline = AggPipeline::parse(arg_li)?;
    self.aggregate(name, raw, &pipeline)
  }
}
