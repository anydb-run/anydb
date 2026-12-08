//! Registry of `FT.*` indexes and their stateless command entry points.
//!
//! Every method opens its own `TiKvTxn`, reads the persisted schema and acts on
//! the shared posting, graph and document rows. No index definition, posting
//! list or vector is cached between calls, so instance A and instance B observe
//! each other through TiKV alone.

use core::str;
use std::{
  collections::{BTreeMap, BTreeSet},
  mem::take,
};

use anydb_base::{DatabaseId, TenantId, TimeoutBudget, strinc};
use anydb_kv::{KvClient, TiKvTxn, TxnCfg};
use anydb_kv_proto::kvrpcpb::Assertion;
use anydb_valkey_store::ValkeyKeyspace;
use ihash::hash64;

use crate::{
  aggregate::{AggPipeline, AggregateReply, aggregate},
  codec::{Reader, put_str},
  cursor::{CURSOR_SEARCH, decode_agg, decode_search, split_agg, split_search},
  document::{Document, FieldValue},
  error::{Error, Result},
  index::SearchIndex,
  jsondoc::{json_doc_from_bytes, json_document},
  key::{RowScope, ValkeySearchKey},
  param::ParamBag,
  plan::after_key,
  query::{ParsedQuery, QueryExpr},
  record::IndexRecord,
  schema::{FieldKind, IndexSchema, OnKind},
  search::{Limit, SearchOption, SearchReply, search, validate_expr},
};

/// Summary returned by `FT.INFO`.
#[derive(Debug, Clone, PartialEq)]
pub struct IndexInfo {
  /// Registered schema.
  pub schema: IndexSchema,
  /// Indexed document count.
  pub doc_cnt: usize,
  /// Persisted document row count.
  pub row_cnt: usize,
}

/// One cursor read reply.
#[derive(Debug, Clone, PartialEq)]
pub enum CursorReply {
  /// A search cursor page.
  Search(SearchReply),
  /// An aggregate cursor page.
  Aggregate(AggregateReply),
}

/// Owner of every `FT.*` index bound to one Valkey keyspace.
pub struct SearchEngine<B: KvClient + Clone + 'static> {
  backend: B,
  keyspace: ValkeyKeyspace,
  scope: RowScope,
}

impl<B: KvClient + Clone + 'static> SearchEngine<B> {
  /// Binds the engine to a keyspace with the default tenant scope.
  #[must_use]
  pub fn new(backend: B, keyspace: ValkeyKeyspace) -> Self {
    Self::with_scope(backend, keyspace, TenantId::new(1), DatabaseId::new(0), 1)
  }

  /// Binds the engine to an explicit tenant, database and container version.
  #[must_use]
  pub fn with_scope(
    backend: B,
    keyspace: ValkeyKeyspace,
    tenant_id: TenantId,
    db_id: DatabaseId,
    version: u64,
  ) -> Self {
    Self {
      backend,
      keyspace,
      scope: RowScope::new(tenant_id, db_id, version),
    }
  }

  /// Stateless key layout of this engine.
  #[must_use]
  pub fn key(&self) -> ValkeySearchKey {
    ValkeySearchKey::new(self.keyspace.clone(), self.scope)
  }

  /// Registered schema and row statistics.
  pub async fn ft_info(&self, name: &str) -> Result<IndexInfo> {
    let mut txn = self.begin().await?;
    let index = self.load_in_txn(&mut txn, name).await?;
    let (doc_cnt, _) = index.index_stats(&txn).await?;
    let doc_cnt = usize::try_from(doc_cnt).unwrap_or(usize::MAX);
    Ok(IndexInfo {
      schema: index.schema().clone(),
      doc_cnt,
      row_cnt: doc_cnt,
    })
  }

  /// `FT._LIST`: registered index names in lexical order.
  pub async fn ft_list(&self) -> Result<Vec<Box<str>>> {
    let mut txn = self.begin().await?;
    let prefix = self.key().record_prefix();
    let name_li = scan_prefix(&mut txn, &prefix).await?;
    let mut out = Vec::with_capacity(name_li.len());
    for (key, _) in name_li {
      if let Some(name) = record_name(&key, &prefix) {
        out.push(name);
      }
    }
    Ok(out)
  }

  /// Registers one schema.
  pub async fn create_index(&self, schema: IndexSchema) -> Result<()> {
    let mut txn = self.begin().await?;
    if txn
      .get(&self.key().record_key(&schema.name))
      .await?
      .is_some()
    {
      return Err(Error::IndexExists(schema.name.clone()));
    }
    if txn
      .get(&self.key().alias_key(&schema.name))
      .await?
      .is_some()
    {
      return Err(Error::IndexExists(schema.name.clone()));
    }
    let index_id = self.backend.tso().await?;
    let record = IndexRecord { index_id, schema };
    txn.put_with_assertion(
      &self.key().record_key(&record.schema.name),
      &record.encode(),
      Some(Assertion::NotExist),
    )?;
    txn.commit().await?;
    Ok(())
  }

  /// `FT.CREATE` argument parser.
  pub async fn ft_create(&self, arg_li: &[&str]) -> Result<()> {
    let schema = IndexSchema::parse_create(arg_li)?;
    self.create_index(schema).await
  }

  /// Removes one index and, with `delete_document`, every row it owns.
  pub async fn drop_index(&self, name: &str, _delete_document: bool) -> Result<()> {
    let mut txn = self.begin().await?;
    let index = self.load_in_txn(&mut txn, name).await?;
    let real_name = index.schema().name.clone();
    // Search rows are owned by the index; the caller's Hash or JSON document
    // rows live in another subsystem and are never touched here.
    self.drop_data(&mut txn, &index).await?;
    txn.delete(&self.key().record_key(&real_name))?;
    self.drop_alias_li(&mut txn, &real_name).await?;
    txn.commit().await?;
    Ok(())
  }

  /// `FT.DROPINDEX` argument parser.
  pub async fn ft_dropindex(&self, arg_li: &[&str]) -> Result<()> {
    let (name, flag_li) = arg_li
      .split_first()
      .ok_or_else(|| Error::InvalidArg(Box::from("missing index name")))?;
    let delete_document = match flag_li {
      [] => false,
      [flag] if flag.eq_ignore_ascii_case("DD") => true,
      _ => return Err(Error::InvalidArg(Box::from("unknown FT.DROPINDEX flag"))),
    };
    self.drop_index(name, delete_document).await
  }

  /// Loads one registered index definition.
  pub async fn index(&self, name: &str) -> Result<SearchIndex> {
    let mut txn = self.begin().await?;
    self.load_in_txn(&mut txn, name).await
  }

  /// Inserts or replaces one document.
  pub async fn add_document(&self, name: &str, doc: Document) -> Result<()> {
    let mut txn = self.begin().await?;
    let index = self.load_in_txn(&mut txn, name).await?;
    index
      .add_document(&mut txn, &doc, TimeoutBudget::empty())
      .await?;
    txn.commit().await?;
    self.flush_index(&index).await
  }

  /// Removes one document by stable number.
  pub async fn remove_document(&self, name: &str, doc_id: u64) -> Result<bool> {
    let mut txn = self.begin().await?;
    let index = self.load_in_txn(&mut txn, name).await?;
    let removed = index
      .remove_document(&mut txn, doc_id, TimeoutBudget::empty())
      .await?;
    if !removed {
      return Ok(false);
    }
    txn.commit().await?;
    self.flush_index(&index).await?;
    Ok(true)
  }

  /// Executes one typed search.
  pub async fn search(
    &self,
    name: &str,
    raw: &str,
    opt: &SearchOption,
    param_bag: &ParamBag,
  ) -> Result<SearchReply> {
    let index = self.index(name).await?;
    self.flush_index(&index).await?;
    let mut txn = self.begin().await?;
    search(
      &index,
      &mut txn,
      raw,
      opt,
      param_bag,
      TimeoutBudget::empty(),
    )
    .await
  }

  /// `FT.SEARCH` option-tail parser with cursor support.
  pub async fn ft_search(
    &self,
    name: &str,
    raw: &str,
    opt_arg_li: &[&str],
    param_bag: &ParamBag,
  ) -> Result<SearchReply> {
    let mut opt = SearchOption::parse(opt_arg_li)?;
    if !opt.with_cursor {
      return self.search(name, raw, &opt, param_bag).await;
    }
    let count = opt.cursor_count;
    opt.limit = Limit {
      offset: 0,
      num: usize::MAX,
    };
    let index = self.index(name).await?;
    self.flush_index(&index).await?;
    let mut txn = self.begin().await?;
    let mut reply = search(
      &index,
      &mut txn,
      raw,
      &opt,
      param_bag,
      TimeoutBudget::empty(),
    )
    .await?;
    let (page, remainder) = split_search(take(&mut reply.hit_li), count);
    reply.hit_li = page;
    reply.cursor = self.store_cursor(&index, remainder).await?;
    Ok(reply)
  }

  /// Executes one parsed aggregate pipeline.
  pub async fn aggregate(
    &self,
    name: &str,
    raw: &str,
    pipeline: &AggPipeline,
  ) -> Result<AggregateReply> {
    let index = self.index(name).await?;
    let mut txn = self.begin().await?;
    aggregate(&index, &mut txn, raw, pipeline, TimeoutBudget::empty()).await
  }

  /// `FT.AGGREGATE` pipeline-tail parser with cursor support.
  pub async fn ft_aggregate(
    &self,
    name: &str,
    raw: &str,
    arg_li: &[&str],
  ) -> Result<AggregateReply> {
    let pipeline = AggPipeline::parse(arg_li)?;
    let index = self.index(name).await?;
    let mut txn = self.begin().await?;
    let mut reply = aggregate(&index, &mut txn, raw, &pipeline, TimeoutBudget::empty()).await?;
    if pipeline.with_cursor {
      let (page, remainder) = split_agg(take(&mut reply.row_li), pipeline.cursor_count);
      reply.row_li = page;
      reply.cursor = self.store_cursor(&index, remainder).await?;
    }
    Ok(reply)
  }

  /// `FT.CURSOR READ`.
  pub async fn ft_cursor_read(
    &self,
    name: &str,
    cursor_id: u64,
    count: usize,
  ) -> Result<CursorReply> {
    let index = self.index(name).await?;
    let key = self.key().cursor_key(index.index_id(), cursor_id);
    let mut txn = self.begin().await?;
    let raw = txn
      .get(&key)
      .await?
      .ok_or_else(|| Error::CursorMissing(Box::from(cursor_id.to_string())))?;
    let count = count.max(1);
    if raw.first() == Some(&CURSOR_SEARCH) {
      let (page, remainder) = split_search(decode_search(&raw)?, count);
      self.rewrite_cursor(&mut txn, &key, remainder).await?;
      txn.commit().await?;
      Ok(CursorReply::Search(SearchReply {
        total: page.len(),
        hit_li: page,
        cursor: Some(cursor_id),
      }))
    } else {
      let (page, remainder) = split_agg(decode_agg(&raw)?, count);
      self.rewrite_cursor(&mut txn, &key, remainder).await?;
      txn.commit().await?;
      Ok(CursorReply::Aggregate(AggregateReply {
        row_li: page,
        cursor: Some(cursor_id),
      }))
    }
  }

  /// `FT.CURSOR DEL`.
  pub async fn ft_cursor_del(&self, name: &str, cursor_id: u64) -> Result<bool> {
    let index = self.index(name).await?;
    let key = self.key().cursor_key(index.index_id(), cursor_id);
    let mut txn = self.begin().await?;
    let existed = txn.get(&key).await?.is_some();
    txn.delete(&key)?;
    txn.commit().await?;
    Ok(existed)
  }

  /// `FT.TAGVALS`.
  pub async fn ft_tagvals(&self, name: &str, field: &str) -> Result<Vec<Box<str>>> {
    let mut txn = self.begin().await?;
    let index = self.load_in_txn(&mut txn, name).await?;
    let (field_id, spec) = index.field(field)?;
    if spec.kind.tag_cfg().is_none() {
      return Err(Error::FieldType {
        field: Box::from(field),
        expected: "TAG",
      });
    }
    let base = self.key().tag_prefix(index.index_id(), field_id);
    let tag_start = base.len() + 4;
    let pair_li = scan_prefix(&mut txn, &base).await?;
    let mut seen = BTreeSet::new();
    for (key, _) in pair_li {
      if let Some(tag) = key.get(tag_start..key.len().saturating_sub(8))
        && let Ok(tag) = str::from_utf8(tag)
      {
        seen.insert(Box::<str>::from(tag));
      }
    }
    Ok(seen.into_iter().collect())
  }

  /// `FT.EXPLAIN`.
  pub async fn ft_explain(&self, name: &str, raw: &str) -> Result<Box<str>> {
    let index = self.index(name).await?;
    let parsed = ParsedQuery::parse(raw)?;
    validate_expr(&index, &parsed.filter)?;
    Ok(explain_expr(&parsed.filter))
  }

  /// `FT.ALTER ... SCHEMA ADD`.
  pub async fn ft_alter(&self, arg_li: &[&str]) -> Result<()> {
    let mut reader = arg_li.iter();
    let name = reader
      .next()
      .ok_or_else(|| Error::InvalidArg(Box::from("missing index name")))?;
    let schema = reader
      .next()
      .ok_or_else(|| Error::InvalidArg(Box::from("missing SCHEMA")))?;
    if !schema.eq_ignore_ascii_case("SCHEMA") {
      return Err(Error::InvalidArg(Box::from("FT.ALTER requires SCHEMA")));
    }
    let add = reader
      .next()
      .ok_or_else(|| Error::InvalidArg(Box::from("missing ADD")))?;
    if !add.eq_ignore_ascii_case("ADD") {
      return Err(Error::InvalidArg(Box::from("FT.ALTER requires ADD")));
    }
    let rest_li: Vec<&str> = reader.copied().collect();
    let spec = IndexSchema::parse_field_li(&rest_li)?;
    let mut txn = self.begin().await?;
    let index = self.load_in_txn(&mut txn, name).await?;
    let mut schema = index.schema().clone();
    schema.push(spec)?;
    let mut record = index.record().clone();
    record.schema = schema;
    txn.put(
      &self.key().record_key(&record.schema.name),
      &record.encode(),
    )?;
    txn.commit().await?;
    Ok(())
  }

  /// `FT.ALIASADD`.
  pub async fn ft_aliasadd(&self, alias: &str, target: &str) -> Result<()> {
    self.alias_write(alias, target, false).await
  }

  /// `FT.ALIASUPDATE`.
  pub async fn ft_aliasupdate(&self, alias: &str, target: &str) -> Result<()> {
    self.alias_write(alias, target, true).await
  }

  /// `FT.ALIASDEL`.
  pub async fn ft_aliasdel(&self, alias: &str) -> Result<()> {
    let mut txn = self.begin().await?;
    let key = self.key().alias_key(alias);
    if txn.get(&key).await?.is_none() {
      return Err(Error::IndexMissing(Box::from(alias)));
    }
    txn.delete(&key)?;
    txn.commit().await?;
    Ok(())
  }

  /// `FT.ALIASADD alias index` argument parser.
  pub async fn ft_aliasadd_arg(&self, arg_li: &[&str]) -> Result<()> {
    let (alias, target) = alias_pair(arg_li)?;
    self.ft_aliasadd(alias, target).await
  }

  /// `FT.ALIASUPDATE alias index` argument parser.
  pub async fn ft_aliasupdate_arg(&self, arg_li: &[&str]) -> Result<()> {
    let (alias, target) = alias_pair(arg_li)?;
    self.ft_aliasupdate(alias, target).await
  }

  /// `FT.ALIASDEL alias` argument parser.
  pub async fn ft_aliasdel_arg(&self, arg_li: &[&str]) -> Result<()> {
    match arg_li {
      [alias] => self.ft_aliasdel(alias).await,
      _ => Err(Error::InvalidArg(Box::from("FT.ALIASDEL alias"))),
    }
  }

  /// `FT.CURSOR READ index cursor [COUNT n]` argument parser.
  pub async fn ft_cursor_read_arg(&self, arg_li: &[&str]) -> Result<CursorReply> {
    let (name, cursor_id, count) = cursor_args(arg_li)?;
    self.ft_cursor_read(name, cursor_id, count).await
  }

  /// `FT.CURSOR DEL index cursor` argument parser.
  pub async fn ft_cursor_del_arg(&self, arg_li: &[&str]) -> Result<bool> {
    match arg_li {
      [name, cursor] => self.ft_cursor_del(name, parse_cursor(cursor)?).await,
      _ => Err(Error::InvalidArg(Box::from("FT.CURSOR DEL index cursor"))),
    }
  }

  /// Transactional hash-write hook.
  ///
  /// The caller owns the commit. After committing, call [`Self::flush_index`]
  /// so any pending HNSW merge becomes visible to KNN search.
  pub async fn on_hash_write(
    &self,
    txn: &mut TiKvTxn<B>,
    key: &[u8],
    field_map: &BTreeMap<Box<str>, FieldValue>,
  ) -> Result<()> {
    for index in self.index_li(txn).await? {
      if index.on() != OnKind::Hash || !index.schema().matches_prefix(key) {
        continue;
      }
      let doc = Document {
        doc_id: hash64(key),
        key: Box::from(key),
        field_map: field_map.clone(),
      };
      index
        .add_document(txn, &doc, TimeoutBudget::empty())
        .await?;
    }
    Ok(())
  }

  /// Transactional JSON-write hook.
  ///
  /// The caller owns the commit and then calls [`Self::flush_index`] exactly
  /// as for [`Self::on_hash_write`].
  pub async fn on_json_write(&self, txn: &mut TiKvTxn<B>, key: &[u8], raw: &[u8]) -> Result<()> {
    let doc = json_doc_from_bytes(raw)?;
    for index in self.index_li(txn).await? {
      if index.on() != OnKind::Json || !index.schema().matches_prefix(key) {
        continue;
      }
      let document = json_document(&index, key, doc.as_ref())?;
      index
        .add_document(txn, &document, TimeoutBudget::empty())
        .await?;
    }
    Ok(())
  }

  /// Transactional key-delete hook.
  pub async fn on_key_delete(&self, txn: &mut TiKvTxn<B>, key: &[u8]) -> Result<()> {
    for index in self.index_li(txn).await? {
      if index.schema().matches_prefix(key) {
        index.remove_key(txn, key, TimeoutBudget::empty()).await?;
      }
    }
    Ok(())
  }

  /// Flushes pending HNSW merges of one index.
  pub async fn flush_index(&self, index: &SearchIndex) -> Result<()> {
    for (field_id, spec) in index.schema().field_li.iter().enumerate() {
      if !matches!(spec.kind, FieldKind::Vector { .. }) {
        continue;
      }
      let field_id =
        u32::try_from(field_id).map_err(|_| Error::Schema(Box::from("field id overflow")))?;
      let mut hnsw = index.hnsw(field_id, spec, self.backend.clone(), 256)?;
      hnsw.flush_delta(usize::MAX, TimeoutBudget::empty()).await?;
    }
    Ok(())
  }

  async fn begin(&self) -> Result<TiKvTxn<B>> {
    Ok(
      TiKvTxn::begin(
        self.backend.clone(),
        TxnCfg::optimistic(),
        TimeoutBudget::empty(),
      )
      .await?,
    )
  }

  async fn load_in_txn(&self, txn: &mut TiKvTxn<B>, name: &str) -> Result<SearchIndex> {
    let real_name = self.resolve_alias(txn, name).await?;
    let raw = txn
      .get(&self.key().record_key(&real_name))
      .await?
      .ok_or_else(|| Error::IndexMissing(Box::from(name)))?;
    let record = IndexRecord::decode(&raw)?;
    Ok(SearchIndex::new(record, self.key(), self.scope.tenant_id))
  }

  async fn resolve_alias(&self, txn: &mut TiKvTxn<B>, name: &str) -> Result<Box<str>> {
    let Some(raw) = txn.get(&self.key().alias_key(name)).await? else {
      return Ok(Box::from(name));
    };
    let mut reader = Reader::new(&raw);
    reader.str()
  }

  async fn index_li(&self, txn: &mut TiKvTxn<B>) -> Result<Vec<SearchIndex>> {
    let prefix = self.key().record_prefix();
    let pair_li = scan_prefix(txn, &prefix).await?;
    let mut out = Vec::with_capacity(pair_li.len());
    for (_, raw) in pair_li {
      out.push(SearchIndex::new(
        IndexRecord::decode(&raw)?,
        self.key(),
        self.scope.tenant_id,
      ));
    }
    Ok(out)
  }

  async fn alias_write(&self, alias: &str, target: &str, update: bool) -> Result<()> {
    let mut txn = self.begin().await?;
    let real_target = self.resolve_alias(&mut txn, target).await?;
    if txn
      .get(&self.key().record_key(&real_target))
      .await?
      .is_none()
    {
      return Err(Error::IndexMissing(Box::from(target)));
    }
    let alias_key = self.key().alias_key(alias);
    let exists = txn.get(&alias_key).await?.is_some();
    if update && !exists {
      return Err(Error::IndexMissing(Box::from(alias)));
    }
    if !update && exists {
      return Err(Error::IndexExists(Box::from(alias)));
    }
    let mut raw = Vec::new();
    put_str(&mut raw, &real_target);
    txn.put(&alias_key, &raw)?;
    txn.commit().await?;
    Ok(())
  }

  async fn drop_alias_li(&self, txn: &mut TiKvTxn<B>, name: &str) -> Result<()> {
    let prefix = self.key().alias_prefix();
    for (key, raw) in scan_prefix(txn, &prefix).await? {
      let mut reader = Reader::new(&raw);
      if reader.str().is_ok_and(|target| target.as_ref() == name) {
        txn.delete(&key)?;
      }
    }
    Ok(())
  }

  async fn drop_data(&self, txn: &mut TiKvTxn<B>, index: &SearchIndex) -> Result<()> {
    let index_id = index.index_id();
    let mut prefix_li = vec![
      self.key().doc_prefix(index_id),
      self.key().by_key_prefix(index_id),
      self.key().by_id_prefix(index_id),
      self.key().cursor_prefix(index_id),
    ];
    for (field_id, spec) in index.schema().field_li.iter().enumerate() {
      let field_id =
        u32::try_from(field_id).map_err(|_| Error::Schema(Box::from("field id overflow")))?;
      match spec.kind {
        FieldKind::Numeric => {
          prefix_li.push(self.key().numeric_prefix(index_id, field_id));
        }
        FieldKind::Tag { .. } => {
          prefix_li.push(self.key().tag_prefix(index_id, field_id));
        }
        FieldKind::Text { .. } => {
          if !spec.no_index {
            let (gin, _) = index.gin(field_id, spec)?;
            prefix_li.push(gin.key().prefix().to_vec());
          }
        }
        FieldKind::Vector { .. } => {
          prefix_li.push(index.field_cfg(field_id, spec).kv_hnsw().base_prefix()?);
        }
      }
    }
    for prefix in prefix_li {
      delete_prefix(txn, &prefix).await?;
    }
    txn.delete(&self.key().stats_key(index_id))?;
    for (field_id, _) in index.schema().text_field_li() {
      txn.delete(&self.key().field_stats_key(index_id, field_id))?;
    }
    Ok(())
  }

  async fn store_cursor(&self, index: &SearchIndex, raw: Option<Vec<u8>>) -> Result<Option<u64>> {
    let Some(raw) = raw else {
      return Ok(None);
    };
    let cursor_id = self.backend.tso().await?;
    let mut txn = self.begin().await?;
    txn.put(&self.key().cursor_key(index.index_id(), cursor_id), &raw)?;
    txn.commit().await?;
    Ok(Some(cursor_id))
  }

  async fn rewrite_cursor(
    &self,
    txn: &mut TiKvTxn<B>,
    key: &[u8],
    remainder: Option<Vec<u8>>,
  ) -> Result<()> {
    match remainder {
      Some(raw) => txn.put(key, &raw)?,
      None => txn.delete(key)?,
    }
    Ok(())
  }
}

/// Scans every pair under one logical prefix.
async fn scan_prefix<B: KvClient + Clone + 'static>(
  txn: &mut TiKvTxn<B>,
  prefix: &[u8],
) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
  let end = strinc(prefix).unwrap_or_default();
  let mut cursor = prefix.to_vec();
  let mut out = Vec::new();
  loop {
    let page = txn.scan(&cursor, &end, 1_024).await?;
    let Some((last, _)) = page.last() else {
      break;
    };
    let short = page.len() < 1_024;
    cursor = after_key(last);
    out.extend(page);
    if short {
      break;
    }
  }
  Ok(out)
}

async fn delete_prefix<B: KvClient + Clone + 'static>(
  txn: &mut TiKvTxn<B>,
  prefix: &[u8],
) -> Result<()> {
  let pair_li = scan_prefix(txn, prefix).await?;
  for (key, _) in pair_li {
    txn.delete(&key)?;
  }
  Ok(())
}

fn alias_pair<'a>(arg_li: &'a [&'a str]) -> Result<(&'a str, &'a str)> {
  match arg_li {
    [alias, target] => Ok((alias, target)),
    _ => Err(Error::InvalidArg(Box::from("alias and index name"))),
  }
}

fn cursor_args<'a>(arg_li: &'a [&'a str]) -> Result<(&'a str, u64, usize)> {
  match arg_li {
    [name, cursor] => Ok((name, parse_cursor(cursor)?, 10)),
    [name, cursor, count_kw, count] if count_kw.eq_ignore_ascii_case("COUNT") => Ok((
      name,
      parse_cursor(cursor)?,
      count
        .parse::<usize>()
        .map_err(|_| Error::InvalidArg(Box::from("COUNT")))?
        .max(1),
    )),
    _ => Err(Error::InvalidArg(Box::from("FT.CURSOR READ args"))),
  }
}

fn parse_cursor(raw: &str) -> Result<u64> {
  raw
    .parse::<u64>()
    .map_err(|_| Error::InvalidArg(Box::from("cursor id")))
}

fn record_name(key: &[u8], prefix: &[u8]) -> Option<Box<str>> {
  let rest = key.strip_prefix(prefix)?;
  let mut reader = Reader::new(rest);
  reader.str().ok()
}

fn explain_expr(expr: &QueryExpr) -> Box<str> {
  match expr {
    QueryExpr::All => Box::from("*"),
    QueryExpr::Text { field, kind } => match field {
      Some(field) => Box::from(format!("@{field}:{kind:?}")),
      None => Box::from(format!("{kind:?}")),
    },
    QueryExpr::NumericRange { field, min, max } => Box::from(format!("@{field}:[{min:?} {max:?}]")),
    QueryExpr::TagAny { field, atom_li } => Box::from(format!("@{field}:{{{atom_li:?}}}")),
    QueryExpr::VectorRange {
      field,
      radius,
      param,
    } => Box::from(format!("@{field}:[VECTOR_RANGE {radius} ${param}]")),
    QueryExpr::And(item_li) => Box::from(format!(
      "AND({})",
      item_li
        .iter()
        .map(explain_expr)
        .collect::<Vec<_>>()
        .join(" ")
    )),
    QueryExpr::Or(item_li) => Box::from(format!(
      "OR({})",
      item_li
        .iter()
        .map(explain_expr)
        .collect::<Vec<_>>()
        .join(" ")
    )),
    QueryExpr::Not(inner) => Box::from(format!("NOT({})", explain_expr(inner))),
  }
}
