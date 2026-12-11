//! `FT.*` command dispatch and transactional index maintenance hooks.
//!
//! Every command reaches one persisted [`SearchEngine`] scope; the wire layer
//! only encodes the reply through [`ReplySink`]. The hooks at the bottom keep
//! the indexes synchronized with Hash and JSON writes: a document is indexed
//! right after the command that wrote it commits, so the next `FT.SEARCH`
//! observes the new payload.

use core::{result::Result as CoreResult, str::from_utf8};

use anydb_base::TimeoutBudget;
use anydb_kv::KvClient;
use anydb_valkey_proto::RespVersion;
use anydb_valkey_search::{
  AggValue, AggregateReply, CursorReply, Error as SearchError, FieldValue, IndexInfo, OnKind,
  ParamBag, ParamValue, RawHashField, SearchIndex, SearchOption, SearchReply,
};
use anydb_valkey_store::{Error as StoreError, JsonBlobStore, ValkeyType};

use crate::{
  backend::{SearchHandle, StoreCtx},
  command_store::{arity_err, format_f64, parse_i64, syntax_err},
  error::Result,
  reply::{ReplySink, store_err_body},
};

/// Index maintenance failure crossing a data command.
pub(crate) enum IndexError {
  /// The Valkey store rejected a document row.
  Store(StoreError),
  /// The search engine rejected an index or document write.
  Search(SearchError),
}

impl IndexError {
  /// Error body of this failure without the leading `-`.
  pub(crate) fn body(self) -> Vec<u8> {
    match self {
      Self::Store(err) => store_err_body(err),
      Self::Search(err) => format!("ERR {err}").into_bytes(),
    }
  }
}

/// Executes one `FT.*` command or returns `false` when `name` is not one.
pub(crate) async fn exec_search_cmd<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  name: &[u8],
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  if name.eq_ignore_ascii_case(b"FT.CREATE") {
    let Some(arg_li) = str_li(arg_li) else {
      return syntax_err(sink);
    };
    let engine = ctx.open_search();
    return match engine.ft_create(&arg_li).await {
      Ok(()) => ok(sink),
      Err(err) => search_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"FT.SEARCH") {
    return cmd_search(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"FT.AGGREGATE") {
    return cmd_aggregate(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"FT.INFO") {
    let [name_raw] = arg_li else {
      return arity_err(sink, b"FT.INFO");
    };
    let Some(name) = text(name_raw) else {
      return syntax_err(sink);
    };
    let engine = ctx.open_search();
    return match engine.ft_info(name).await {
      Ok(info) => put_info(sink, name, &info),
      Err(err) => search_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"FT._LIST") {
    if !arg_li.is_empty() {
      return arity_err(sink, b"FT._LIST");
    }
    let engine = ctx.open_search();
    return match engine.ft_list().await {
      Ok(name_li) => {
        sink.array_len(name_li.len())?;
        for name in name_li {
          sink.bulk(Some(name.as_bytes()))?;
        }
        sink.end()?;
        Ok(true)
      }
      Err(err) => search_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"FT.DROPINDEX") {
    let Some(arg_li) = str_li(arg_li) else {
      return syntax_err(sink);
    };
    let engine = ctx.open_search();
    return match engine.ft_dropindex(&arg_li).await {
      Ok(()) => ok(sink),
      Err(err) => search_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"FT.ALTER") {
    let Some(arg_li) = str_li(arg_li) else {
      return syntax_err(sink);
    };
    let engine = ctx.open_search();
    return match engine.ft_alter(&arg_li).await {
      Ok(()) => ok(sink),
      Err(err) => search_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"FT.ALIASADD")
    || name.eq_ignore_ascii_case(b"FT.ALIASUPDATE")
    || name.eq_ignore_ascii_case(b"FT.ALIASDEL")
  {
    return cmd_alias(ctx, name, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"FT.CURSOR") {
    return cmd_cursor(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"FT.EXPLAIN") || name.eq_ignore_ascii_case(b"FT.EXPLAINCLI") {
    return cmd_explain(ctx, name, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"FT.TAGVALS") {
    let [index_raw, field_raw] = arg_li else {
      return arity_err(sink, b"FT.TAGVALS");
    };
    let (Some(index), Some(field)) = (text(index_raw), text(field_raw)) else {
      return syntax_err(sink);
    };
    let engine = ctx.open_search();
    return match engine.ft_tagval(index, field).await {
      Ok(tag_li) => {
        sink.array_len(tag_li.len())?;
        for tag in tag_li {
          sink.bulk(Some(tag.as_bytes()))?;
        }
        sink.end()?;
        Ok(true)
      }
      Err(err) => search_err(sink, err),
    };
  }
  Ok(false)
}

/// Serves `FT.SEARCH index query [options]`.
async fn cmd_search<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let (Some(index_raw), Some(query_raw)) = (arg_li.first(), arg_li.get(1)) else {
    return arity_err(sink, b"FT.SEARCH");
  };
  let (Some(index), Some(query)) = (text(index_raw), text(query_raw)) else {
    return syntax_err(sink);
  };
  let opt_raw = arg_li.get(2..).unwrap_or(&[]);
  let Some((opt_li, param_bag)) = parse_search_option(opt_raw) else {
    return syntax_err(sink);
  };
  let opt = match SearchOption::parse(&opt_li) {
    Ok(opt) => opt,
    Err(err) => return search_err(sink, err),
  };
  let engine = ctx.open_search();
  match engine.ft_search(index, query, &opt_li, &param_bag).await {
    Ok(reply) => put_search(sink, &reply, &opt),
    Err(err) => search_err(sink, err),
  }
}

/// Splits the raw option tail into UTF-8 tokens and the `PARAMS` byte bag.
///
/// `PARAMS` values are kept as raw bytes so a binary `FLOAT32` vector survives
/// the wire, while every other option must be UTF-8. The clause is removed from
/// the token list so `SearchOption::parse` cannot re-bind its value as text.
fn parse_search_option(opt_raw: &[Vec<u8>]) -> Option<(Vec<&str>, ParamBag)> {
  let mut opt_li = Vec::with_capacity(opt_raw.len());
  let mut bag = ParamBag::new();
  let mut idx = 0_usize;
  while let Some(token) = opt_raw.get(idx) {
    if token.eq_ignore_ascii_case(b"PARAMS") {
      let cnt = usize::try_from(parse_i64(opt_raw.get(idx + 1)?)?).ok()?;
      if !cnt.is_multiple_of(2) {
        return None;
      }
      let start = idx.checked_add(2)?;
      let end = start.checked_add(cnt)?;
      let pair_raw = opt_raw.get(start..end)?;
      for [name_raw, value] in pair_raw.as_chunks::<2>().0 {
        let name = text(name_raw)?;
        bag.insert_param(
          name.trim_start_matches('$'),
          ParamValue::Blob(value.clone()),
        );
      }
      idx = end;
      continue;
    }
    opt_li.push(text(token)?);
    idx += 1;
  }
  Some((opt_li, bag))
}

/// Serves `FT.AGGREGATE index query [pipeline]`.
async fn cmd_aggregate<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let (Some(index_raw), Some(query_raw)) = (arg_li.first(), arg_li.get(1)) else {
    return arity_err(sink, b"FT.AGGREGATE");
  };
  let (Some(index), Some(query)) = (text(index_raw), text(query_raw)) else {
    return syntax_err(sink);
  };
  let Some(pipe_li) = str_li(arg_li.get(2..).unwrap_or(&[])) else {
    return syntax_err(sink);
  };
  let engine = ctx.open_search();
  match engine.ft_aggregate(index, query, &pipe_li).await {
    Ok(reply) => put_aggregate(sink, &reply),
    Err(err) => search_err(sink, err),
  }
}

/// Serves the three `FT.ALIAS*` commands.
async fn cmd_alias<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  name: &[u8],
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let Some(arg_li) = str_li(arg_li) else {
    return syntax_err(sink);
  };
  let engine = ctx.open_search();
  let res = if name.eq_ignore_ascii_case(b"FT.ALIASADD") {
    engine.ft_aliasadd_arg(&arg_li).await
  } else if name.eq_ignore_ascii_case(b"FT.ALIASUPDATE") {
    engine.ft_aliasupdate_arg(&arg_li).await
  } else {
    engine.ft_aliasdel_arg(&arg_li).await
  };
  match res {
    Ok(()) => ok(sink),
    Err(err) => search_err(sink, err),
  }
}

/// Serves `FT.CURSOR READ|DEL`.
async fn cmd_cursor<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let (Some(sub), Some(rest)) = (arg_li.first(), arg_li.get(1..)) else {
    return arity_err(sink, b"FT.CURSOR");
  };
  let Some(rest) = str_li(rest) else {
    return syntax_err(sink);
  };
  let engine = ctx.open_search();
  if sub.eq_ignore_ascii_case(b"READ") {
    return match engine.ft_cursor_read_arg(&rest).await {
      Ok(CursorReply::Search(reply)) => put_cursor_search(sink, &reply),
      Ok(CursorReply::Aggregate(reply)) => put_aggregate(sink, &reply),
      Err(err) => search_err(sink, err),
    };
  }
  if sub.eq_ignore_ascii_case(b"DEL") {
    return match engine.ft_cursor_del_arg(&rest).await {
      Ok(existed) => {
        sink.integer(i64::from(existed))?;
        Ok(true)
      }
      Err(err) => search_err(sink, err),
    };
  }
  syntax_err(sink)
}

/// Serves `FT.EXPLAIN` and `FT.EXPLAINCLI`.
async fn cmd_explain<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  name: &[u8],
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let [index_raw, query_raw] = arg_li else {
    return arity_err(sink, name);
  };
  let (Some(index), Some(query)) = (text(index_raw), text(query_raw)) else {
    return syntax_err(sink);
  };
  let engine = ctx.open_search();
  match engine.ft_explain(index, query).await {
    Ok(text) => {
      if name.eq_ignore_ascii_case(b"FT.EXPLAINCLI") {
        let line_li: Vec<Vec<u8>> = text
          .split('\n')
          .map(|line| line.as_bytes().to_vec())
          .collect();
        sink.bulk_li(line_li)?;
      } else {
        sink.bulk(Some(text.as_bytes()))?;
      }
      Ok(true)
    }
    Err(err) => search_err(sink, err),
  }
}

/// Encodes one `FT.SEARCH` reply.
fn put_search(sink: &mut ReplySink<'_>, reply: &SearchReply, opt: &SearchOption) -> Result<bool> {
  let with_cursor = opt.with_cursor;
  let item_cnt = reply
    .hit_li
    .iter()
    .map(|_| 1 + usize::from(opt.with_score) + usize::from(!opt.no_content))
    .sum::<usize>();
  let mut len = 1_usize.saturating_add(item_cnt);
  if with_cursor {
    len = len.saturating_add(1);
  }
  sink.array_len(len)?;
  sink.integer(i64::try_from(reply.total).unwrap_or(i64::MAX))?;
  for hit in &reply.hit_li {
    sink.bulk(Some(&hit.key))?;
    if opt.with_score {
      sink.bulk(Some(format_f64(hit.score).as_bytes()))?;
    }
    if !opt.no_content {
      put_field_li(sink, &hit.field_li)?;
    }
  }
  if with_cursor {
    sink.integer(i64::try_from(reply.cursor.unwrap_or(0)).unwrap_or(i64::MAX))?;
  }
  sink.end()?;
  Ok(true)
}

/// Encodes one cursor search page, which always carries its cursor id.
fn put_cursor_search(sink: &mut ReplySink<'_>, reply: &SearchReply) -> Result<bool> {
  let len = 1_usize
    .saturating_add(reply.hit_li.len().saturating_mul(2))
    .saturating_add(1);
  sink.array_len(len)?;
  sink.integer(i64::try_from(reply.total).unwrap_or(i64::MAX))?;
  for hit in &reply.hit_li {
    sink.bulk(Some(&hit.key))?;
    put_field_li(sink, &hit.field_li)?;
  }
  sink.integer(i64::try_from(reply.cursor.unwrap_or(0)).unwrap_or(i64::MAX))?;
  sink.end()?;
  Ok(true)
}

/// Encodes one projected field list as an alternating array.
fn put_field_li(sink: &mut ReplySink<'_>, field_li: &[(Box<str>, FieldValue)]) -> Result<()> {
  sink.array_len(field_li.len().saturating_mul(2))?;
  for (name, value) in field_li {
    sink.bulk(Some(name.as_bytes()))?;
    match value {
      FieldValue::Text(text) | FieldValue::Tag(text) => sink.bulk(Some(text.as_bytes()))?,
      FieldValue::Number(value) => sink.bulk(Some(format_f64(*value).as_bytes()))?,
      FieldValue::Vector(value) => {
        let text = value
          .iter()
          .map(|item| format_f64(f64::from(*item)))
          .collect::<Vec<_>>()
          .join(",");
        sink.bulk(Some(text.as_bytes()))?;
      }
    }
  }
  sink.end()
}

/// Encodes one `FT.AGGREGATE` reply.
fn put_aggregate(sink: &mut ReplySink<'_>, reply: &AggregateReply) -> Result<bool> {
  let mut len = 1_usize.saturating_add(reply.row_li.len());
  if reply.cursor.is_some() {
    len = len.saturating_add(1);
  }
  sink.array_len(len)?;
  sink.integer(i64::try_from(reply.row_li.len()).unwrap_or(i64::MAX))?;
  for row in &reply.row_li {
    sink.array_len(row.value_map.len().saturating_mul(2))?;
    for (name, value) in &row.value_map {
      sink.bulk(Some(name.as_bytes()))?;
      match value {
        AggValue::Null => sink.null()?,
        AggValue::Number(value) => sink.bulk(Some(format_f64(*value).as_bytes()))?,
        AggValue::Text(text) => sink.bulk(Some(text.as_bytes()))?,
      }
    }
    sink.end()?;
  }
  if let Some(cursor) = reply.cursor {
    sink.integer(i64::try_from(cursor).unwrap_or(i64::MAX))?;
  }
  sink.end()?;
  Ok(true)
}

/// Encodes one `FT.INFO` reply.
fn put_info(sink: &mut ReplySink<'_>, name: &str, info: &IndexInfo) -> Result<bool> {
  let on_name = match info.schema.on {
    OnKind::Hash => "HASH",
    OnKind::Json => "JSON",
  };
  // Valkey returns a map under RESP3 and a flat key/value array under RESP2.
  if sink.version() == RespVersion::Resp3 {
    sink.map_len(6)?;
  } else {
    sink.array_len(12)?;
  }
  put_pair(sink, "index_name", name.as_bytes())?;
  sink.bulk(Some(b"index_options"))?;
  sink.array_len(2)?;
  sink.bulk(Some(b"ON"))?;
  sink.bulk(Some(on_name.as_bytes()))?;
  sink.end()?;
  sink.bulk(Some(b"index_definition"))?;
  sink.array_len(6)?;
  sink.bulk(Some(b"key_type"))?;
  sink.bulk(Some(on_name.as_bytes()))?;
  sink.bulk(Some(b"prefixes"))?;
  let prefix_li: Vec<Vec<u8>> = info
    .schema
    .prefix_li
    .iter()
    .map(|prefix| prefix.to_vec())
    .collect();
  sink.bulk_li(prefix_li)?;
  sink.bulk(Some(b"default_score"))?;
  sink.bulk(Some(b"1"))?;
  sink.end()?;
  sink.bulk(Some(b"attributes"))?;
  sink.array_len(info.schema.field_li.len())?;
  for spec in &info.schema.field_li {
    sink.array_len(6)?;
    put_pair(sink, "identifier", spec.name.as_bytes())?;
    put_pair(sink, "attribute", spec.name.as_bytes())?;
    put_pair(sink, "type", spec.kind.name().as_bytes())?;
    sink.end()?;
  }
  sink.end()?;
  sink.bulk(Some(b"num_docs"))?;
  sink.integer(i64::try_from(info.doc_cnt).unwrap_or(i64::MAX))?;
  sink.bulk(Some(b"num_records"))?;
  sink.integer(i64::try_from(info.row_cnt).unwrap_or(i64::MAX))?;
  sink.end()?;
  Ok(true)
}

/// Writes one bulk key/value pair.
fn put_pair(sink: &mut ReplySink<'_>, key: &str, value: &[u8]) -> Result<()> {
  sink.bulk(Some(key.as_bytes()))?;
  sink.bulk(Some(value))?;
  Ok(())
}

/// Refreshes the search documents of one Hash key.
///
/// The per-database schema generation row is read first, so a database without
/// any search index returns after one small point read instead of scanning the
/// hash and every registered index. Once an index claims the key, the raw field
/// bytes go through `on_hash_raw_write`, which decodes binary `FLOAT32` vectors
/// per index schema, and every returned vector index is flushed after the
/// commit so no HNSW merge is missed.
pub(crate) async fn sync_hash_write<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  key: &[u8],
) -> CoreResult<(), IndexError> {
  if !schema_present(ctx).await? {
    return Ok(());
  }
  let store = ctx.open().map_err(IndexError::Store)?;
  match store.hlen(key).await {
    Ok(0) => return sync_delete(ctx, key).await,
    Ok(_) => {}
    Err(err) => return Err(IndexError::Store(err)),
  }
  let engine = ctx.open_search();
  if matching_index_li(&engine, key, OnKind::Hash)
    .await?
    .is_empty()
  {
    return Ok(());
  }
  let field_li: Vec<RawHashField> = store.hgetall(key).await.map_err(IndexError::Store)?;
  let mut txn = store.begin_txn().await.map_err(IndexError::Store)?;
  let flush_li = engine
    .on_hash_raw_write(&mut txn, key, &field_li)
    .await
    .map_err(IndexError::Search)?;
  txn
    .commit()
    .await
    .map_err(|err| IndexError::Store(StoreError::from(err)))?;
  flush_named(&engine, &flush_li).await
}

/// Refreshes the search documents of one JSON key.
///
/// The schema generation read keeps the no-index path free of a full document
/// deserialization; a key claimed by an index is parsed once and written through
/// the transactional hook, then every touched vector index is flushed.
pub(crate) async fn sync_json_write<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  key: &[u8],
) -> CoreResult<(), IndexError> {
  if !schema_present(ctx).await? {
    return Ok(());
  }
  let store = ctx.open().map_err(IndexError::Store)?;
  let doc = match store.json_load(key).await {
    Ok(Some(doc)) => doc,
    Ok(None) => return sync_delete(ctx, key).await,
    Err(StoreError::WrongType) => return Ok(()),
    Err(err) => return Err(IndexError::Store(err)),
  };
  let engine = ctx.open_search();
  if matching_index_li(&engine, key, OnKind::Json)
    .await?
    .is_empty()
  {
    return Ok(());
  }
  let mut txn = store.begin_txn().await.map_err(IndexError::Store)?;
  let flush_li = engine
    .on_json_write(&mut txn, key, doc.as_bytes())
    .await
    .map_err(IndexError::Search)?;
  txn
    .commit()
    .await
    .map_err(|err| IndexError::Store(StoreError::from(err)))?;
  flush_named(&engine, &flush_li).await
}

/// Removes one key from every index that claims it.
///
/// The removal runs per index through `SearchIndex::remove_key` instead of the
/// blanket `on_key_delete` hook: a key that was never indexed changes no row,
/// so the read-only transaction can be dropped before a commit that would lack
/// a primary key.
pub(crate) async fn sync_delete<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  key: &[u8],
) -> CoreResult<(), IndexError> {
  if !schema_present(ctx).await? {
    return Ok(());
  }
  let engine = ctx.open_search();
  let name_li = engine.ft_list().await.map_err(IndexError::Search)?;
  if name_li.is_empty() {
    return Ok(());
  }
  let store = ctx.open().map_err(IndexError::Store)?;
  let mut index_li = Vec::with_capacity(name_li.len());
  for name in name_li {
    let index = engine.index(&name).await.map_err(IndexError::Search)?;
    if index.schema().matches_prefix(key) {
      index_li.push(index);
    }
  }
  if index_li.is_empty() {
    return Ok(());
  }
  let mut txn = store.begin_txn().await.map_err(IndexError::Store)?;
  let mut changed = false;
  for index in &index_li {
    changed |= index
      .remove_key(&mut txn, key, TimeoutBudget::empty())
      .await
      .map_err(IndexError::Search)?;
  }
  // An empty transaction has no primary key to commit, so a key that was never
  // indexed simply drops the read-only transaction.
  if changed {
    txn
      .commit()
      .await
      .map_err(|err| IndexError::Store(StoreError::from(err)))?;
  }
  for index in &index_li {
    engine
      .flush_index(index)
      .await
      .map_err(IndexError::Search)?;
  }
  Ok(())
}

/// Refreshes one key according to its current container type.
pub(crate) async fn sync_key<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  key: &[u8],
) -> CoreResult<(), IndexError> {
  let store = ctx.open().map_err(IndexError::Store)?;
  match store.type_of(key).await.map_err(IndexError::Store)? {
    Some(ValkeyType::Hash) => sync_hash_write(ctx, key).await,
    Some(ValkeyType::Json) => sync_json_write(ctx, key).await,
    _ => sync_delete(ctx, key).await,
  }
}

/// Whether the bound database has ever registered a search index.
///
/// The generation row is the same fence the search write hooks consult, so a
/// missing row proves that no index can claim the key and the caller skips the
/// record scan entirely.
async fn schema_present<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
) -> CoreResult<bool, IndexError> {
  let store = ctx.open().map_err(IndexError::Store)?;
  let engine = ctx.open_search();
  let txn = store.begin_txn().await.map_err(IndexError::Store)?;
  let present = txn
    .get(&engine.key().schema_gen_key())
    .await
    .map_err(|err| IndexError::Store(StoreError::from(err)))?
    .is_some();
  Ok(present)
}

/// Every registered index of `on` that claims `key`.
async fn matching_index_li<B: KvClient + 'static>(
  engine: &SearchHandle<B>,
  key: &[u8],
  on: OnKind,
) -> CoreResult<Vec<SearchIndex>, IndexError> {
  let name_li = engine.ft_list().await.map_err(IndexError::Search)?;
  let mut index_li = Vec::with_capacity(name_li.len());
  for name in name_li {
    let index = engine.index(&name).await.map_err(IndexError::Search)?;
    if index.on() == on && index.schema().matches_prefix(key) {
      index_li.push(index);
    }
  }
  Ok(index_li)
}

/// Flushes the pending HNSW merges of every named index returned by a hook.
async fn flush_named<B: KvClient + 'static>(
  engine: &SearchHandle<B>,
  name_li: &[Box<str>],
) -> CoreResult<(), IndexError> {
  for name in name_li {
    let index = engine.index(name).await.map_err(IndexError::Search)?;
    engine
      .flush_index(&index)
      .await
      .map_err(IndexError::Search)?;
  }
  Ok(())
}

/// Writes the shared `OK` status.
fn ok(sink: &mut ReplySink<'_>) -> Result<bool> {
  sink.status(b"OK")?;
  Ok(true)
}

/// Writes one search engine error as a RESP error reply.
pub(crate) fn search_err(sink: &mut ReplySink<'_>, err: SearchError) -> Result<bool> {
  let body = format!("ERR {err}").into_bytes();
  sink.error_body(&body)?;
  Ok(true)
}

/// Writes one index maintenance failure as a RESP error reply.
pub(crate) fn index_err(sink: &mut ReplySink<'_>, err: IndexError) -> Result<bool> {
  let body = err.body();
  sink.error_body(&body)?;
  Ok(true)
}

/// Parses one optional UTF-8 argument.
fn text(raw: &[u8]) -> Option<&str> {
  from_utf8(raw).ok()
}

/// Parses one argument list into UTF-8 strings.
fn str_li(arg_li: &[Vec<u8>]) -> Option<Vec<&str>> {
  arg_li.iter().map(|raw| text(raw)).collect()
}
