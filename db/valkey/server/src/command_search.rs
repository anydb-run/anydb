//! `FT.*` command dispatch.
//!
//! Every command reaches one persisted [`SearchEngine`] scope; the wire layer
//! only encodes the reply through [`ReplySink`]. The data commands reconcile
//! the indexes inside their own transaction through
//! [`crate::search_hook::SearchHook`], so a `FT.SEARCH` observes the payload of
//! the write that produced it.

use core::str::from_utf8;

use anydb_base::{Error as BaseError, cpu};
use anydb_kv::KvClient;
use anydb_valkey_proto::RespVersion;
use anydb_valkey_search::{
  AggValue, AggregateReply, CursorReply, Error as SearchError, FieldValue, IndexInfo, OnKind,
  ParamBag, ParamValue, SearchOption, SearchReply,
};
use anydb_valkey_store::Error as StoreError;
use itoa::Buffer as ItoaBuffer;

use crate::{
  command_store::{arity_err, format_f64, parse_i64, syntax_err},
  error::{Error, Result},
  reply::ReplySink,
  store_ctx::StoreCtx,
};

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

/// Option names recognized at the top level of `FT.SEARCH`.
const SEARCH_OPTION_LI: [&str; 15] = [
  "SORTBY",
  "LIMIT",
  "RETURN",
  "LOAD",
  "NOCONTENT",
  "WITHSCORES",
  "SCORER",
  "PARAMS",
  "DIALECT",
  "INKEYS",
  "INFIELDS",
  "NOSTOPWORDS",
  "VERBATIM",
  "FILTER",
  "WITHCURSOR",
];

/// Splits the raw option tail into UTF-8 tokens and the `PARAMS` byte bag.
///
/// The grammar is walked structurally: every clause advances by its own arity,
/// so a `PARAMS` token that is really a `RETURN` field, a `LOAD`/`FILTER`
/// operand or any other clause payload is never mistaken for the parameter
/// clause. `PARAMS` values stay raw bytes so a binary `FLOAT32` vector survives
/// the wire, while every other option must be UTF-8.
fn parse_search_option(opt_raw: &[Vec<u8>]) -> Option<(Vec<&str>, ParamBag)> {
  let mut opt_li = Vec::with_capacity(opt_raw.len());
  let mut bag = ParamBag::new();
  let mut idx = 0_usize;
  while let Some(token) = opt_raw.get(idx) {
    let name = text(token)?;
    if name.eq_ignore_ascii_case("PARAMS") {
      let cnt = parse_usize_arg(opt_raw.get(idx + 1)?)?;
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
    let end = search_clause_end(opt_raw, idx, name)?;
    let clause = opt_raw.get(idx..end)?;
    for token in clause {
      opt_li.push(text(token)?);
    }
    idx = end;
  }
  Some((opt_li, bag))
}

/// One past the last token of the clause starting at `idx`.
///
/// An unknown token consumes only itself, so `SearchOption::parse` reports the
/// precise syntax error instead of this splitter guessing a clause body.
fn search_clause_end(opt_raw: &[Vec<u8>], idx: usize, name: &str) -> Option<usize> {
  let len = opt_raw.len();
  if name.eq_ignore_ascii_case("RETURN") {
    // `RETURN count token...`; without a count the field list runs until the
    // next recognized option.
    return match opt_raw.get(idx + 1) {
      Some(raw) => match parse_usize_arg(raw) {
        Some(cnt) => Some(idx.checked_add(2)?.checked_add(cnt)?.min(len)),
        None => {
          let mut pos = idx + 1;
          while pos < len && !is_search_option(&opt_raw[pos]) {
            pos += 1;
          }
          Some(pos)
        }
      },
      None => Some(len),
    };
  }
  if name.eq_ignore_ascii_case("LOAD") {
    let raw = opt_raw.get(idx + 1)?;
    if raw.as_slice() == b"*" {
      return Some(idx + 2);
    }
    let cnt = parse_usize_arg(raw)?;
    return Some(idx.checked_add(2)?.checked_add(cnt)?.min(len));
  }
  if name.eq_ignore_ascii_case("INKEYS") || name.eq_ignore_ascii_case("INFIELDS") {
    let cnt = parse_usize_arg(opt_raw.get(idx + 1)?)?;
    return Some(idx.checked_add(2)?.checked_add(cnt)?.min(len));
  }
  if name.eq_ignore_ascii_case("FILTER") {
    return Some(idx + 4);
  }
  if name.eq_ignore_ascii_case("LIMIT") {
    return Some(idx + 3);
  }
  if name.eq_ignore_ascii_case("SORTBY") {
    let mut end = idx + 2;
    if opt_raw
      .get(end)
      .is_some_and(|raw| raw.eq_ignore_ascii_case(b"ASC") || raw.eq_ignore_ascii_case(b"DESC"))
    {
      end += 1;
    }
    return Some(end);
  }
  if name.eq_ignore_ascii_case("DIALECT") || name.eq_ignore_ascii_case("SCORER") {
    return Some(idx + 2);
  }
  if name.eq_ignore_ascii_case("WITHCURSOR") {
    let mut end = idx + 1;
    while let Some(raw) = opt_raw.get(end) {
      if raw.eq_ignore_ascii_case(b"COUNT") || raw.eq_ignore_ascii_case(b"MAXIDLE") {
        end += 2;
      } else {
        break;
      }
    }
    return Some(end.min(len));
  }
  Some(idx + 1)
}

/// Whether one raw token starts a recognized `FT.SEARCH` option.
fn is_search_option(raw: &[u8]) -> bool {
  SEARCH_OPTION_LI
    .iter()
    .any(|name| raw.eq_ignore_ascii_case(name.as_bytes()))
}

/// Parses one non-negative count argument.
fn parse_usize_arg(raw: &[u8]) -> Option<usize> {
  usize::try_from(parse_i64(raw)?).ok()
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
    cpu::checkpoint()?;
    sink.bulk(Some(&hit.key))?;
    if opt.with_score {
      sink.bulk(Some(format_f64(hit.score).as_bytes()))?;
    }
    if !opt.no_content {
      put_field_li(sink, &hit.field_li, reply.on)?;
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
    cpu::checkpoint()?;
    sink.bulk(Some(&hit.key))?;
    put_field_li(sink, &hit.field_li, reply.on)?;
  }
  sink.integer(i64::try_from(reply.cursor.unwrap_or(0)).unwrap_or(i64::MAX))?;
  sink.end()?;
  Ok(true)
}

/// Encodes one projected field list as an alternating array.
fn put_field_li(
  sink: &mut ReplySink<'_>,
  field_li: &[(Box<str>, FieldValue)],
  on: OnKind,
) -> Result<()> {
  sink.array_len(field_li.len().saturating_mul(2))?;
  for (name, value) in field_li {
    cpu::checkpoint()?;
    sink.bulk(Some(name.as_bytes()))?;
    match value {
      FieldValue::Text(text) | FieldValue::Tag(text) => sink.bulk(Some(text.as_bytes()))?,
      FieldValue::Number(value) => sink.bulk(Some(format_f64(*value).as_bytes()))?,
      FieldValue::Vector(value) => put_vector(sink, value, on)?,
    }
  }
  sink.end()
}

/// Encodes one vector field: raw FLOAT32 bytes for hashes, bracketed text for
/// JSON documents, matching how each representation stores the value.
fn put_vector(sink: &mut ReplySink<'_>, value: &[f32], on: OnKind) -> Result<()> {
  match on {
    OnKind::Hash => {
      let mut raw = Vec::with_capacity(value.len().saturating_mul(4));
      for item in value {
        raw.extend_from_slice(&item.to_le_bytes());
      }
      sink.bulk(Some(&raw))
    }
    OnKind::Json => {
      let mut text = String::from("[");
      for (index, item) in value.iter().enumerate() {
        if index > 0 {
          text.push(',');
        }
        text.push_str(&format_f64(f64::from(*item)));
      }
      text.push(']');
      sink.bulk(Some(text.as_bytes()))
    }
  }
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
    sink.map_len(12)?;
  } else {
    sink.array_len(24)?;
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
    if spec.kind.vector_dim().is_some() {
      sink.array_len(8)?;
    } else {
      sink.array_len(6)?;
    }
    put_pair(sink, "identifier", spec.name.as_bytes())?;
    put_pair(sink, "attribute", spec.name.as_bytes())?;
    put_pair(sink, "type", spec.kind.name().as_bytes())?;
    if let (Some(dim), Some(metric), Some(algo), Some((m, ef_construction, ef_runtime))) = (
      spec.kind.vector_dim(),
      spec.kind.vector_metric_name(),
      spec.kind.vector_algo().map(|algo| algo.name()),
      spec.kind.vector_hnsw(),
    ) {
      sink.bulk(Some(b"index"))?;
      // dimensions, distance metric, data type and the algorithm parameters.
      sink.array_len(8)?;
      put_pair(sink, "dimensions", itoa_text(dim).as_bytes())?;
      put_pair(sink, "distance_metric", metric.as_bytes())?;
      put_pair(sink, "data_type", b"FLOAT32")?;
      sink.bulk(Some(b"algorithm"))?;
      sink.array_len(8)?;
      put_pair(sink, "name", algo.as_bytes())?;
      put_pair(sink, "m", itoa_text(m).as_bytes())?;
      put_pair(
        sink,
        "ef_construction",
        itoa_text(ef_construction).as_bytes(),
      )?;
      put_pair(sink, "ef_runtime", itoa_text(ef_runtime).as_bytes())?;
      sink.end()?;
      sink.end()?;
    }
    sink.end()?;
  }
  sink.end()?;
  sink.bulk(Some(b"num_docs"))?;
  sink.integer(i64::try_from(info.doc_cnt).unwrap_or(i64::MAX))?;
  sink.bulk(Some(b"num_records"))?;
  sink.integer(i64::try_from(info.row_cnt).unwrap_or(i64::MAX))?;
  // Indexing is synchronous, so every accepted write is already published.
  sink.bulk(Some(b"hash_indexing_failures"))?;
  sink.integer(0)?;
  sink.bulk(Some(b"backfill_in_progress"))?;
  sink.integer(0)?;
  put_pair(sink, "backfill_complete_percent", b"1.0")?;
  sink.bulk(Some(b"mutation_queue_size"))?;
  sink.integer(0)?;
  put_pair(sink, "recent_mutations_queue_delay", b"0 sec")?;
  put_pair(sink, "state", b"ready")?;
  sink.end()?;
  Ok(true)
}

/// Formats one count as decimal text for an `FT.INFO` pair.
fn itoa_text(value: usize) -> String {
  let mut buf = ItoaBuffer::new();
  buf
    .format(u64::try_from(value).unwrap_or(u64::MAX))
    .to_owned()
}

/// Writes one bulk key/value pair.
fn put_pair(sink: &mut ReplySink<'_>, key: &str, value: &[u8]) -> Result<()> {
  sink.bulk(Some(key.as_bytes()))?;
  sink.bulk(Some(value))?;
  Ok(())
}

/// Writes the shared `OK` status.
fn ok(sink: &mut ReplySink<'_>) -> Result<bool> {
  sink.status(b"OK")?;
  Ok(true)
}

/// Writes one search engine error as a RESP error reply.
///
/// A fence mismatch is not a client error: it means another core or node
/// rotated the database after this engine resolved its binding. Propagating it
/// as the store's `DbEpochMismatch` lets the command retry against the
/// refreshed map instead of reporting a spurious failure.
pub(crate) fn search_err(sink: &mut ReplySink<'_>, err: SearchError) -> Result<bool> {
  if matches!(
    err,
    SearchError::Base(BaseError::CpuLimit)
      | SearchError::Store(StoreError::Base(BaseError::CpuLimit))
  ) {
    return Err(Error::Base(BaseError::CpuLimit));
  }
  if matches!(
    err,
    SearchError::DbEpochMismatch | SearchError::Store(StoreError::DbEpochMismatch)
  ) {
    return Err(Error::Store(StoreError::DbEpochMismatch));
  }
  let body = format!("ERR {err}").into_bytes();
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
