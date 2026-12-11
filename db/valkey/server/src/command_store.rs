//! Shared data-command dispatch helpers and server-wide commands.
//!
//! Every data family lives in its own command module; this file only keeps the
//! argument parsers, the reply error mapping and the dispatch order shared by
//! those modules, plus the commands that do not touch a logical database.

use core::str::from_utf8;
use std::{
  rc::Rc,
  time::{Instant, SystemTime, UNIX_EPOCH},
};

use anydb_base::{DatabaseId, Error as BaseError, TimeoutBudget, TimeoutKind};
use anydb_kv::KvClient;
use anydb_valkey_proto::RespVersion;
use anydb_valkey_queue::Error as QueueError;
use anydb_valkey_store::{Error as StoreError, KeyValue, ValkeyStore, ZLexBound, ZScoreBound};
use hio_sync::AbortToken;
use itoa::Buffer as ItoaBuffer;
use zmij::Buffer as ZmijBuffer;

use crate::{
  acl_category::{CommandCategory, command_category_li},
  backend::StoreCtx,
  command_bitmap::exec_bitmap_cmd,
  command_geo_hll::exec_geo_hll_cmd,
  command_hash::exec_hash_cmd,
  command_json::exec_json_cmd,
  command_key::exec_key_cmd,
  command_list::exec_list_cmd,
  command_search::exec_search_cmd,
  command_set::exec_set_cmd,
  command_stream::exec_stream_cmd,
  command_string::exec_string_cmd,
  command_zset::exec_zset_cmd,
  error::{Error, Result},
  reply::{ReplySink, arity_err_body, queue_err_body, store_err_body},
  search_hook::SearchHook,
};

/// Maximum logical database count advertised via `CONFIG GET databases`.
const MAX_DATABASES_TEXT: &[u8] = b"4294967295";
/// Reply of a database identifier outside the configured bound.
pub(crate) const DB_INDEX_RANGE: &[u8] = b"ERR DB index is out of range";
/// Reply of one command denied on the selected destination database.
const NOPERM_DB: &[u8] = b"NOPERM this user has no permissions to access the selected database";

/// Whether one optional `ASYNC` or `SYNC` argument is valid.
fn valid_flush_mode(raw: Option<&Vec<u8>>) -> bool {
  raw.is_none_or(|mode| mode.eq_ignore_ascii_case(b"ASYNC") || mode.eq_ignore_ascii_case(b"SYNC"))
}

/// Writes a protocol-safe command arity error reply.
pub(crate) fn arity_err(sink: &mut ReplySink<'_>, name: &[u8]) -> Result<bool> {
  sink.error_body(&arity_err_body(name))?;
  Ok(true)
}

/// Writes a generic syntax error reply.
pub(crate) fn syntax_err(sink: &mut ReplySink<'_>) -> Result<bool> {
  sink.error_body(b"ERR syntax error")?;
  Ok(true)
}

/// Maps one storage layer error onto the matching RESP error string.
pub(crate) fn store_err(sink: &mut ReplySink<'_>, err: StoreError) -> Result<bool> {
  sink.error_body(&store_err_body(err))?;
  Ok(true)
}

/// Maps one queue engine error onto the matching RESP error string.
pub(crate) fn queue_err(sink: &mut ReplySink<'_>, err: QueueError) -> Result<bool> {
  sink.error_body(&queue_err_body(err))?;
  Ok(true)
}

/// Opens the secondary-index hook of the current command.
pub(crate) fn open_hook<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  sink: &mut ReplySink<'_>,
) -> Result<Option<SearchHook<B>>> {
  match ctx.search_hook() {
    Ok(hook) => Ok(Some(hook)),
    Err(err) => {
      store_err(sink, err)?;
      Ok(None)
    }
  }
}

/// Writes one unsigned counter as an integer reply, saturating at `i64::MAX`.
pub(crate) fn integer_reply(sink: &mut ReplySink<'_>, raw: u64) -> Result<bool> {
  sink.integer(i64::try_from(raw).unwrap_or(i64::MAX))?;
  Ok(true)
}

/// Writes one boolean as an integer reply.
pub(crate) fn bool_reply(sink: &mut ReplySink<'_>, ok: bool) -> Result<bool> {
  sink.integer(i64::from(ok))?;
  Ok(true)
}

/// Parses a strict signed 64-bit integer.
pub(crate) fn parse_i64(raw: &[u8]) -> Option<i64> {
  from_utf8(raw).ok()?.parse::<i64>().ok()
}

/// Parses a strict unsigned 64-bit integer.
pub(crate) fn parse_u64(raw: &[u8]) -> Option<u64> {
  from_utf8(raw).ok()?.parse::<u64>().ok()
}

/// Parses a Valkey floating-point argument, including `-inf`, `inf`, `+inf`.
pub(crate) fn parse_f64(raw: &[u8]) -> Option<f64> {
  let val = if raw.eq_ignore_ascii_case(b"-inf") {
    f64::NEG_INFINITY
  } else if raw.eq_ignore_ascii_case(b"+inf") || raw.eq_ignore_ascii_case(b"inf") {
    f64::INFINITY
  } else {
    from_utf8(raw).ok()?.parse::<f64>().ok()?
  };
  if val.is_nan() { None } else { Some(val) }
}

/// Formats a floating-point value like Valkey (`-0` becomes `"0"`).
pub(crate) fn format_f64(val: f64) -> String {
  if val == 0.0 {
    String::from("0")
  } else if val == f64::INFINITY {
    String::from("inf")
  } else if val == f64::NEG_INFINITY {
    String::from("-inf")
  } else if val.fract() == 0.0 && val.abs() < 9_007_199_254_740_992.0 {
    let mut buf = ItoaBuffer::new();
    String::from(buf.format(val as i64))
  } else {
    let mut buf = ZmijBuffer::new();
    String::from(buf.format(val))
  }
}

/// Read-only `JSON.*` commands.
const JSON_READ_CMD_LI: [&[u8]; 10] = [
  b"JSON.GET",
  b"JSON.MGET",
  b"JSON.TYPE",
  b"JSON.STRLEN",
  b"JSON.ARRLEN",
  b"JSON.ARRINDEX",
  b"JSON.OBJKEYS",
  b"JSON.OBJLEN",
  b"JSON.RESP",
  b"JSON.DEBUG",
];

/// Read-only `FT.*` commands.
const FT_READ_CMD_LI: [&[u8]; 7] = [
  b"FT.SEARCH",
  b"FT.AGGREGATE",
  b"FT.INFO",
  b"FT._LIST",
  b"FT.EXPLAIN",
  b"FT.EXPLAINCLI",
  b"FT.TAGVALS",
];

/// Whether `name` (with `arg_li`) is safe to run under `FCALL_RO` / read-only context.
pub(crate) fn is_read_only_cmd(name: &[u8], arg_li: &[Vec<u8>]) -> bool {
  if name.eq_ignore_ascii_case(b"CONFIG") {
    return arg_li
      .first()
      .is_some_and(|sub| sub.eq_ignore_ascii_case(b"GET"));
  }
  if name.eq_ignore_ascii_case(b"ZLEXCOUNT") || name.eq_ignore_ascii_case(b"TIME") {
    return true;
  }
  if JSON_READ_CMD_LI
    .iter()
    .any(|cmd| name.eq_ignore_ascii_case(cmd))
    || FT_READ_CMD_LI
      .iter()
      .any(|cmd| name.eq_ignore_ascii_case(cmd))
  {
    return true;
  }
  let category_li = command_category_li(name);
  !category_li.is_empty()
    && !category_li.contains(CommandCategory::Write)
    && !category_li.contains(CommandCategory::Dangerous)
}

/// Opens the cached store of one command, writing any open error.
pub(crate) fn open<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  sink: &mut ReplySink<'_>,
) -> Result<Option<Rc<ValkeyStore<B>>>> {
  match ctx.open() {
    Ok(handle) => Ok(Some(handle)),
    Err(err) => {
      store_err(sink, err)?;
      Ok(None)
    }
  }
}

/// Parses alternating key/value arguments.
pub(crate) fn parse_kv_pair_li(arg_li: &[Vec<u8>]) -> Vec<KeyValue> {
  arg_li
    .as_chunks::<2>()
    .0
    .iter()
    .map(|[key, val]| (key.clone(), val.clone()))
    .collect()
}

/// Parses one sorted-set score bound.
pub(crate) fn parse_score_bound(raw: &[u8]) -> Option<ZScoreBound> {
  if raw.eq_ignore_ascii_case(b"-inf") {
    return Some(ZScoreBound::NegInf);
  }
  if raw.eq_ignore_ascii_case(b"+inf") || raw.eq_ignore_ascii_case(b"inf") {
    return Some(ZScoreBound::PosInf);
  }
  if let Some(rest) = raw.strip_prefix(b"(") {
    return parse_f64(rest).map(ZScoreBound::Excl);
  }
  parse_f64(raw).map(ZScoreBound::Incl)
}

/// Parses one sorted-set lexicographic bound.
pub(crate) fn parse_lex_bound(raw: &[u8]) -> Option<ZLexBound> {
  if raw == b"-" {
    return Some(ZLexBound::NegInf);
  }
  if raw == b"+" {
    return Some(ZLexBound::PosInf);
  }
  if let Some(rest) = raw.strip_prefix(b"[") {
    return Some(ZLexBound::Incl(rest.to_vec()));
  }
  if let Some(rest) = raw.strip_prefix(b"(") {
    return Some(ZLexBound::Excl(rest.to_vec()));
  }
  None
}

/// Parses one `LEFT` or `RIGHT` list side as `true` for the left end.
pub(crate) fn parse_list_side(raw: &[u8]) -> Option<bool> {
  if raw.eq_ignore_ascii_case(b"LEFT") {
    Some(true)
  } else if raw.eq_ignore_ascii_case(b"RIGHT") {
    Some(false)
  } else {
    None
  }
}

/// Parses one `MIN` or `MAX` sorted-set side as `true` for the minimum.
pub(crate) fn parse_zset_side(raw: &[u8]) -> Option<bool> {
  if raw.eq_ignore_ascii_case(b"MIN") {
    Some(true)
  } else if raw.eq_ignore_ascii_case(b"MAX") {
    Some(false)
  } else {
    None
  }
}

/// Directional token projection of one multi-pop command.
pub(crate) type SideParse = fn(&[u8]) -> Option<bool>;

/// Parsed `numkeys key... <side> [COUNT n]` group.
pub(crate) type MPopArg = (Vec<Vec<u8>>, bool, Option<i64>);

/// Parses `numkeys key [key...] <side> [COUNT count]`.
///
/// `side` projects the directional token onto `true` for the smallest or
/// leftmost end. The count is `None` when the clause is absent and always
/// strictly positive when present.
pub(crate) fn parse_mpop(arg_li: &[Vec<u8>], side: SideParse) -> Option<MPopArg> {
  let num_key = usize::try_from(parse_i64(arg_li.first()?)?).ok()?;
  if num_key == 0 {
    return None;
  }
  let key_li = arg_li.get(1..=num_key)?.to_vec();
  let end = side(arg_li.get(num_key + 1)?)?;
  let count = match arg_li.get(num_key + 2..)? {
    [] => None,
    [flag, raw] if flag.eq_ignore_ascii_case(b"COUNT") => {
      let cnt = parse_i64(raw)?;
      if cnt <= 0 {
        return None;
      }
      Some(cnt)
    }
    _ => return None,
  };
  Some((key_li, end, count))
}

/// Parses one strictly positive `COUNT` value or reports the protocol error.
///
/// Returns `Ok(None)` after writing the error reply.
pub(crate) fn parse_positive_count(
  raw: Option<&Vec<u8>>,
  sink: &mut ReplySink<'_>,
) -> Result<Option<usize>> {
  let Some(raw) = raw else {
    sink.error_body(b"ERR syntax error")?;
    return Ok(None);
  };
  let Some(count) = parse_i64(raw) else {
    sink.error_body(b"ERR value is not an integer or out of range")?;
    return Ok(None);
  };
  if count <= 0 {
    sink.error_body(b"ERR COUNT must be > 0")?;
    return Ok(None);
  }
  Ok(Some(usize::try_from(count).unwrap_or(usize::MAX)))
}

/// Encodes one opaque scan cursor as the decimal-or-hex bulk string of the wire.
pub(crate) fn cursor_text(part_li: &[&[u8]]) -> Vec<u8> {
  let mut out = Vec::with_capacity(part_li.iter().map(|part| part.len() * 2 + 1).sum());
  for (idx, part) in part_li.iter().enumerate() {
    if idx > 0 {
      out.push(b'-');
    }
    for byte in *part {
      out.push(hex_digit(byte >> 4));
      out.push(hex_digit(byte & 0x0F));
    }
  }
  out
}

/// Decodes one opaque scan cursor produced by [`cursor_text`].
///
/// `0` is the start sentinel; an empty part decodes to an empty byte string.
pub(crate) fn cursor_decode(raw: &[u8]) -> Option<Vec<Vec<u8>>> {
  if raw == b"0" {
    return Some(Vec::new());
  }
  let mut out = Vec::new();
  for chunk in raw.split(|byte| *byte == b'-') {
    if !chunk.len().is_multiple_of(2) {
      return None;
    }
    let mut part = Vec::with_capacity(chunk.len() / 2);
    let mut idx = 0_usize;
    while idx < chunk.len() {
      let high = hex_value(chunk[idx])?;
      let low = hex_value(chunk[idx + 1])?;
      part.push((high << 4) | low);
      idx += 2;
    }
    out.push(part);
  }
  Some(out)
}

/// Lowercase hexadecimal digit of one nibble.
fn hex_digit(nibble: u8) -> u8 {
  match nibble {
    0..=9 => b'0' + nibble,
    _ => b'a' + (nibble - 10),
  }
}

/// Nibble value of one hexadecimal digit.
fn hex_value(raw: u8) -> Option<u8> {
  match raw {
    b'0'..=b'9' => Some(raw - b'0'),
    b'a'..=b'f' => Some(raw - b'a' + 10),
    b'A'..=b'F' => Some(raw - b'A' + 10),
    _ => None,
  }
}

/// Executes one string, key, hash, set, sorted-set, bitmap, HLL, geo, list or
/// stream command.
///
/// The caller races this future against the statement budget and abort token,
/// so a storage round trip in flight is interrupted instead of waiting for the
/// backend to answer.
pub(crate) async fn exec_data_cmd<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  name: &[u8],
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
  budget: TimeoutBudget,
  abort: &AbortToken,
) -> Result<bool> {
  check_cancel(budget, abort)?;
  if exec_server_cmd(ctx, name, arg_li, sink).await? {
    return Ok(true);
  }
  if exec_string_cmd(ctx, name, arg_li, sink).await? {
    return Ok(true);
  }
  if exec_key_cmd(ctx, name, arg_li, sink).await? {
    return Ok(true);
  }
  if exec_hash_cmd(ctx, name, arg_li, sink).await? {
    return Ok(true);
  }
  if exec_set_cmd(ctx, name, arg_li, sink).await? {
    return Ok(true);
  }
  if exec_zset_cmd(ctx, name, arg_li, sink).await? {
    return Ok(true);
  }
  if exec_bitmap_cmd(ctx, name, arg_li, sink).await? {
    return Ok(true);
  }
  if exec_geo_hll_cmd(ctx, name, arg_li, sink).await? {
    return Ok(true);
  }
  if exec_list_cmd(ctx, name, arg_li, sink).await? {
    return Ok(true);
  }
  if exec_stream_cmd(ctx, name, arg_li, sink).await? {
    return Ok(true);
  }
  if exec_json_cmd(ctx, name, arg_li, sink).await? {
    return Ok(true);
  }
  exec_search_cmd(ctx, name, arg_li, sink).await
}

/// Rejects one command whose statement budget already expired or was aborted.
fn check_cancel(budget: TimeoutBudget, abort: &AbortToken) -> Result<()> {
  if abort.is_aborted() {
    return Err(Error::Base(BaseError::Canceled));
  }
  if budget
    .remaining_dur(Instant::now())
    .is_some_and(|remaining| remaining.is_zero())
  {
    return Err(Error::Base(BaseError::Timeout(TimeoutKind::Statement)));
  }
  Ok(())
}

async fn exec_server_cmd<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  name: &[u8],
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  if name.eq_ignore_ascii_case(b"TIME") {
    if !arg_li.is_empty() {
      return arity_err(sink, b"TIME");
    }
    let now = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .unwrap_or_default();
    let mut sec_buf = ItoaBuffer::new();
    let mut us_buf = ItoaBuffer::new();
    let secs = sec_buf.format(now.as_secs());
    let micros = us_buf.format(now.subsec_micros());
    sink.array_len(2)?;
    sink.bulk(Some(secs.as_bytes()))?;
    sink.bulk(Some(micros.as_bytes()))?;
    sink.end()?;
    return Ok(true);
  }
  if name.eq_ignore_ascii_case(b"CONFIG") {
    let Some(sub) = arg_li.first() else {
      return arity_err(sink, b"CONFIG");
    };
    // Parse the subcommand before the argument count so `CONFIG SET` reports
    // the stateless-cluster rejection instead of a misleading arity error.
    if sub.eq_ignore_ascii_case(b"SET") {
      sink.error_body(b"ERR CONFIG SET is disabled in stateless cluster mode")?;
      return Ok(true);
    }
    let [_, pat] = arg_li else {
      return arity_err(sink, b"CONFIG");
    };
    if !sub.eq_ignore_ascii_case(b"GET") {
      sink.error_body(b"ERR unknown CONFIG subcommand")?;
      return Ok(true);
    }
    let match_db = pat.eq_ignore_ascii_case(b"databases") || pat == b"*";
    if sink.version() == RespVersion::Resp3 {
      sink.map_len(usize::from(match_db))?;
    } else {
      sink.array_len(if match_db { 2 } else { 0 })?;
    }
    if match_db {
      sink.bulk(Some(b"databases"))?;
      let max_databases = ctx.backend.max_databases();
      if max_databases == 0 {
        sink.bulk(Some(MAX_DATABASES_TEXT))?;
      } else {
        let mut buf = ItoaBuffer::new();
        sink.bulk(Some(buf.format(max_databases).as_bytes()))?;
      }
    }
    sink.end()?;
    return Ok(true);
  }
  if name.eq_ignore_ascii_case(b"FLUSHDB") {
    if arg_li.len() > 1 {
      return arity_err(sink, b"FLUSHDB");
    }
    if !valid_flush_mode(arg_li.first()) {
      return syntax_err(sink);
    }
    let handle = match ctx.open() {
      Ok(handle) => handle,
      Err(err) => return store_err(sink, err),
    };
    if let Err(err) = handle.flush_db().await {
      return store_err(sink, err);
    }
    // The rotation already moved every user, search and GC row to the new
    // physical database; only the per-core caches and watch stamps remain.
    ctx.backend.invalidate_db(ctx.tenant_id, ctx.db_id);
    ctx.touch_watch_db(ctx.db_id);
    sink.status(b"OK")?;
    return Ok(true);
  }
  if name.eq_ignore_ascii_case(b"FLUSHALL") {
    if arg_li.len() > 1 {
      return arity_err(sink, b"FLUSHALL");
    }
    if !valid_flush_mode(arg_li.first()) {
      return syntax_err(sink);
    }
    return match ctx.backend.flush_all(ctx.tenant_id).await {
      Ok(()) => {
        ctx.touch_watch_tenant();
        sink.status(b"OK")?;
        Ok(true)
      }
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"SWAPDB") {
    let [raw_first, raw_second] = arg_li else {
      return arity_err(sink, b"SWAPDB");
    };
    let (Some(first), Some(second)) = (parse_u64(raw_first), parse_u64(raw_second)) else {
      sink.error_body(b"ERR invalid DB index")?;
      return Ok(true);
    };
    if !ctx.backend.db_in_range(first) || !ctx.backend.db_in_range(second) {
      sink.error_body(DB_INDEX_RANGE)?;
      return Ok(true);
    }
    if !ctx.policy.allows_db(first) || !ctx.policy.allows_db(second) {
      sink.error_body(NOPERM_DB)?;
      return Ok(true);
    }
    let db1 = DatabaseId::new(first);
    let db2 = DatabaseId::new(second);
    if let Err(err) = ctx.backend.ensure_db(ctx.tenant_id, db1, false).await {
      return store_err(sink, err);
    }
    if let Err(err) = ctx.backend.ensure_db(ctx.tenant_id, db2, false).await {
      return store_err(sink, err);
    }
    let handle = match ctx.open() {
      Ok(handle) => handle,
      Err(err) => return store_err(sink, err),
    };
    if let Err(err) = handle.swap_db(db1, db2).await {
      return store_err(sink, err);
    }
    ctx.backend.invalidate_db(ctx.tenant_id, db1);
    ctx.backend.invalidate_db(ctx.tenant_id, db2);
    ctx.touch_watch_db(db1);
    ctx.touch_watch_db(db2);
    sink.status(b"OK")?;
    return Ok(true);
  }
  if name.eq_ignore_ascii_case(b"DBSIZE") {
    if !arg_li.is_empty() {
      return arity_err(sink, b"DBSIZE");
    }
    let handle = match ctx.open() {
      Ok(handle) => handle,
      Err(err) => return store_err(sink, err),
    };
    return match handle.db_size().await {
      Ok(cnt) => integer_reply(sink, cnt),
      Err(err) => store_err(sink, err),
    };
  }
  Ok(false)
}
