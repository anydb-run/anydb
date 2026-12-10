//! Valkey string, key, hash and server command dispatch over [`ValkeyStore`].

use core::str::from_utf8;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use anydb_base::{Error as BaseError, TimeoutBudget, TimeoutKind};
use anydb_kv::KvClient;
use anydb_valkey_proto::RespVersion;
use anydb_valkey_store::{Error as StoreError, Expire, KeyValue, SetCfg};
use hio_sync::AbortToken;
use itoa::Buffer as ItoaBuffer;
use zmij::Buffer as ZmijBuffer;

use crate::{
  acl_category::{CommandCategory, command_category_li},
  backend::StoreCtx,
  command_set::exec_set_cmd,
  command_zset::exec_zset_cmd,
  error::{Error, Result},
  reply::{ReplySink, arity_err_body, store_err_body},
};

/// Maximum logical database count advertised via `CONFIG GET databases`.
const MAX_DATABASES_TEXT: &[u8] = b"4294967295";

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

/// Formats a floating-point score like Valkey (`-0` becomes `"0"`).
pub(crate) fn format_f64(val: f64) -> String {
  if val == 0.0 {
    String::from("0")
  } else if val == f64::INFINITY {
    String::from("inf")
  } else if val == f64::NEG_INFINITY {
    String::from("-inf")
  } else {
    let mut buf = ZmijBuffer::new();
    String::from(buf.format(val))
  }
}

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
  let category_li = command_category_li(name);
  !category_li.is_empty()
    && !category_li.contains(CommandCategory::Write)
    && !category_li.contains(CommandCategory::Dangerous)
}

/// Executes one string, key, hash, sorted-set or server command.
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
  if exec_string_key_cmd(ctx, name, arg_li, sink).await? {
    return Ok(true);
  }
  if exec_hash_cmd(ctx, name, arg_li, sink).await? {
    return Ok(true);
  }
  if exec_set_cmd(ctx, name, arg_li, sink).await? {
    return Ok(true);
  }
  exec_zset_cmd(ctx, name, arg_li, sink).await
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
    let [sub, pat] = arg_li else {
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
      sink.bulk(Some(MAX_DATABASES_TEXT))?;
    }
    sink.end()?;
    return Ok(true);
  }
  if name.eq_ignore_ascii_case(b"FLUSHDB") {
    if arg_li.len() > 1 {
      return arity_err(sink, b"FLUSHDB");
    }
    let handle = match ctx.open() {
      Ok(handle) => handle,
      Err(err) => return store_err(sink, err),
    };
    return match handle.flush_db().await {
      Ok(_) => {
        sink.status(b"OK")?;
        Ok(true)
      }
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"FLUSHALL") {
    if arg_li.len() > 1 {
      return arity_err(sink, b"FLUSHALL");
    }
    return match ctx.backend.flush_all(ctx.tenant_id).await {
      Ok(()) => {
        sink.status(b"OK")?;
        Ok(true)
      }
      Err(err) => store_err(sink, err),
    };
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
      Ok(cnt) => {
        sink.integer(i64::try_from(cnt).unwrap_or(i64::MAX))?;
        Ok(true)
      }
      Err(err) => store_err(sink, err),
    };
  }
  Ok(false)
}

fn parse_kv_pair_li(arg_li: &[Vec<u8>]) -> Vec<KeyValue> {
  arg_li
    .as_chunks::<2>()
    .0
    .iter()
    .map(|[k, v]| (k.clone(), v.clone()))
    .collect()
}

async fn exec_string_key_cmd<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  name: &[u8],
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  if name.eq_ignore_ascii_case(b"GET") {
    let [key] = arg_li else {
      return arity_err(sink, b"GET");
    };
    let handle = match ctx.open() {
      Ok(handle) => handle,
      Err(err) => return store_err(sink, err),
    };
    return match handle.get(key).await {
      Ok(Some(val)) => {
        sink.bulk(Some(&val))?;
        Ok(true)
      }
      Ok(None) => {
        sink.null()?;
        Ok(true)
      }
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"SET") {
    return cmd_set(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"MGET") {
    if arg_li.is_empty() {
      return arity_err(sink, b"MGET");
    }
    let handle = match ctx.open() {
      Ok(handle) => handle,
      Err(err) => return store_err(sink, err),
    };
    return match handle.mget(arg_li).await {
      Ok(val_li) => {
        sink.array_len(val_li.len())?;
        for val in val_li {
          sink.bulk(val.as_deref())?;
        }
        sink.end()?;
        Ok(true)
      }
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"MSET") {
    if arg_li.is_empty() || !arg_li.len().is_multiple_of(2) {
      return arity_err(sink, b"MSET");
    }
    let pair_li = parse_kv_pair_li(arg_li);
    let handle = match ctx.open() {
      Ok(handle) => handle,
      Err(err) => return store_err(sink, err),
    };
    return match handle.mset(&pair_li).await {
      Ok(()) => {
        sink.status(b"OK")?;
        Ok(true)
      }
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"INCR") || name.eq_ignore_ascii_case(b"DECR") {
    let dec = name.eq_ignore_ascii_case(b"DECR");
    let cmd_name = if dec { b"DECR".as_slice() } else { b"INCR" };
    let [key] = arg_li else {
      return arity_err(sink, cmd_name);
    };
    let handle = match ctx.open() {
      Ok(handle) => handle,
      Err(err) => return store_err(sink, err),
    };
    let res = if dec {
      handle.decr(key).await
    } else {
      handle.incr(key).await
    };
    return match res {
      Ok(val) => {
        sink.integer(val)?;
        Ok(true)
      }
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"INCRBY") || name.eq_ignore_ascii_case(b"DECRBY") {
    let dec = name.eq_ignore_ascii_case(b"DECRBY");
    let cmd_name = if dec { b"DECRBY".as_slice() } else { b"INCRBY" };
    let [key, raw_delta] = arg_li else {
      return arity_err(sink, cmd_name);
    };
    let Some(delta) = parse_i64(raw_delta) else {
      sink.error_body(b"ERR value is not an integer or out of range")?;
      return Ok(true);
    };
    let handle = match ctx.open() {
      Ok(handle) => handle,
      Err(err) => return store_err(sink, err),
    };
    let res = if dec {
      handle.decr_by(key, delta).await
    } else {
      handle.incr_by(key, delta).await
    };
    return match res {
      Ok(val) => {
        sink.integer(val)?;
        Ok(true)
      }
      Err(err) => store_err(sink, err),
    };
  }
  exec_key_meta_cmd(ctx, name, arg_li, sink).await
}

async fn exec_key_meta_cmd<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  name: &[u8],
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  if name.eq_ignore_ascii_case(b"DEL") || name.eq_ignore_ascii_case(b"UNLINK") {
    if arg_li.is_empty() {
      return arity_err(sink, name);
    }
    let handle = match ctx.open() {
      Ok(handle) => handle,
      Err(err) => return store_err(sink, err),
    };
    return match handle.del(arg_li).await {
      Ok(cnt) => {
        sink.integer(i64::try_from(cnt).unwrap_or(i64::MAX))?;
        Ok(true)
      }
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"EXISTS") {
    if arg_li.is_empty() {
      return arity_err(sink, b"EXISTS");
    }
    let handle = match ctx.open() {
      Ok(handle) => handle,
      Err(err) => return store_err(sink, err),
    };
    return match handle.exists(arg_li).await {
      Ok(cnt) => {
        sink.integer(i64::try_from(cnt).unwrap_or(i64::MAX))?;
        Ok(true)
      }
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"TYPE") {
    let [key] = arg_li else {
      return arity_err(sink, b"TYPE");
    };
    let handle = match ctx.open() {
      Ok(handle) => handle,
      Err(err) => return store_err(sink, err),
    };
    return match handle.type_of(key).await {
      Ok(Some(tp)) => {
        sink.status(tp.type_name().as_bytes())?;
        Ok(true)
      }
      Ok(None) => {
        sink.status(b"none")?;
        Ok(true)
      }
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"TTL") || name.eq_ignore_ascii_case(b"PTTL") {
    let p = name.eq_ignore_ascii_case(b"PTTL");
    let [key] = arg_li else {
      return arity_err(sink, name);
    };
    let handle = match ctx.open() {
      Ok(handle) => handle,
      Err(err) => return store_err(sink, err),
    };
    let res = if p {
      handle.pttl(key).await
    } else {
      handle.ttl(key).await
    };
    return match res {
      Ok(val) => {
        sink.integer(val)?;
        Ok(true)
      }
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"EXPIRE") || name.eq_ignore_ascii_case(b"PEXPIRE") {
    let p = name.eq_ignore_ascii_case(b"PEXPIRE");
    let [key, raw_ttl] = arg_li else {
      return arity_err(sink, name);
    };
    let Some(ttl) = parse_i64(raw_ttl) else {
      sink.error_body(b"ERR value is not an integer or out of range")?;
      return Ok(true);
    };
    let handle = match ctx.open() {
      Ok(handle) => handle,
      Err(err) => return store_err(sink, err),
    };
    let res = if p {
      handle.pexpire(key, ttl).await
    } else {
      handle.expire(key, ttl).await
    };
    return match res {
      Ok(ok) => {
        sink.integer(i64::from(ok))?;
        Ok(true)
      }
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"PERSIST") {
    let [key] = arg_li else {
      return arity_err(sink, b"PERSIST");
    };
    let handle = match ctx.open() {
      Ok(handle) => handle,
      Err(err) => return store_err(sink, err),
    };
    return match handle.persist(key).await {
      Ok(ok) => {
        sink.integer(i64::from(ok))?;
        Ok(true)
      }
      Err(err) => store_err(sink, err),
    };
  }
  Ok(false)
}

async fn cmd_set<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let (Some(key), Some(val)) = (arg_li.first(), arg_li.get(1)) else {
    return arity_err(sink, b"SET");
  };
  let mut cfg = SetCfg::default();
  let mut idx = 2_usize;
  while let Some(opt) = arg_li.get(idx) {
    if opt.eq_ignore_ascii_case(b"NX") {
      cfg.nx = true;
      idx += 1;
    } else if opt.eq_ignore_ascii_case(b"XX") {
      cfg.xx = true;
      idx += 1;
    } else if opt.eq_ignore_ascii_case(b"KEEPTTL") {
      cfg.keep_ttl = true;
      idx += 1;
    } else if opt.eq_ignore_ascii_case(b"GET") {
      cfg.get = true;
      idx += 1;
    } else if opt.eq_ignore_ascii_case(b"EX")
      || opt.eq_ignore_ascii_case(b"PX")
      || opt.eq_ignore_ascii_case(b"EXAT")
      || opt.eq_ignore_ascii_case(b"PXAT")
    {
      let Some(raw) = arg_li.get(idx + 1) else {
        return syntax_err(sink);
      };
      let Some(num) = parse_u64(raw) else {
        sink.error_body(b"ERR value is not an integer or out of range")?;
        return Ok(true);
      };
      let expire = if opt.eq_ignore_ascii_case(b"EX") {
        Expire::Ex(num)
      } else if opt.eq_ignore_ascii_case(b"PX") {
        Expire::Px(num)
      } else if opt.eq_ignore_ascii_case(b"EXAT") {
        Expire::ExAt(num)
      } else {
        Expire::PxAt(num)
      };
      cfg.expire = Some(expire);
      idx += 2;
    } else {
      return syntax_err(sink);
    }
  }
  let handle = match ctx.open() {
    Ok(handle) => handle,
    Err(err) => return store_err(sink, err),
  };
  match handle.set(key, val, cfg).await {
    Ok(out) => {
      if cfg.get {
        sink.bulk(out.old.as_deref())?;
      } else if out.applied {
        sink.status(b"OK")?;
      } else {
        sink.null()?;
      }
      Ok(true)
    }
    Err(err) => store_err(sink, err),
  }
}

async fn exec_hash_cmd<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  name: &[u8],
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  if name.eq_ignore_ascii_case(b"HSET") || name.eq_ignore_ascii_case(b"HMSET") {
    let hmset = name.eq_ignore_ascii_case(b"HMSET");
    let Some(key) = arg_li.first() else {
      return arity_err(sink, name);
    };
    let rest = arg_li.get(1..).unwrap_or(&[]);
    if rest.is_empty() || !rest.len().is_multiple_of(2) {
      return arity_err(sink, name);
    }
    let pair_li = parse_kv_pair_li(rest);
    let handle = match ctx.open() {
      Ok(handle) => handle,
      Err(err) => return store_err(sink, err),
    };
    return match handle.hset(key, &pair_li).await {
      Ok(_) if hmset => {
        sink.status(b"OK")?;
        Ok(true)
      }
      Ok(cnt) => {
        sink.integer(i64::try_from(cnt).unwrap_or(i64::MAX))?;
        Ok(true)
      }
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"HSETNX") {
    let [key, field, value] = arg_li else {
      return arity_err(sink, b"HSETNX");
    };
    let handle = match ctx.open() {
      Ok(handle) => handle,
      Err(err) => return store_err(sink, err),
    };
    return match handle.hsetnx(key, field, value).await {
      Ok(ok) => {
        sink.integer(i64::from(ok))?;
        Ok(true)
      }
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"HGET") {
    let [key, field] = arg_li else {
      return arity_err(sink, b"HGET");
    };
    let handle = match ctx.open() {
      Ok(handle) => handle,
      Err(err) => return store_err(sink, err),
    };
    return match handle.hget(key, field).await {
      Ok(Some(val)) => {
        sink.bulk(Some(&val))?;
        Ok(true)
      }
      Ok(None) => {
        sink.null()?;
        Ok(true)
      }
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"HMGET") {
    let Some(key) = arg_li.first() else {
      return arity_err(sink, b"HMGET");
    };
    let field_li = arg_li.get(1..).unwrap_or(&[]);
    if field_li.is_empty() {
      return arity_err(sink, b"HMGET");
    }
    let handle = match ctx.open() {
      Ok(handle) => handle,
      Err(err) => return store_err(sink, err),
    };
    return match handle.hmget(key, field_li).await {
      Ok(val_li) => {
        sink.array_len(val_li.len())?;
        for val in val_li {
          sink.bulk(val.as_deref())?;
        }
        sink.end()?;
        Ok(true)
      }
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"HDEL") {
    let Some(key) = arg_li.first() else {
      return arity_err(sink, b"HDEL");
    };
    let field_li = arg_li.get(1..).unwrap_or(&[]);
    if field_li.is_empty() {
      return arity_err(sink, b"HDEL");
    }
    let handle = match ctx.open() {
      Ok(handle) => handle,
      Err(err) => return store_err(sink, err),
    };
    return match handle.hdel(key, field_li).await {
      Ok(cnt) => {
        sink.integer(i64::try_from(cnt).unwrap_or(i64::MAX))?;
        Ok(true)
      }
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"HEXISTS") {
    let [key, field] = arg_li else {
      return arity_err(sink, b"HEXISTS");
    };
    let handle = match ctx.open() {
      Ok(handle) => handle,
      Err(err) => return store_err(sink, err),
    };
    return match handle.hexists(key, field).await {
      Ok(ok) => {
        sink.integer(i64::from(ok))?;
        Ok(true)
      }
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"HLEN") {
    let [key] = arg_li else {
      return arity_err(sink, b"HLEN");
    };
    let handle = match ctx.open() {
      Ok(handle) => handle,
      Err(err) => return store_err(sink, err),
    };
    return match handle.hlen(key).await {
      Ok(cnt) => {
        sink.integer(i64::try_from(cnt).unwrap_or(i64::MAX))?;
        Ok(true)
      }
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"HKEYS") || name.eq_ignore_ascii_case(b"HVALS") {
    let is_keys = name.eq_ignore_ascii_case(b"HKEYS");
    let [key] = arg_li else {
      return arity_err(sink, name);
    };
    let handle = match ctx.open() {
      Ok(handle) => handle,
      Err(err) => return store_err(sink, err),
    };
    let res = if is_keys {
      handle.hkeys(key).await
    } else {
      handle.hvals(key).await
    };
    return match res {
      Ok(item_li) => {
        sink.bulk_li(item_li)?;
        Ok(true)
      }
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"HGETALL") {
    let [key] = arg_li else {
      return arity_err(sink, b"HGETALL");
    };
    let handle = match ctx.open() {
      Ok(handle) => handle,
      Err(err) => return store_err(sink, err),
    };
    return match handle.hgetall(key).await {
      Ok(pair_li) => {
        if sink.version() == RespVersion::Resp3 {
          sink.map_len(pair_li.len())?;
        } else {
          sink.array_len(pair_li.len().saturating_mul(2))?;
        }
        for (key, val) in pair_li {
          sink.bulk(Some(&key))?;
          sink.bulk(Some(&val))?;
        }
        sink.end()?;
        Ok(true)
      }
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"HINCRBY") {
    let [key, field, raw_delta] = arg_li else {
      return arity_err(sink, b"HINCRBY");
    };
    let Some(delta) = parse_i64(raw_delta) else {
      sink.error_body(b"ERR value is not an integer or out of range")?;
      return Ok(true);
    };
    let handle = match ctx.open() {
      Ok(handle) => handle,
      Err(err) => return store_err(sink, err),
    };
    return match handle.hincrby(key, field, delta).await {
      Ok(val) => {
        sink.integer(val)?;
        Ok(true)
      }
      Err(err) => store_err(sink, err),
    };
  }
  Ok(false)
}
