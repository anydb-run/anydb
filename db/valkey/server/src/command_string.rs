//! Valkey string command dispatch over [`ValkeyStore`].

use core::result::Result as CoreResult;

use anydb_kv::KvClient;
use anydb_valkey_store::{Expire, GetExOpt, SetCfg};
use ihash::{HashSet, HashSetExt};

use crate::{
  backend::StoreCtx,
  command_search::{index_err, sync_delete},
  command_store::{
    arity_err, bool_reply, format_f64, integer_reply, open, parse_f64, parse_i64, parse_kv_pair_li,
    parse_u64, store_err, syntax_err,
  },
  error::Result,
  reply::ReplySink,
};

/// Executes one string command or returns `false` when `name` is not one.
pub(crate) async fn exec_string_cmd<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  name: &[u8],
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  if name.eq_ignore_ascii_case(b"GET") {
    let Some(handle) = open(ctx, sink)? else {
      return Ok(true);
    };
    let [key] = arg_li else {
      return arity_err(sink, b"GET");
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
  if name.eq_ignore_ascii_case(b"SETNX") {
    let (Some(key), Some(val)) = (arg_li.first(), arg_li.get(1)) else {
      return arity_err(sink, b"SETNX");
    };
    if arg_li.len() != 2 {
      return arity_err(sink, b"SETNX");
    }
    let Some(handle) = open(ctx, sink)? else {
      return Ok(true);
    };
    return match handle
      .set(
        key,
        val,
        SetCfg {
          nx: true,
          ..SetCfg::default()
        },
      )
      .await
    {
      Ok(out) => {
        if out.applied {
          ctx.add_written(val.len());
        }
        bool_reply(sink, out.applied)
      }
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"SETEX") || name.eq_ignore_ascii_case(b"PSETEX") {
    return cmd_setex(ctx, name, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"MGET") {
    if arg_li.is_empty() {
      return arity_err(sink, b"MGET");
    }
    let Some(handle) = open(ctx, sink)? else {
      return Ok(true);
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
  if name.eq_ignore_ascii_case(b"MSET") || name.eq_ignore_ascii_case(b"MSETNX") {
    return cmd_mset(ctx, name, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"GETDEL") {
    let [key] = arg_li else {
      return arity_err(sink, b"GETDEL");
    };
    let Some(handle) = open(ctx, sink)? else {
      return Ok(true);
    };
    // The read and the delete commit in one transaction, so a concurrent
    // writer can never observe the value after it was returned.
    let val = match handle.get_del(key).await {
      Ok(val) => val,
      Err(err) => return store_err(sink, err),
    };
    match val {
      Some(val) => {
        ctx.add_removed(val.len());
        sink.bulk(Some(&val))?;
      }
      None => sink.null()?,
    }
    return Ok(true);
  }
  if name.eq_ignore_ascii_case(b"GETEX") {
    return cmd_getex(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"INCR") || name.eq_ignore_ascii_case(b"DECR") {
    let dec = name.eq_ignore_ascii_case(b"DECR");
    let [key] = arg_li else {
      return arity_err(sink, name);
    };
    let Some(handle) = open(ctx, sink)? else {
      return Ok(true);
    };
    let res = if dec {
      handle.decr(key).await
    } else {
      handle.incr(key).await
    };
    return match res {
      Ok(val) => sink.integer(val).map(|()| true),
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"INCRBY") || name.eq_ignore_ascii_case(b"DECRBY") {
    let dec = name.eq_ignore_ascii_case(b"DECRBY");
    let [key, raw_delta] = arg_li else {
      return arity_err(sink, name);
    };
    let Some(delta) = parse_i64(raw_delta) else {
      sink.error_body(b"ERR value is not an integer or out of range")?;
      return Ok(true);
    };
    let Some(handle) = open(ctx, sink)? else {
      return Ok(true);
    };
    let res = if dec {
      handle.decr_by(key, delta).await
    } else {
      handle.incr_by(key, delta).await
    };
    return match res {
      Ok(val) => sink.integer(val).map(|()| true),
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"INCRBYFLOAT") {
    let [key, raw_delta] = arg_li else {
      return arity_err(sink, b"INCRBYFLOAT");
    };
    let Some(delta) = parse_f64(raw_delta) else {
      sink.error_body(b"ERR value is not a valid float")?;
      return Ok(true);
    };
    let Some(handle) = open(ctx, sink)? else {
      return Ok(true);
    };
    return match handle.incr_by_float(key, delta).await {
      Ok(val) => {
        let text = format_f64(val);
        sink.bulk(Some(text.as_bytes()))?;
        Ok(true)
      }
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"APPEND") {
    let [key, value] = arg_li else {
      return arity_err(sink, b"APPEND");
    };
    let Some(handle) = open(ctx, sink)? else {
      return Ok(true);
    };
    return match handle.append(key, value).await {
      Ok(len) => {
        ctx.add_written(value.len());
        integer_reply(sink, u64::try_from(len).unwrap_or(u64::MAX))
      }
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"GETRANGE") || name.eq_ignore_ascii_case(b"SUBSTR") {
    let [key, raw_start, raw_end] = arg_li else {
      return arity_err(sink, name);
    };
    let (Some(start), Some(end)) = (parse_i64(raw_start), parse_i64(raw_end)) else {
      sink.error_body(b"ERR value is not an integer or out of range")?;
      return Ok(true);
    };
    let Some(handle) = open(ctx, sink)? else {
      return Ok(true);
    };
    return match handle.get_range(key, start, end).await {
      Ok(val) => {
        sink.bulk(Some(&val))?;
        Ok(true)
      }
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"SETRANGE") {
    let [key, raw_off, value] = arg_li else {
      return arity_err(sink, b"SETRANGE");
    };
    let Some(offset) = parse_u64(raw_off).and_then(|off| usize::try_from(off).ok()) else {
      sink.error_body(b"ERR offset is out of range")?;
      return Ok(true);
    };
    let Some(handle) = open(ctx, sink)? else {
      return Ok(true);
    };
    return match handle.set_range(key, offset, value).await {
      Ok(len) => {
        ctx.add_written(value.len());
        integer_reply(sink, u64::try_from(len).unwrap_or(u64::MAX))
      }
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"STRLEN") {
    let [key] = arg_li else {
      return arity_err(sink, b"STRLEN");
    };
    let Some(handle) = open(ctx, sink)? else {
      return Ok(true);
    };
    return match handle.str_len(key).await {
      Ok(len) => integer_reply(sink, u64::try_from(len).unwrap_or(u64::MAX)),
      Err(err) => store_err(sink, err),
    };
  }
  Ok(false)
}

/// Serves `SET key value [NX|XX] [GET] [KEEPTTL] [EX|PX|EXAT|PXAT ttl]`.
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
      cfg.expire = Some(if opt.eq_ignore_ascii_case(b"EX") {
        Expire::Ex(num)
      } else if opt.eq_ignore_ascii_case(b"PX") {
        Expire::Px(num)
      } else if opt.eq_ignore_ascii_case(b"EXAT") {
        Expire::ExAt(num)
      } else {
        Expire::PxAt(num)
      });
      idx += 2;
    } else {
      return syntax_err(sink);
    }
  }
  let Some(handle) = open(ctx, sink)? else {
    return Ok(true);
  };
  match handle.set(key, val, cfg).await {
    Ok(out) => {
      if out.applied {
        let old_len = out.old.as_ref().map_or(0, Vec::len);
        ctx.add_logical(
          i64::try_from(val.len()).unwrap_or(i64::MAX) - i64::try_from(old_len).unwrap_or(i64::MAX),
        );
        // An overwrite can replace an indexed Hash or JSON container, so its
        // search document must leave the engine.
        if let Err(err) = sync_delete(ctx, key).await {
          return index_err(sink, err);
        }
      }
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

/// Serves `SETEX key seconds value` and `PSETEX key milliseconds value`.
async fn cmd_setex<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  name: &[u8],
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let [key, raw_ttl, value] = arg_li else {
    return arity_err(sink, name);
  };
  let Some(ttl) = parse_u64(raw_ttl) else {
    sink.error_body(b"ERR value is not an integer or out of range")?;
    return Ok(true);
  };
  let expire = if name.eq_ignore_ascii_case(b"SETEX") {
    Expire::Ex(ttl)
  } else {
    Expire::Px(ttl)
  };
  let cfg = SetCfg {
    expire: Some(expire),
    ..SetCfg::default()
  };
  let Some(handle) = open(ctx, sink)? else {
    return Ok(true);
  };
  match handle.set(key, value, cfg).await {
    Ok(out) => {
      if out.applied {
        ctx.add_written(value.len());
        if let Err(err) = sync_delete(ctx, key).await {
          return index_err(sink, err);
        }
        sink.status(b"OK")?;
      } else {
        sink.null()?;
      }
      Ok(true)
    }
    Err(err) => store_err(sink, err),
  }
}

/// Serves `MSET` and `MSETNX`.
async fn cmd_mset<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  name: &[u8],
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  if arg_li.is_empty() || !arg_li.len().is_multiple_of(2) {
    return arity_err(sink, name);
  }
  let pair_li = parse_kv_pair_li(arg_li);
  let written: usize = pair_li.iter().map(|(_, val)| val.len()).sum();
  let Some(handle) = open(ctx, sink)? else {
    return Ok(true);
  };
  if name.eq_ignore_ascii_case(b"MSETNX") {
    return match handle.msetnx(&pair_li).await {
      Ok(ok) => {
        if ok {
          ctx.add_written(written);
        }
        bool_reply(sink, ok)
      }
      Err(err) => store_err(sink, err),
    };
  }
  match handle.mset(&pair_li).await {
    Ok(()) => {
      ctx.add_written(written);
      let mut seen: HashSet<&[u8]> = HashSet::new();
      for (key, _) in &pair_li {
        if seen.insert(key.as_slice())
          && let Err(err) = sync_delete(ctx, key).await
        {
          return index_err(sink, err);
        }
      }
      sink.status(b"OK")?;
      Ok(true)
    }
    Err(err) => store_err(sink, err),
  }
}

/// Serves `GETEX key [EX|PX|EXAT|PXAT ttl | PERSIST]`.
async fn cmd_getex<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let Some(key) = arg_li.first() else {
    return arity_err(sink, b"GETEX");
  };
  let expire = match parse_getex_opt(arg_li.get(1..).unwrap_or(&[])) {
    Ok(expire) => expire,
    Err(body) => {
      sink.error_body(body)?;
      return Ok(true);
    }
  };
  let Some(handle) = open(ctx, sink)? else {
    return Ok(true);
  };
  // The TTL change and the value read commit in one transaction.
  let val = match handle.get_ex(key, expire).await {
    Ok(val) => val,
    Err(err) => return store_err(sink, err),
  };
  match val {
    Some(val) => {
      sink.bulk(Some(&val))?;
      Ok(true)
    }
    None => {
      sink.null()?;
      Ok(true)
    }
  }
}

/// Error body of one malformed `GETEX` expiry argument.
const ERR_INTEGER: &[u8] = b"ERR value is not an integer or out of range";
/// Error body of a non-positive `GETEX` expiry argument.
const ERR_INVALID_EXPIRE: &[u8] = b"ERR invalid expire time";

/// Parses the `GETEX` expiry clause into the store's four-variant option.
fn parse_getex_opt(rest: &[Vec<u8>]) -> CoreResult<GetExOpt, &'static [u8]> {
  let (flag, raw) = match rest {
    [] => return Ok(GetExOpt::Keep),
    [flag] if flag.eq_ignore_ascii_case(b"PERSIST") => return Ok(GetExOpt::Persist),
    [flag, raw] => (flag, raw),
    _ => return Err(b"ERR syntax error"),
  };
  let Some(ttl) = parse_i64(raw) else {
    return Err(ERR_INTEGER);
  };
  let opt = if flag.eq_ignore_ascii_case(b"EX") {
    GetExOpt::Ex(ttl)
  } else if flag.eq_ignore_ascii_case(b"PX") {
    GetExOpt::Px(ttl)
  } else if flag.eq_ignore_ascii_case(b"EXAT") {
    GetExOpt::ExAt(ttl)
  } else if flag.eq_ignore_ascii_case(b"PXAT") {
    GetExOpt::PxAt(ttl)
  } else {
    return Err(b"ERR syntax error");
  };
  if ttl <= 0 {
    return Err(ERR_INVALID_EXPIRE);
  }
  Ok(opt)
}
