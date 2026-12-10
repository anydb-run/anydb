//! Valkey sorted-set command dispatch over [`ValkeyStore`].

use anydb_base::{DatabaseId, TenantId};
use anydb_kv::KvClient;
use anydb_valkey_lua::ScriptReply;
use anydb_valkey_proto::RespVersion;
use anydb_valkey_store::{ZAddCfg, ZItem, ZLexBound, ZRangeBy, ZRangeCfg, ZScoreBound};

use crate::{
  backend::ValkeyBackend,
  command_store::{arity_err, format_f64, null_reply, parse_f64, parse_i64, store_err, syntax_err},
};

/// Executes one sorted-set command or returns `None` when `name` is not a zset command.
pub(crate) async fn exec_zset_cmd<B: KvClient + 'static>(
  backend: &ValkeyBackend<B>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  version: RespVersion,
  name: &[u8],
  arg_li: &[Vec<u8>],
) -> Option<ScriptReply> {
  if name.eq_ignore_ascii_case(b"ZADD") {
    return Some(cmd_zadd(backend, tenant_id, db_id, version, arg_li).await);
  }
  if name.eq_ignore_ascii_case(b"ZREM") {
    return Some(cmd_zrem(backend, tenant_id, db_id, arg_li).await);
  }
  if name.eq_ignore_ascii_case(b"ZCARD") {
    return Some(cmd_zcard(backend, tenant_id, db_id, arg_li).await);
  }
  if name.eq_ignore_ascii_case(b"ZSCORE") {
    return Some(cmd_zscore(backend, tenant_id, db_id, version, arg_li).await);
  }
  if name.eq_ignore_ascii_case(b"ZMSCORE") {
    return Some(cmd_zmscore(backend, tenant_id, db_id, version, arg_li).await);
  }
  if name.eq_ignore_ascii_case(b"ZRANK") || name.eq_ignore_ascii_case(b"ZREVRANK") {
    let rev = name.eq_ignore_ascii_case(b"ZREVRANK");
    return Some(cmd_zrank(backend, tenant_id, db_id, version, arg_li, rev).await);
  }
  if name.eq_ignore_ascii_case(b"ZCOUNT") {
    return Some(cmd_zcount(backend, tenant_id, db_id, arg_li).await);
  }
  if name.eq_ignore_ascii_case(b"ZLEXCOUNT") {
    return Some(cmd_zlexcount(backend, tenant_id, db_id, arg_li).await);
  }
  if name.eq_ignore_ascii_case(b"ZRANGE") {
    return Some(cmd_zrange(backend, tenant_id, db_id, arg_li).await);
  }
  if name.eq_ignore_ascii_case(b"ZRANGEBYLEX") || name.eq_ignore_ascii_case(b"ZREVRANGEBYLEX") {
    let rev = name.eq_ignore_ascii_case(b"ZREVRANGEBYLEX");
    return Some(cmd_zrangebylex(backend, tenant_id, db_id, arg_li, rev).await);
  }
  None
}

async fn cmd_zadd<B: KvClient + 'static>(
  backend: &ValkeyBackend<B>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  version: RespVersion,
  arg_li: &[Vec<u8>],
) -> ScriptReply {
  let Some(key) = arg_li.first() else {
    return arity_err(b"ZADD");
  };
  let mut cfg = ZAddCfg::default();
  let mut idx = 1_usize;
  while let Some(tok) = arg_li.get(idx) {
    if tok.eq_ignore_ascii_case(b"NX") {
      cfg.nx = true;
    } else if tok.eq_ignore_ascii_case(b"XX") {
      cfg.xx = true;
    } else if tok.eq_ignore_ascii_case(b"GT") {
      cfg.gt = true;
    } else if tok.eq_ignore_ascii_case(b"LT") {
      cfg.lt = true;
    } else if tok.eq_ignore_ascii_case(b"CH") {
      cfg.ch = true;
    } else if tok.eq_ignore_ascii_case(b"INCR") {
      cfg.incr = true;
    } else {
      break;
    }
    idx += 1;
  }
  let rest = arg_li.get(idx..).unwrap_or(&[]);
  if rest.is_empty() || !rest.len().is_multiple_of(2) {
    return syntax_err();
  }
  if cfg.nx && cfg.xx {
    return ScriptReply::error(b"ERR XX and NX options at the same time are not compatible");
  }
  if cfg.incr && rest.len() != 2 {
    return ScriptReply::error(b"ERR INCR option supports a single increment-element pair");
  }
  let mut item_li = Vec::with_capacity(rest.len() / 2);
  let mut pos = 0_usize;
  while pos < rest.len() {
    let Some(score) = parse_f64(&rest[pos]) else {
      return ScriptReply::error(b"ERR value is not a valid float");
    };
    item_li.push(ZItem::new(score, rest[pos + 1].clone()));
    pos += 2;
  }
  let handle = match backend.open(tenant_id, db_id) {
    Ok(h) => h,
    Err(err) => return store_err(err),
  };
  let res = handle.zadd(key, &item_li, cfg).await;
  match res {
    Ok(out) => {
      if cfg.incr {
        match out.score {
          Some(score) => ScriptReply::Bulk(format_f64(score).into_bytes()),
          None => null_reply(version),
        }
      } else {
        let count = if cfg.ch { out.changed } else { out.added };
        ScriptReply::Integer(i64::try_from(count).unwrap_or(i64::MAX))
      }
    }
    Err(err) => store_err(err),
  }
}

async fn cmd_zrem<B: KvClient + 'static>(
  backend: &ValkeyBackend<B>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  arg_li: &[Vec<u8>],
) -> ScriptReply {
  let Some(key) = arg_li.first() else {
    return arity_err(b"ZREM");
  };
  let member_li = arg_li.get(1..).unwrap_or(&[]);
  if member_li.is_empty() {
    return arity_err(b"ZREM");
  }
  let handle = match backend.open(tenant_id, db_id) {
    Ok(h) => h,
    Err(err) => return store_err(err),
  };
  let res = handle.zrem(key, member_li).await;
  match res {
    Ok(cnt) => ScriptReply::Integer(i64::try_from(cnt).unwrap_or(i64::MAX)),
    Err(err) => store_err(err),
  }
}

async fn cmd_zcard<B: KvClient + 'static>(
  backend: &ValkeyBackend<B>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  arg_li: &[Vec<u8>],
) -> ScriptReply {
  let [key] = arg_li else {
    return arity_err(b"ZCARD");
  };
  let handle = match backend.open(tenant_id, db_id) {
    Ok(h) => h,
    Err(err) => return store_err(err),
  };
  let res = handle.zcard(key).await;
  match res {
    Ok(cnt) => ScriptReply::Integer(i64::try_from(cnt).unwrap_or(i64::MAX)),
    Err(err) => store_err(err),
  }
}

async fn cmd_zscore<B: KvClient + 'static>(
  backend: &ValkeyBackend<B>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  version: RespVersion,
  arg_li: &[Vec<u8>],
) -> ScriptReply {
  let [key, member] = arg_li else {
    return arity_err(b"ZSCORE");
  };
  let handle = match backend.open(tenant_id, db_id) {
    Ok(h) => h,
    Err(err) => return store_err(err),
  };
  let res = handle.zscore(key, member).await;
  match res {
    Ok(Some(score)) => ScriptReply::Bulk(format_f64(score).into_bytes()),
    Ok(None) => null_reply(version),
    Err(err) => store_err(err),
  }
}

async fn cmd_zmscore<B: KvClient + 'static>(
  backend: &ValkeyBackend<B>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  version: RespVersion,
  arg_li: &[Vec<u8>],
) -> ScriptReply {
  let Some(key) = arg_li.first() else {
    return arity_err(b"ZMSCORE");
  };
  let member_li = arg_li.get(1..).unwrap_or(&[]);
  if member_li.is_empty() {
    return arity_err(b"ZMSCORE");
  }
  let handle = match backend.open(tenant_id, db_id) {
    Ok(h) => h,
    Err(err) => return store_err(err),
  };
  let res = handle.zmscore(key, member_li).await;
  match res {
    Ok(score_li) => ScriptReply::Array(
      score_li
        .into_iter()
        .map(|opt| match opt {
          Some(score) => ScriptReply::Bulk(format_f64(score).into_bytes()),
          None => null_reply(version),
        })
        .collect(),
    ),
    Err(err) => store_err(err),
  }
}

async fn cmd_zrank<B: KvClient + 'static>(
  backend: &ValkeyBackend<B>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  version: RespVersion,
  arg_li: &[Vec<u8>],
  rev: bool,
) -> ScriptReply {
  let name = if rev {
    b"ZREVRANK".as_slice()
  } else {
    b"ZRANK"
  };
  let [key, member] = arg_li else {
    return arity_err(name);
  };
  let handle = match backend.open(tenant_id, db_id) {
    Ok(h) => h,
    Err(err) => return store_err(err),
  };
  let res = if rev {
    handle.zrevrank(key, member).await
  } else {
    handle.zrank(key, member).await
  };
  match res {
    Ok(Some(out)) => ScriptReply::Integer(i64::try_from(out.rank).unwrap_or(i64::MAX)),
    Ok(None) => null_reply(version),
    Err(err) => store_err(err),
  }
}

async fn cmd_zcount<B: KvClient + 'static>(
  backend: &ValkeyBackend<B>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  arg_li: &[Vec<u8>],
) -> ScriptReply {
  let [key, raw_min, raw_max] = arg_li else {
    return arity_err(b"ZCOUNT");
  };
  let (Some(min), Some(max)) = (parse_score_bound(raw_min), parse_score_bound(raw_max)) else {
    return ScriptReply::error(b"ERR min or max is not a float");
  };
  let handle = match backend.open(tenant_id, db_id) {
    Ok(h) => h,
    Err(err) => return store_err(err),
  };
  let res = handle.zcount(key, min, max).await;
  match res {
    Ok(cnt) => ScriptReply::Integer(i64::try_from(cnt).unwrap_or(i64::MAX)),
    Err(err) => store_err(err),
  }
}

async fn cmd_zlexcount<B: KvClient + 'static>(
  backend: &ValkeyBackend<B>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  arg_li: &[Vec<u8>],
) -> ScriptReply {
  let [key, raw_min, raw_max] = arg_li else {
    return arity_err(b"ZLEXCOUNT");
  };
  let (Some(min), Some(max)) = (parse_lex_bound(raw_min), parse_lex_bound(raw_max)) else {
    return ScriptReply::error(b"ERR min or max not valid string range item");
  };
  let handle = match backend.open(tenant_id, db_id) {
    Ok(h) => h,
    Err(err) => return store_err(err),
  };
  let res = handle.zlexcount(key, &min, &max).await;
  match res {
    Ok(cnt) => ScriptReply::Integer(i64::try_from(cnt).unwrap_or(i64::MAX)),
    Err(err) => store_err(err),
  }
}

async fn cmd_zrange<B: KvClient + 'static>(
  backend: &ValkeyBackend<B>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  arg_li: &[Vec<u8>],
) -> ScriptReply {
  let Some(key) = arg_li.first() else {
    return arity_err(b"ZRANGE");
  };
  let (Some(arg_a), Some(arg_b)) = (arg_li.get(1), arg_li.get(2)) else {
    return arity_err(b"ZRANGE");
  };
  let mut by_score = false;
  let mut by_lex = false;
  let mut limit_empty = false;
  let mut cfg = ZRangeCfg::default();
  let mut idx = 3_usize;
  while let Some(opt) = arg_li.get(idx) {
    if opt.eq_ignore_ascii_case(b"BYSCORE") {
      by_score = true;
    } else if opt.eq_ignore_ascii_case(b"BYLEX") {
      by_lex = true;
    } else if opt.eq_ignore_ascii_case(b"REV") {
      cfg.rev = true;
    } else if opt.eq_ignore_ascii_case(b"WITHSCORES") {
      cfg.with_score = true;
    } else if opt.eq_ignore_ascii_case(b"LIMIT") {
      let (Some(off_raw), Some(cnt_raw)) = (arg_li.get(idx + 1), arg_li.get(idx + 2)) else {
        return syntax_err();
      };
      let (Some(off), Some(cnt)) = (parse_i64(off_raw), parse_i64(cnt_raw)) else {
        return ScriptReply::error(b"ERR value is not an integer or out of range");
      };
      if off < 0 {
        // A negative offset yields an empty reply, but only after every
        // trailing option, range bound and key type has been validated.
        limit_empty = true;
      } else {
        let take = usize::try_from(cnt.max(0)).unwrap_or(usize::MAX);
        let skip = usize::try_from(off).unwrap_or(usize::MAX);
        cfg.limit = Some((skip, if cnt < 0 { usize::MAX } else { take }));
      }
      idx += 3;
      continue;
    } else {
      return syntax_err();
    }
    idx += 1;
  }
  if by_score && by_lex {
    return syntax_err();
  }
  let (first, second) = if (by_score || by_lex) && cfg.rev {
    (arg_b, arg_a)
  } else {
    (arg_a, arg_b)
  };
  let by = if by_score {
    let (Some(min), Some(max)) = (parse_score_bound(first), parse_score_bound(second)) else {
      return ScriptReply::error(b"ERR min or max is not a float");
    };
    ZRangeBy::Score { min, max }
  } else if by_lex {
    let (Some(min), Some(max)) = (parse_lex_bound(first), parse_lex_bound(second)) else {
      return ScriptReply::error(b"ERR min or max not valid string range item");
    };
    ZRangeBy::Lex { min, max }
  } else {
    let (Some(start), Some(stop)) = (parse_i64(first), parse_i64(second)) else {
      return ScriptReply::error(b"ERR value is not an integer or out of range");
    };
    ZRangeBy::Index { start, stop }
  };
  if limit_empty {
    return run_empty_zrange(backend, tenant_id, db_id, key).await;
  }
  run_zrange(backend, tenant_id, db_id, key, &by, cfg).await
}

async fn cmd_zrangebylex<B: KvClient + 'static>(
  backend: &ValkeyBackend<B>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  arg_li: &[Vec<u8>],
  rev: bool,
) -> ScriptReply {
  let name = if rev {
    b"ZREVRANGEBYLEX".as_slice()
  } else {
    b"ZRANGEBYLEX"
  };
  let (Some(key), Some(arg_a), Some(arg_b)) = (arg_li.first(), arg_li.get(1), arg_li.get(2)) else {
    return arity_err(name);
  };
  let mut cfg = ZRangeCfg {
    rev,
    limit: None,
    with_score: false,
  };
  let mut limit_empty = false;
  let rest = arg_li.get(3..).unwrap_or(&[]);
  if !rest.is_empty() {
    let [kw, off_raw, cnt_raw] = rest else {
      return syntax_err();
    };
    if !kw.eq_ignore_ascii_case(b"LIMIT") {
      return syntax_err();
    }
    let (Some(off), Some(cnt)) = (parse_i64(off_raw), parse_i64(cnt_raw)) else {
      return ScriptReply::error(b"ERR value is not an integer or out of range");
    };
    if off < 0 {
      limit_empty = true;
    } else {
      let skip = usize::try_from(off).unwrap_or(usize::MAX);
      let take = if cnt < 0 {
        usize::MAX
      } else {
        usize::try_from(cnt).unwrap_or(usize::MAX)
      };
      cfg.limit = Some((skip, take));
    }
  }
  let (raw_min, raw_max) = if rev { (arg_b, arg_a) } else { (arg_a, arg_b) };
  let (Some(min), Some(max)) = (parse_lex_bound(raw_min), parse_lex_bound(raw_max)) else {
    return ScriptReply::error(b"ERR min or max not valid string range item");
  };
  let by = ZRangeBy::Lex { min, max };
  if limit_empty {
    return run_empty_zrange(backend, tenant_id, db_id, key).await;
  }
  run_zrange(backend, tenant_id, db_id, key, &by, cfg).await
}

async fn run_zrange<B: KvClient + 'static>(
  backend: &ValkeyBackend<B>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  key: &[u8],
  by: &ZRangeBy,
  cfg: ZRangeCfg,
) -> ScriptReply {
  let handle = match backend.open(tenant_id, db_id) {
    Ok(h) => h,
    Err(err) => return store_err(err),
  };
  let res = handle.zrange(key, by, cfg).await;
  match res {
    Ok(item_li) => format_zrange_item_li(item_li, cfg.with_score),
    Err(err) => store_err(err),
  }
}

/// Validates the key type, then returns the empty reply of a negative `LIMIT`
/// offset. `ZCARD` is the cheapest type check that reaches the same
/// `WRONGTYPE` verdict as `ZRANGE` without scanning any member.
async fn run_empty_zrange<B: KvClient + 'static>(
  backend: &ValkeyBackend<B>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  key: &[u8],
) -> ScriptReply {
  let handle = match backend.open(tenant_id, db_id) {
    Ok(h) => h,
    Err(err) => return store_err(err),
  };
  match handle.zcard(key).await {
    Ok(_) => ScriptReply::Array(Vec::new()),
    Err(err) => store_err(err),
  }
}

fn format_zrange_item_li(item_li: Vec<ZItem>, with_score: bool) -> ScriptReply {
  let cap = if with_score {
    item_li.len() * 2
  } else {
    item_li.len()
  };
  let mut out = Vec::with_capacity(cap);
  for item in item_li {
    out.push(ScriptReply::Bulk(item.member));
    if with_score {
      out.push(ScriptReply::Bulk(format_f64(item.score).into_bytes()));
    }
  }
  ScriptReply::Array(out)
}

fn parse_score_bound(raw: &[u8]) -> Option<ZScoreBound> {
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

fn parse_lex_bound(raw: &[u8]) -> Option<ZLexBound> {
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
