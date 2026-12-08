//! Valkey string, key, hash and server command dispatch over [`ValkeyStore`].

use core::str::from_utf8;
use std::time::{SystemTime, UNIX_EPOCH};

use anydb_base::{DatabaseId, TenantId};
use anydb_valkey_lua::ScriptReply;
use anydb_valkey_proto::RespVersion;
use anydb_valkey_store::{Error as StoreError, Expire, KeyValue, SetCfg};

use crate::{
  acl_category::{CommandCategory, command_category_li},
  backend::{ValkeyBackend, with_store},
  command_acl::sanitize_reply_text,
  command_zset::exec_zset_cmd,
};

/// Maximum logical database count advertised via `CONFIG GET databases`.
const MAX_DATABASES_TEXT: &[u8] = b"4294967295";

/// Writes a protocol-safe command arity error reply.
pub(crate) fn arity_err(name: &[u8]) -> ScriptReply {
  let clean = sanitize_reply_text(name);
  let mut msg = Vec::with_capacity(clean.len() + 40);
  msg.extend_from_slice(b"ERR wrong number of arguments for '");
  msg.extend_from_slice(&clean);
  msg.extend_from_slice(b"' command");
  ScriptReply::Error(msg)
}

/// Writes a generic syntax error reply.
pub(crate) fn syntax_err() -> ScriptReply {
  ScriptReply::error(b"ERR syntax error")
}

/// Maps one storage layer error onto the matching RESP error string.
pub(crate) fn store_err(err: StoreError) -> ScriptReply {
  match err {
    StoreError::WrongType => {
      ScriptReply::error(b"WRONGTYPE Operation against a key holding the wrong kind of value")
    }
    StoreError::BadInteger => ScriptReply::error(b"ERR value is not an integer or out of range"),
    StoreError::BadFloat => ScriptReply::error(b"ERR value is not a valid float"),
    StoreError::NoSuchKey => ScriptReply::error(b"ERR no such key"),
    StoreError::Overflow => ScriptReply::error(b"ERR increment or decrement would overflow"),
    StoreError::BadOption => ScriptReply::error(b"ERR syntax error"),
    other => ScriptReply::Error(format!("ERR {other}").into_bytes()),
  }
}

/// Protocol-aware null reply (`$-1` in RESP2, `_` in RESP3).
pub(crate) const fn null_reply(version: RespVersion) -> ScriptReply {
  match version {
    RespVersion::Resp2 => ScriptReply::NullBulk,
    RespVersion::Resp3 => ScriptReply::Null,
  }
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
    val.to_string()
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
    && !category_li.contains(&CommandCategory::Write)
    && !category_li.contains(&CommandCategory::Dangerous)
}

/// Executes one string, key, hash, sorted-set or server command.
pub(crate) async fn exec_data_cmd(
  backend: &ValkeyBackend,
  tenant_id: TenantId,
  db_id: DatabaseId,
  version: RespVersion,
  name: &[u8],
  arg_li: &[Vec<u8>],
) -> Option<ScriptReply> {
  if let Some(reply) = exec_server_cmd(backend, tenant_id, db_id, version, name, arg_li).await {
    return Some(reply);
  }
  if let Some(reply) = exec_string_key_cmd(backend, tenant_id, db_id, version, name, arg_li).await {
    return Some(reply);
  }
  if let Some(reply) = exec_hash_cmd(backend, tenant_id, db_id, version, name, arg_li).await {
    return Some(reply);
  }
  exec_zset_cmd(backend, tenant_id, db_id, version, name, arg_li).await
}

async fn exec_server_cmd(
  backend: &ValkeyBackend,
  tenant_id: TenantId,
  db_id: DatabaseId,
  version: RespVersion,
  name: &[u8],
  arg_li: &[Vec<u8>],
) -> Option<ScriptReply> {
  if name.eq_ignore_ascii_case(b"TIME") {
    if !arg_li.is_empty() {
      return Some(arity_err(b"TIME"));
    }
    let now = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .unwrap_or_default();
    let secs = now.as_secs().to_string().into_bytes();
    let micros = now.subsec_micros().to_string().into_bytes();
    return Some(ScriptReply::Array(vec![
      ScriptReply::Bulk(secs),
      ScriptReply::Bulk(micros),
    ]));
  }
  if name.eq_ignore_ascii_case(b"CONFIG") {
    let [sub, pat] = arg_li else {
      return Some(arity_err(b"CONFIG"));
    };
    if !sub.eq_ignore_ascii_case(b"GET") {
      return Some(ScriptReply::error(b"ERR unknown CONFIG subcommand"));
    }
    let match_db = pat.eq_ignore_ascii_case(b"databases") || pat == b"*";
    if version == RespVersion::Resp3 {
      let pair_li = if match_db {
        vec![(
          ScriptReply::Bulk(b"databases".to_vec()),
          ScriptReply::Bulk(MAX_DATABASES_TEXT.to_vec()),
        )]
      } else {
        Vec::new()
      };
      return Some(ScriptReply::Map(pair_li));
    }
    let item_li = if match_db {
      vec![
        ScriptReply::Bulk(b"databases".to_vec()),
        ScriptReply::Bulk(MAX_DATABASES_TEXT.to_vec()),
      ]
    } else {
      Vec::new()
    };
    return Some(ScriptReply::Array(item_li));
  }
  if name.eq_ignore_ascii_case(b"FLUSHDB") {
    if arg_li.len() > 1 {
      return Some(arity_err(b"FLUSHDB"));
    }
    let handle = match backend.open(tenant_id, db_id) {
      Ok(h) => h,
      Err(err) => return Some(store_err(err)),
    };
    let res = with_store!(handle, store => store.flush_db().await);
    return Some(match res {
      Ok(_) => ScriptReply::status(b"OK"),
      Err(err) => store_err(err),
    });
  }
  if name.eq_ignore_ascii_case(b"FLUSHALL") {
    if arg_li.len() > 1 {
      return Some(arity_err(b"FLUSHALL"));
    }
    for id in backend.db_id_li(tenant_id) {
      let handle = match backend.open(tenant_id, DatabaseId::new(id)) {
        Ok(h) => h,
        Err(err) => return Some(store_err(err)),
      };
      if let Err(err) = with_store!(handle, store => store.flush_db().await) {
        return Some(store_err(err));
      }
    }
    return Some(ScriptReply::status(b"OK"));
  }
  if name.eq_ignore_ascii_case(b"DBSIZE") {
    if !arg_li.is_empty() {
      return Some(arity_err(b"DBSIZE"));
    }
    let handle = match backend.open(tenant_id, db_id) {
      Ok(h) => h,
      Err(err) => return Some(store_err(err)),
    };
    let res = with_store!(handle, store => store.db_size().await);
    return Some(match res {
      Ok(cnt) => ScriptReply::Integer(i64::try_from(cnt).unwrap_or(i64::MAX)),
      Err(err) => store_err(err),
    });
  }
  None
}

fn parse_kv_pair_li(arg_li: &[Vec<u8>]) -> Vec<KeyValue> {
  arg_li
    .as_chunks::<2>()
    .0
    .iter()
    .map(|[k, v]| (k.clone(), v.clone()))
    .collect()
}

async fn exec_string_key_cmd(
  backend: &ValkeyBackend,
  tenant_id: TenantId,
  db_id: DatabaseId,
  version: RespVersion,
  name: &[u8],
  arg_li: &[Vec<u8>],
) -> Option<ScriptReply> {
  if name.eq_ignore_ascii_case(b"GET") {
    let [key] = arg_li else {
      return Some(arity_err(b"GET"));
    };
    let handle = match backend.open(tenant_id, db_id) {
      Ok(h) => h,
      Err(err) => return Some(store_err(err)),
    };
    return Some(match with_store!(handle, s => s.get(key).await) {
      Ok(Some(val)) => ScriptReply::Bulk(val),
      Ok(None) => null_reply(version),
      Err(err) => store_err(err),
    });
  }
  if name.eq_ignore_ascii_case(b"SET") {
    return Some(cmd_set(backend, tenant_id, db_id, version, arg_li).await);
  }
  if name.eq_ignore_ascii_case(b"MGET") {
    if arg_li.is_empty() {
      return Some(arity_err(b"MGET"));
    }
    let handle = match backend.open(tenant_id, db_id) {
      Ok(h) => h,
      Err(err) => return Some(store_err(err)),
    };
    return Some(match with_store!(handle, s => s.mget(arg_li).await) {
      Ok(val_li) => ScriptReply::Array(
        val_li
          .into_iter()
          .map(|opt| opt.map_or_else(|| null_reply(version), ScriptReply::Bulk))
          .collect(),
      ),
      Err(err) => store_err(err),
    });
  }
  if name.eq_ignore_ascii_case(b"MSET") {
    if arg_li.is_empty() || !arg_li.len().is_multiple_of(2) {
      return Some(arity_err(b"MSET"));
    }
    let pair_li = parse_kv_pair_li(arg_li);
    let handle = match backend.open(tenant_id, db_id) {
      Ok(h) => h,
      Err(err) => return Some(store_err(err)),
    };
    return Some(match with_store!(handle, s => s.mset(&pair_li).await) {
      Ok(()) => ScriptReply::status(b"OK"),
      Err(err) => store_err(err),
    });
  }
  if name.eq_ignore_ascii_case(b"INCR") || name.eq_ignore_ascii_case(b"DECR") {
    let dec = name.eq_ignore_ascii_case(b"DECR");
    let cmd_name = if dec { b"DECR".as_slice() } else { b"INCR" };
    let [key] = arg_li else {
      return Some(arity_err(cmd_name));
    };
    let handle = match backend.open(tenant_id, db_id) {
      Ok(h) => h,
      Err(err) => return Some(store_err(err)),
    };
    let res = if dec {
      with_store!(handle, s => s.decr(key).await)
    } else {
      with_store!(handle, s => s.incr(key).await)
    };
    return Some(match res {
      Ok(val) => ScriptReply::Integer(val),
      Err(err) => store_err(err),
    });
  }
  if name.eq_ignore_ascii_case(b"INCRBY") || name.eq_ignore_ascii_case(b"DECRBY") {
    let dec = name.eq_ignore_ascii_case(b"DECRBY");
    let cmd_name = if dec { b"DECRBY".as_slice() } else { b"INCRBY" };
    let [key, raw_delta] = arg_li else {
      return Some(arity_err(cmd_name));
    };
    let Some(delta) = parse_i64(raw_delta) else {
      return Some(ScriptReply::error(
        b"ERR value is not an integer or out of range",
      ));
    };
    let handle = match backend.open(tenant_id, db_id) {
      Ok(h) => h,
      Err(err) => return Some(store_err(err)),
    };
    let res = if dec {
      with_store!(handle, s => s.decr_by(key, delta).await)
    } else {
      with_store!(handle, s => s.incr_by(key, delta).await)
    };
    return Some(match res {
      Ok(val) => ScriptReply::Integer(val),
      Err(err) => store_err(err),
    });
  }
  exec_key_meta_cmd(backend, tenant_id, db_id, name, arg_li).await
}

async fn exec_key_meta_cmd(
  backend: &ValkeyBackend,
  tenant_id: TenantId,
  db_id: DatabaseId,
  name: &[u8],
  arg_li: &[Vec<u8>],
) -> Option<ScriptReply> {
  if name.eq_ignore_ascii_case(b"DEL") || name.eq_ignore_ascii_case(b"UNLINK") {
    if arg_li.is_empty() {
      return Some(arity_err(name));
    }
    let handle = match backend.open(tenant_id, db_id) {
      Ok(h) => h,
      Err(err) => return Some(store_err(err)),
    };
    return Some(match with_store!(handle, s => s.del(arg_li).await) {
      Ok(cnt) => ScriptReply::Integer(i64::try_from(cnt).unwrap_or(i64::MAX)),
      Err(err) => store_err(err),
    });
  }
  if name.eq_ignore_ascii_case(b"EXISTS") {
    if arg_li.is_empty() {
      return Some(arity_err(b"EXISTS"));
    }
    let handle = match backend.open(tenant_id, db_id) {
      Ok(h) => h,
      Err(err) => return Some(store_err(err)),
    };
    return Some(match with_store!(handle, s => s.exists(arg_li).await) {
      Ok(cnt) => ScriptReply::Integer(i64::try_from(cnt).unwrap_or(i64::MAX)),
      Err(err) => store_err(err),
    });
  }
  if name.eq_ignore_ascii_case(b"TYPE") {
    let [key] = arg_li else {
      return Some(arity_err(b"TYPE"));
    };
    let handle = match backend.open(tenant_id, db_id) {
      Ok(h) => h,
      Err(err) => return Some(store_err(err)),
    };
    return Some(match with_store!(handle, s => s.type_of(key).await) {
      Ok(Some(tp)) => ScriptReply::status(tp.type_name().as_bytes()),
      Ok(None) => ScriptReply::status(b"none"),
      Err(err) => store_err(err),
    });
  }
  if name.eq_ignore_ascii_case(b"TTL") || name.eq_ignore_ascii_case(b"PTTL") {
    let p = name.eq_ignore_ascii_case(b"PTTL");
    let [key] = arg_li else {
      return Some(arity_err(name));
    };
    let handle = match backend.open(tenant_id, db_id) {
      Ok(h) => h,
      Err(err) => return Some(store_err(err)),
    };
    let res = if p {
      with_store!(handle, s => s.pttl(key).await)
    } else {
      with_store!(handle, s => s.ttl(key).await)
    };
    return Some(match res {
      Ok(val) => ScriptReply::Integer(val),
      Err(err) => store_err(err),
    });
  }
  if name.eq_ignore_ascii_case(b"EXPIRE") || name.eq_ignore_ascii_case(b"PEXPIRE") {
    let p = name.eq_ignore_ascii_case(b"PEXPIRE");
    let [key, raw_ttl] = arg_li else {
      return Some(arity_err(name));
    };
    let Some(ttl) = parse_i64(raw_ttl) else {
      return Some(ScriptReply::error(
        b"ERR value is not an integer or out of range",
      ));
    };
    let handle = match backend.open(tenant_id, db_id) {
      Ok(h) => h,
      Err(err) => return Some(store_err(err)),
    };
    let res = if p {
      with_store!(handle, s => s.pexpire(key, ttl).await)
    } else {
      with_store!(handle, s => s.expire(key, ttl).await)
    };
    return Some(match res {
      Ok(ok) => ScriptReply::Integer(i64::from(ok)),
      Err(err) => store_err(err),
    });
  }
  if name.eq_ignore_ascii_case(b"PERSIST") {
    let [key] = arg_li else {
      return Some(arity_err(b"PERSIST"));
    };
    let handle = match backend.open(tenant_id, db_id) {
      Ok(h) => h,
      Err(err) => return Some(store_err(err)),
    };
    return Some(match with_store!(handle, s => s.persist(key).await) {
      Ok(ok) => ScriptReply::Integer(i64::from(ok)),
      Err(err) => store_err(err),
    });
  }
  None
}

async fn cmd_set(
  backend: &ValkeyBackend,
  tenant_id: TenantId,
  db_id: DatabaseId,
  version: RespVersion,
  arg_li: &[Vec<u8>],
) -> ScriptReply {
  let (Some(key), Some(val)) = (arg_li.first(), arg_li.get(1)) else {
    return arity_err(b"SET");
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
        return syntax_err();
      };
      let Some(num) = parse_u64(raw) else {
        return ScriptReply::error(b"ERR value is not an integer or out of range");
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
      return syntax_err();
    }
  }
  let handle = match backend.open(tenant_id, db_id) {
    Ok(h) => h,
    Err(err) => return store_err(err),
  };
  match with_store!(handle, s => s.set(key, val, cfg).await) {
    Ok(out) => {
      if cfg.get {
        out
          .old
          .map_or_else(|| null_reply(version), ScriptReply::Bulk)
      } else if out.applied {
        ScriptReply::status(b"OK")
      } else {
        null_reply(version)
      }
    }
    Err(err) => store_err(err),
  }
}

async fn exec_hash_cmd(
  backend: &ValkeyBackend,
  tenant_id: TenantId,
  db_id: DatabaseId,
  version: RespVersion,
  name: &[u8],
  arg_li: &[Vec<u8>],
) -> Option<ScriptReply> {
  if name.eq_ignore_ascii_case(b"HSET") || name.eq_ignore_ascii_case(b"HMSET") {
    let hmset = name.eq_ignore_ascii_case(b"HMSET");
    let Some(key) = arg_li.first() else {
      return Some(arity_err(name));
    };
    let rest = arg_li.get(1..).unwrap_or(&[]);
    if rest.is_empty() || !rest.len().is_multiple_of(2) {
      return Some(arity_err(name));
    }
    let pair_li = parse_kv_pair_li(rest);
    let handle = match backend.open(tenant_id, db_id) {
      Ok(h) => h,
      Err(err) => return Some(store_err(err)),
    };
    return Some(
      match with_store!(handle, s => s.hset(key, &pair_li).await) {
        Ok(_) if hmset => ScriptReply::status(b"OK"),
        Ok(cnt) => ScriptReply::Integer(i64::try_from(cnt).unwrap_or(i64::MAX)),
        Err(err) => store_err(err),
      },
    );
  }
  if name.eq_ignore_ascii_case(b"HSETNX") {
    let [key, field, value] = arg_li else {
      return Some(arity_err(b"HSETNX"));
    };
    let handle = match backend.open(tenant_id, db_id) {
      Ok(h) => h,
      Err(err) => return Some(store_err(err)),
    };
    return Some(
      match with_store!(handle, s => s.hsetnx(key, field, value).await) {
        Ok(ok) => ScriptReply::Integer(i64::from(ok)),
        Err(err) => store_err(err),
      },
    );
  }
  if name.eq_ignore_ascii_case(b"HGET") {
    let [key, field] = arg_li else {
      return Some(arity_err(b"HGET"));
    };
    let handle = match backend.open(tenant_id, db_id) {
      Ok(h) => h,
      Err(err) => return Some(store_err(err)),
    };
    return Some(match with_store!(handle, s => s.hget(key, field).await) {
      Ok(Some(val)) => ScriptReply::Bulk(val),
      Ok(None) => null_reply(version),
      Err(err) => store_err(err),
    });
  }
  if name.eq_ignore_ascii_case(b"HMGET") {
    let Some(key) = arg_li.first() else {
      return Some(arity_err(b"HMGET"));
    };
    let field_li = arg_li.get(1..).unwrap_or(&[]);
    if field_li.is_empty() {
      return Some(arity_err(b"HMGET"));
    }
    let handle = match backend.open(tenant_id, db_id) {
      Ok(h) => h,
      Err(err) => return Some(store_err(err)),
    };
    return Some(
      match with_store!(handle, s => s.hmget(key, field_li).await) {
        Ok(val_li) => ScriptReply::Array(
          val_li
            .into_iter()
            .map(|opt| opt.map_or_else(|| null_reply(version), ScriptReply::Bulk))
            .collect(),
        ),
        Err(err) => store_err(err),
      },
    );
  }
  if name.eq_ignore_ascii_case(b"HDEL") {
    let Some(key) = arg_li.first() else {
      return Some(arity_err(b"HDEL"));
    };
    let field_li = arg_li.get(1..).unwrap_or(&[]);
    if field_li.is_empty() {
      return Some(arity_err(b"HDEL"));
    }
    let handle = match backend.open(tenant_id, db_id) {
      Ok(h) => h,
      Err(err) => return Some(store_err(err)),
    };
    return Some(
      match with_store!(handle, s => s.hdel(key, field_li).await) {
        Ok(cnt) => ScriptReply::Integer(i64::try_from(cnt).unwrap_or(i64::MAX)),
        Err(err) => store_err(err),
      },
    );
  }
  if name.eq_ignore_ascii_case(b"HEXISTS") {
    let [key, field] = arg_li else {
      return Some(arity_err(b"HEXISTS"));
    };
    let handle = match backend.open(tenant_id, db_id) {
      Ok(h) => h,
      Err(err) => return Some(store_err(err)),
    };
    return Some(
      match with_store!(handle, s => s.hexists(key, field).await) {
        Ok(ok) => ScriptReply::Integer(i64::from(ok)),
        Err(err) => store_err(err),
      },
    );
  }
  if name.eq_ignore_ascii_case(b"HLEN") {
    let [key] = arg_li else {
      return Some(arity_err(b"HLEN"));
    };
    let handle = match backend.open(tenant_id, db_id) {
      Ok(h) => h,
      Err(err) => return Some(store_err(err)),
    };
    return Some(match with_store!(handle, s => s.hlen(key).await) {
      Ok(cnt) => ScriptReply::Integer(i64::try_from(cnt).unwrap_or(i64::MAX)),
      Err(err) => store_err(err),
    });
  }
  if name.eq_ignore_ascii_case(b"HKEYS") || name.eq_ignore_ascii_case(b"HVALS") {
    let is_keys = name.eq_ignore_ascii_case(b"HKEYS");
    let [key] = arg_li else {
      return Some(arity_err(name));
    };
    let handle = match backend.open(tenant_id, db_id) {
      Ok(h) => h,
      Err(err) => return Some(store_err(err)),
    };
    let res = if is_keys {
      with_store!(handle, s => s.hkeys(key).await)
    } else {
      with_store!(handle, s => s.hvals(key).await)
    };
    return Some(match res {
      Ok(item_li) => ScriptReply::Array(item_li.into_iter().map(ScriptReply::Bulk).collect()),
      Err(err) => store_err(err),
    });
  }
  if name.eq_ignore_ascii_case(b"HGETALL") {
    let [key] = arg_li else {
      return Some(arity_err(b"HGETALL"));
    };
    let handle = match backend.open(tenant_id, db_id) {
      Ok(h) => h,
      Err(err) => return Some(store_err(err)),
    };
    return Some(match with_store!(handle, s => s.hgetall(key).await) {
      Ok(pair_li) => {
        if version == RespVersion::Resp3 {
          ScriptReply::Map(
            pair_li
              .into_iter()
              .map(|(k, v)| (ScriptReply::Bulk(k), ScriptReply::Bulk(v)))
              .collect(),
          )
        } else {
          let mut flat = Vec::with_capacity(pair_li.len() * 2);
          for (k, v) in pair_li {
            flat.push(ScriptReply::Bulk(k));
            flat.push(ScriptReply::Bulk(v));
          }
          ScriptReply::Array(flat)
        }
      }
      Err(err) => store_err(err),
    });
  }
  if name.eq_ignore_ascii_case(b"HINCRBY") {
    let [key, field, raw_delta] = arg_li else {
      return Some(arity_err(b"HINCRBY"));
    };
    let Some(delta) = parse_i64(raw_delta) else {
      return Some(ScriptReply::error(
        b"ERR value is not an integer or out of range",
      ));
    };
    let handle = match backend.open(tenant_id, db_id) {
      Ok(h) => h,
      Err(err) => return Some(store_err(err)),
    };
    return Some(
      match with_store!(handle, s => s.hincrby(key, field, delta).await) {
        Ok(val) => ScriptReply::Integer(val),
        Err(err) => store_err(err),
      },
    );
  }
  None
}
