//! Valkey set command dispatch over [`ValkeyStore`].

use anydb_base::{DatabaseId, TenantId};
use anydb_kv::KvClient;
use anydb_valkey_lua::ScriptReply;
use anydb_valkey_proto::RespVersion;
use anydb_valkey_store::{SRandMember, ValkeyStore};

use crate::{
  backend::ValkeyBackend,
  command_store::{arity_err, null_reply, parse_i64, store_err, syntax_err},
};

/// Executes one set command or returns `None` when `name` is not a set command.
pub(crate) async fn exec_set_cmd<B: KvClient + 'static>(
  backend: &ValkeyBackend<B>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  version: RespVersion,
  name: &[u8],
  arg_li: &[Vec<u8>],
) -> Option<ScriptReply> {
  if !is_set_cmd(name) {
    return None;
  }
  let handle = match backend.open(tenant_id, db_id) {
    Ok(handle) => handle,
    Err(err) => return Some(store_err(err)),
  };
  if name.eq_ignore_ascii_case(b"SADD") {
    let Some(key) = arg_li.first() else {
      return Some(arity_err(name));
    };
    let member_li = arg_li.get(1..).unwrap_or(&[]);
    if member_li.is_empty() {
      return Some(arity_err(name));
    }
    return Some(match handle.sadd(key, member_li).await {
      Ok(cnt) => integer_reply(cnt),
      Err(err) => store_err(err),
    });
  }
  if name.eq_ignore_ascii_case(b"SREM") {
    let Some(key) = arg_li.first() else {
      return Some(arity_err(name));
    };
    let member_li = arg_li.get(1..).unwrap_or(&[]);
    if member_li.is_empty() {
      return Some(arity_err(name));
    }
    return Some(match handle.srem(key, member_li).await {
      Ok(cnt) => integer_reply(cnt),
      Err(err) => store_err(err),
    });
  }
  if name.eq_ignore_ascii_case(b"SISMEMBER") {
    let [key, member] = arg_li else {
      return Some(arity_err(name));
    };
    return Some(match handle.sismember(key, member).await {
      Ok(ok) => ScriptReply::Integer(i64::from(ok)),
      Err(err) => store_err(err),
    });
  }
  if name.eq_ignore_ascii_case(b"SMISMEMBER") {
    let Some(key) = arg_li.first() else {
      return Some(arity_err(name));
    };
    let member_li = arg_li.get(1..).unwrap_or(&[]);
    if member_li.is_empty() {
      return Some(arity_err(name));
    }
    return Some(match handle.smismember(key, member_li).await {
      Ok(hit_li) => ScriptReply::Array(
        hit_li
          .into_iter()
          .map(|hit| ScriptReply::Integer(i64::from(hit)))
          .collect(),
      ),
      Err(err) => store_err(err),
    });
  }
  if name.eq_ignore_ascii_case(b"SCARD") {
    let [key] = arg_li else {
      return Some(arity_err(name));
    };
    return Some(match handle.scard(key).await {
      Ok(cnt) => integer_reply(cnt),
      Err(err) => store_err(err),
    });
  }
  if name.eq_ignore_ascii_case(b"SMEMBERS") {
    let [key] = arg_li else {
      return Some(arity_err(name));
    };
    return Some(match handle.smembers(key).await {
      Ok(member_li) => bulk_li_reply(member_li),
      Err(err) => store_err(err),
    });
  }
  if name.eq_ignore_ascii_case(b"SMOVE") {
    let [src, dst, member] = arg_li else {
      return Some(arity_err(name));
    };
    return Some(match handle.smove(src, dst, member).await {
      Ok(ok) => ScriptReply::Integer(i64::from(ok)),
      Err(err) => store_err(err),
    });
  }
  if name.eq_ignore_ascii_case(b"SPOP") || name.eq_ignore_ascii_case(b"SRANDMEMBER") {
    return Some(exec_random(&handle, version, name, arg_li).await);
  }
  if name.eq_ignore_ascii_case(b"SDIFF")
    || name.eq_ignore_ascii_case(b"SINTER")
    || name.eq_ignore_ascii_case(b"SUNION")
  {
    if arg_li.is_empty() {
      return Some(arity_err(name));
    }
    let res = if name.eq_ignore_ascii_case(b"SDIFF") {
      handle.sdiff(arg_li).await
    } else if name.eq_ignore_ascii_case(b"SINTER") {
      handle.sinter(arg_li).await
    } else {
      handle.sunion(arg_li).await
    };
    return Some(match res {
      Ok(member_li) => bulk_li_reply(member_li),
      Err(err) => store_err(err),
    });
  }
  if name.eq_ignore_ascii_case(b"SDIFFSTORE")
    || name.eq_ignore_ascii_case(b"SINTERSTORE")
    || name.eq_ignore_ascii_case(b"SUNIONSTORE")
  {
    let Some(dst) = arg_li.first() else {
      return Some(arity_err(name));
    };
    let key_li = arg_li.get(1..).unwrap_or(&[]);
    if key_li.is_empty() {
      return Some(arity_err(name));
    }
    let res = if name.eq_ignore_ascii_case(b"SDIFFSTORE") {
      handle.sdiffstore(dst, key_li).await
    } else if name.eq_ignore_ascii_case(b"SINTERSTORE") {
      handle.sinterstore(dst, key_li).await
    } else {
      handle.sunionstore(dst, key_li).await
    };
    return Some(match res {
      Ok(cnt) => integer_reply(cnt),
      Err(err) => store_err(err),
    });
  }
  if name.eq_ignore_ascii_case(b"SINTERCARD") {
    let Some(raw_num_key) = arg_li.first() else {
      return Some(arity_err(name));
    };
    let Some(num_key) = parse_i64(raw_num_key).and_then(|cnt| usize::try_from(cnt).ok()) else {
      return Some(ScriptReply::error(b"ERR numkeys should be greater than 0"));
    };
    let Some(need) = num_key.checked_add(1) else {
      return Some(ScriptReply::error(
        b"ERR Number of keys can't be greater than number of args",
      ));
    };
    if num_key == 0 || arg_li.len() < need {
      return Some(ScriptReply::error(
        b"ERR Number of keys can't be greater than number of args",
      ));
    }
    let key_li = &arg_li[1..=num_key];
    let limit = match parse_limit(arg_li.get(need..).unwrap_or(&[])) {
      Some(limit) => limit,
      None => return Some(syntax_err()),
    };
    return Some(match handle.sintercard(key_li, limit).await {
      Ok(cnt) => integer_reply(cnt),
      Err(err) => store_err(err),
    });
  }
  None
}

/// Whether `name` is one of the set commands handled here.
fn is_set_cmd(name: &[u8]) -> bool {
  [
    b"SADD".as_slice(),
    b"SREM",
    b"SISMEMBER",
    b"SMISMEMBER",
    b"SCARD",
    b"SMEMBERS",
    b"SMOVE",
    b"SPOP",
    b"SRANDMEMBER",
    b"SDIFF",
    b"SINTER",
    b"SUNION",
    b"SDIFFSTORE",
    b"SINTERSTORE",
    b"SUNIONSTORE",
    b"SINTERCARD",
  ]
  .iter()
  .any(|cmd| name.eq_ignore_ascii_case(cmd))
}

/// Serves `SPOP` and `SRANDMEMBER` in their single and counted forms.
async fn exec_random<B: KvClient + 'static>(
  handle: &ValkeyStore<B>,
  version: RespVersion,
  name: &[u8],
  arg_li: &[Vec<u8>],
) -> ScriptReply {
  let Some(key) = arg_li.first() else {
    return arity_err(name);
  };
  let count = match arg_li.get(1) {
    Some(raw) => match parse_i64(raw) {
      Some(count) => Some(count),
      None => return ScriptReply::error(b"ERR value is not an integer or out of range"),
    },
    None => None,
  };
  if arg_li.len() > 2 {
    return arity_err(name);
  }
  let res = if name.eq_ignore_ascii_case(b"SPOP") {
    handle.spop(key, count).await
  } else {
    handle.srandmember(key, count).await
  };
  match res {
    Ok(SRandMember::Member(member)) => {
      member.map_or_else(|| null_reply(version), ScriptReply::Bulk)
    }
    Ok(SRandMember::MemberList(member_li)) => bulk_li_reply(member_li),
    Err(err) => store_err(err),
  }
}

/// Parses the optional `LIMIT` clause of `SINTERCARD`.
fn parse_limit(rest: &[Vec<u8>]) -> Option<usize> {
  match rest {
    [] => Some(0),
    [flag, raw] if flag.eq_ignore_ascii_case(b"LIMIT") => usize::try_from(parse_i64(raw)?).ok(),
    _ => None,
  }
}

/// Formats one unsigned counter as an integer reply.
fn integer_reply(raw: u64) -> ScriptReply {
  ScriptReply::Integer(i64::try_from(raw).unwrap_or(i64::MAX))
}

/// Formats one member list as an array of bulk strings.
fn bulk_li_reply(member_li: Vec<Vec<u8>>) -> ScriptReply {
  ScriptReply::Array(member_li.into_iter().map(ScriptReply::Bulk).collect())
}
