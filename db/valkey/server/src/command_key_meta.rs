//! Key metadata commands: `OBJECT`, `MEMORY`, `DUMP` and `RESTORE`.

use core::{result::Result as CoreResult, slice::from_ref};

use anydb_base::{DatabaseId, TenantId, now_ms};
use anydb_kv::{GcPd, KvClient};
use anydb_valkey_proto::{CmdArgLi, command_spec};
use anydb_valkey_queue::Error as QueueError;
use anydb_valkey_repl::{
  DumpError, HashField, SnapshotValue, ZSetItem, decode_dump_value, encode_dump_value,
};
use anydb_valkey_store::{
  Error as StoreError, FieldExpireCond, KeyValue, MEMORY_SAMPLE_DEFAULT, MEMORY_SAMPLE_MAX, SetCfg,
  ValkeyStore, ValkeyType, ZAddCfg, ZItem, ZRangeBy, ZRangeCfg,
};
use hio::r#trait::RemoteWake;
use ihash::{HashMap, HashMapExt, hash64};

use crate::{
  command_store::{arity_err, open, open_hook, parse_i64, queue_err, store_err, syntax_err},
  error::Result,
  key_meta::key_index_li,
  login_reply::clamp_i64,
  reply::ReplySink,
  server::ValkeyServer,
  session::ValkeySession,
  store_ctx::StoreCtx,
};

/// Upper bound of the per-core key last-access map.
const KEY_ACCESS_CAP: usize = 8_192;
/// Upstream error of `OBJECT FREQ` without an LFU policy.
const FREQ_ERR: &[u8] = b"ERR An LFU maxmemory policy is not selected, access frequency not tracked. Please note that when switching between maxmemory policies at runtime LFU and LRU data will take some time to adjust.";
/// Upstream error of `RESTORE` with a mismatching version or checksum.
const DUMP_CHECK_ERR: &[u8] = b"ERR DUMP payload version or checksum are wrong";
/// Upstream error of `RESTORE` with an undecodable body.
const DUMP_FORMAT_ERR: &[u8] = b"ERR Bad data format";

/// Map key of one last-access record: tenant, database and 64-bit key hash.
///
/// Hashing keeps the touch path allocation-free even for very large keys; the
/// clock only feeds an approximate idle time, so a 64-bit collision is
/// harmless.
type KeyAccessKey = (TenantId, DatabaseId, u64);

/// Bounded per-core last-access clock used by `OBJECT IDLETIME`.
pub(crate) struct KeyAccess {
  last_ms: HashMap<KeyAccessKey, u64>,
}

impl KeyAccess {
  /// Builds an empty access clock.
  pub(crate) fn new() -> Self {
    Self {
      last_ms: HashMap::new(),
    }
  }

  /// Records one access of `key` at `now_ms`.
  pub(crate) fn touch(&mut self, tenant_id: TenantId, db_id: DatabaseId, key: &[u8], now_ms: u64) {
    let slot = (tenant_id, db_id, hash64(key));
    if self.last_ms.len() >= KEY_ACCESS_CAP && !self.last_ms.contains_key(&slot) {
      // Bounded reset keeps every touch O(1) amortised without an LRU list.
      self.last_ms.clear();
    }
    self.last_ms.insert(slot, now_ms);
  }

  /// Last access of `key` on this core, if it was ever read.
  pub(crate) fn last_ms(&self, tenant_id: TenantId, db_id: DatabaseId, key: &[u8]) -> Option<u64> {
    self.last_ms.get(&(tenant_id, db_id, hash64(key))).copied()
  }
}

impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ValkeyServer<B, W, P> {
  /// Records the key arguments of one invocation on the access clock.
  pub(crate) fn touch_command_keys(
    &self,
    session: &ValkeySession,
    name: &[u8],
    list: &CmdArgLi<'_>,
  ) {
    if [
      b"OBJECT".as_slice(),
      b"MEMORY",
      b"TYPE",
      b"TTL",
      b"PTTL",
      b"EXISTS",
      b"DUMP",
    ]
    .iter()
    .any(|cmd| name.eq_ignore_ascii_case(cmd))
    {
      return;
    }
    let Some(spec) = command_spec(name) else {
      return;
    };
    let arg_li = list.arg_li();
    let tenant_id = session.tenant_id();
    let db_id = session.db_id;
    let now = now_ms();
    let mut access = self.backend.key_access.borrow_mut();
    for key_spec in spec.key_spec_li {
      let Ok(Some(index_li)) = key_index_li(key_spec, arg_li) else {
        continue;
      };
      for idx in index_li {
        if let Some(arg) = arg_li.get(idx) {
          access.touch(tenant_id, db_id, arg.as_bytes(), now);
        }
      }
    }
  }
}

/// Serves `OBJECT ENCODING|IDLETIME|FREQ|REFCOUNT`.
pub(crate) async fn cmd_object<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let [sub, key] = arg_li else {
    return arity_err(sink, b"OBJECT");
  };
  let encoding = sub.eq_ignore_ascii_case(b"ENCODING");
  let idletime = sub.eq_ignore_ascii_case(b"IDLETIME");
  let freq = sub.eq_ignore_ascii_case(b"FREQ");
  let refcount = sub.eq_ignore_ascii_case(b"REFCOUNT");
  if !encoding && !idletime && !freq && !refcount {
    sink.error_body(b"ERR Unknown subcommand or wrong number of arguments for 'OBJECT'")?;
    return Ok(true);
  }
  let Some(handle) = open(ctx, sink)? else {
    return Ok(true);
  };
  let Some(info) = (match handle.object_info(key).await {
    Ok(info) => info,
    Err(err) => return store_err(sink, err),
  }) else {
    sink.null()?;
    return Ok(true);
  };
  if encoding {
    sink.bulk(Some(info.encoding.as_bytes()))?;
  } else if idletime {
    let last = ctx
      .backend
      .key_access
      .borrow()
      .last_ms(ctx.tenant_id, ctx.db_id, key)
      .map_or(info.last_write_ms, |touch| touch.max(info.last_write_ms));
    let idle_sec = now_ms().saturating_sub(last) / 1_000;
    sink.integer(clamp_i64(idle_sec))?;
  } else if freq {
    sink.error_body(FREQ_ERR)?;
  } else {
    sink.integer(clamp_i64(info.refcount))?;
  }
  Ok(true)
}

/// Serves `MEMORY USAGE key [SAMPLES n]` and `MEMORY STATS`.
pub(crate) async fn cmd_memory<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let Some(sub) = arg_li.first() else {
    return arity_err(sink, b"MEMORY");
  };
  let Some(handle) = open(ctx, sink)? else {
    return Ok(true);
  };
  if sub.eq_ignore_ascii_case(b"STATS") {
    if arg_li.len() != 1 {
      return arity_err(sink, b"MEMORY|STATS");
    }
    let stat = match handle.db_key_stat().await {
      Ok(stat) => stat,
      Err(err) => return store_err(sink, err),
    };
    let per_key = stat.used_memory.checked_div(stat.key_cnt).unwrap_or(0);
    sink.map_len(4)?;
    for (name, value) in [
      (b"used_memory".as_slice(), stat.used_memory),
      (b"keys.count", stat.key_cnt),
      (b"keys.bytes-per-key", per_key),
      (b"dataset.bytes", stat.used_memory),
    ] {
      sink.bulk(Some(name))?;
      sink.integer(clamp_i64(value))?;
    }
    sink.end()?;
    return Ok(true);
  }
  if !sub.eq_ignore_ascii_case(b"USAGE") {
    sink.error_body(b"ERR unknown subcommand")?;
    return Ok(true);
  }
  let [_, key, rest @ ..] = arg_li else {
    return arity_err(sink, b"MEMORY|USAGE");
  };
  let samples = match rest {
    [] => MEMORY_SAMPLE_DEFAULT,
    [flag, raw] if flag.eq_ignore_ascii_case(b"SAMPLES") => {
      let Some(cnt) = parse_i64(raw) else {
        sink.error_body(b"ERR value is not an integer or out of range")?;
        return Ok(true);
      };
      if cnt < 0 {
        sink.error_body(b"ERR value is not an integer or out of range")?;
        return Ok(true);
      }
      usize::try_from(cnt).map_or(MEMORY_SAMPLE_MAX, |cnt| cnt.min(MEMORY_SAMPLE_MAX))
    }
    _ => return syntax_err(sink),
  };
  match handle.memory_usage(key, samples).await {
    Ok(Some(byte)) => sink
      .integer(i64::try_from(byte).unwrap_or(i64::MAX))
      .map(|()| true),
    Ok(None) => sink.null().map(|()| true),
    Err(err) => store_err(sink, err),
  }
}

/// Serves `DUMP key`.
pub(crate) async fn cmd_dump<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let [key] = arg_li else {
    return arity_err(sink, b"DUMP");
  };
  let Some(handle) = open(ctx, sink)? else {
    return Ok(true);
  };
  let Some(kind) = (match handle.type_of(key).await {
    Ok(kind) => kind,
    Err(err) => return store_err(sink, err),
  }) else {
    sink.null()?;
    return Ok(true);
  };
  let value = match kind {
    ValkeyType::String => match handle.get(key).await {
      Ok(Some(raw)) => SnapshotValue::String(raw),
      Ok(None) => return Ok(true),
      Err(err) => return store_err(sink, err),
    },
    ValkeyType::Hash => match dump_hash(handle.as_ref(), key).await {
      Ok(field_li) => SnapshotValue::Hash(field_li),
      Err(err) => return store_err(sink, err),
    },
    ValkeyType::Set => match handle.smembers(key).await {
      Ok(member_li) => SnapshotValue::Set(member_li),
      Err(err) => return store_err(sink, err),
    },
    ValkeyType::ZSet => match handle
      .zrange(
        key,
        &ZRangeBy::Index { start: 0, stop: -1 },
        ZRangeCfg::default(),
      )
      .await
    {
      Ok(item_li) => SnapshotValue::ZSet(
        item_li
          .into_iter()
          .map(|item| ZSetItem {
            member: item.member,
            score: item.score,
          })
          .collect(),
      ),
      Err(err) => return store_err(sink, err),
    },
    ValkeyType::List => {
      let queue = match ctx.open_queue() {
        Ok(queue) => queue,
        Err(err) => return queue_err(sink, err),
      };
      match queue.lrange(key, 0, -1).await {
        Ok(element_li) => SnapshotValue::List(element_li),
        Err(err) => return queue_err(sink, err),
      }
    }
    ValkeyType::Stream | ValkeyType::Hll | ValkeyType::Json => {
      sink.error_body(b"ERR DUMP is not supported for this key type")?;
      return Ok(true);
    }
  };
  match encode_dump_value(&value) {
    Ok(payload) => sink.bulk(Some(&payload)).map(|()| true),
    Err(_) => sink.error_body(b"ERR DUMP failed").map(|()| true),
  }
}

/// Reads one hash body and its absolute field deadlines.
async fn dump_hash<B: KvClient + 'static>(
  handle: &ValkeyStore<B>,
  key: &[u8],
) -> CoreResult<Vec<HashField>, StoreError> {
  let pair_li = handle.hgetall(key).await?;
  let field_li: Vec<Vec<u8>> = pair_li.iter().map(|(field, _)| field.clone()).collect();
  let deadline_li = handle.hpexpiretime(key, &field_li).await?;
  Ok(
    pair_li
      .into_iter()
      .zip(deadline_li)
      .map(|((field, value), deadline)| HashField {
        field,
        value,
        expire_at_ms: u64::try_from(deadline).ok(),
      })
      .collect(),
  )
}

/// Serves `RESTORE key ttl payload [REPLACE] [ABSTTL]`.
pub(crate) async fn cmd_restore<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let [key, raw_ttl, payload, rest @ ..] = arg_li else {
    return arity_err(sink, b"RESTORE");
  };
  let mut replace = false;
  let mut absttl = false;
  for opt in rest {
    if opt.eq_ignore_ascii_case(b"REPLACE") && !replace {
      replace = true;
    } else if opt.eq_ignore_ascii_case(b"ABSTTL") && !absttl {
      absttl = true;
    } else {
      return syntax_err(sink);
    }
  }
  let Some(ttl) = parse_i64(raw_ttl) else {
    sink.error_body(b"ERR value is not an integer or out of range")?;
    return Ok(true);
  };
  if ttl < 0 {
    sink.error_body(b"ERR Invalid TTL value, must be >= 0")?;
    return Ok(true);
  }
  let value = match decode_dump_value(payload) {
    Ok(value) => value,
    Err(DumpError::Check) => {
      sink.error_body(DUMP_CHECK_ERR)?;
      return Ok(true);
    }
    Err(DumpError::Format) => {
      sink.error_body(DUMP_FORMAT_ERR)?;
      return Ok(true);
    }
  };
  if matches!(value, SnapshotValue::Stream(_)) {
    sink.error_body(DUMP_FORMAT_ERR)?;
    return Ok(true);
  }
  let Some(handle) = open(ctx, sink)? else {
    return Ok(true);
  };
  let exists = match handle.exists(from_ref(key)).await {
    Ok(cnt) => cnt,
    Err(err) => return store_err(sink, err),
  };
  if exists != 0 {
    if !replace {
      sink.error_body(b"BUSYKEY Target key name already exists.")?;
      return Ok(true);
    }
    let queue = match ctx.open_queue() {
      Ok(queue) => queue,
      Err(err) => return queue_err(sink, err),
    };
    let Some(hook) = open_hook(ctx, sink)? else {
      return Ok(true);
    };
    let res: CoreResult<u64, QueueError> = queue.del_with_hook(from_ref(key), &hook).await;
    if let Err(err) = res {
      return queue_err(sink, err);
    }
  }
  match value {
    SnapshotValue::List(element_li) => {
      let queue = match ctx.open_queue() {
        Ok(queue) => queue,
        Err(err) => return queue_err(sink, err),
      };
      if let Err(err) = queue.rpush(key, &element_li).await {
        return queue_err(sink, err);
      }
    }
    other => {
      if let Err(err) = restore_value(handle.as_ref(), key, other).await {
        return store_err(sink, err);
      }
    }
  }
  if ttl > 0 {
    let res = if absttl {
      handle.pexpire_at(key, ttl).await
    } else {
      handle.pexpire(key, ttl).await
    };
    if let Err(err) = res {
      return store_err(sink, err);
    }
  }
  sink.status(b"OK")?;
  Ok(true)
}

/// Writes one decoded dump body into the store.
async fn restore_value<B: KvClient + 'static>(
  handle: &ValkeyStore<B>,
  key: &[u8],
  value: SnapshotValue,
) -> CoreResult<(), StoreError> {
  match value {
    SnapshotValue::String(raw) => {
      handle.set(key, &raw, SetCfg::default()).await?;
    }
    SnapshotValue::Hash(field_li) => {
      let pair_li: Vec<KeyValue> = field_li
        .iter()
        .map(|field| (field.field.clone(), field.value.clone()))
        .collect();
      handle.hset(key, &pair_li).await?;
      for field in &field_li {
        if let Some(deadline) = field.expire_at_ms {
          let deadline = i64::try_from(deadline).map_err(|_| StoreError::Overflow)?;
          handle
            .hpexpire_at(
              key,
              from_ref(&field.field),
              deadline,
              FieldExpireCond::Always,
            )
            .await?;
        }
      }
    }
    SnapshotValue::Set(member_li) => {
      handle.sadd(key, &member_li).await?;
    }
    SnapshotValue::ZSet(item_li) => {
      let zset_li: Vec<ZItem> = item_li
        .into_iter()
        .map(|item| ZItem::new(item.score, item.member))
        .collect();
      handle.zadd(key, &zset_li, ZAddCfg::default()).await?;
    }
    SnapshotValue::List(_) | SnapshotValue::Stream(_) => return Err(StoreError::CorruptMeta),
  }
  Ok(())
}
