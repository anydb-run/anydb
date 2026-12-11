//! Valkey key-space and container command dispatch over [`ValkeyStore`].

use core::result::Result as CoreResult;

use anydb_base::DatabaseId;
use anydb_kv::KvClient;
use anydb_valkey_store::{
  Error as StoreError, KEY_HASH_LEN, ScanCfg, ScanCursor, ValkeyStore, ValkeyType,
};
use ihash::{HashSet, HashSetExt};

use crate::{
  backend::StoreCtx,
  command_search::{IndexError, index_err, sync_delete, sync_key},
  command_store::{
    arity_err, cursor_decode, cursor_text, integer_reply, open, parse_i64, parse_positive_count,
    queue_err, store_err, syntax_err,
  },
  error::Result,
  reply::ReplySink,
};

/// Reply body of a `COPY ... DB` denied by the database ACL.
const NOPERM_DB: &[u8] = b"NOPERM this user has no permissions to access the selected database";

/// Executes one key-space command or returns `false` when `name` is not one.
pub(crate) async fn exec_key_cmd<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  name: &[u8],
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  if name.eq_ignore_ascii_case(b"DEL") || name.eq_ignore_ascii_case(b"UNLINK") {
    if arg_li.is_empty() {
      return arity_err(sink, name);
    }
    let Some(handle) = open(ctx, sink)? else {
      return Ok(true);
    };
    // A repeated key is deleted once, so the logical byte accounting and the
    // index cleanup cannot double-count or run twice.
    let mut seen: HashSet<&[u8]> = HashSet::new();
    let key_li: Vec<Vec<u8>> = arg_li
      .iter()
      .filter(|key| seen.insert(key.as_slice()))
      .cloned()
      .collect();
    // The string length is the only payload size the container API exposes
    // without materialising a non-string container, so it feeds the logical
    // byte accounting for string keys and leaves other types at zero.
    let mut removed = 0_usize;
    for key in &key_li {
      if let Ok(len) = handle.str_len(key).await {
        removed = removed.saturating_add(len);
      }
    }
    // The queue engine also reclaims the independent consumer-group versions
    // of a deleted stream, which a plain metadata delete would orphan.
    let queue = match ctx.open_queue() {
      Ok(queue) => queue,
      Err(err) => return queue_err(sink, err),
    };
    return match queue.del(&key_li).await {
      Ok(cnt) => {
        // Only a successful delete reclaims payload bytes.
        if cnt > 0 {
          ctx.add_removed(removed);
        }
        for key in &key_li {
          if let Err(err) = sync_delete(ctx, key).await {
            return index_err(sink, err);
          }
        }
        integer_reply(sink, cnt)
      }
      Err(err) => queue_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"EXISTS") {
    if arg_li.is_empty() {
      return arity_err(sink, b"EXISTS");
    }
    let Some(handle) = open(ctx, sink)? else {
      return Ok(true);
    };
    return match handle.exists(arg_li).await {
      Ok(cnt) => integer_reply(sink, cnt),
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"TYPE") {
    let [key] = arg_li else {
      return arity_err(sink, b"TYPE");
    };
    let Some(handle) = open(ctx, sink)? else {
      return Ok(true);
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
    let Some(handle) = open(ctx, sink)? else {
      return Ok(true);
    };
    let res = if p {
      handle.pttl(key).await
    } else {
      handle.ttl(key).await
    };
    return match res {
      Ok(val) => sink.integer(val).map(|()| true),
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"EXPIRE")
    || name.eq_ignore_ascii_case(b"PEXPIRE")
    || name.eq_ignore_ascii_case(b"EXPIREAT")
    || name.eq_ignore_ascii_case(b"PEXPIREAT")
  {
    return cmd_expire(ctx, name, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"PERSIST") {
    let [key] = arg_li else {
      return arity_err(sink, b"PERSIST");
    };
    let Some(handle) = open(ctx, sink)? else {
      return Ok(true);
    };
    return match handle.persist(key).await {
      Ok(ok) => integer_reply(sink, u64::from(ok)),
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"SCAN") {
    return cmd_scan(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"KEYS") {
    let [pattern] = arg_li else {
      return arity_err(sink, b"KEYS");
    };
    let Some(handle) = open(ctx, sink)? else {
      return Ok(true);
    };
    return match handle.keys(pattern).await {
      Ok(key_li) => {
        sink.bulk_li(key_li)?;
        Ok(true)
      }
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"RANDOMKEY") {
    if !arg_li.is_empty() {
      return arity_err(sink, b"RANDOMKEY");
    }
    let Some(handle) = open(ctx, sink)? else {
      return Ok(true);
    };
    return match handle.random_key().await {
      Ok(Some(key)) => {
        sink.bulk(Some(&key))?;
        Ok(true)
      }
      Ok(None) => {
        sink.null()?;
        Ok(true)
      }
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"RENAME") || name.eq_ignore_ascii_case(b"RENAMENX") {
    let [src, dst] = arg_li else {
      return arity_err(sink, name);
    };
    let Some(handle) = open(ctx, sink)? else {
      return Ok(true);
    };
    if name.eq_ignore_ascii_case(b"RENAMENX") {
      return match handle.rename_nx(src, dst).await {
        Ok(ok) => {
          if ok && let Err(err) = rename_hook(ctx, src, dst).await {
            return index_err(sink, err);
          }
          integer_reply(sink, u64::from(ok))
        }
        Err(err) => store_err(sink, err),
      };
    }
    return match handle.rename(src, dst).await {
      Ok(()) => {
        if let Err(err) = rename_hook(ctx, src, dst).await {
          return index_err(sink, err);
        }
        sink.status(b"OK")?;
        Ok(true)
      }
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"COPY") {
    return cmd_copy(ctx, arg_li, sink).await;
  }
  Ok(false)
}

/// Serves `EXPIRE`, `PEXPIRE`, `EXPIREAT` and `PEXPIREAT`.
async fn cmd_expire<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  name: &[u8],
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let [key, raw_ttl] = arg_li else {
    return arity_err(sink, name);
  };
  let Some(ttl) = parse_i64(raw_ttl) else {
    sink.error_body(b"ERR value is not an integer or out of range")?;
    return Ok(true);
  };
  let Some(handle) = open(ctx, sink)? else {
    return Ok(true);
  };
  let res = if name.eq_ignore_ascii_case(b"EXPIRE") {
    handle.expire(key, ttl).await
  } else if name.eq_ignore_ascii_case(b"PEXPIRE") {
    handle.pexpire(key, ttl).await
  } else if name.eq_ignore_ascii_case(b"EXPIREAT") {
    handle.expire_at(key, ttl).await
  } else {
    handle.pexpire_at(key, ttl).await
  };
  match res {
    Ok(ok) => {
      // A non-positive TTL or a past absolute deadline deletes the key, so any
      // indexed Hash or JSON document must leave the search engine as well.
      if ok
        && ttl <= 0
        && let Err(err) = sync_delete(ctx, key).await
      {
        return index_err(sink, err);
      }
      integer_reply(sink, u64::from(ok))
    }
    Err(err) => store_err(sink, err),
  }
}

/// Serves `SCAN cursor [MATCH pattern] [COUNT count] [TYPE type]`.
async fn cmd_scan<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let Some(raw_cursor) = arg_li.first() else {
    return arity_err(sink, b"SCAN");
  };
  let Some(cursor) = parse_scan_cursor(raw_cursor) else {
    sink.error_body(b"ERR invalid cursor")?;
    return Ok(true);
  };
  let mut cfg = ScanCfg::default();
  let mut type_filter = None;
  let mut idx = 1_usize;
  while let Some(opt) = arg_li.get(idx) {
    if opt.eq_ignore_ascii_case(b"MATCH") {
      let Some(pattern) = arg_li.get(idx + 1) else {
        return syntax_err(sink);
      };
      cfg.pattern = Some(pattern.clone());
      idx += 2;
    } else if opt.eq_ignore_ascii_case(b"COUNT") {
      let Some(count) = parse_positive_count(arg_li.get(idx + 1), sink)? else {
        return Ok(true);
      };
      cfg.count = count;
      idx += 2;
    } else if opt.eq_ignore_ascii_case(b"TYPE") {
      let Some(raw) = arg_li.get(idx + 1) else {
        return syntax_err(sink);
      };
      type_filter = Some(raw.clone());
      idx += 2;
    } else {
      return syntax_err(sink);
    }
  }
  let Some(handle) = open(ctx, sink)? else {
    return Ok(true);
  };
  let page = match handle.scan(&cursor, &cfg).await {
    Ok(page) => page,
    Err(err) => return store_err(sink, err),
  };
  let key_li = match type_filter {
    None => page.key_li,
    Some(filter) => match filter_type_li(&handle, page.key_li, &filter).await {
      Ok(key_li) => key_li,
      Err(err) => return store_err(sink, err),
    },
  };
  let next = if page.cursor.is_start() {
    b"0".to_vec()
  } else {
    cursor_text(&[&page.cursor.hash8, &page.cursor.key])
  };
  sink.array_len(2)?;
  sink.bulk(Some(&next))?;
  sink.bulk_li(key_li)?;
  sink.end()?;
  Ok(true)
}

/// Keeps the keys whose container type name matches `filter`.
///
/// A storage failure propagates instead of silently dropping a key from the
/// scan page, so a transient read error can never mask entries.
async fn filter_type_li<B: KvClient + 'static>(
  handle: &ValkeyStore<B>,
  key_li: Vec<Vec<u8>>,
  filter: &[u8],
) -> CoreResult<Vec<Vec<u8>>, StoreError> {
  let mut out = Vec::with_capacity(key_li.len());
  for key in key_li {
    if let Some(tp) = handle.type_of(&key).await?
      && type_matches(filter, tp)
    {
      out.push(key);
    }
  }
  Ok(out)
}

/// Whether one advertised `TYPE` name selects a stored container type.
fn type_matches(filter: &[u8], tp: ValkeyType) -> bool {
  filter.eq_ignore_ascii_case(tp.type_name().as_bytes())
}

/// Serves `COPY src dst [DB destination-db] [REPLACE]`.
async fn cmd_copy<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let (Some(src), Some(dst)) = (arg_li.first(), arg_li.get(1)) else {
    return arity_err(sink, b"COPY");
  };
  let mut replace = false;
  let mut db_id = ctx.db_id;
  let mut idx = 2_usize;
  while let Some(opt) = arg_li.get(idx) {
    if opt.eq_ignore_ascii_case(b"REPLACE") {
      replace = true;
      idx += 1;
    } else if opt.eq_ignore_ascii_case(b"DB") {
      let Some(raw) = arg_li.get(idx + 1).and_then(|raw| parse_i64(raw)) else {
        return syntax_err(sink);
      };
      let Ok(raw_db) = u64::try_from(raw) else {
        sink.error_body(b"ERR DB index is out of range")?;
        return Ok(true);
      };
      db_id = DatabaseId::new(raw_db);
      idx += 2;
    } else {
      return syntax_err(sink);
    }
  }
  if !ctx.policy.allows_db(db_id.get()) {
    sink.error_body(NOPERM_DB)?;
    return Ok(true);
  }
  // The source is always read through the selected database; a cross-database
  // copy writes the destination metadata and rows in the destination database
  // inside the same transaction.
  let handle = match ctx.open() {
    Ok(handle) => handle,
    Err(err) => return store_err(sink, err),
  };
  let copied_byte = handle.str_len(src).await.unwrap_or(0);
  let res = if db_id == ctx.db_id {
    handle.copy(src, dst, replace).await
  } else {
    handle.copy_to_db(src, db_id, dst, replace).await
  };
  match res {
    Ok(ok) => {
      if ok {
        ctx.add_written(copied_byte);
        let dst_ctx = StoreCtx::new(ctx.backend, ctx.tenant_id, db_id, ctx.policy);
        if let Err(err) = sync_key(&dst_ctx, dst).await {
          return index_err(sink, err);
        }
      }
      integer_reply(sink, u64::from(ok))
    }
    Err(err) => store_err(sink, err),
  }
}

/// Refreshes the source and destination documents of one rename.
async fn rename_hook<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  src: &[u8],
  dst: &[u8],
) -> CoreResult<(), IndexError> {
  sync_delete(ctx, src).await?;
  sync_key(ctx, dst).await
}

/// Parses one opaque `SCAN` cursor bulk string.
fn parse_scan_cursor(raw: &[u8]) -> Option<ScanCursor> {
  if raw == b"0" {
    return Some(ScanCursor::start());
  }
  let part_li = cursor_decode(raw)?;
  let hash = part_li.first()?;
  if hash.len() != KEY_HASH_LEN {
    return None;
  }
  let key = part_li.get(1).cloned().unwrap_or_default();
  let hash8: [u8; KEY_HASH_LEN] = hash.as_slice().try_into().ok()?;
  Some(ScanCursor { hash8, key })
}
