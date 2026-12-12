//! Valkey key-space and container command dispatch over [`ValkeyStore`].

use core::result::Result as CoreResult;
use std::str;

use anydb_base::DatabaseId;
use anydb_kv::KvClient;
use anydb_valkey_queue::Error as QueueError;
use anydb_valkey_store::{
  Error as StoreError, MoveCfg, ScanCfg, ScanCursor, ValkeyStore, ValkeyType,
};
use ihash::{HashSet, HashSetExt};

use crate::{
  command_key_meta::{cmd_dump, cmd_memory, cmd_object, cmd_restore},
  command_store::{
    DB_INDEX_RANGE, arity_err, cursor_text, integer_reply, open, open_hook, parse_i64,
    parse_positive_count, queue_err, store_err, syntax_err,
  },
  error::Result,
  reply::ReplySink,
  store_ctx::StoreCtx,
};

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
    let Some(hook) = open_hook(ctx, sink)? else {
      return Ok(true);
    };
    let res: CoreResult<u64, QueueError> = queue.del_with_hook(&key_li, &hook).await;
    return match res {
      Ok(cnt) => {
        // Only a successful delete reclaims payload bytes.
        if cnt > 0 {
          ctx.add_removed(removed);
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
    let Some(hook) = open_hook(ctx, sink)? else {
      return Ok(true);
    };
    if name.eq_ignore_ascii_case(b"RENAMENX") {
      return match handle.rename_nx_with_hook(src, dst, &hook).await {
        Ok(ok) => integer_reply(sink, u64::from(ok)),
        Err(err) => store_err(sink, err),
      };
    }
    return match handle.rename_with_hook(src, dst, &hook).await {
      Ok(()) => {
        sink.status(b"OK")?;
        Ok(true)
      }
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"COPY") {
    return cmd_copy(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"MOVE") {
    return cmd_move(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"OBJECT") {
    return cmd_object(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"MEMORY") {
    return cmd_memory(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"DUMP") {
    return cmd_dump(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"RESTORE") {
    return cmd_restore(ctx, arg_li, sink).await;
  }
  Ok(false)
}

/// Serves `MOVE key db [REPLACE]`.
async fn cmd_move<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let (Some(key), Some(raw_db)) = (arg_li.first(), arg_li.get(1)) else {
    return arity_err(sink, b"MOVE");
  };
  let replace = match arg_li.get(2..).unwrap_or(&[]) {
    [] => false,
    [flag] if flag.eq_ignore_ascii_case(b"REPLACE") => true,
    _ => return syntax_err(sink),
  };
  let Some(raw) = parse_i64(raw_db) else {
    sink.error_body(b"ERR DB index is out of range")?;
    return Ok(true);
  };
  let Ok(db_raw) = u64::try_from(raw) else {
    sink.error_body(b"ERR DB index is out of range")?;
    return Ok(true);
  };
  if !ctx.backend.db_in_range(db_raw) {
    sink.error_body(DB_INDEX_RANGE)?;
    return Ok(true);
  }
  let db_id = DatabaseId::new(db_raw);
  // The destination hook and the destination physical range both need the
  // resolved map entry, so prime the cache before either is opened. The target
  // is registered so a rotation retry refreshes this second range as well.
  ctx.set_aux_db(db_id);
  if let Err(err) = ctx.backend.ensure_db(ctx.tenant_id, db_id, true).await {
    return store_err(sink, err);
  }
  let handle = match ctx.open() {
    Ok(handle) => handle,
    Err(err) => return store_err(sink, err),
  };
  let src_hook = match open_hook(ctx, sink)? {
    Some(hook) => hook,
    None => return Ok(true),
  };
  let dst_hook = match ctx.search_hook_db(db_id) {
    Ok(hook) => hook,
    Err(err) => return store_err(sink, err),
  };
  match handle
    .move_to_db_with_hook(
      key,
      db_id,
      key,
      MoveCfg {
        replace,
        src_hook: &src_hook,
        dst_hook: &dst_hook,
      },
    )
    .await
  {
    Ok(ok) => integer_reply(sink, u64::from(ok)),
    Err(err) => store_err(sink, err),
  }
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
  let Some(hook) = open_hook(ctx, sink)? else {
    return Ok(true);
  };
  let res = if name.eq_ignore_ascii_case(b"EXPIRE") {
    handle.expire_with_hook(key, ttl, &hook).await
  } else if name.eq_ignore_ascii_case(b"PEXPIRE") {
    handle.pexpire_with_hook(key, ttl, &hook).await
  } else if name.eq_ignore_ascii_case(b"EXPIREAT") {
    handle.expire_at_with_hook(key, ttl, &hook).await
  } else {
    handle.pexpire_at_with_hook(key, ttl, &hook).await
  };
  match res {
    Ok(ok) => integer_reply(sink, u64::from(ok)),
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
  let next = match page.cursor {
    ScanCursor::Start | ScanCursor::BucketStart => b"0".to_vec(),
    // Bucket-aligned scans expose one decimal 64-bit cursor, as every client
    // driver parses the reply with an unsigned-integer decoder.
    ScanCursor::AfterBucket { hash8 } => u64::from_be_bytes(hash8)
      .wrapping_add(1)
      .to_string()
      .into_bytes(),
    ScanCursor::AfterKey { hash8, key } => cursor_text(&[&hash8, &key]),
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
  let mut db_seen = false;
  let mut idx = 2_usize;
  while let Some(opt) = arg_li.get(idx) {
    if opt.eq_ignore_ascii_case(b"REPLACE") {
      replace = true;
      idx += 1;
    } else if opt.eq_ignore_ascii_case(b"DB") {
      // A duplicate target database has no upstream meaning, so the command is
      // rejected as a syntax error instead of silently using the last value.
      if db_seen {
        return syntax_err(sink);
      }
      db_seen = true;
      let Some(raw) = arg_li.get(idx + 1).and_then(|raw| parse_i64(raw)) else {
        return syntax_err(sink);
      };
      let Ok(raw_db) = u64::try_from(raw) else {
        sink.error_body(DB_INDEX_RANGE)?;
        return Ok(true);
      };
      if !ctx.backend.db_in_range(raw_db) {
        sink.error_body(DB_INDEX_RANGE)?;
        return Ok(true);
      }
      db_id = DatabaseId::new(raw_db);
      idx += 2;
    } else {
      return syntax_err(sink);
    }
  }
  // A cross-database copy resolves the destination range in the same retry
  // contract as `MOVE`, so the target is registered before it is opened.
  ctx.set_aux_db(db_id);
  if let Err(err) = ctx.backend.ensure_db(ctx.tenant_id, db_id, true).await {
    return store_err(sink, err);
  }
  // The source is always read through the selected database; a cross-database
  // copy writes the destination metadata and rows in the destination database
  // inside the same transaction.
  let handle = match ctx.open() {
    Ok(handle) => handle,
    Err(err) => return store_err(sink, err),
  };
  // Only a non-string or missing source carries no string payload to account;
  // every other read failure must surface instead of silently counting zero.
  let copied_byte = match handle.str_len(src).await {
    Ok(len) => len,
    Err(StoreError::WrongType | StoreError::NoSuchKey) => 0,
    Err(err) => return store_err(sink, err),
  };
  let hook = match ctx.search_hook_db(db_id) {
    Ok(hook) => hook,
    Err(err) => return store_err(sink, err),
  };
  let res = if db_id == ctx.db_id {
    handle.copy_with_hook(src, dst, replace, &hook).await
  } else {
    handle
      .copy_to_db_with_hook(src, db_id, dst, replace, &hook)
      .await
  };
  match res {
    Ok(ok) => {
      if ok {
        ctx.add_written(copied_byte);
      }
      integer_reply(sink, u64::from(ok))
    }
    Err(err) => store_err(sink, err),
  }
}

/// Parses one opaque `SCAN` cursor bulk string.
fn parse_scan_cursor(raw: &[u8]) -> Option<ScanCursor> {
  let cursor: u64 = str::from_utf8(raw).ok()?.parse().ok()?;
  if cursor == 0 {
    return Some(ScanCursor::bucket_start());
  }
  Some(ScanCursor::AfterBucket {
    hash8: (cursor - 1).to_be_bytes(),
  })
}
