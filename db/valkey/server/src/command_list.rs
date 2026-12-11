//! Valkey list and blocking-pop command dispatch over [`ValkeyQueue`].

use std::time::Duration;

use anydb_kv::KvClient;
use anydb_valkey_queue::{ListPop, ZSetPop};

use crate::{
  backend::StoreCtx,
  command_store::{
    arity_err, format_f64, integer_reply, parse_f64, parse_i64, queue_err, syntax_err,
  },
  error::Result,
  reply::ReplySink,
};

/// Whether one invocation may park the connection.
///
/// The list and sorted-set blocking families always block; `XREAD` and
/// `XREADGROUP` only block when their arguments carry a `BLOCK` clause.
pub(crate) fn is_blocking_cmd(name: &[u8], arg_li: &[Vec<u8>]) -> bool {
  if [
    b"BLPOP".as_slice(),
    b"BRPOP",
    b"BLMOVE",
    b"BLMPOP",
    b"BZPOPMIN",
    b"BZPOPMAX",
    b"BZMPOP",
  ]
  .iter()
  .any(|cmd| name.eq_ignore_ascii_case(cmd))
  {
    return true;
  }
  (name.eq_ignore_ascii_case(b"XREAD") || name.eq_ignore_ascii_case(b"XREADGROUP"))
    && arg_li.iter().any(|arg| arg.eq_ignore_ascii_case(b"BLOCK"))
}

/// Executes one list or blocking command or returns `false` when `name` is not one.
pub(crate) async fn exec_list_cmd<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  name: &[u8],
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  if name.eq_ignore_ascii_case(b"LPUSH")
    || name.eq_ignore_ascii_case(b"RPUSH")
    || name.eq_ignore_ascii_case(b"LPUSHX")
    || name.eq_ignore_ascii_case(b"RPUSHX")
  {
    return cmd_push(ctx, name, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"LPOP") || name.eq_ignore_ascii_case(b"RPOP") {
    return cmd_pop(ctx, name, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"LLEN") {
    let [key] = arg_li else {
      return arity_err(sink, b"LLEN");
    };
    let queue = match ctx.open_queue() {
      Ok(queue) => queue,
      Err(err) => return queue_err(sink, err),
    };
    return match queue.llen(key).await {
      Ok(cnt) => integer_reply(sink, cnt),
      Err(err) => queue_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"LRANGE") {
    let [key, raw_start, raw_stop] = arg_li else {
      return arity_err(sink, b"LRANGE");
    };
    let (Some(start), Some(stop)) = (parse_i64(raw_start), parse_i64(raw_stop)) else {
      sink.error_body(b"ERR value is not an integer or out of range")?;
      return Ok(true);
    };
    let queue = match ctx.open_queue() {
      Ok(queue) => queue,
      Err(err) => return queue_err(sink, err),
    };
    return match queue.lrange(key, start, stop).await {
      Ok(item_li) => {
        sink.bulk_li(item_li)?;
        Ok(true)
      }
      Err(err) => queue_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"LINDEX") {
    let [key, raw_index] = arg_li else {
      return arity_err(sink, b"LINDEX");
    };
    let Some(index) = parse_i64(raw_index) else {
      sink.error_body(b"ERR value is not an integer or out of range")?;
      return Ok(true);
    };
    let queue = match ctx.open_queue() {
      Ok(queue) => queue,
      Err(err) => return queue_err(sink, err),
    };
    return match queue.lindex(key, index).await {
      Ok(item) => {
        sink.bulk(item.as_deref())?;
        Ok(true)
      }
      Err(err) => queue_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"LSET") {
    let [key, raw_index, value] = arg_li else {
      return arity_err(sink, b"LSET");
    };
    let Some(index) = parse_i64(raw_index) else {
      sink.error_body(b"ERR value is not an integer or out of range")?;
      return Ok(true);
    };
    let queue = match ctx.open_queue() {
      Ok(queue) => queue,
      Err(err) => return queue_err(sink, err),
    };
    return match queue.lset(key, index, value).await {
      Ok(true) => {
        ctx.add_written(value.len());
        sink.status(b"OK")?;
        Ok(true)
      }
      Ok(false) => {
        sink.error_body(b"ERR no such key")?;
        Ok(true)
      }
      Err(err) => queue_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"LTRIM") {
    let [key, raw_start, raw_stop] = arg_li else {
      return arity_err(sink, b"LTRIM");
    };
    let (Some(start), Some(stop)) = (parse_i64(raw_start), parse_i64(raw_stop)) else {
      sink.error_body(b"ERR value is not an integer or out of range")?;
      return Ok(true);
    };
    let queue = match ctx.open_queue() {
      Ok(queue) => queue,
      Err(err) => return queue_err(sink, err),
    };
    return match queue.ltrim(key, start, stop).await {
      Ok(()) => {
        sink.status(b"OK")?;
        Ok(true)
      }
      Err(err) => queue_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"LREM") {
    let [key, raw_count, element] = arg_li else {
      return arity_err(sink, b"LREM");
    };
    let Some(count) = parse_i64(raw_count) else {
      sink.error_body(b"ERR value is not an integer or out of range")?;
      return Ok(true);
    };
    let queue = match ctx.open_queue() {
      Ok(queue) => queue,
      Err(err) => return queue_err(sink, err),
    };
    return match queue.lrem(key, count, element).await {
      Ok(removed) => {
        ctx.add_removed(
          usize::try_from(removed)
            .unwrap_or(usize::MAX)
            .saturating_mul(element.len()),
        );
        integer_reply(sink, removed)
      }
      Err(err) => queue_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"LINSERT") {
    let [key, raw_side, pivot, value] = arg_li else {
      return arity_err(sink, b"LINSERT");
    };
    let before = if raw_side.eq_ignore_ascii_case(b"BEFORE") {
      true
    } else if raw_side.eq_ignore_ascii_case(b"AFTER") {
      false
    } else {
      return syntax_err(sink);
    };
    let queue = match ctx.open_queue() {
      Ok(queue) => queue,
      Err(err) => return queue_err(sink, err),
    };
    return match queue.linsert(key, before, pivot, value).await {
      Ok(len) => {
        if len > 0 {
          ctx.add_written(value.len());
        }
        sink.integer(len)?;
        Ok(true)
      }
      Err(err) => queue_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"LPOS") {
    return cmd_lpos(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"LMOVE") {
    let [src, dst, raw_from, raw_to] = arg_li else {
      return arity_err(sink, b"LMOVE");
    };
    let (Some(from_left), Some(to_left)) = (parse_side(raw_from), parse_side(raw_to)) else {
      return syntax_err(sink);
    };
    let queue = match ctx.open_queue() {
      Ok(queue) => queue,
      Err(err) => return queue_err(sink, err),
    };
    return match queue.lmove(src, dst, from_left, to_left).await {
      Ok(item) => {
        sink.bulk(item.as_deref())?;
        Ok(true)
      }
      Err(err) => queue_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"LMPOP") {
    return cmd_lmpop(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"BLPOP") || name.eq_ignore_ascii_case(b"BRPOP") {
    return cmd_bpop(ctx, name, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"BLMOVE") {
    return cmd_blmove(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"BLMPOP") {
    return cmd_blmpop(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"BZPOPMIN") || name.eq_ignore_ascii_case(b"BZPOPMAX") {
    return cmd_bzpop(ctx, name, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"BZMPOP") {
    return cmd_bzmpop(ctx, arg_li, sink).await;
  }
  Ok(false)
}

/// Serves `LPUSH`, `RPUSH`, `LPUSHX` and `RPUSHX`.
async fn cmd_push<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  name: &[u8],
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let Some(key) = arg_li.first() else {
    return arity_err(sink, name);
  };
  let item_li = arg_li.get(1..).unwrap_or(&[]);
  if item_li.is_empty() {
    return arity_err(sink, name);
  }
  let queue = match ctx.open_queue() {
    Ok(queue) => queue,
    Err(err) => return queue_err(sink, err),
  };
  let left = name.eq_ignore_ascii_case(b"LPUSH") || name.eq_ignore_ascii_case(b"LPUSHX");
  let only_existing = name.eq_ignore_ascii_case(b"LPUSHX") || name.eq_ignore_ascii_case(b"RPUSHX");
  let res = if left {
    if only_existing {
      queue.lpushx(key, item_li).await
    } else {
      queue.lpush(key, item_li).await
    }
  } else if only_existing {
    queue.rpushx(key, item_li).await
  } else {
    queue.rpush(key, item_li).await
  };
  match res {
    Ok(len) => {
      if !only_existing || len > 0 {
        let written: usize = item_li.iter().map(Vec::len).sum();
        ctx.add_written(written);
      }
      integer_reply(sink, len)
    }
    Err(err) => queue_err(sink, err),
  }
}

/// Serves `LPOP key [count]` and `RPOP key [count]`.
async fn cmd_pop<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  name: &[u8],
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let Some(key) = arg_li.first() else {
    return arity_err(sink, name);
  };
  let counted = arg_li.len() > 1;
  let count = match arg_li.get(1) {
    Some(raw) => match parse_i64(raw) {
      Some(count) if count >= 0 => u64::try_from(count).unwrap_or(u64::MAX),
      _ => {
        sink.error_body(b"ERR value is out of range, must be positive")?;
        return Ok(true);
      }
    },
    None => 1,
  };
  if arg_li.len() > 2 {
    return arity_err(sink, name);
  }
  let queue = match ctx.open_queue() {
    Ok(queue) => queue,
    Err(err) => return queue_err(sink, err),
  };
  let res = if name.eq_ignore_ascii_case(b"LPOP") {
    queue.lpop(key, count).await
  } else {
    queue.rpop(key, count).await
  };
  match res {
    Ok(item_li) => {
      let removed: usize = item_li.iter().map(Vec::len).sum();
      ctx.add_removed(removed);
      if counted {
        sink.bulk_li(item_li)?;
      } else {
        sink.bulk(item_li.first().map(Vec::as_slice))?;
      }
      Ok(true)
    }
    Err(err) => queue_err(sink, err),
  }
}

/// Serves `LPOS key element [RANK rank] [COUNT count] [MAXLEN maxlen]`.
async fn cmd_lpos<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let (Some(key), Some(element)) = (arg_li.first(), arg_li.get(1)) else {
    return arity_err(sink, b"LPOS");
  };
  let mut rank = 1_i64;
  let mut count = None;
  let mut maxlen = 0_usize;
  let mut idx = 2_usize;
  while let Some(opt) = arg_li.get(idx) {
    if opt.eq_ignore_ascii_case(b"RANK") {
      let Some(raw) = arg_li.get(idx + 1).and_then(|raw| parse_i64(raw)) else {
        return syntax_err(sink);
      };
      rank = raw;
      idx += 2;
    } else if opt.eq_ignore_ascii_case(b"COUNT") {
      let Some(raw) = arg_li.get(idx + 1).and_then(|raw| parse_i64(raw)) else {
        return syntax_err(sink);
      };
      if raw < 0 {
        sink.error_body(b"ERR COUNT can't be negative")?;
        return Ok(true);
      }
      count = Some(usize::try_from(raw).unwrap_or(usize::MAX));
      idx += 2;
    } else if opt.eq_ignore_ascii_case(b"MAXLEN") {
      let Some(raw) = arg_li.get(idx + 1).and_then(|raw| parse_i64(raw)) else {
        return syntax_err(sink);
      };
      if raw < 0 {
        sink.error_body(b"ERR MAXLEN can't be negative")?;
        return Ok(true);
      }
      maxlen = usize::try_from(raw).unwrap_or(usize::MAX);
      idx += 2;
    } else {
      return syntax_err(sink);
    }
  }
  if rank == 0 {
    sink.error_body(b"ERR RANK can't be zero: use 1 to start from the first match")?;
    return Ok(true);
  }
  let queue = match ctx.open_queue() {
    Ok(queue) => queue,
    Err(err) => return queue_err(sink, err),
  };
  match queue.lpos(key, element, rank, count, maxlen).await {
    Ok(pos_li) => {
      match count {
        Some(_) => {
          sink.array_len(pos_li.len())?;
          for pos in pos_li {
            sink.integer(i64::try_from(pos).unwrap_or(i64::MAX))?;
          }
          sink.end()?;
        }
        None => match pos_li.first() {
          Some(pos) => sink.integer(i64::try_from(*pos).unwrap_or(i64::MAX))?,
          None => sink.null()?,
        },
      }
      Ok(true)
    }
    Err(err) => queue_err(sink, err),
  }
}

/// Serves `LMPOP numkeys key [key...] LEFT|RIGHT [COUNT count]`.
async fn cmd_lmpop<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let Some((key_li, from_left, count)) = parse_mpop(arg_li) else {
    return syntax_err(sink);
  };
  let queue = match ctx.open_queue() {
    Ok(queue) => queue,
    Err(err) => return queue_err(sink, err),
  };
  match queue.lmpop(&key_li, from_left, count).await {
    Ok(Some(pop)) => {
      let removed: usize = pop.item_li.iter().map(Vec::len).sum();
      ctx.add_removed(removed);
      put_list_pop(sink, pop)?;
      Ok(true)
    }
    Ok(None) => {
      sink.null()?;
      Ok(true)
    }
    Err(err) => queue_err(sink, err),
  }
}

/// Serves `BLPOP key [key...] timeout` and `BRPOP key [key...] timeout`.
async fn cmd_bpop<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  name: &[u8],
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  if arg_li.len() < 2 {
    return arity_err(sink, name);
  }
  let Some(timeout) = parse_block_timeout(&arg_li[arg_li.len() - 1]) else {
    sink.error_body(b"ERR timeout is not a float or out of range")?;
    return Ok(true);
  };
  let key_li = &arg_li[..arg_li.len() - 1];
  let queue = match ctx.open_queue() {
    Ok(queue) => queue,
    Err(err) => return queue_err(sink, err),
  };
  let _guard = ctx.block_guard();
  let res = if name.eq_ignore_ascii_case(b"BLPOP") {
    queue.blpop(key_li, timeout).await
  } else {
    queue.brpop(key_li, timeout).await
  };
  drop(_guard);
  match res {
    Ok(Some(pop)) => {
      let removed: usize = pop.item_li.iter().map(Vec::len).sum();
      ctx.add_removed(removed);
      put_block_list_pop(sink, pop)?;
      Ok(true)
    }
    Ok(None) => {
      sink.null()?;
      Ok(true)
    }
    Err(err) => queue_err(sink, err),
  }
}

/// Serves `BLMOVE source destination LEFT|RIGHT LEFT|RIGHT timeout`.
async fn cmd_blmove<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let [src, dst, raw_from, raw_to, raw_timeout] = arg_li else {
    return arity_err(sink, b"BLMOVE");
  };
  let (Some(from_left), Some(to_left)) = (parse_side(raw_from), parse_side(raw_to)) else {
    return syntax_err(sink);
  };
  let Some(timeout) = parse_block_timeout(raw_timeout) else {
    sink.error_body(b"ERR timeout is not a float or out of range")?;
    return Ok(true);
  };
  let queue = match ctx.open_queue() {
    Ok(queue) => queue,
    Err(err) => return queue_err(sink, err),
  };
  let _guard = ctx.block_guard();
  let res = queue.blmove(src, dst, from_left, to_left, timeout).await;
  drop(_guard);
  match res {
    Ok(item) => {
      sink.bulk(item.as_deref())?;
      Ok(true)
    }
    Err(err) => queue_err(sink, err),
  }
}

/// Serves `BLMPOP timeout numkeys key [key...] LEFT|RIGHT [COUNT count]`.
async fn cmd_blmpop<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let Some(raw_timeout) = arg_li.first() else {
    return arity_err(sink, b"BLMPOP");
  };
  let Some(timeout) = parse_block_timeout(raw_timeout) else {
    sink.error_body(b"ERR timeout is not a float or out of range")?;
    return Ok(true);
  };
  let Some((key_li, from_left, count)) = parse_mpop(&arg_li[1..]) else {
    return syntax_err(sink);
  };
  let queue = match ctx.open_queue() {
    Ok(queue) => queue,
    Err(err) => return queue_err(sink, err),
  };
  let _guard = ctx.block_guard();
  let res = queue.blmpop(&key_li, from_left, count, timeout).await;
  drop(_guard);
  match res {
    Ok(Some(pop)) => {
      let removed: usize = pop.item_li.iter().map(Vec::len).sum();
      ctx.add_removed(removed);
      put_list_pop(sink, pop)?;
      Ok(true)
    }
    Ok(None) => {
      sink.null()?;
      Ok(true)
    }
    Err(err) => queue_err(sink, err),
  }
}

/// Serves `BZPOPMIN key [key...] timeout` and `BZPOPMAX`.
async fn cmd_bzpop<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  name: &[u8],
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  if arg_li.len() < 2 {
    return arity_err(sink, name);
  }
  let Some(timeout) = parse_block_timeout(&arg_li[arg_li.len() - 1]) else {
    sink.error_body(b"ERR timeout is not a float or out of range")?;
    return Ok(true);
  };
  let key_li = &arg_li[..arg_li.len() - 1];
  let queue = match ctx.open_queue() {
    Ok(queue) => queue,
    Err(err) => return queue_err(sink, err),
  };
  let _guard = ctx.block_guard();
  let res = if name.eq_ignore_ascii_case(b"BZPOPMIN") {
    queue.bzpopmin(key_li, timeout).await
  } else {
    queue.bzpopmax(key_li, timeout).await
  };
  drop(_guard);
  match res {
    Ok(Some(pop)) => {
      let removed: usize = pop
        .pair_li
        .iter()
        .map(|(_, member)| member.len().saturating_add(8))
        .sum();
      ctx.add_removed(removed);
      sink.array_len(3)?;
      sink.bulk(Some(&pop.key))?;
      match pop.pair_li.first() {
        Some((score, member)) => {
          sink.bulk(Some(member))?;
          sink.bulk(Some(format_f64(*score).as_bytes()))?;
        }
        None => {
          sink.null()?;
          sink.null()?;
        }
      }
      sink.end()?;
      Ok(true)
    }
    Ok(None) => {
      sink.null()?;
      Ok(true)
    }
    Err(err) => queue_err(sink, err),
  }
}

/// Serves `BZMPOP timeout numkeys key [key...] MIN|MAX [COUNT count]`.
async fn cmd_bzmpop<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let Some(raw_timeout) = arg_li.first() else {
    return arity_err(sink, b"BZMPOP");
  };
  let Some(timeout) = parse_block_timeout(raw_timeout) else {
    sink.error_body(b"ERR timeout is not a float or out of range")?;
    return Ok(true);
  };
  let Some((key_li, min, count)) = parse_zmpop(&arg_li[1..]) else {
    return syntax_err(sink);
  };
  let queue = match ctx.open_queue() {
    Ok(queue) => queue,
    Err(err) => return queue_err(sink, err),
  };
  let _guard = ctx.block_guard();
  let res = queue.bzmpop(&key_li, min, count, timeout).await;
  drop(_guard);
  match res {
    Ok(Some(pop)) => {
      let removed: usize = pop
        .pair_li
        .iter()
        .map(|(_, member)| member.len().saturating_add(8))
        .sum();
      ctx.add_removed(removed);
      put_zset_pop(sink, pop)?;
      Ok(true)
    }
    Ok(None) => {
      sink.null()?;
      Ok(true)
    }
    Err(err) => queue_err(sink, err),
  }
}

/// Writes one blocking pop as the flat `[key, element]` pair.
fn put_block_list_pop(sink: &mut ReplySink<'_>, pop: ListPop) -> Result<()> {
  sink.array_len(2)?;
  sink.bulk(Some(&pop.key))?;
  sink.bulk(pop.item_li.first().map(Vec::as_slice))?;
  sink.end()?;
  Ok(())
}

/// Writes one popped list as `[key, [element...]]`.
fn put_list_pop(sink: &mut ReplySink<'_>, pop: ListPop) -> Result<()> {
  sink.array_len(2)?;
  sink.bulk(Some(&pop.key))?;
  sink.bulk_li(pop.item_li)?;
  sink.end()?;
  Ok(())
}

/// Writes one popped sorted set as `[key, [[member, score]...]]`.
fn put_zset_pop(sink: &mut ReplySink<'_>, pop: ZSetPop) -> Result<()> {
  sink.array_len(2)?;
  sink.bulk(Some(&pop.key))?;
  sink.array_len(pop.pair_li.len())?;
  for (score, member) in &pop.pair_li {
    sink.array_len(2)?;
    sink.bulk(Some(member))?;
    sink.bulk(Some(format_f64(*score).as_bytes()))?;
    sink.end()?;
  }
  sink.end()?;
  sink.end()?;
  Ok(())
}

/// Parsed `numkeys key... SIDE [COUNT n]` argument group.
type MPopArg = (Vec<Vec<u8>>, bool, u64);

/// Parses `numkeys key [key...] LEFT|RIGHT [COUNT count]`.
fn parse_mpop(arg_li: &[Vec<u8>]) -> Option<MPopArg> {
  let num_key = usize::try_from(parse_i64(arg_li.first()?)?).ok()?;
  if num_key == 0 {
    return None;
  }
  let key_li = arg_li.get(1..=num_key)?.to_vec();
  let side = arg_li.get(num_key + 1)?;
  let from_left = parse_side(side)?;
  let mut count = 1_u64;
  match arg_li.get(num_key + 2..)? {
    [] => {}
    [flag, raw] if flag.eq_ignore_ascii_case(b"COUNT") => {
      count = u64::try_from(parse_i64(raw)?).ok()?;
      if count == 0 {
        return None;
      }
    }
    _ => return None,
  }
  Some((key_li, from_left, count))
}

/// Parses `numkeys key [key...] MIN|MAX [COUNT count]`.
fn parse_zmpop(arg_li: &[Vec<u8>]) -> Option<MPopArg> {
  let num_key = usize::try_from(parse_i64(arg_li.first()?)?).ok()?;
  if num_key == 0 {
    return None;
  }
  let key_li = arg_li.get(1..=num_key)?.to_vec();
  let side = arg_li.get(num_key + 1)?;
  let min = if side.eq_ignore_ascii_case(b"MIN") {
    true
  } else if side.eq_ignore_ascii_case(b"MAX") {
    false
  } else {
    return None;
  };
  let mut count = 1_u64;
  match arg_li.get(num_key + 2..)? {
    [] => {}
    [flag, raw] if flag.eq_ignore_ascii_case(b"COUNT") => {
      count = u64::try_from(parse_i64(raw)?).ok()?;
      if count == 0 {
        return None;
      }
    }
    _ => return None,
  }
  Some((key_li, min, count))
}

/// Parses one `LEFT` or `RIGHT` list side.
fn parse_side(raw: &[u8]) -> Option<bool> {
  if raw.eq_ignore_ascii_case(b"LEFT") {
    Some(true)
  } else if raw.eq_ignore_ascii_case(b"RIGHT") {
    Some(false)
  } else {
    None
  }
}

/// Parses one blocking timeout in seconds; zero means block forever.
fn parse_block_timeout(raw: &[u8]) -> Option<Option<Duration>> {
  let second = parse_f64(raw)?;
  if second < 0.0 {
    return None;
  }
  if second == 0.0 {
    Some(None)
  } else {
    Some(Some(Duration::from_secs_f64(second)))
  }
}
