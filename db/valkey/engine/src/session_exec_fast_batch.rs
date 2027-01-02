//! Multi-key fast paths (`MGET`, `MSET`) bypassing transaction `Batch` overhead.

use anydb_ddl::ValkeyDbHead;
use anydb_spi_kv::{KvErr, KvStore, ShardFence, WriteCond, WriteItem, WriteOp, push_unique_fence};
use anydb_valkey_proto::{
  CmdArg, Error as ProtoError,
  reply::{put_array_len, put_bulk, put_ok},
};
use ihash::{HashMap, HashMapExt};

use super::{
  FastOutcome, MAX_CAS_RETRIES, META_KEY_HEADER_LEN, is_fence_retry, shrink_scratch,
  write_meta_key, write_meta_vec_append,
};
use crate::{
  Failure, Result, Session,
  reply_len::{OK_WIRE_LEN, digits_len, opt_bulk_wire_len},
  session_exec::{ExecIo, resolve_now},
  storage::{SYNTAX, TAG_STRING, key, pack, split},
  tracking::TrackingHandle,
};

const STACK_BATCH_KEYS: usize = 16;
const STACK_MGET_BUF: usize = 512;
const STACK_DEDUP_PAIRS: usize = 8;

#[inline]
fn commit_mset_tracking(tracking: Option<&TrackingHandle>, pairs: &[[CmdArg<'_>; 2]]) {
  if let Some(handle) = tracking {
    let mut inv = handle.begin_commit();
    for [raw_key, _] in pairs {
      inv.record_key(raw_key.as_bytes());
    }
    inv.commit();
  }
}

fn write_mget_replies(
  values: &[Option<Vec<u8>>],
  batch_now: &mut Option<u64>,
  sink: &mut crate::ReplySink<'_>,
) -> Result<()> {
  let mut total_len = 1_usize
    .checked_add(digits_len(values.len() as u64))
    .and_then(|n| n.checked_add(2))
    .ok_or(Failure::Protocol(ProtoError::Length))?;
  let mut stack_bodies: [Option<&[u8]>; STACK_BATCH_KEYS] = [None; STACK_BATCH_KEYS];
  let mut heap_bodies: Vec<Option<&[u8]>> = if values.len() > STACK_BATCH_KEYS {
    Vec::with_capacity(values.len())
  } else {
    Vec::new()
  };
  for (idx, val) in values.iter().enumerate() {
    let body = match val.as_deref().map(split).transpose()? {
      None => None,
      Some((_, tag, _)) if tag != TAG_STRING => None,
      Some((expiry, ..)) if expiry != 0 && expiry <= resolve_now(batch_now) => None,
      Some((_, _, body)) => Some(body),
    };
    total_len = total_len
      .checked_add(opt_bulk_wire_len(body)?)
      .ok_or(Failure::Protocol(ProtoError::Length))?;
    if values.len() <= STACK_BATCH_KEYS {
      stack_bodies[idx] = body;
    } else {
      heap_bodies.push(body);
    }
  }
  if !sink.fits(total_len) {
    return Err(Failure::Oversize);
  }
  sink.out.reserve(total_len);
  put_array_len(sink.out, Some(values.len()))?;
  let slice = if values.len() <= STACK_BATCH_KEYS {
    &stack_bodies[..values.len()]
  } else {
    heap_bodies.as_slice()
  };
  for &body in slice {
    put_bulk(sink.out, body)?;
  }
  Ok(())
}

/// Executes `MGET key [key ...]` directly via `KvStore::batch_get_unpinned_fast`.
pub(super) async fn exec_mget<K: KvStore>(
  session: &Session,
  store: &K,
  args: &[CmdArg<'_>],
  head: ValkeyDbHead,
  io: &mut ExecIo<'_, '_>,
) -> Result<()> {
  if args.is_empty() {
    return Err(SYNTAX);
  }
  let mut total_key_bytes = 0_usize;
  for arg in args {
    let raw = arg.as_bytes();
    session.access.check(raw, false)?;
    total_key_bytes = total_key_bytes
      .saturating_add(META_KEY_HEADER_LEN)
      .saturating_add(raw.len());
  }
  let values = if args.len() <= STACK_BATCH_KEYS && total_key_bytes <= STACK_MGET_BUF {
    let mut buf = [0_u8; STACK_MGET_BUF];
    let mut spans = [(0_usize, 0_usize); STACK_BATCH_KEYS];
    let mut pos = 0_usize;
    for (idx, arg) in args.iter().enumerate() {
      let raw = arg.as_bytes();
      let len = META_KEY_HEADER_LEN + raw.len();
      let slot = buf.get_mut(pos..pos + len).ok_or(Failure::Storage)?;
      write_meta_key(slot, head, raw).ok_or(Failure::Storage)?;
      spans[idx] = (pos, pos + len);
      pos += len;
    }
    let mut refs: [&[u8]; STACK_BATCH_KEYS] = [b""; STACK_BATCH_KEYS];
    for (idx, &(start, end)) in spans[..args.len()].iter().enumerate() {
      refs[idx] = &buf[start..end];
    }
    store
      .batch_get_unpinned_fast(&refs[..args.len()], None)
      .await?
  } else {
    let mut spans = Vec::with_capacity(args.len());
    let scratch = &mut *io.key_scratch;
    scratch.clear();
    scratch.reserve(total_key_bytes);
    for arg in args {
      let raw = arg.as_bytes();
      let start = scratch.len();
      write_meta_vec_append(scratch, head, raw)?;
      spans.push((start, scratch.len()));
    }
    let res = {
      let refs: Vec<&[u8]> = spans
        .iter()
        .map(|&(start, end)| &scratch[start..end])
        .collect();
      store.batch_get_unpinned_fast(&refs, None).await
    };
    shrink_scratch(scratch);
    res?
  };
  if values.len() != args.len() {
    return Err(Failure::Storage);
  }
  write_mget_replies(&values, io.batch_now, io.sink)
}

/// Executes `MSET key value [key value ...]` atomically via `KvStore::write_batch`.
pub(super) async fn exec_mset<K: KvStore>(
  session: &Session,
  store: &K,
  args: &[CmdArg<'_>],
  head: ValkeyDbHead,
  io: &mut ExecIo<'_, '_>,
) -> Result<FastOutcome> {
  if args.is_empty() || !args.len().is_multiple_of(2) {
    return Err(SYNTAX);
  }
  let (pairs, _) = args.as_chunks::<2>();
  for [raw_key, _] in pairs {
    session.access.check(raw_key.as_bytes(), true)?;
  }
  if !io.sink.fits(OK_WIRE_LEN) {
    return Err(Failure::Oversize);
  }
  let mut items: Vec<WriteItem> = Vec::with_capacity(pairs.len());
  if pairs.len() <= STACK_DEDUP_PAIRS {
    let mut raw_keys: [&[u8]; STACK_DEDUP_PAIRS] = [b""; STACK_DEDUP_PAIRS];
    let mut raw_vals: [&[u8]; STACK_DEDUP_PAIRS] = [b""; STACK_DEDUP_PAIRS];
    let mut unique_cnt = 0_usize;
    for [raw_key, raw_val] in pairs {
      let k_bytes = raw_key.as_bytes();
      let v_bytes = raw_val.as_bytes();
      if let Some(pos) = raw_keys[..unique_cnt].iter().position(|&k| k == k_bytes) {
        raw_vals[pos] = v_bytes;
      } else {
        raw_keys[unique_cnt] = k_bytes;
        raw_vals[unique_cnt] = v_bytes;
        unique_cnt += 1;
      }
    }
    for idx in 0..unique_cnt {
      items.push(WriteItem {
        key: key(head, raw_keys[idx]),
        op: WriteOp::Put(pack(raw_vals[idx], 0)),
        cond: WriteCond::None,
      });
    }
  } else {
    type KeyValPair<'a> = (&'a [u8], &'a [u8]);
    let mut index: HashMap<&[u8], usize> = HashMap::with_capacity(pairs.len());
    let mut dedup: Vec<KeyValPair<'_>> = Vec::with_capacity(pairs.len());
    for [raw_key, raw_val] in pairs {
      let k_bytes = raw_key.as_bytes();
      let v_bytes = raw_val.as_bytes();
      if let Some(&pos) = index.get(k_bytes) {
        let slot = dedup.get_mut(pos).ok_or(Failure::Storage)?;
        slot.1 = v_bytes;
      } else {
        let pos = dedup.len();
        dedup.push((k_bytes, v_bytes));
        index.insert(k_bytes, pos);
      }
    }
    for (k_bytes, v_bytes) in dedup {
      items.push(WriteItem {
        key: key(head, k_bytes),
        op: WriteOp::Put(pack(v_bytes, 0)),
        cond: WriteCond::None,
      });
    }
  }
  let mut fences: Vec<ShardFence> = Vec::with_capacity(items.len().min(STACK_BATCH_KEYS));
  for _ in 0..MAX_CAS_RETRIES {
    fences.clear();
    for item in &items {
      push_unique_fence(store, &mut fences, &item.key)?;
    }
    match store.write_batch(&fences, &items, None).await {
      Ok(_) => {
        commit_mset_tracking(io.tracking, pairs);
        put_ok(io.sink.out)?;
        return Ok(FastOutcome::Done);
      }
      Err(err) if is_fence_retry(&err) => continue,
      Err(KvErr::KeyLocked) => return Ok(FastOutcome::Fallback),
      Err(_) => return Err(Failure::Storage),
    }
  }
  Ok(FastOutcome::Fallback)
}
