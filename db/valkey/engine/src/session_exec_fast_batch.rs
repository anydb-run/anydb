//! Multi-key fast paths (`MGET`, `MSET`) bypassing transaction `Batch` overhead.

use anydb_ddl::ValkeyDbHead;
use anydb_spi_kv::{KvErr, KvStore, ShardFence, WriteCond, WriteItem, WriteOp, push_unique_fence};
use anydb_valkey_proto::{
  CmdArg, Error as ProtoError,
  reply::{put_array_len, put_bulk},
};
use ihash::{HashMap, HashMapExt};

use super::{
  FastOutcome, MAX_CAS_RETRIES, OK_WIRE_LEN, bulk_wire_len, digits_len, is_fence_retry,
  put_ok_checked, shrink_scratch, write_meta_vec_append,
};
use crate::{
  Failure, Result, Session,
  session_exec::{ExecIo, resolve_now},
  storage::{SYNTAX, TAG_STRING, key, pack, split},
  tracking::TrackingHandle,
};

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
  for arg in args {
    session.access.check(arg.as_bytes(), false)?;
  }
  let mut spans = Vec::with_capacity(args.len());
  let scratch = &mut *io.key_scratch;
  scratch.clear();
  for arg in args {
    let raw = arg.as_bytes();
    let start = scratch.len();
    write_meta_vec_append(scratch, head, raw)?;
    spans.push((start, scratch.len()));
  }
  let values = {
    let refs: Vec<&[u8]> = spans
      .iter()
      .map(|&(start, end)| &scratch[start..end])
      .collect();
    store.batch_get_unpinned_fast(&refs, None).await
  };
  shrink_scratch(scratch);
  let values = values?;
  if values.len() != args.len() {
    return Err(Failure::Storage);
  }
  let mut bodies: Vec<Option<&[u8]>> = Vec::with_capacity(values.len());
  let mut total_len = 1_usize
    .checked_add(digits_len(values.len() as u64))
    .and_then(|n| n.checked_add(2))
    .ok_or(Failure::Protocol(ProtoError::Length))?;
  for val in &values {
    let body = match val.as_deref().map(split).transpose()? {
      None => None,
      Some((_, tag, _)) if tag != TAG_STRING => None,
      Some((expiry, ..)) if expiry != 0 && expiry <= resolve_now(io.batch_now) => None,
      Some((_, _, body)) => Some(body),
    };
    total_len = total_len
      .checked_add(bulk_wire_len(body)?)
      .ok_or(Failure::Protocol(ProtoError::Length))?;
    bodies.push(body);
  }
  if !io.sink.fits(total_len) {
    return Err(Failure::Oversize);
  }
  put_array_len(io.sink.out, Some(bodies.len()))?;
  for body in bodies {
    put_bulk(io.sink.out, body)?;
  }
  Ok(())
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
  let mut index: HashMap<&[u8], usize> = HashMap::with_capacity(pairs.len());
  for [raw_key, raw_val] in pairs {
    let k_bytes = raw_key.as_bytes();
    let packed = pack(raw_val.as_bytes(), 0);
    if let Some(&pos) = index.get(k_bytes) {
      let slot = items.get_mut(pos).ok_or(Failure::Storage)?;
      slot.op = WriteOp::Put(packed);
    } else {
      let pos = items.len();
      items.push(WriteItem {
        key: key(head, k_bytes),
        op: WriteOp::Put(packed),
        cond: WriteCond::None,
      });
      index.insert(k_bytes, pos);
    }
  }
  let mut fences: Vec<ShardFence> = Vec::new();
  for _ in 0..MAX_CAS_RETRIES {
    fences.clear();
    for item in &items {
      push_unique_fence(store, &mut fences, &item.key)?;
    }
    match store.write_batch(&fences, &items, None).await {
      Ok(_) => {
        commit_mset_tracking(io.tracking, pairs);
        put_ok_checked(io.sink)?;
        return Ok(FastOutcome::Done);
      }
      Err(err) if is_fence_retry(&err) => continue,
      Err(KvErr::KeyLocked) => return Ok(FastOutcome::Fallback),
      Err(_) => return Err(Failure::Storage),
    }
  }
  Ok(FastOutcome::Fallback)
}
