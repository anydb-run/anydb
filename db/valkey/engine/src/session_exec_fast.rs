//! Transaction-free single-key fast paths and direct reply buffer writers.

use anydb_ddl::{
  VALKEY_DB_HEAD_LEN, VALKEY_META_PREFIX_LEN, VALKEY_META_TAG, VALKEY_SPACE_ROTATION, ValkeyDbHead,
};
use anydb_spi_kv::{KvErr, KvStore, WriteCond, WriteItem, WriteOp};
use anydb_valkey_proto::{
  CmdArg,
  reply::{put_integer, put_ok},
};
use ihash::fnv1a64;
use itoa::Buffer;

use crate::{
  Failure, ReplySink, Result, Session,
  cmd::CmdId,
  reply_len::{OK_WIRE_LEN, int_wire_len, put_bulk_checked, put_integer_checked},
  session_exec::{ExecIo, resolve_now},
  storage::{
    HASH_SUBKEY_TAG, INSTANCE_ID_LEN, INTEGER, SYNTAX, TAG_HASH, TAG_STRING, WRONGTYPE,
    decode_instance_head_ext,
    expire::ms_to_rounded_secs,
    expire_index::encode_index_key,
    hash_ttl::{HASH_TTL_SUBKEY_TAG, decode_field_expiry},
    inline_pack::{ENC_INLINE, inline_hash_get},
    key, number, pack, split,
    string_cond::parse_unconditional_set_expiry,
  },
  tracking::TrackingHandle,
};

#[path = "session_exec_fast_batch.rs"]
mod batch;

pub(super) const META_KEY_HEADER_LEN: usize = VALKEY_META_PREFIX_LEN + 8;
pub(super) const KEY_STACK_CAP: usize = 256;
const MAX_KEY_SCRATCH: usize = 4096;
const HASH_SUBKEY_OVERHEAD: usize = 1 + INSTANCE_ID_LEN;
const INT_BOOL_WIRE_LEN: usize = 4;
pub(super) const MAX_CAS_RETRIES: usize = 8;

/// Outcome of attempting a transaction-free single-key fast path.
pub(super) enum FastOutcome {
  /// Command completed and wrote its wire reply directly into `ExecIo::sink`.
  Done,
  /// Command requires a multi-step or multi-key transactional `Batch`.
  Fallback,
}

#[inline]
pub(super) fn write_meta_key(dst: &mut [u8], head: ValkeyDbHead, raw: &[u8]) -> Option<()> {
  let (prefix, rest) = dst.split_at_mut_checked(VALKEY_DB_HEAD_LEN)?;
  prefix.copy_from_slice(&head.encode());
  let (tag, rest) = rest.split_first_mut()?;
  *tag = VALKEY_META_TAG;
  let (hash_slot, key_slot) = rest.split_at_mut_checked(8)?;
  hash_slot.copy_from_slice(&fnv1a64(raw).to_be_bytes());
  key_slot.get_mut(..raw.len())?.copy_from_slice(raw);
  Some(())
}

#[inline]
pub(super) fn write_meta_vec_append(
  scratch: &mut Vec<u8>,
  head: ValkeyDbHead,
  raw: &[u8],
) -> Result<()> {
  let total_len = META_KEY_HEADER_LEN
    .checked_add(raw.len())
    .ok_or(Failure::Storage)?;
  scratch.reserve(total_len);
  scratch.extend_from_slice(&head.encode());
  scratch.push(VALKEY_META_TAG);
  scratch.extend_from_slice(&fnv1a64(raw).to_be_bytes());
  scratch.extend_from_slice(raw);
  Ok(())
}

#[inline]
fn write_meta_vec(scratch: &mut Vec<u8>, head: ValkeyDbHead, raw: &[u8], total_len: usize) {
  scratch.clear();
  scratch.reserve(total_len);
  scratch.extend_from_slice(&head.encode());
  scratch.push(VALKEY_META_TAG);
  scratch.extend_from_slice(&fnv1a64(raw).to_be_bytes());
  scratch.extend_from_slice(raw);
}

#[inline]
pub(super) fn shrink_scratch(scratch: &mut Vec<u8>) {
  if scratch.capacity() > MAX_KEY_SCRATCH {
    *scratch = Vec::new();
  }
}

/// Formats `head || VALKEY_META_TAG || fnv1a64(raw) || raw` into `stack` when it
/// fits, falling back to `scratch` otherwise.
#[inline]
pub(super) fn prepare_meta_key_slice<'a>(
  head: ValkeyDbHead,
  raw: &[u8],
  stack: &'a mut [u8; KEY_STACK_CAP],
  scratch: &'a mut Vec<u8>,
) -> Result<&'a [u8]> {
  let total_len = META_KEY_HEADER_LEN
    .checked_add(raw.len())
    .ok_or(Failure::Storage)?;
  if total_len <= KEY_STACK_CAP {
    let slot = stack.get_mut(..total_len).ok_or(Failure::Storage)?;
    write_meta_key(slot, head, raw).ok_or(Failure::Storage)?;
    return Ok(&stack[..total_len]);
  }
  write_meta_vec(scratch, head, raw, total_len);
  Ok(scratch.as_slice())
}

async fn load_meta_value<K: KvStore>(
  store: &K,
  head: ValkeyDbHead,
  raw: &[u8],
  scratch: &mut Vec<u8>,
) -> Result<Option<Vec<u8>>> {
  let mut stack = [0_u8; KEY_STACK_CAP];
  let k = prepare_meta_key_slice(head, raw, &mut stack, scratch)?;
  let value = store.get(k, None, None).await?;
  shrink_scratch(scratch);
  Ok(value)
}

#[inline]
fn write_subkey_from_meta(
  dst: &mut [u8],
  meta_k: &[u8],
  tag: u8,
  inst_bytes: &[u8; INSTANCE_ID_LEN],
  field: &[u8],
) -> Option<()> {
  dst.get_mut(..meta_k.len())?.copy_from_slice(meta_k);
  let rest = dst.get_mut(meta_k.len()..)?;
  let (tag_slot, rest) = rest.split_first_mut()?;
  *tag_slot = tag;
  let (inst_slot, field_slot) = rest.split_at_mut_checked(INSTANCE_ID_LEN)?;
  inst_slot.copy_from_slice(inst_bytes);
  field_slot.get_mut(..field.len())?.copy_from_slice(field);
  Some(())
}

fn build_subkey_vec(
  meta_k: &[u8],
  tag: u8,
  inst_bytes: &[u8; INSTANCE_ID_LEN],
  field: &[u8],
  total_len: usize,
) -> Vec<u8> {
  let mut out = Vec::with_capacity(total_len);
  out.extend_from_slice(meta_k);
  out.push(tag);
  out.extend_from_slice(inst_bytes);
  out.extend_from_slice(field);
  out
}

async fn load_hash_subkey_from_meta<K: KvStore>(
  store: &K,
  meta_k: &[u8],
  tag: u8,
  instance: u128,
  field: &[u8],
) -> Result<Option<Vec<u8>>> {
  let total_len = meta_k
    .len()
    .checked_add(HASH_SUBKEY_OVERHEAD)
    .and_then(|n| n.checked_add(field.len()))
    .ok_or(Failure::Storage)?;
  let inst_bytes = instance.to_le_bytes();
  if total_len <= KEY_STACK_CAP {
    let mut stack = [0_u8; KEY_STACK_CAP];
    let slot = stack.get_mut(..total_len).ok_or(Failure::Storage)?;
    write_subkey_from_meta(slot, meta_k, tag, &inst_bytes, field).ok_or(Failure::Storage)?;
    return Ok(store.get(slot, None, None).await?);
  }
  let subkey = build_subkey_vec(meta_k, tag, &inst_bytes, field, total_len);
  Ok(store.get(&subkey, None, None).await?)
}

async fn load_hash_field_and_ttl<K: KvStore>(
  store: &K,
  meta_k: &[u8],
  instance: u128,
  field: &[u8],
) -> Result<(Option<Vec<u8>>, Option<Vec<u8>>)> {
  let total_len = meta_k
    .len()
    .checked_add(HASH_SUBKEY_OVERHEAD)
    .and_then(|n| n.checked_add(field.len()))
    .ok_or(Failure::Storage)?;
  let inst_bytes = instance.to_le_bytes();
  let mut found = if total_len <= KEY_STACK_CAP {
    let mut val_stack = [0_u8; KEY_STACK_CAP];
    let mut ttl_stack = [0_u8; KEY_STACK_CAP];
    let val_slot = val_stack.get_mut(..total_len).ok_or(Failure::Storage)?;
    let ttl_slot = ttl_stack.get_mut(..total_len).ok_or(Failure::Storage)?;
    write_subkey_from_meta(val_slot, meta_k, HASH_SUBKEY_TAG, &inst_bytes, field)
      .ok_or(Failure::Storage)?;
    write_subkey_from_meta(ttl_slot, meta_k, HASH_TTL_SUBKEY_TAG, &inst_bytes, field)
      .ok_or(Failure::Storage)?;
    store
      .batch_get_unpinned_fast(&[&*val_slot, &*ttl_slot], None)
      .await?
  } else {
    let val_key = build_subkey_vec(meta_k, HASH_SUBKEY_TAG, &inst_bytes, field, total_len);
    let ttl_key = build_subkey_vec(meta_k, HASH_TTL_SUBKEY_TAG, &inst_bytes, field, total_len);
    store
      .batch_get_unpinned_fast(&[val_key.as_slice(), ttl_key.as_slice()], None)
      .await?
  };
  if found.len() != 2 {
    return Err(Failure::Storage);
  }
  let ttl_raw = found.pop().flatten();
  let val = found.pop().flatten();
  Ok((val, ttl_raw))
}

#[inline]
pub(super) fn commit_write_tracking(tracking: Option<&TrackingHandle>, raw_key: &[u8]) {
  if let Some(handle) = tracking {
    let mut inv = handle.begin_commit();
    inv.record_key(raw_key);
    inv.commit();
  }
}

#[inline]
pub(super) fn is_cas_retry(err: &KvErr) -> bool {
  matches!(
    err,
    KvErr::VersionMismatch
      | KvErr::AlreadyExists
      | KvErr::Conflict
      | KvErr::StaleEpoch { .. }
      | KvErr::NotOwner { .. }
  )
}

#[inline]
pub(super) fn is_fence_retry(err: &KvErr) -> bool {
  matches!(
    err,
    KvErr::Conflict | KvErr::StaleEpoch { .. } | KvErr::NotOwner { .. }
  )
}

pub(super) enum PairWrite {
  Committed,
  Retry,
  Fallback,
}

async fn write_pair_with_fence<K: KvStore>(store: &K, items: &[WriteItem]) -> Result<PairWrite> {
  let f0 = store.shard_fence(&items[0].key)?;
  let f1 = store.shard_fence(&items[1].key)?;
  let res = if f0.shard == f1.shard {
    store.write_batch(&[f0], items, None).await
  } else {
    let pair = if f0.shard < f1.shard {
      [f0, f1]
    } else {
      [f1, f0]
    };
    store.write_batch(&pair, items, None).await
  };
  match res {
    Ok(_) => Ok(PairWrite::Committed),
    Err(KvErr::KeyLocked) => Ok(PairWrite::Fallback),
    Err(err) if is_cas_retry(&err) => Ok(PairWrite::Retry),
    Err(_) => Err(Failure::Storage),
  }
}

pub(super) async fn write_single_with_fence<K: KvStore>(
  store: &K,
  item: &[WriteItem; 1],
) -> Result<PairWrite> {
  let fence = store.shard_fence(&item[0].key)?;
  match store.write_batch(&[fence], item, None).await {
    Ok(_) => Ok(PairWrite::Committed),
    Err(KvErr::KeyLocked) => Ok(PairWrite::Fallback),
    Err(err) if is_cas_retry(&err) => Ok(PairWrite::Retry),
    Err(_) => Err(Failure::Storage),
  }
}

/// Deletes `k` (and its colocated expiry index row when present) via CAS `write_batch`.
async fn delete_key_with_expiry<K: KvStore>(
  store: &K,
  k: &[u8],
  expiry: u64,
  space: u8,
  cond: WriteCond,
) -> Result<PairWrite> {
  if expiry != 0 && space != VALKEY_SPACE_ROTATION {
    let index_key = encode_index_key(k, expiry)?;
    let items = [
      WriteItem {
        key: k.to_vec(),
        op: WriteOp::Delete,
        cond,
      },
      WriteItem {
        key: index_key,
        op: WriteOp::Delete,
        cond: WriteCond::None,
      },
    ];
    return write_pair_with_fence(store, &items).await;
  }
  let item = [WriteItem {
    key: k.to_vec(),
    op: WriteOp::Delete,
    cond,
  }];
  write_single_with_fence(store, &item).await
}

/// Attempts to execute a single-key command outside `MULTI`/`EXEC` without opening `Batch`.
pub(super) async fn try_execute<K: KvStore>(
  session: &Session,
  store: &K,
  id: CmdId,
  args: &[CmdArg<'_>],
  head: ValkeyDbHead,
  io: &mut ExecIo<'_, '_>,
) -> Result<FastOutcome> {
  match id {
    CmdId::Get => {
      exec_get(session, store, args, head, io).await?;
      Ok(FastOutcome::Done)
    }
    CmdId::Mget => {
      batch::exec_mget(session, store, args, head, io).await?;
      Ok(FastOutcome::Done)
    }
    CmdId::Mset => batch::exec_mset(session, store, args, head, io).await,
    CmdId::Exists => match args {
      [key_arg] => {
        exec_exists(session, store, key_arg.as_bytes(), head, io).await?;
        Ok(FastOutcome::Done)
      }
      _ => Ok(FastOutcome::Fallback),
    },
    CmdId::Ttl | CmdId::Pttl | CmdId::ExpireTime | CmdId::PexpireTime => {
      exec_expire_query(session, store, id, args, head, io).await?;
      Ok(FastOutcome::Done)
    }
    CmdId::Hget => {
      exec_hget(session, store, args, head, io).await?;
      Ok(FastOutcome::Done)
    }
    CmdId::Set => exec_set(session, store, args, head, io).await,
    CmdId::Del | CmdId::Unlink => match args {
      [key_arg] => exec_del_single(session, store, key_arg.as_bytes(), head, io).await,
      _ => Ok(FastOutcome::Fallback),
    },
    CmdId::Incr | CmdId::Decr | CmdId::IncrBy | CmdId::DecrBy => {
      exec_incr(session, store, id, args, head, io).await
    }
    _ => Ok(FastOutcome::Fallback),
  }
}

async fn exec_get<K: KvStore>(
  session: &Session,
  store: &K,
  args: &[CmdArg<'_>],
  head: ValkeyDbHead,
  io: &mut ExecIo<'_, '_>,
) -> Result<()> {
  let [key_arg] = args else {
    return Err(SYNTAX);
  };
  let raw = key_arg.as_bytes();
  session.access.check(raw, false)?;
  let value = load_meta_value(store, head, raw, io.key_scratch).await?;
  let body = match value.as_deref().map(split).transpose()? {
    None => None,
    Some((0, TAG_STRING, body)) => Some(body),
    Some((0, ..)) => return Err(WRONGTYPE),
    Some((expiry, ..)) if expiry <= resolve_now(io.batch_now) => None,
    Some((_, TAG_STRING, body)) => Some(body),
    Some(_) => return Err(WRONGTYPE),
  };
  put_bulk_checked(io.sink, body)
}

async fn exec_exists<K: KvStore>(
  session: &Session,
  store: &K,
  raw: &[u8],
  head: ValkeyDbHead,
  io: &mut ExecIo<'_, '_>,
) -> Result<()> {
  session.access.check(raw, false)?;
  let value = load_meta_value(store, head, raw, io.key_scratch).await?;
  let exists = match value.as_deref().map(split).transpose()? {
    Some((0, ..)) => true,
    Some((expiry, ..)) => expiry > resolve_now(io.batch_now),
    None => false,
  };
  put_integer_checked(io.sink, i64::from(exists))
}

async fn exec_expire_query<K: KvStore>(
  session: &Session,
  store: &K,
  id: CmdId,
  args: &[CmdArg<'_>],
  head: ValkeyDbHead,
  io: &mut ExecIo<'_, '_>,
) -> Result<()> {
  let [key_arg] = args else {
    return Err(SYNTAX);
  };
  let raw = key_arg.as_bytes();
  session.access.check(raw, false)?;
  let value = load_meta_value(store, head, raw, io.key_scratch).await?;
  let out = match value.as_deref().map(split).transpose()? {
    None => -2,
    Some((0, ..)) => -1,
    Some((expiry, ..)) => {
      let now = resolve_now(io.batch_now);
      if expiry <= now {
        -2
      } else {
        match id {
          CmdId::Ttl => ms_to_rounded_secs(expiry - now),
          CmdId::Pttl => (expiry - now) as i64,
          CmdId::ExpireTime => ms_to_rounded_secs(expiry),
          CmdId::PexpireTime => expiry as i64,
          _ => return Err(Failure::Storage),
        }
      }
    }
  };
  put_integer_checked(io.sink, out)
}

async fn exec_hget<K: KvStore>(
  session: &Session,
  store: &K,
  args: &[CmdArg<'_>],
  head: ValkeyDbHead,
  io: &mut ExecIo<'_, '_>,
) -> Result<()> {
  let [key_arg, field_arg] = args else {
    return Err(SYNTAX);
  };
  let raw_key = key_arg.as_bytes();
  let field = field_arg.as_bytes();
  session.access.check(raw_key, false)?;
  let mut stack = [0_u8; KEY_STACK_CAP];
  let meta_k = prepare_meta_key_slice(head, raw_key, &mut stack, io.key_scratch)?;
  let meta = store.get(meta_k, None, None).await?;
  let res = match meta {
    None => put_bulk_checked(io.sink, None),
    Some(meta_bytes) => {
      let (expiry, tag, body) = split(&meta_bytes)?;
      if expiry != 0 && expiry <= resolve_now(io.batch_now) {
        put_bulk_checked(io.sink, None)
      } else if tag != TAG_HASH {
        Err(WRONGTYPE)
      } else if body.first().copied() == Some(ENC_INLINE) {
        let val = inline_hash_get(body, field)?;
        put_bulk_checked(io.sink, val)
      } else {
        let (instance, _, has_field_ttl) = decode_instance_head_ext(body)?;
        if !has_field_ttl {
          let val =
            load_hash_subkey_from_meta(store, meta_k, HASH_SUBKEY_TAG, instance, field).await?;
          put_bulk_checked(io.sink, val.as_deref())
        } else {
          let (val_opt, ttl_opt) = load_hash_field_and_ttl(store, meta_k, instance, field).await?;
          let Some(val) = val_opt else {
            shrink_scratch(io.key_scratch);
            return put_bulk_checked(io.sink, None);
          };
          if let Some(ttl_raw) = ttl_opt {
            let ts = decode_field_expiry(&ttl_raw)?;
            if ts <= resolve_now(io.batch_now) {
              shrink_scratch(io.key_scratch);
              return put_bulk_checked(io.sink, None);
            }
          }
          put_bulk_checked(io.sink, Some(&val))
        }
      }
    }
  };
  shrink_scratch(io.key_scratch);
  res
}

async fn exec_set<K: KvStore>(
  session: &Session,
  store: &K,
  args: &[CmdArg<'_>],
  head: ValkeyDbHead,
  io: &mut ExecIo<'_, '_>,
) -> Result<FastOutcome> {
  if args.len() < 2 {
    return Err(SYNTAX);
  }
  let raw_key = args[0].as_bytes();
  let val = args[1].as_bytes();
  session.access.check(raw_key, true)?;
  let expiry = if args.len() == 2 {
    0
  } else {
    let now = resolve_now(io.batch_now);
    let Some(expiry) = parse_unconditional_set_expiry(&args[2..], now)? else {
      return Ok(FastOutcome::Fallback);
    };
    expiry
  };
  if !io.sink.fits(OK_WIRE_LEN) {
    return Err(Failure::Oversize);
  }
  let k = key(head, raw_key);
  let past_expiry = expiry != 0 && expiry <= resolve_now(io.batch_now);
  if expiry == 0 || past_expiry || head.space == VALKEY_SPACE_ROTATION {
    let op = if past_expiry {
      WriteOp::Delete
    } else {
      WriteOp::Put(pack(val, expiry))
    };
    let item = [WriteItem {
      key: k.clone(),
      op,
      cond: WriteCond::None,
    }];
    for _ in 0..MAX_CAS_RETRIES {
      match write_single_with_fence(store, &item).await? {
        PairWrite::Committed => {
          commit_write_tracking(io.tracking, raw_key);
          put_ok(io.sink.out)?;
          return Ok(FastOutcome::Done);
        }
        PairWrite::Retry => continue,
        PairWrite::Fallback => return Ok(FastOutcome::Fallback),
      }
    }
    return Ok(FastOutcome::Fallback);
  }
  let index_key = encode_index_key(&k, expiry)?;
  let items = [
    WriteItem {
      key: k,
      op: WriteOp::Put(pack(val, expiry)),
      cond: WriteCond::None,
    },
    WriteItem {
      key: index_key,
      op: WriteOp::Put(Vec::new()),
      cond: WriteCond::None,
    },
  ];
  for _ in 0..MAX_CAS_RETRIES {
    match write_pair_with_fence(store, &items).await? {
      PairWrite::Committed => {
        commit_write_tracking(io.tracking, raw_key);
        put_ok(io.sink.out)?;
        return Ok(FastOutcome::Done);
      }
      PairWrite::Fallback => return Ok(FastOutcome::Fallback),
      PairWrite::Retry => continue,
    }
  }
  Ok(FastOutcome::Fallback)
}

async fn exec_del_single<K: KvStore>(
  session: &Session,
  store: &K,
  raw_key: &[u8],
  head: ValkeyDbHead,
  io: &mut ExecIo<'_, '_>,
) -> Result<FastOutcome> {
  session.access.check(raw_key, true)?;
  if !io.sink.fits(INT_BOOL_WIRE_LEN) {
    return Err(Failure::Oversize);
  }
  let mut stack = [0_u8; KEY_STACK_CAP];
  let k = prepare_meta_key_slice(head, raw_key, &mut stack, io.key_scratch)?;
  let mut res = Ok(FastOutcome::Fallback);
  for _ in 0..MAX_CAS_RETRIES {
    let Some(ver_val) = store.get_versioned(k, None, None).await? else {
      put_integer(io.sink.out, 0)?;
      res = Ok(FastOutcome::Done);
      break;
    };
    let (expiry, ..) = split(&ver_val.val)?;
    if expiry != 0 && expiry <= resolve_now(io.batch_now) {
      put_integer(io.sink.out, 0)?;
      res = Ok(FastOutcome::Done);
      break;
    }
    let cond = WriteCond::IfVersion(ver_val.version);
    match delete_key_with_expiry(store, k, expiry, head.space, cond).await? {
      PairWrite::Committed => {
        commit_write_tracking(io.tracking, raw_key);
        put_integer(io.sink.out, 1)?;
        res = Ok(FastOutcome::Done);
        break;
      }
      PairWrite::Fallback => {
        res = Ok(FastOutcome::Fallback);
        break;
      }
      PairWrite::Retry => continue,
    }
  }
  shrink_scratch(io.key_scratch);
  res
}

async fn exec_incr<K: KvStore>(
  session: &Session,
  store: &K,
  id: CmdId,
  args: &[CmdArg<'_>],
  head: ValkeyDbHead,
  io: &mut ExecIo<'_, '_>,
) -> Result<FastOutcome> {
  let first = args.first().ok_or(SYNTAX)?;
  let raw_key = first.as_bytes();
  session.access.check(raw_key, true)?;
  let (delta, subtract) = match id {
    CmdId::Incr => {
      if args.len() != 1 {
        return Err(SYNTAX);
      }
      (1_i64, false)
    }
    CmdId::Decr => {
      if args.len() != 1 {
        return Err(SYNTAX);
      }
      (1_i64, true)
    }
    CmdId::IncrBy => {
      let [_, raw_delta] = args else {
        return Err(SYNTAX);
      };
      (number::<i64>(raw_delta.as_bytes())?, false)
    }
    CmdId::DecrBy => {
      let [_, raw_delta] = args else {
        return Err(SYNTAX);
      };
      (number::<i64>(raw_delta.as_bytes())?, true)
    }
    _ => return Ok(FastOutcome::Fallback),
  };
  let mut stack = [0_u8; KEY_STACK_CAP];
  let k = prepare_meta_key_slice(head, raw_key, &mut stack, io.key_scratch)?;
  let mut fast_io = FastIo {
    sink: io.sink,
    tracking: io.tracking,
    batch_now: io.batch_now,
  };
  let res = incr_loop(store, k, raw_key, delta, subtract, &mut fast_io).await;
  shrink_scratch(io.key_scratch);
  res
}

pub(super) struct FastIo<'a, 'b> {
  pub(super) sink: &'a mut ReplySink<'b>,
  pub(super) tracking: Option<&'a TrackingHandle>,
  pub(super) batch_now: &'a mut Option<u64>,
}

async fn incr_loop<K: KvStore>(
  store: &K,
  k: &[u8],
  raw_key: &[u8],
  delta: i64,
  subtract: bool,
  io: &mut FastIo<'_, '_>,
) -> Result<FastOutcome> {
  for _ in 0..MAX_CAS_RETRIES {
    let ver_val = store.get_versioned(k, None, None).await?;
    let (expiry, raw_body, cond) = match ver_val.as_ref() {
      None => (0_u64, b"0".as_slice(), WriteCond::IfAbsent),
      Some(vv) => {
        let (expiry, tag, body) = split(&vv.val)?;
        if expiry != 0 && expiry <= resolve_now(io.batch_now) {
          (0_u64, b"0".as_slice(), WriteCond::IfVersion(vv.version))
        } else if tag != TAG_STRING {
          return Err(WRONGTYPE);
        } else {
          (expiry, body, WriteCond::IfVersion(vv.version))
        }
      }
    };
    let current = number::<i64>(raw_body)?;
    let next = if subtract {
      current.checked_sub(delta)
    } else {
      current.checked_add(delta)
    }
    .ok_or(INTEGER)?;
    if !io.sink.fits(int_wire_len(next)) {
      return Err(Failure::Oversize);
    }
    let mut fmt = Buffer::new();
    let item = [WriteItem {
      key: k.to_vec(),
      op: WriteOp::Put(pack(fmt.format(next).as_bytes(), expiry)),
      cond,
    }];
    match write_single_with_fence(store, &item).await? {
      PairWrite::Committed => {
        commit_write_tracking(io.tracking, raw_key);
        put_integer(io.sink.out, next)?;
        return Ok(FastOutcome::Done);
      }
      PairWrite::Retry => continue,
      PairWrite::Fallback => return Ok(FastOutcome::Fallback),
    }
  }
  Ok(FastOutcome::Fallback)
}
