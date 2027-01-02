//! Transaction-free single-key fast paths and direct reply buffer writers.

use anydb_ddl::{
  VALKEY_DB_HEAD_LEN, VALKEY_META_PREFIX_LEN, VALKEY_META_TAG, VALKEY_SPACE_ROTATION, ValkeyDbHead,
};
use anydb_spi_kv::{KvErr, KvStore, VersionedVal, WriteCond, WriteItem, WriteOp};
use anydb_valkey_proto::{
  CmdArg, Error as ProtoError,
  reply::{put_bulk, put_integer, put_ok},
};
use ihash::fnv1a64;
use itoa::Buffer;

use crate::{
  Failure, ReplySink, Result, Session,
  cmd::CmdId,
  reply_len::digits_len,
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

const META_KEY_HEADER_LEN: usize = VALKEY_META_PREFIX_LEN + 8;
const KEY_STACK_CAP: usize = 256;
const MAX_KEY_SCRATCH: usize = 4096;
const HASH_SUBKEY_OVERHEAD: usize = META_KEY_HEADER_LEN + 1 + INSTANCE_ID_LEN;
const OK_WIRE_LEN: usize = 5;
const INT_BOOL_WIRE_LEN: usize = 4;
const MAX_CAS_RETRIES: usize = 8;

/// Outcome of attempting a transaction-free single-key fast path.
pub(super) enum FastOutcome {
  /// Command completed and wrote its wire reply directly into `ExecIo::sink`.
  Done,
  /// Command requires a multi-step or multi-key transactional `Batch`.
  Fallback,
}

struct HashSubkey<'a> {
  head: ValkeyDbHead,
  raw_key: &'a [u8],
  tag: u8,
  instance: u128,
  field: &'a [u8],
}

#[inline]
fn integer_wire_len(value: i64) -> usize {
  1 + usize::from(value < 0) + digits_len(value.unsigned_abs()) + 2
}

#[inline]
fn bulk_wire_len(value: Option<&[u8]>) -> Result<usize> {
  let Some(body) = value else {
    return Ok(5);
  };
  let head = 1_usize
    .checked_add(digits_len(body.len() as u64))
    .and_then(|n| n.checked_add(2))
    .ok_or(Failure::Protocol(ProtoError::Length))?;
  head
    .checked_add(body.len())
    .and_then(|n| n.checked_add(2))
    .ok_or(Failure::Protocol(ProtoError::Length))
}

#[inline]
fn put_ok_checked(sink: &mut ReplySink<'_>) -> Result<()> {
  if !sink.fits(OK_WIRE_LEN) {
    return Err(Failure::Oversize);
  }
  put_ok(sink.out)?;
  Ok(())
}

#[inline]
fn put_integer_checked(sink: &mut ReplySink<'_>, value: i64) -> Result<()> {
  if !sink.fits(integer_wire_len(value)) {
    return Err(Failure::Oversize);
  }
  put_integer(sink.out, value)?;
  Ok(())
}

#[inline]
fn put_bulk_checked(sink: &mut ReplySink<'_>, value: Option<&[u8]>) -> Result<()> {
  let len = bulk_wire_len(value)?;
  if !sink.fits(len) {
    return Err(Failure::Oversize);
  }
  put_bulk(sink.out, value)?;
  Ok(())
}

#[inline]
fn write_meta_key(dst: &mut [u8], head: ValkeyDbHead, raw: &[u8]) -> Option<()> {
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
fn write_meta_vec_append(scratch: &mut Vec<u8>, head: ValkeyDbHead, raw: &[u8]) -> Result<()> {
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
fn shrink_scratch(scratch: &mut Vec<u8>) {
  if scratch.capacity() > MAX_KEY_SCRATCH {
    *scratch = Vec::new();
  }
}

fn prepare_meta_key(
  head: ValkeyDbHead,
  raw: &[u8],
  stack: &mut [u8; KEY_STACK_CAP],
  scratch: &mut Vec<u8>,
) -> Result<Option<usize>> {
  let total_len = META_KEY_HEADER_LEN
    .checked_add(raw.len())
    .ok_or(Failure::Storage)?;
  if total_len <= KEY_STACK_CAP {
    let slot = stack.get_mut(..total_len).ok_or(Failure::Storage)?;
    write_meta_key(slot, head, raw).ok_or(Failure::Storage)?;
    return Ok(Some(total_len));
  }
  write_meta_vec(scratch, head, raw, total_len);
  Ok(None)
}

async fn load_meta_value<K: KvStore>(
  store: &K,
  head: ValkeyDbHead,
  raw: &[u8],
  scratch: &mut Vec<u8>,
) -> Result<Option<Vec<u8>>> {
  let mut stack = [0_u8; KEY_STACK_CAP];
  if let Some(len) = prepare_meta_key(head, raw, &mut stack, scratch)? {
    let slot = stack.get(..len).ok_or(Failure::Storage)?;
    return Ok(store.get(slot, None, None).await?);
  }
  let value = store.get(scratch.as_slice(), None, None).await?;
  shrink_scratch(scratch);
  Ok(value)
}

async fn load_meta_versioned<K: KvStore>(
  store: &K,
  head: ValkeyDbHead,
  raw: &[u8],
  scratch: &mut Vec<u8>,
) -> Result<Option<VersionedVal>> {
  let mut stack = [0_u8; KEY_STACK_CAP];
  if let Some(len) = prepare_meta_key(head, raw, &mut stack, scratch)? {
    let slot = stack.get(..len).ok_or(Failure::Storage)?;
    return Ok(store.get_versioned(slot, None, None).await?);
  }
  let value = store.get_versioned(scratch.as_slice(), None, None).await?;
  shrink_scratch(scratch);
  Ok(value)
}

#[inline]
fn write_hash_subkey(dst: &mut [u8], sub: &HashSubkey<'_>, meta_len: usize) -> Option<()> {
  write_meta_key(dst.get_mut(..meta_len)?, sub.head, sub.raw_key)?;
  let rest = dst.get_mut(meta_len..)?;
  let (tag_slot, rest) = rest.split_first_mut()?;
  *tag_slot = sub.tag;
  let (inst_slot, field_slot) = rest.split_at_mut_checked(INSTANCE_ID_LEN)?;
  inst_slot.copy_from_slice(&sub.instance.to_le_bytes());
  field_slot
    .get_mut(..sub.field.len())?
    .copy_from_slice(sub.field);
  Some(())
}

async fn load_hash_subkey<K: KvStore>(
  store: &K,
  sub: &HashSubkey<'_>,
  scratch: &mut Vec<u8>,
) -> Result<Option<Vec<u8>>> {
  let meta_len = META_KEY_HEADER_LEN
    .checked_add(sub.raw_key.len())
    .ok_or(Failure::Storage)?;
  let total_len = HASH_SUBKEY_OVERHEAD
    .checked_add(sub.raw_key.len())
    .and_then(|n| n.checked_add(sub.field.len()))
    .ok_or(Failure::Storage)?;
  if total_len <= KEY_STACK_CAP {
    let mut stack = [0_u8; KEY_STACK_CAP];
    let slot = stack.get_mut(..total_len).ok_or(Failure::Storage)?;
    write_hash_subkey(slot, sub, meta_len).ok_or(Failure::Storage)?;
    return Ok(store.get(slot, None, None).await?);
  }
  write_meta_vec(scratch, sub.head, sub.raw_key, total_len);
  scratch.push(sub.tag);
  scratch.extend_from_slice(&sub.instance.to_le_bytes());
  scratch.extend_from_slice(sub.field);
  let value = store.get(scratch.as_slice(), None, None).await?;
  shrink_scratch(scratch);
  Ok(value)
}

#[inline]
fn commit_write_tracking(tracking: Option<&TrackingHandle>, raw_key: &[u8]) {
  if let Some(handle) = tracking {
    let mut inv = handle.begin_commit();
    inv.record_key(raw_key);
    inv.commit();
  }
}

#[inline]
fn is_cas_retry(err: &KvErr) -> bool {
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
fn is_fence_retry(err: &KvErr) -> bool {
  matches!(
    err,
    KvErr::Conflict | KvErr::StaleEpoch { .. } | KvErr::NotOwner { .. }
  )
}

enum PairWrite {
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
  let Some(meta) = load_meta_value(store, head, raw_key, io.key_scratch).await? else {
    return put_bulk_checked(io.sink, None);
  };
  let (expiry, tag, body) = split(&meta)?;
  if expiry != 0 && expiry <= resolve_now(io.batch_now) {
    return put_bulk_checked(io.sink, None);
  }
  if tag != TAG_HASH {
    return Err(WRONGTYPE);
  }
  if body.first().copied() == Some(ENC_INLINE) {
    let val = inline_hash_get(body, field)?;
    return put_bulk_checked(io.sink, val);
  }
  let (instance, _, has_field_ttl) = decode_instance_head_ext(body)?;
  let val_subkey = HashSubkey {
    head,
    raw_key,
    tag: HASH_SUBKEY_TAG,
    instance,
    field,
  };
  let Some(val) = load_hash_subkey(store, &val_subkey, io.key_scratch).await? else {
    return put_bulk_checked(io.sink, None);
  };
  if has_field_ttl {
    let ttl_subkey = HashSubkey {
      head,
      raw_key,
      tag: HASH_TTL_SUBKEY_TAG,
      instance,
      field,
    };
    if let Some(ttl_raw) = load_hash_subkey(store, &ttl_subkey, io.key_scratch).await? {
      let ts = decode_field_expiry(&ttl_raw)?;
      if ts <= resolve_now(io.batch_now) {
        return put_bulk_checked(io.sink, None);
      }
    }
  }
  put_bulk_checked(io.sink, Some(&val))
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
      key: k,
      op,
      cond: WriteCond::None,
    }];
    for _ in 0..MAX_CAS_RETRIES {
      let fence = store.shard_fence(&item[0].key)?;
      match store.write_batch(&[fence], &item, None).await {
        Ok(_) => {
          commit_write_tracking(io.tracking, raw_key);
          put_ok_checked(io.sink)?;
          return Ok(FastOutcome::Done);
        }
        Err(err) if is_fence_retry(&err) => continue,
        Err(KvErr::KeyLocked) => return Ok(FastOutcome::Fallback),
        Err(_) => return Err(Failure::Storage),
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
        put_ok_checked(io.sink)?;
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
  for _ in 0..MAX_CAS_RETRIES {
    let Some(ver_val) = load_meta_versioned(store, head, raw_key, io.key_scratch).await? else {
      put_integer_checked(io.sink, 0)?;
      return Ok(FastOutcome::Done);
    };
    let (expiry, ..) = split(&ver_val.val)?;
    if expiry != 0 && expiry <= resolve_now(io.batch_now) {
      put_integer_checked(io.sink, 0)?;
      return Ok(FastOutcome::Done);
    }
    let k = key(head, raw_key);
    let cond = WriteCond::IfVersion(ver_val.version);
    if expiry != 0 && head.space != VALKEY_SPACE_ROTATION {
      let index_key = encode_index_key(&k, expiry)?;
      let items = [
        WriteItem {
          key: k,
          op: WriteOp::Delete,
          cond,
        },
        WriteItem {
          key: index_key,
          op: WriteOp::Delete,
          cond: WriteCond::None,
        },
      ];
      match write_pair_with_fence(store, &items).await? {
        PairWrite::Committed => {
          commit_write_tracking(io.tracking, raw_key);
          put_integer_checked(io.sink, 1)?;
          return Ok(FastOutcome::Done);
        }
        PairWrite::Fallback => return Ok(FastOutcome::Fallback),
        PairWrite::Retry => continue,
      }
    } else {
      let fence = store.shard_fence(&k)?;
      let item = [WriteItem {
        key: k,
        op: WriteOp::Delete,
        cond,
      }];
      match store.write_batch(&[fence], &item, None).await {
        Ok(_) => {
          commit_write_tracking(io.tracking, raw_key);
          put_integer_checked(io.sink, 1)?;
          return Ok(FastOutcome::Done);
        }
        Err(err) if is_cas_retry(&err) => continue,
        Err(KvErr::KeyLocked) => return Ok(FastOutcome::Fallback),
        Err(_) => return Err(Failure::Storage),
      }
    }
  }
  Ok(FastOutcome::Fallback)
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
  for _ in 0..MAX_CAS_RETRIES {
    let ver_val = load_meta_versioned(store, head, raw_key, io.key_scratch).await?;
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
    if !io.sink.fits(integer_wire_len(next)) {
      return Err(Failure::Oversize);
    }
    let k = key(head, raw_key);
    let fence = store.shard_fence(&k)?;
    let mut fmt = Buffer::new();
    let item = [WriteItem {
      key: k,
      op: WriteOp::Put(pack(fmt.format(next).as_bytes(), expiry)),
      cond,
    }];
    match store.write_batch(&[fence], &item, None).await {
      Ok(_) => {
        commit_write_tracking(io.tracking, raw_key);
        put_integer_checked(io.sink, next)?;
        return Ok(FastOutcome::Done);
      }
      Err(err) if is_cas_retry(&err) => continue,
      Err(KvErr::KeyLocked) => return Ok(FastOutcome::Fallback),
      Err(_) => return Err(Failure::Storage),
    }
  }
  Ok(FastOutcome::Fallback)
}
