//! Persistent function directory, atomic mutation and RDB dump/restore codec.

use core::time::Duration;
use std::time::Instant;

use anydb_base::{DatabaseId, Error as BaseError, OrgId, TimeoutBudget};
use anydb_ddl::{VALKEY_SPACE_IDENTITY, ValkeyDbHead};
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_valkey_lua::{
  self as lua, CompiledLibrary, FunctionRegistry, LuaVm, ScriptReply as Reply,
};
use anydb_valkey_proto::CmdArg;
use anydb_valkey_repl::{
  Crc64, DEFAULT_RDB_STRING_BYTES, DUMP_CHECKSUM_LEN, DUMP_VERSION, DUMP_VERSION_LEN,
  RDB_OPCODE_FUNCTION2, RDB_TYPE_STRING, SnapshotValue, decode_dump_value,
};
use hio_sync::AbortToken;
use ihash::{HashSet, HashSetExt};

use crate::{
  Failure, Result, Session, meter,
  script::{LibraryHost, function_failure, require_function_write, with_shared_lua_env},
  storage::{Batch, SYNTAX},
};

/// Reserved tag of the per-resource persistent function directory.
const FUNCTION_DIRECTORY_TAG: u8 = b'F';
const FUNCTION_DIRECTORY_NAME: &[u8] = b"functions";
const FUNCTION_DIRECTORY_MAGIC: &[u8; 4] = b"VFD1";
const FUNCTION_SYNC_RETRY_LIMIT: usize = 4;

/// Byte width of the RDB version and CRC-64 trailer.
const DUMP_TRAILER_LEN: usize = DUMP_VERSION_LEN + DUMP_CHECKSUM_LEN;

/// Upstream Valkey error for a corrupt, truncated or incompatible dump payload.
pub(crate) const DUMP_PAYLOAD_ERR: Failure =
  Failure::Command("ERR DUMP payload version or checksum are wrong");

/// One persisted library record: name, source and the version that last changed it.
#[derive(Clone)]
struct LibraryRecord {
  name: Vec<u8>,
  version: u64,
  src: Vec<u8>,
}

/// Persistent function directory shared by every core of one resource.
#[derive(Clone, Default)]
struct FunctionDirectory {
  version: u64,
  lib_li: Vec<LibraryRecord>,
}

/// One compiled library ready for atomic directory publication.
pub(crate) struct PreparedLibrary {
  pub(crate) lib: CompiledLibrary,
  pub(crate) name: Vec<u8>,
  pub(crate) src: Vec<u8>,
}

/// Conflict resolution mode of `FUNCTION RESTORE`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RestoreMode {
  /// Reject any library or function name that already exists (default).
  Append,
  /// Overwrite existing libraries with matching names.
  Replace,
  /// Clear every existing library before restoring the payload.
  Flush,
}

pub(crate) enum FunctionMutation {
  Load {
    lib_li: Vec<PreparedLibrary>,
    mode: RestoreMode,
  },
  Delete {
    name: Vec<u8>,
  },
  Flush,
}

fn function_head(org: OrgId, resource: DatabaseId) -> ValkeyDbHead {
  ValkeyDbHead::new(org, resource.get(), VALKEY_SPACE_IDENTITY, 0)
}

fn function_directory_key(head: ValkeyDbHead) -> Vec<u8> {
  let mut key = head.encode().to_vec();
  key.push(FUNCTION_DIRECTORY_TAG);
  key.extend_from_slice(FUNCTION_DIRECTORY_NAME);
  key
}

fn check_function_abort(abort: &AbortToken) -> Result<()> {
  abort
    .check()
    .map_err(|_| Failure::Script(lua::Error::Base(BaseError::Canceled)))
}

fn put_u32(out: &mut Vec<u8>, value: usize) -> Result<()> {
  let value = u32::try_from(value).map_err(|_| Failure::Storage)?;
  out.extend_from_slice(&value.to_le_bytes());
  Ok(())
}

fn put_bytes(out: &mut Vec<u8>, value: &[u8]) -> Result<()> {
  put_u32(out, value.len())?;
  out.extend_from_slice(value);
  Ok(())
}

fn take_array<const N: usize>(raw: &[u8], at: &mut usize) -> Result<[u8; N]> {
  let end = (*at).checked_add(N).ok_or(Failure::Storage)?;
  let bytes = raw.get(*at..end).ok_or(Failure::Storage)?;
  *at = end;
  bytes.try_into().map_err(|_| Failure::Storage)
}

fn take_u32(raw: &[u8], at: &mut usize) -> Result<u32> {
  Ok(u32::from_le_bytes(take_array(raw, at)?))
}

fn take_bytes<'a>(raw: &'a [u8], at: &mut usize) -> Result<&'a [u8]> {
  let len = take_u32(raw, at)? as usize;
  let end = (*at).checked_add(len).ok_or(Failure::Storage)?;
  let bytes = raw.get(*at..end).ok_or(Failure::Storage)?;
  *at = end;
  Ok(bytes)
}

fn encode_function_directory(dir: &FunctionDirectory) -> Result<Vec<u8>> {
  let mut out = Vec::new();
  out.extend_from_slice(FUNCTION_DIRECTORY_MAGIC);
  out.extend_from_slice(&dir.version.to_le_bytes());
  put_u32(&mut out, dir.lib_li.len())?;
  for lib in &dir.lib_li {
    out.extend_from_slice(&lib.version.to_le_bytes());
    put_bytes(&mut out, &lib.name)?;
    put_bytes(&mut out, &lib.src)?;
  }
  Ok(out)
}

fn decode_function_directory(raw: Option<&[u8]>) -> Result<FunctionDirectory> {
  let Some(raw) = raw else {
    return Ok(FunctionDirectory::default());
  };
  if raw.len() < 12 || !raw.starts_with(FUNCTION_DIRECTORY_MAGIC.as_slice()) {
    return Err(Failure::Storage);
  }
  let mut at = 4;
  let version = u64::from_le_bytes(take_array(raw, &mut at)?);
  let cnt = take_u32(raw, &mut at)? as usize;
  if cnt > raw.len().saturating_sub(at) / 16 {
    return Err(Failure::Storage);
  }
  let mut lib_li = Vec::with_capacity(cnt.min(64));
  for _ in 0..cnt {
    let lib_version = u64::from_le_bytes(take_array(raw, &mut at)?);
    let name = take_bytes(raw, &mut at)?.to_vec();
    let src = take_bytes(raw, &mut at)?.to_vec();
    if name.is_empty() {
      return Err(Failure::Storage);
    }
    lib_li.push(LibraryRecord {
      name,
      version: lib_version,
      src,
    });
  }
  if at != raw.len() {
    return Err(Failure::Storage);
  }
  Ok(FunctionDirectory { version, lib_li })
}

pub(crate) async fn compile_library_source(
  src: &[u8],
  abort: &AbortToken,
  timeout: TimeoutBudget,
) -> Result<CompiledLibrary> {
  let mut vm = with_shared_lua_env(|shared| LuaVm::with_shared_env(shared, LibraryHost));
  vm.set_timeout(timeout);
  vm.compile_function(src, abort)
    .await
    .map_err(function_failure)
}

async fn compile_persisted_library(
  record: &LibraryRecord,
  abort: &AbortToken,
  timeout: TimeoutBudget,
) -> Result<CompiledLibrary> {
  let lib = compile_library_source(&record.src, abort, timeout).await?;
  if lib.name() != record.name.as_slice() {
    return Err(Failure::Storage);
  }
  Ok(lib)
}

async fn compile_library_batch(
  src_li: &[Vec<u8>],
  abort: &AbortToken,
  timeout: TimeoutBudget,
) -> Result<Vec<PreparedLibrary>> {
  let mut prepared = Vec::with_capacity(src_li.len());
  for src in src_li {
    check_function_abort(abort)?;
    let lib = compile_library_source(src, abort, timeout).await?;
    let name = lib.name().to_vec();
    prepared.push(PreparedLibrary {
      lib,
      name,
      src: src.clone(),
    });
  }
  Ok(prepared)
}

pub(crate) async fn sync_functions<K: KvStore>(
  store: &K,
  session: &mut Session,
  abort: &AbortToken,
) -> Result<()> {
  session.scripts.bind_resource(session.org, session.resource);
  if !session.scripts.functions_need_sync() {
    return Ok(());
  }
  let key = function_directory_key(function_head(session.org, session.resource));
  let reload_seq = session.scripts.function_reload_seq();
  let raw = store.get(&key, None, None).await?;
  let dir = decode_function_directory(raw.as_deref())?;
  let existing = session.scripts.function_registry();
  let timeout = TimeoutBudget::new(Some(Instant::now() + Duration::from_secs(5)), None, None);
  let mut next = FunctionRegistry::new();
  for record in &dir.lib_li {
    check_function_abort(abort)?;
    if next
      .reuse_lib(&existing, &record.name, &record.src)
      .map_err(function_failure)?
    {
      continue;
    }
    let lib = compile_persisted_library(record, abort, timeout).await?;
    next
      .install_compiled(lib, false)
      .map_err(function_failure)?;
  }
  session
    .scripts
    .set_function_registry(next, dir.version, reload_seq);
  Ok(())
}

fn upsert_library_record(lib_li: &mut Vec<LibraryRecord>, name: &[u8], version: u64, src: &[u8]) {
  let record = LibraryRecord {
    name: name.to_vec(),
    version,
    src: src.to_vec(),
  };
  if let Some(idx) = lib_li
    .iter()
    .position(|entry| entry.name.as_slice() == name)
  {
    lib_li[idx] = record;
  } else {
    lib_li.push(record);
  }
}

fn apply_function_load(
  candidate: &mut FunctionRegistry,
  next: &mut FunctionDirectory,
  next_version: u64,
  lib_li: &[PreparedLibrary],
  mode: RestoreMode,
) -> Result<()> {
  // Reject duplicate library names within the same payload across all modes.
  let mut seen = HashSet::with_capacity(lib_li.len());
  for item in lib_li {
    if !seen.insert(item.name.as_slice()) {
      return Err(function_failure(lua::Error::Runtime(
        "library already exists",
      )));
    }
  }
  if mode == RestoreMode::Flush {
    candidate.flush();
    next.lib_li.clear();
  }
  let replace = mode == RestoreMode::Replace;
  for item in lib_li {
    candidate
      .install_compiled(item.lib.clone(), replace)
      .map_err(function_failure)?;
    upsert_library_record(&mut next.lib_li, &item.name, next_version, &item.src);
  }
  Ok(())
}

fn apply_function_mutation(
  current: &FunctionDirectory,
  existing: &FunctionRegistry,
  mutation: &FunctionMutation,
) -> Result<(FunctionRegistry, FunctionDirectory)> {
  let next_version = current.version.checked_add(1).ok_or(Failure::Storage)?;
  let mut candidate = existing.clone();
  let mut next = current.clone();
  match mutation {
    FunctionMutation::Load { lib_li, mode } => {
      apply_function_load(&mut candidate, &mut next, next_version, lib_li, *mode)?;
    }
    FunctionMutation::Delete { name } => {
      candidate.delete(name).map_err(function_failure)?;
      let Some(idx) = next
        .lib_li
        .iter()
        .position(|entry| entry.name.as_slice() == name.as_slice())
      else {
        return Err(function_failure(lua::Error::Runtime("library not found")));
      };
      next.lib_li.remove(idx);
    }
    FunctionMutation::Flush => {
      candidate.flush();
      next.lib_li.clear();
    }
  }
  next.version = next_version;
  Ok((candidate, next))
}

pub(crate) async fn persist_function_mutation<K: KvStore>(
  session: &mut Session,
  store: &K,
  abort: &AbortToken,
  mutation: FunctionMutation,
) -> Result<()> {
  let head = function_head(session.org, session.resource);
  let key = function_directory_key(head);
  for attempt in 0..FUNCTION_SYNC_RETRY_LIMIT {
    check_function_abort(abort)?;
    sync_functions(store, session, abort).await?;
    let local_version = session.scripts.function_version().unwrap_or(0);
    let mut batch = Batch::begin(store, head, 0).await?;
    let raw = match batch.txn.get(&key, None).await {
      Ok(raw) => raw,
      Err(err) => {
        let _ = batch.finish(false).await;
        return Err(err.into());
      }
    };
    let current = match decode_function_directory(raw.as_deref()) {
      Ok(dir) => dir,
      Err(err) => {
        let _ = batch.finish(false).await;
        return Err(err);
      }
    };
    let existing = session.scripts.function_registry();
    if current.version != local_version || existing.version() != Some(current.version) {
      batch.finish(false).await?;
      session.scripts.mark_functions_dirty();
      if attempt + 1 < FUNCTION_SYNC_RETRY_LIMIT {
        continue;
      }
      return Err(Failure::Storage);
    }
    let (candidate, next) = match apply_function_mutation(&current, &existing, &mutation) {
      Ok(pair) => pair,
      Err(err) => {
        let _ = batch.finish(false).await;
        return Err(err);
      }
    };
    let encoded = match encode_function_directory(&next) {
      Ok(encoded) => encoded,
      Err(err) => {
        let _ = batch.finish(false).await;
        return Err(err);
      }
    };
    if let Err(err) = batch.put(key.clone(), encoded) {
      let _ = batch.finish(false).await;
      return Err(err);
    }
    if let Err(err) = check_function_abort(abort) {
      let _ = batch.finish(false).await;
      return Err(err);
    }
    let version = next.version;
    let synced_reload_seq = session.scripts.function_reload_seq();
    match batch.finish(true).await {
      Ok(()) => {
        session
          .scripts
          .set_function_registry(candidate, version, synced_reload_seq);
        session.scripts.publish_function_version(version).await;
        return Ok(());
      }
      Err(err) => {
        // A failed commit may still have become visible after an interrupted
        // acknowledgement, so reconcile both this core and every peer.
        session.scripts.mark_functions_dirty();
        session.scripts.publish_function_reload().await;
        return Err(err);
      }
    }
  }
  Err(Failure::Storage)
}

/// Parses `<serialized-value> [FLUSH | APPEND | REPLACE]` arguments.
pub(crate) fn parse_restore_mode<'a>(params: &'a [CmdArg<'_>]) -> Result<(&'a [u8], RestoreMode)> {
  match params {
    [payload] => Ok((payload.as_bytes(), RestoreMode::Append)),
    [payload, mode] => {
      let raw = mode.as_bytes();
      let policy = if raw.eq_ignore_ascii_case(b"APPEND") {
        RestoreMode::Append
      } else if raw.eq_ignore_ascii_case(b"REPLACE") {
        RestoreMode::Replace
      } else if raw.eq_ignore_ascii_case(b"FLUSH") {
        RestoreMode::Flush
      } else {
        return Err(SYNTAX);
      };
      Ok((payload.as_bytes(), policy))
    }
    _ => Err(SYNTAX),
  }
}

/// Encodes one resource's library source payloads as a Valkey `FUNCTION DUMP` blob.
///
/// Format: repeated `(RDB_OPCODE_FUNCTION2, rdb_raw_string(source))` followed by
/// the little-endian `DUMP_VERSION` (2 bytes) and CRC-64 checksum (8 bytes).
pub(crate) fn encode_function_dump<'a>(
  src_li: impl IntoIterator<Item = &'a [u8]>,
) -> Result<Vec<u8>> {
  let mut out = Vec::new();
  for src in src_li {
    if src.len() > DEFAULT_RDB_STRING_BYTES {
      return Err(Failure::Storage);
    }
    out.push(RDB_OPCODE_FUNCTION2);
    write_rdb_len(&mut out, src.len() as u64);
    out.extend_from_slice(src);
  }
  seal_trailer(&mut out);
  Ok(out)
}

/// Validates the dump trailer and decodes every `RDB_OPCODE_FUNCTION2` source entry.
pub(crate) fn decode_function_dump(payload: &[u8]) -> Result<Vec<Vec<u8>>> {
  let body = verify_trailer(payload)?;
  let mut at = 0usize;
  let mut src_li = Vec::new();
  while at < body.len() {
    let opcode = *body.get(at).ok_or(DUMP_PAYLOAD_ERR)?;
    if opcode != RDB_OPCODE_FUNCTION2 {
      return Err(DUMP_PAYLOAD_ERR);
    }
    at += 1;
    let src = read_rdb_string(body, &mut at)?;
    src_li.push(src);
  }
  Ok(src_li)
}

/// Serializes the current resource's persisted function libraries (`FUNCTION DUMP`).
pub(crate) async fn function_dump<K: KvStore>(
  session: &mut Session,
  store: &K,
  params: &[CmdArg<'_>],
  abort: &AbortToken,
  cpu: &mut u64,
) -> Result<Reply> {
  if !params.is_empty() {
    return Err(SYNTAX);
  }
  check_function_abort(abort)?;
  session.scripts.bind_resource(session.org, session.resource);
  let key = function_directory_key(function_head(session.org, session.resource));
  let payload = meter::cpu_time(
    async {
      let raw = store.get(&key, None, None).await?;
      let dir = decode_function_directory(raw.as_deref())?;
      encode_function_dump(dir.lib_li.iter().map(|lib| lib.src.as_slice()))
    },
    cpu,
  )
  .await?;
  Ok(Reply::Bulk(payload))
}

/// Atomically validates, compiles and restores a dumped payload (`FUNCTION RESTORE`).
pub(crate) async fn function_restore<K: KvStore>(
  session: &mut Session,
  store: &K,
  params: &[CmdArg<'_>],
  abort: &AbortToken,
  cpu: &mut u64,
) -> Result<Reply> {
  require_function_write(&session.access)?;
  let (payload, mode) = parse_restore_mode(params)?;
  let timeout = TimeoutBudget::new(Some(Instant::now() + Duration::from_secs(5)), None, None);
  meter::cpu_time(
    async {
      // Validate the full payload envelope and framing before compiling or mutating state.
      let src_li = decode_function_dump(payload)?;
      // Compile every library before touching the persisted directory or registry.
      let lib_li = compile_library_batch(&src_li, abort, timeout).await?;
      if lib_li.is_empty() && mode != RestoreMode::Flush {
        return Ok::<(), Failure>(());
      }
      persist_function_mutation(
        session,
        store,
        abort,
        FunctionMutation::Load { lib_li, mode },
      )
      .await
    },
    cpu,
  )
  .await?;
  Ok(Reply::status(b"OK"))
}

/// Appends the little-endian RDB version and CRC-64 trailer to `buf`.
fn seal_trailer(buf: &mut Vec<u8>) {
  buf.extend_from_slice(&DUMP_VERSION.to_le_bytes());
  let mut crc = Crc64::new();
  crc.update(buf);
  buf.extend_from_slice(&crc.digest().to_le_bytes());
}

/// Verifies payload length, RDB version and CRC-64 checksum before parsing entries.
fn verify_trailer(payload: &[u8]) -> Result<&[u8]> {
  if payload.len() < DUMP_TRAILER_LEN {
    return Err(DUMP_PAYLOAD_ERR);
  }
  let body_len = payload.len() - DUMP_TRAILER_LEN;
  let (body, trailer) = payload.split_at(body_len);
  let (version_raw, crc_raw) = trailer.split_at(DUMP_VERSION_LEN);
  let version = u16::from_le_bytes(version_raw.try_into().map_err(|_| DUMP_PAYLOAD_ERR)?);
  if version == 0 || version > DUMP_VERSION {
    return Err(DUMP_PAYLOAD_ERR);
  }
  let stored = u64::from_le_bytes(crc_raw.try_into().map_err(|_| DUMP_PAYLOAD_ERR)?);
  let mut crc = Crc64::new();
  crc.update(&payload[..body_len + DUMP_VERSION_LEN]);
  if crc.digest() != stored {
    return Err(DUMP_PAYLOAD_ERR);
  }
  Ok(body)
}

/// Writes one canonical 6/14/32/64-bit RDB length prefix.
fn write_rdb_len(out: &mut Vec<u8>, len: u64) {
  if len < (1 << 6) {
    out.push(len as u8);
  } else if len < (1 << 14) {
    let high = ((len >> 8) as u8) | 0x40;
    out.extend_from_slice(&[high, len as u8]);
  } else if len <= u64::from(u32::MAX) {
    out.push(0x80);
    out.extend_from_slice(&(len as u32).to_be_bytes());
  } else {
    out.push(0x81);
    out.extend_from_slice(&len.to_be_bytes());
  }
}

/// Reads one plain 6/14/32/64-bit RDB length prefix.
fn read_plain_len(raw: &[u8], at: &mut usize) -> Result<u64> {
  let first = *raw.get(*at).ok_or(DUMP_PAYLOAD_ERR)?;
  let next = (*at).checked_add(1).ok_or(DUMP_PAYLOAD_ERR)?;
  match first >> 6 {
    0 => {
      *at = next;
      Ok(u64::from(first & 0x3F))
    }
    1 => {
      let second = *raw.get(next).ok_or(DUMP_PAYLOAD_ERR)?;
      *at = next.checked_add(1).ok_or(DUMP_PAYLOAD_ERR)?;
      Ok((u64::from(first & 0x3F) << 8) | u64::from(second))
    }
    2 => match first {
      0x80 => {
        let end = next.checked_add(4).ok_or(DUMP_PAYLOAD_ERR)?;
        let bytes = raw.get(next..end).ok_or(DUMP_PAYLOAD_ERR)?;
        *at = end;
        Ok(u64::from(u32::from_be_bytes(
          bytes.try_into().map_err(|_| DUMP_PAYLOAD_ERR)?,
        )))
      }
      0x81 => {
        let end = next.checked_add(8).ok_or(DUMP_PAYLOAD_ERR)?;
        let bytes = raw.get(next..end).ok_or(DUMP_PAYLOAD_ERR)?;
        *at = end;
        Ok(u64::from_be_bytes(
          bytes.try_into().map_err(|_| DUMP_PAYLOAD_ERR)?,
        ))
      }
      _ => Err(DUMP_PAYLOAD_ERR),
    },
    _ => Err(DUMP_PAYLOAD_ERR),
  }
}

/// Reads one RDB string, delegating integer and LZF special encodings to `anydb_valkey_repl`.
fn read_rdb_string(raw: &[u8], at: &mut usize) -> Result<Vec<u8>> {
  let prefix_at = *at;
  let first = *raw.get(prefix_at).ok_or(DUMP_PAYLOAD_ERR)?;
  if first >> 6 == 3 {
    let kind = first & 0x3F;
    let body_at = prefix_at.checked_add(1).ok_or(DUMP_PAYLOAD_ERR)?;
    let (decoded, end) = decode_special_string(raw, body_at, kind)?;
    *at = end;
    return Ok(decoded);
  }
  let len = read_plain_len(raw, at)?;
  if len > DEFAULT_RDB_STRING_BYTES as u64 {
    return Err(DUMP_PAYLOAD_ERR);
  }
  let len = usize::try_from(len).map_err(|_| DUMP_PAYLOAD_ERR)?;
  let end = (*at).checked_add(len).ok_or(DUMP_PAYLOAD_ERR)?;
  let bytes = raw.get(*at..end).ok_or(DUMP_PAYLOAD_ERR)?;
  *at = end;
  Ok(bytes.to_vec())
}

/// Measures and decodes one special RDB string (8/16/32-bit int or LZF) via `decode_dump_value`.
fn decode_special_string(raw: &[u8], start: usize, kind: u8) -> Result<(Vec<u8>, usize)> {
  let prefix_at = start.checked_sub(1).ok_or(DUMP_PAYLOAD_ERR)?;
  let span_end = match kind {
    0 => start.checked_add(1).ok_or(DUMP_PAYLOAD_ERR)?,
    1 => start.checked_add(2).ok_or(DUMP_PAYLOAD_ERR)?,
    2 => start.checked_add(4).ok_or(DUMP_PAYLOAD_ERR)?,
    3 => {
      let mut cursor = start;
      let compressed_len = read_plain_len(raw, &mut cursor)?;
      let plain_len = read_plain_len(raw, &mut cursor)?;
      if compressed_len > DEFAULT_RDB_STRING_BYTES as u64
        || plain_len > DEFAULT_RDB_STRING_BYTES as u64
      {
        return Err(DUMP_PAYLOAD_ERR);
      }
      let compressed_len = usize::try_from(compressed_len).map_err(|_| DUMP_PAYLOAD_ERR)?;
      cursor.checked_add(compressed_len).ok_or(DUMP_PAYLOAD_ERR)?
    }
    _ => return Err(DUMP_PAYLOAD_ERR),
  };
  let encoded = raw.get(prefix_at..span_end).ok_or(DUMP_PAYLOAD_ERR)?;
  let mut frame = Vec::with_capacity(1 + encoded.len() + DUMP_TRAILER_LEN);
  frame.push(RDB_TYPE_STRING);
  frame.extend_from_slice(encoded);
  seal_trailer(&mut frame);
  match decode_dump_value(&frame) {
    Ok(SnapshotValue::String(bytes)) => Ok((bytes, span_end)),
    _ => Err(DUMP_PAYLOAD_ERR),
  }
}
