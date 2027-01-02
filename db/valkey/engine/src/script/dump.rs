//! Persistent function directory, atomic mutation and RDB dump/restore codec.

use core::time::Duration;
use std::time::Instant;

use anydb_base::{DatabaseId, Error as BaseError, OrgId, TimeoutBudget};
use anydb_ddl::{SYS_VALKEY_DOMAIN_PREFIX, VALKEY_SPACE_IDENTITY, ValkeyDbHead};
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_valkey_lua::{
  self as lua, CompiledLibrary, FunctionRegistry, LuaVm, ScriptReply as Reply,
};
use anydb_valkey_proto::{CmdArg, MAX_BULK_LEN};
use anydb_valkey_repl::{
  DUMP_CHECKSUM_LEN, DUMP_VERSION_LEN, RDB_OPCODE_FUNCTION2, read_rdb_string_exact, seal_dump,
  verify_dump_trailer, write_rdb_len,
};
use anyframe::{FrameSpec, INCOMPAT_CANONICAL_STRICT, decode_frame, encode_frame};
use hio_sync::AbortToken;
use ihash::{HashSet, HashSetExt};

use crate::{
  Failure, Result, Session, meter,
  script::{LibraryHost, function_failure, with_shared_lua_env},
  storage::{Batch, SYNTAX},
};

/// Reserved control-plane tag of the per-resource persistent function directory.
const FUNCTION_DIRECTORY_TAG: u8 = b'F';
const FUNCTION_DIRECTORY_MAGIC: [u8; 4] = *b"VFD1";
const FUNCTION_DIRECTORY_VER: u16 = 1;
const MAX_FUNCTION_DIRECTORY_BYTES: usize = MAX_BULK_LEN;
const FUNCTION_SYNC_RETRY_LIMIT: usize = 4;
const DUMP_TRAILER_LEN: usize = DUMP_VERSION_LEN + DUMP_CHECKSUM_LEN;

/// Upstream Valkey error for a corrupt, truncated or incompatible dump payload.
pub(crate) const DUMP_PAYLOAD_ERR: Failure =
  Failure::Command("ERR DUMP payload version or checksum are wrong");
const FUNCTION_DUMP_TOO_LARGE: Failure =
  Failure::Command("ERR FUNCTION DUMP payload exceeds size limit");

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

fn function_directory_key(org: OrgId, resource: DatabaseId) -> Vec<u8> {
  let mut key = Vec::with_capacity(SYS_VALKEY_DOMAIN_PREFIX.len() + 8 + 1 + 8);
  key.extend_from_slice(SYS_VALKEY_DOMAIN_PREFIX);
  key.extend_from_slice(&org.get().to_be_bytes());
  key.push(FUNCTION_DIRECTORY_TAG);
  key.extend_from_slice(&resource.get().to_be_bytes());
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
  let mut body = Vec::new();
  body.extend_from_slice(&dir.version.to_le_bytes());
  put_u32(&mut body, dir.lib_li.len())?;
  for lib in &dir.lib_li {
    body.extend_from_slice(&lib.version.to_le_bytes());
    put_bytes(&mut body, &lib.name)?;
    put_bytes(&mut body, &lib.src)?;
  }
  let spec = FrameSpec {
    incompat_flags: INCOMPAT_CANONICAL_STRICT,
    ..FrameSpec::raw(FUNCTION_DIRECTORY_MAGIC, FUNCTION_DIRECTORY_VER)
  };
  let encoded = encode_frame(spec, &body).map_err(|_| Failure::Storage)?;
  if encoded.len() > MAX_FUNCTION_DIRECTORY_BYTES {
    return Err(FUNCTION_DUMP_TOO_LARGE);
  }
  Ok(encoded)
}

fn decode_function_directory(raw: Option<&[u8]>) -> Result<FunctionDirectory> {
  let Some(raw) = raw else {
    return Ok(FunctionDirectory::default());
  };
  let frame = decode_frame(
    raw,
    Some(FUNCTION_DIRECTORY_MAGIC),
    INCOMPAT_CANONICAL_STRICT,
    MAX_FUNCTION_DIRECTORY_BYTES,
  )
  .map_err(|_| Failure::Storage)?;
  if frame.hdr.format_ver != FUNCTION_DIRECTORY_VER {
    return Err(Failure::Storage);
  }
  let payload = frame.payload;
  let mut at = 0;
  let version = u64::from_le_bytes(take_array(payload, &mut at)?);
  let cnt = take_u32(payload, &mut at)? as usize;
  if cnt > payload.len().saturating_sub(at) / 16 {
    return Err(Failure::Storage);
  }
  let mut lib_li = Vec::with_capacity(cnt.min(64));
  for _ in 0..cnt {
    let lib_version = u64::from_le_bytes(take_array(payload, &mut at)?);
    let name = take_bytes(payload, &mut at)?.to_vec();
    let src = take_bytes(payload, &mut at)?.to_vec();
    if name.is_empty() {
      return Err(Failure::Storage);
    }
    lib_li.push(LibraryRecord {
      name,
      version: lib_version,
      src,
    });
  }
  if at != payload.len() {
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
  let key = function_directory_key(session.org, session.resource);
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
  let key = function_directory_key(session.org, session.resource);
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

const fn rdb_len_bytes(len: u64) -> usize {
  if len < (1 << 6) {
    1
  } else if len < (1 << 14) {
    2
  } else if len <= u32::MAX as u64 {
    5
  } else {
    9
  }
}

/// Encodes one resource's library source payloads as a Valkey `FUNCTION DUMP` blob.
///
/// Format: repeated `(RDB_OPCODE_FUNCTION2, rdb_raw_string(source))` followed by
/// the little-endian `DUMP_VERSION` (2 bytes) and CRC-64 checksum (8 bytes).
pub(crate) fn encode_function_dump<'a>(
  src_li: impl IntoIterator<Item = &'a [u8]>,
) -> Result<Vec<u8>> {
  let mut total = DUMP_TRAILER_LEN;
  let mut out = Vec::new();
  for src in src_li {
    let entry_bytes = 1_usize
      .checked_add(rdb_len_bytes(src.len() as u64))
      .and_then(|n| n.checked_add(src.len()))
      .ok_or(FUNCTION_DUMP_TOO_LARGE)?;
    total = total
      .checked_add(entry_bytes)
      .ok_or(FUNCTION_DUMP_TOO_LARGE)?;
    if total > MAX_BULK_LEN {
      return Err(FUNCTION_DUMP_TOO_LARGE);
    }
    out.push(RDB_OPCODE_FUNCTION2);
    write_rdb_len(&mut out, src.len() as u64);
    out.extend_from_slice(src);
  }
  Ok(seal_dump(out))
}

/// Validates the dump trailer and decodes every `RDB_OPCODE_FUNCTION2` source entry.
pub(crate) fn decode_function_dump(payload: &[u8]) -> Result<Vec<Vec<u8>>> {
  if payload.len() > MAX_BULK_LEN {
    return Err(FUNCTION_DUMP_TOO_LARGE);
  }
  let (body, _) = verify_dump_trailer(payload).map_err(|_| DUMP_PAYLOAD_ERR)?;
  let mut at = 0usize;
  let mut src_li = Vec::new();
  while at < body.len() {
    let opcode = *body.get(at).ok_or(DUMP_PAYLOAD_ERR)?;
    if opcode != RDB_OPCODE_FUNCTION2 {
      return Err(DUMP_PAYLOAD_ERR);
    }
    at += 1;
    let src = read_rdb_string_exact(body, &mut at).map_err(|_| DUMP_PAYLOAD_ERR)?;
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
  let key = function_directory_key(session.org, session.resource);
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
