//! Per-core in-process Valkey worker host execution reusing `VK2_02` fast paths and ACL.

use core::cell::RefCell;

use anydb_base::{DatabaseId, OrgId, UserId};
use anydb_spi_kv::KvStore;
use anydb_spi_type::{EngineId, ResourceId};
use anydb_spi_worker::{
  BindingScope, ValkeyBindingSpec, ValkeyCmd, ValkeyValue, WorkerErr, WorkerResult,
};
use anydb_tenant::Error as TenantErr;
use anydb_usage::{UsageCollector, channel};
use anydb_valkey_engine::{
  Access, Meter, PipelineOutcome, ReplySink, Session,
  proto::{RespDecoder, RespFrame},
  resolve_active_gen,
};
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;
use ihash::{HashMap, HashMapExt};

use super::gate::{CommitTicket, ScopedBindingGate};

const MAX_VALKEY_SESSIONS: usize = 16;
const MAX_VALKEY_RESOURCE_CACHE: usize = 64;
const MAX_VALKEY_OUTPUT_BYTES: usize = 16 * 1024 * 1024;
const USAGE_RING_CAP: usize = 256;
const MAX_CMDS: usize = 4096;
const MAX_ARGS: usize = 4096;
const MAX_DEPTH: usize = 32;

const TAG_NULL: u8 = 0;
const TAG_BOOL_FALSE: u8 = 1;
const TAG_BOOL_TRUE: u8 = 2;
const TAG_INT: u8 = 3;
const TAG_DOUBLE: u8 = 4;
const TAG_SIMPLE: u8 = 5;
const TAG_BULK: u8 = 6;
const TAG_ERROR: u8 = 7;
const TAG_ARRAY: u8 = 8;
const TAG_MAP: u8 = 9;
const TAG_NULL_ARRAY: u8 = 10;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct SessionKey {
  tenant_id: u64,
  resource_id: u64,
  db: u64,
  read_only: bool,
  allow_script: bool,
  prefix: Box<str>,
}

/// Per-core `!Send` Valkey session pool and usage meter owned by a worker host.
pub(crate) struct ValkeyCoreState {
  meter: Meter<false>,
  _collector: UsageCollector,
  sessions: RefCell<HashMap<SessionKey, Session>>,
  resource_modes: RefCell<HashMap<u64, (u64, bool)>>,
}

impl ValkeyCoreState {
  /// Constructs a per-core Valkey session cache with bounded local metering.
  pub(crate) fn new() -> Self {
    let (sink, collector) = channel(USAGE_RING_CAP);
    Self {
      meter: Meter::new(sink),
      _collector: collector,
      sessions: RefCell::new(HashMap::new()),
      resource_modes: RefCell::new(HashMap::new()),
    }
  }

  /// Drops cached Valkey sessions and tenant resource modes on bundle or topology refresh.
  pub(crate) fn clear_sessions(&self) {
    self.sessions.borrow_mut().clear();
    self.resource_modes.borrow_mut().clear();
  }

  fn get_resource_mode(&self, tenant_id: u64) -> Option<(u64, bool)> {
    self.resource_modes.borrow().get(&tenant_id).copied()
  }

  fn put_resource_mode(&self, tenant_id: u64, mode: (u64, bool)) {
    let mut map = self.resource_modes.borrow_mut();
    if !map.contains_key(&tenant_id)
      && map.len() >= MAX_VALKEY_RESOURCE_CACHE
      && let Some(evict_tid) = map.keys().next().copied()
    {
      map.remove(&evict_tid);
    }
    map.insert(tenant_id, mode);
  }

  fn take_session(&self, key: &SessionKey) -> Option<Session> {
    self.sessions.borrow_mut().remove(key)
  }

  fn put_session(&self, key: SessionKey, session: Session) {
    let mut map = self.sessions.borrow_mut();
    if !map.contains_key(&key)
      && map.len() >= MAX_VALKEY_SESSIONS
      && let Some(evict_key) = map.keys().next().cloned()
    {
      map.remove(&evict_key);
    }
    map.insert(key, session);
  }
}

impl Default for ValkeyCoreState {
  fn default() -> Self {
    Self::new()
  }
}

fn frame_to_valkey(frame: RespFrame<'_>) -> WorkerResult<ValkeyValue> {
  Ok(match frame {
    RespFrame::Simple(raw) => ValkeyValue::Simple(raw.to_vec()),
    RespFrame::Error(raw) | RespFrame::BlobError(raw) => ValkeyValue::Error(raw.to_vec()),
    RespFrame::Integer(v) => ValkeyValue::Integer(v),
    RespFrame::Bulk(Some(raw)) | RespFrame::BigNumber(raw) | RespFrame::Verbatim(raw) => {
      ValkeyValue::Bulk(raw.to_vec())
    }
    RespFrame::Bulk(None) | RespFrame::Null => ValkeyValue::Null,
    RespFrame::Array(None) | RespFrame::Set(None) | RespFrame::Map(None) => ValkeyValue::NullArray,
    RespFrame::Array(Some(items)) | RespFrame::Push(items) => ValkeyValue::Array(
      items
        .into_iter()
        .map(frame_to_valkey)
        .collect::<WorkerResult<Vec<_>>>()?,
    ),
    RespFrame::Set(Some(items)) => ValkeyValue::Set(
      items
        .into_iter()
        .map(frame_to_valkey)
        .collect::<WorkerResult<Vec<_>>>()?,
    ),
    RespFrame::Map(Some(pairs)) | RespFrame::Attribute(pairs) => {
      let mut out = Vec::with_capacity(pairs.len());
      for (k, v) in pairs {
        out.push((frame_to_valkey(k)?, frame_to_valkey(v)?));
      }
      ValkeyValue::Map(out)
    }
    RespFrame::Bool(b) => ValkeyValue::Bool(b),
    RespFrame::Double(v) => ValkeyValue::Double(v),
  })
}

fn decode_replies(raw: &[u8], expected: usize) -> WorkerResult<Vec<ValkeyValue>> {
  let mut decoder = RespDecoder::new(raw);
  let mut out = Vec::with_capacity(expected);
  while let Some(frame) = decoder
    .next_frame()
    .map_err(|err| WorkerErr::Db(format!("decode valkey reply failed: {err}").into()))?
  {
    out.push(frame_to_valkey(frame)?);
  }
  if out.len() != expected {
    return Err(WorkerErr::Db(
      format!(
        "valkey reply count mismatch: expected {expected}, got {}",
        out.len()
      )
      .into(),
    ));
  }
  Ok(out)
}

async fn resolve_resource_mode<B: KvStore + Clone + 'static>(
  gate: &ScopedBindingGate<B>,
  spec: &ValkeyBindingSpec,
) -> WorkerResult<(u64, bool)> {
  let plane = gate.plane();
  let resource_id = match plane
    .resource_by_name(spec.tenant_id, "valkey", EngineId::VALKEY.get(), "default")
    .await
  {
    Ok(Some(rec)) => match ResourceId::new(rec.resource_id) {
      Some(rid) => rid.get(),
      None => return Ok((1, false)),
    },
    Ok(None) | Err(TenantErr::NotFound) => return Ok((1, false)),
    Err(err) => return Err(WorkerErr::Db(err.to_string().into())),
  };
  let is_replica = match plane.valkey_source(spec.tenant_id).await {
    Ok(Some(_)) => true,
    Ok(None) | Err(TenantErr::NotFound) => false,
    Err(err) => return Err(WorkerErr::Db(err.to_string().into())),
  };
  Ok((resource_id, is_replica))
}

async fn resolve_resource_mode_cached<B: KvStore + Clone + 'static>(
  gate: &ScopedBindingGate<B>,
  state: &ValkeyCoreState,
  spec: &ValkeyBindingSpec,
) -> WorkerResult<(u64, bool)> {
  let tid = spec.tenant_id.get();
  if let Some(cached) = state.get_resource_mode(tid) {
    return Ok(cached);
  }
  let mode = resolve_resource_mode(gate, spec).await?;
  state.put_resource_mode(tid, mode);
  Ok(mode)
}

async fn open_session<B: KvStore + Clone + 'static>(
  gate: &ScopedBindingGate<B>,
  state: &ValkeyCoreState,
  spec: &ValkeyBindingSpec,
) -> WorkerResult<(CommitTicket, SessionKey, Session)> {
  let (resource_id, is_replica) = resolve_resource_mode_cached(gate, state, spec).await?;
  let effective_read_only = spec.read_only || is_replica;
  let scope = BindingScope {
    binding: spec.binding.clone(),
    tenant_id: spec.tenant_id,
    resource_id,
    read_only: effective_read_only,
  };
  let ticket = gate.enter_scope(&scope, EngineId::VALKEY, false).await?;
  let key = SessionKey {
    tenant_id: spec.tenant_id.get(),
    resource_id,
    db: spec.db,
    read_only: effective_read_only,
    allow_script: spec.allow_script,
    prefix: spec.prefix.clone(),
  };
  let store = gate.plane().store();
  let org = OrgId::new(spec.tenant_id.get());
  let session = match state.take_session(&key) {
    Some(existing) => existing,
    None => {
      let active_gen = resolve_active_gen(store, org, resource_id, spec.db)
        .await
        .map_err(|err| WorkerErr::Db(err.to_string().into()))?;
      Session::new(
        org,
        DatabaseId::new(resource_id),
        UserId::new(1),
        active_gen,
        spec.db,
        Access {
          prefix: spec.prefix.as_bytes().to_vec(),
          read: true,
          write: !effective_read_only,
          script: spec.allow_script,
          replica: is_replica,
        },
      )
    }
  };
  Ok((ticket, key, session))
}

fn read_u32_at(buf: &[u8], pos: &mut usize) -> WorkerResult<u32> {
  let end = pos
    .checked_add(4)
    .ok_or_else(|| WorkerErr::Db(Box::from("valkey frame length overflow")))?;
  let slice = buf
    .get(*pos..end)
    .ok_or_else(|| WorkerErr::Db(Box::from("truncated valkey request frame")))?;
  *pos = end;
  let arr: [u8; 4] = slice
    .try_into()
    .map_err(|_| WorkerErr::Db(Box::from("invalid u32 in valkey frame")))?;
  Ok(u32::from_le_bytes(arr))
}

fn validate_req_frame(buf: &[u8]) -> WorkerResult<usize> {
  let mut pos = 0;
  let cmd_cnt = usize::try_from(read_u32_at(buf, &mut pos)?)
    .map_err(|_| WorkerErr::Db(Box::from("valkey command batch count out of range")))?;
  if cmd_cnt == 0 || cmd_cnt > MAX_CMDS {
    return Err(WorkerErr::Db(Box::from(
      "valkey command batch count out of range",
    )));
  }
  for _ in 0..cmd_cnt {
    let argc = usize::try_from(read_u32_at(buf, &mut pos)?)
      .map_err(|_| WorkerErr::Db(Box::from("valkey argument count out of range")))?;
    if argc == 0 || argc > MAX_ARGS {
      return Err(WorkerErr::Db(Box::from(
        "valkey argument count out of range",
      )));
    }
    for arg_idx in 0..argc {
      let arg_len = usize::try_from(read_u32_at(buf, &mut pos)?)
        .map_err(|_| WorkerErr::Db(Box::from("valkey arg length exceeds usize")))?;
      if arg_idx == 0 && arg_len == 0 {
        return Err(WorkerErr::Db(Box::from("empty valkey command name")));
      }
      let end = pos
        .checked_add(arg_len)
        .ok_or_else(|| WorkerErr::Db(Box::from("valkey frame length overflow")))?;
      if end > buf.len() {
        return Err(WorkerErr::Db(Box::from("truncated valkey arg bytes")));
      }
      pos = end;
    }
  }
  if pos != buf.len() {
    return Err(WorkerErr::Db(Box::from(
      "trailing bytes in valkey request frame",
    )));
  }
  Ok(cmd_cnt)
}

struct ReqArgIter<'a> {
  buf: &'a [u8],
  pos: usize,
  rem_args: usize,
}

impl<'a> Iterator for ReqArgIter<'a> {
  type Item = &'a [u8];

  #[inline]
  fn next(&mut self) -> Option<Self::Item> {
    if self.rem_args == 0 {
      return None;
    }
    self.rem_args -= 1;
    let len_end = self.pos.checked_add(4)?;
    let len_bytes: [u8; 4] = self.buf.get(self.pos..len_end)?.try_into().ok()?;
    let len = usize::try_from(u32::from_le_bytes(len_bytes)).ok()?;
    let data_end = len_end.checked_add(len)?;
    let slice = self.buf.get(len_end..data_end)?;
    self.pos = data_end;
    Some(slice)
  }

  #[inline]
  fn size_hint(&self) -> (usize, Option<usize>) {
    (self.rem_args, Some(self.rem_args))
  }
}

struct ReqCmdIter<'a> {
  buf: &'a [u8],
  pos: usize,
  rem_cmds: usize,
}

impl<'a> ReqCmdIter<'a> {
  fn new(buf: &'a [u8], cmd_cnt: usize) -> Self {
    Self {
      buf,
      pos: 4,
      rem_cmds: cmd_cnt,
    }
  }
}

impl<'a> Iterator for ReqCmdIter<'a> {
  type Item = ReqArgIter<'a>;

  #[inline]
  fn next(&mut self) -> Option<Self::Item> {
    if self.rem_cmds == 0 {
      return None;
    }
    self.rem_cmds -= 1;
    let argc_end = self.pos.checked_add(4)?;
    let argc_bytes: [u8; 4] = self.buf.get(self.pos..argc_end)?.try_into().ok()?;
    let argc = usize::try_from(u32::from_le_bytes(argc_bytes)).ok()?;
    let args_start = argc_end;
    let mut scan = args_start;
    for _ in 0..argc {
      let len_end = scan.checked_add(4)?;
      let len_bytes: [u8; 4] = self.buf.get(scan..len_end)?.try_into().ok()?;
      let len = usize::try_from(u32::from_le_bytes(len_bytes)).ok()?;
      scan = len_end.checked_add(len)?;
    }
    if scan > self.buf.len() {
      return None;
    }
    self.pos = scan;
    Some(ReqArgIter {
      buf: self.buf,
      pos: args_start,
      rem_args: argc,
    })
  }

  #[inline]
  fn size_hint(&self) -> (usize, Option<usize>) {
    (self.rem_cmds, Some(self.rem_cmds))
  }
}

fn ensure_out_cap(out: &[u8], add: usize) -> WorkerResult<()> {
  match out.len().checked_add(add) {
    Some(total) if total <= MAX_VALKEY_OUTPUT_BYTES => Ok(()),
    _ => Err(WorkerErr::BodyTooLarge {
      limit: MAX_VALKEY_OUTPUT_BYTES,
    }),
  }
}

fn write_tagged_bytes(out: &mut Vec<u8>, tag: u8, bytes: &[u8]) -> WorkerResult<()> {
  let len = u32::try_from(bytes.len())
    .map_err(|_| WorkerErr::Db(Box::from("valkey reply length exceeds u32")))?;
  ensure_out_cap(out, 5_usize.saturating_add(bytes.len()))?;
  out.push(tag);
  out.extend_from_slice(&len.to_le_bytes());
  out.extend_from_slice(bytes);
  Ok(())
}

fn encode_resp_frame_raw(
  out: &mut Vec<u8>,
  frame: &RespFrame<'_>,
  depth: usize,
) -> WorkerResult<()> {
  if depth > MAX_DEPTH {
    return Err(WorkerErr::Db(Box::from(
      "valkey reply exceeds max nesting depth",
    )));
  }
  match frame {
    RespFrame::Simple(raw) => write_tagged_bytes(out, TAG_SIMPLE, raw)?,
    RespFrame::Error(raw) | RespFrame::BlobError(raw) => {
      write_tagged_bytes(out, TAG_ERROR, raw)?;
    }
    RespFrame::Integer(v) => {
      ensure_out_cap(out, 9)?;
      out.push(TAG_INT);
      out.extend_from_slice(&v.to_le_bytes());
    }
    RespFrame::Bulk(Some(raw)) | RespFrame::BigNumber(raw) | RespFrame::Verbatim(raw) => {
      write_tagged_bytes(out, TAG_BULK, raw)?;
    }
    RespFrame::Bulk(None) | RespFrame::Null => {
      ensure_out_cap(out, 1)?;
      out.push(TAG_NULL);
    }
    RespFrame::Array(None) | RespFrame::Set(None) | RespFrame::Map(None) => {
      ensure_out_cap(out, 1)?;
      out.push(TAG_NULL_ARRAY);
    }
    RespFrame::Array(Some(items)) | RespFrame::Push(items) | RespFrame::Set(Some(items)) => {
      let count = u32::try_from(items.len())
        .map_err(|_| WorkerErr::Db(Box::from("valkey array exceeds u32")))?;
      ensure_out_cap(out, 5)?;
      out.push(TAG_ARRAY);
      out.extend_from_slice(&count.to_le_bytes());
      for item in items {
        encode_resp_frame_raw(out, item, depth + 1)?;
      }
    }
    RespFrame::Map(Some(pairs)) | RespFrame::Attribute(pairs) => {
      let count = u32::try_from(pairs.len())
        .map_err(|_| WorkerErr::Db(Box::from("valkey map exceeds u32")))?;
      ensure_out_cap(out, 5)?;
      out.push(TAG_MAP);
      out.extend_from_slice(&count.to_le_bytes());
      for (k, v) in pairs {
        encode_resp_frame_raw(out, k, depth + 1)?;
        encode_resp_frame_raw(out, v, depth + 1)?;
      }
    }
    RespFrame::Bool(false) => {
      ensure_out_cap(out, 1)?;
      out.push(TAG_BOOL_FALSE);
    }
    RespFrame::Bool(true) => {
      ensure_out_cap(out, 1)?;
      out.push(TAG_BOOL_TRUE);
    }
    RespFrame::Double(v) => {
      ensure_out_cap(out, 9)?;
      out.push(TAG_DOUBLE);
      out.extend_from_slice(&v.to_bits().to_le_bytes());
    }
  }
  Ok(())
}

fn encode_resp_replies_raw(raw: &[u8], expected: usize, out: &mut Vec<u8>) -> WorkerResult<()> {
  out.clear();
  let count = u32::try_from(expected)
    .map_err(|_| WorkerErr::Db(Box::from("valkey reply count exceeds u32")))?;
  if let Err(err) = ensure_out_cap(out, 4) {
    out.clear();
    return Err(err);
  }
  out.extend_from_slice(&count.to_le_bytes());
  let mut decoder = RespDecoder::new(raw);
  let mut reply_cnt = 0_usize;
  while let Some(frame) = decoder.next_frame().map_err(|err| {
    out.clear();
    WorkerErr::Db(format!("decode valkey reply failed: {err}").into())
  })? {
    reply_cnt += 1;
    if let Err(err) = encode_resp_frame_raw(out, &frame, 0) {
      out.clear();
      return Err(err);
    }
  }
  if reply_cnt != expected {
    out.clear();
    return Err(WorkerErr::Db(
      format!("valkey reply count mismatch: expected {expected}, got {reply_cnt}").into(),
    ));
  }
  Ok(())
}

/// Executes a pre-validated Valkey `cmd_li` directly against the core's KV store.
pub(crate) async fn exec_valkey_pipeline<B: KvStore + Clone + 'static>(
  gate: &ScopedBindingGate<B>,
  state: &ValkeyCoreState,
  spec: &ValkeyBindingSpec,
  cmd_li: &[ValkeyCmd],
) -> WorkerResult<Vec<ValkeyValue>> {
  let (ticket, key, mut session) = open_session(gate, state, spec).await?;
  let store = gate.plane().store();
  let argv_refs: Vec<&[Vec<u8>]> = cmd_li.iter().map(|cmd| cmd.arg_li.as_slice()).collect();
  let mut buf = LocalBufMut::with_cap(256);
  let mut sink = ReplySink {
    out: &mut buf,
    max_output: MAX_VALKEY_OUTPUT_BYTES,
  };
  let abort_src = AbortSource::new();
  let abort = abort_src.token();
  let outcome = session
    .exec_argv_batch(store, &state.meter, &argv_refs, &mut sink, &abort)
    .await
    .map_err(|err| WorkerErr::Db(format!("valkey exec error: {err}").into()))?;
  let consumed = match outcome {
    PipelineOutcome::Consumed(n) => n,
    PipelineOutcome::Oversize => {
      return Err(WorkerErr::BodyTooLarge {
        limit: MAX_VALKEY_OUTPUT_BYTES,
      });
    }
  };
  let replies = decode_replies(sink.out.as_slice(), consumed)?;
  state.put_session(key, session);
  ticket.meter(gate, cmd_li.len() as u64, sink.out.len() as u64);
  Ok(replies)
}

/// Executes a binary-framed Valkey batch zero-copy and streams `TAG_*` replies directly into `out`.
pub(crate) async fn exec_valkey_raw_into<B: KvStore + Clone + 'static>(
  gate: &ScopedBindingGate<B>,
  state: &ValkeyCoreState,
  spec: &ValkeyBindingSpec,
  req_frame: &[u8],
  out: &mut Vec<u8>,
) -> WorkerResult<()> {
  let cmd_cnt = validate_req_frame(req_frame)?;
  let (ticket, key, mut session) = open_session(gate, state, spec).await?;
  let store = gate.plane().store();
  let mut buf = LocalBufMut::with_cap(256);
  let mut sink = ReplySink {
    out: &mut buf,
    max_output: MAX_VALKEY_OUTPUT_BYTES,
  };
  let abort_src = AbortSource::new();
  let abort = abort_src.token();
  let outcome = session
    .exec_borrowed_argv_batch(
      store,
      &state.meter,
      ReqCmdIter::new(req_frame, cmd_cnt),
      &mut sink,
      &abort,
    )
    .await
    .map_err(|err| WorkerErr::Db(format!("valkey exec error: {err}").into()))?;
  let consumed = match outcome {
    PipelineOutcome::Consumed(n) => n,
    PipelineOutcome::Oversize => {
      return Err(WorkerErr::BodyTooLarge {
        limit: MAX_VALKEY_OUTPUT_BYTES,
      });
    }
  };
  encode_resp_replies_raw(sink.out.as_slice(), consumed, out)?;
  state.put_session(key, session);
  ticket.meter(gate, consumed as u64, sink.out.len() as u64);
  Ok(())
}
