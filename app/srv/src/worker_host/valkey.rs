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

use super::gate::ScopedBindingGate;

const MAX_VALKEY_SESSIONS: usize = 16;
const MAX_VALKEY_OUTPUT_BYTES: usize = 16 * 1024 * 1024;
const USAGE_RING_CAP: usize = 256;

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
}

impl ValkeyCoreState {
  /// Constructs a per-core Valkey session cache with bounded local metering.
  pub(crate) fn new() -> Self {
    let (sink, collector) = channel(USAGE_RING_CAP);
    Self {
      meter: Meter::new(sink),
      _collector: collector,
      sessions: RefCell::new(HashMap::new()),
    }
  }

  /// Drops cached Valkey sessions when the active worker bundle changes.
  pub(crate) fn clear_sessions(&self) {
    self.sessions.borrow_mut().clear();
  }

  fn take_session(&self, key: &SessionKey) -> Option<Session> {
    self.sessions.borrow_mut().remove(key)
  }

  fn put_session(&self, key: SessionKey, session: Session) {
    let mut map = self.sessions.borrow_mut();
    if map.len() >= MAX_VALKEY_SESSIONS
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

/// Executes a pre-validated Valkey `cmd_li` directly against the core's KV store.
pub(crate) async fn exec_valkey_pipeline<B: KvStore + Clone + 'static>(
  gate: &ScopedBindingGate<B>,
  state: &ValkeyCoreState,
  spec: &ValkeyBindingSpec,
  cmd_li: &[ValkeyCmd],
) -> WorkerResult<Vec<ValkeyValue>> {
  let (resource_id, is_replica) = resolve_resource_mode(gate, spec).await?;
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
  let mut session = match state.take_session(&key) {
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
