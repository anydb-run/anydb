//! Database resource, retirement task and connection-quota codecs.

use anydb_base::{DatabaseId, EngineKind, LeaseOwnerId, NodeId, OrgId, RoleId, Tso};
use anydb_catalog::wire::{Reader, Writer};

use super::{
  FORMAT, expect_end, read_array, read_opt_u64, read_raw, read_text, read_u8, read_u32, read_u64,
  validate_name, write_opt_u64, write_raw, write_text,
};
use crate::{
  error::{Error, Result},
  key::ConnLeaseScope,
  model::{ConnLeaseSlice, DbResource, DbRetirePhase, DbRetireTask},
};

/// Encodes one database resource locator record.
pub(crate) fn encode_db_resource(resource: &DbResource) -> Result<Vec<u8>> {
  validate_name(resource.name.as_str())?;
  if resource.org_id.get() == 0 || resource.db_id.get() == 0 || resource.generation == 0 {
    return Err(Error::CorruptValue);
  }
  let mut w = Writer::with_capacity(1 + 8 * 4 + 1 + resource.name.len());
  w.u8(FORMAT);
  w.u64(resource.org_id.get());
  w.u64(resource.db_id.get());
  w.u64(resource.namespace);
  w.u8(resource.engine as u8);
  write_text(&mut w, resource.name.as_str())?;
  w.u64(resource.generation);
  write_opt_u64(&mut w, resource.retired_at.map(Tso::get));
  Ok(w.buf)
}

/// Decodes one database resource locator record.
pub(crate) fn decode_db_resource(raw: &[u8]) -> Result<DbResource> {
  let mut r = Reader::new(raw);
  if read_u8(&mut r)? != FORMAT {
    return Err(Error::CorruptValue);
  }
  let org_id = OrgId::new(read_u64(&mut r)?);
  let db_id = DatabaseId::new(read_u64(&mut r)?);
  let namespace = read_u64(&mut r)?;
  let engine = EngineKind::from_tag(read_u8(&mut r)?).ok_or(Error::CorruptValue)?;
  let name = read_text(&mut r)?;
  validate_name(name.as_str())?;
  let generation = read_u64(&mut r)?;
  let retired_at = read_opt_u64(&mut r)?.map(Tso::new);
  if org_id.get() == 0 || db_id.get() == 0 || generation == 0 {
    return Err(Error::CorruptValue);
  }
  expect_end(&r)?;
  Ok(DbResource {
    org_id,
    db_id,
    namespace,
    engine,
    name,
    generation,
    retired_at,
  })
}

/// Encodes one durable database retirement task.
pub(crate) fn encode_db_retire(task: &DbRetireTask) -> Result<Vec<u8>> {
  if task.org_id.get() == 0 || task.db_id.get() == 0 || task.generation == 0 {
    return Err(Error::CorruptValue);
  }
  let mut w = Writer::with_capacity(1 + 8 * 3 + 1 + 1 + task.cursor.len());
  w.u8(FORMAT);
  w.u64(task.org_id.get());
  w.u8(task.engine as u8);
  w.u64(task.db_id.get());
  w.u64(task.generation);
  w.u8(task.phase.as_u8());
  write_raw(&mut w, task.cursor.as_slice())?;
  Ok(w.buf)
}

/// Decodes one durable database retirement task.
pub(crate) fn decode_db_retire(raw: &[u8]) -> Result<DbRetireTask> {
  let mut r = Reader::new(raw);
  if read_u8(&mut r)? != FORMAT {
    return Err(Error::CorruptValue);
  }
  let org_id = OrgId::new(read_u64(&mut r)?);
  let engine = EngineKind::from_tag(read_u8(&mut r)?).ok_or(Error::CorruptValue)?;
  let db_id = DatabaseId::new(read_u64(&mut r)?);
  let generation = read_u64(&mut r)?;
  let phase = DbRetirePhase::from_u8(read_u8(&mut r)?).ok_or(Error::CorruptValue)?;
  let cursor = read_raw(&mut r)?.to_vec();
  if org_id.get() == 0 || db_id.get() == 0 || generation == 0 {
    return Err(Error::CorruptValue);
  }
  expect_end(&r)?;
  Ok(DbRetireTask {
    org_id,
    engine,
    db_id,
    generation,
    phase,
    cursor,
  })
}

/// Encodes one durable connection quota slice.
pub(crate) fn encode_conn_lease(slice: &ConnLeaseSlice) -> Result<Vec<u8>> {
  let mut w = Writer::with_capacity(64);
  w.u8(FORMAT);
  write_scope(&mut w, slice.scope);
  w.u64(slice.node_id.get());
  w.buf.extend_from_slice(slice.owner_id.as_bytes());
  w.u32(slice.granted);
  w.u64(slice.expires_at_ms);
  Ok(w.buf)
}

/// Decodes one durable connection quota slice.
pub(crate) fn decode_conn_lease(raw: &[u8]) -> Result<ConnLeaseSlice> {
  let mut r = Reader::new(raw);
  if read_u8(&mut r)? != FORMAT {
    return Err(Error::CorruptValue);
  }
  let scope = read_scope(&mut r)?;
  let node_id = NodeId::new(read_u64(&mut r)?).ok_or(Error::CorruptValue)?;
  let owner_raw = read_array::<16>(&mut r)?;
  let owner_id = LeaseOwnerId::new(owner_raw);
  let granted = read_u32(&mut r)?;
  let expires_at_ms = read_u64(&mut r)?;
  expect_end(&r)?;
  Ok(ConnLeaseSlice {
    scope,
    node_id,
    owner_id,
    granted,
    expires_at_ms,
  })
}

/// Appends one connection quota scope.
fn write_scope(w: &mut Writer, scope: ConnLeaseScope) {
  match scope {
    ConnLeaseScope::Org { .. } => w.u8(b't'),
    ConnLeaseScope::Engine { .. } => w.u8(b'e'),
    ConnLeaseScope::Database { .. } => w.u8(b'd'),
    ConnLeaseScope::Role { .. } => w.u8(b'r'),
  }
  w.u64(scope.org_id().get());
  match scope {
    ConnLeaseScope::Org { .. } => {}
    ConnLeaseScope::Engine { engine, .. } => w.u8(engine as u8),
    ConnLeaseScope::Database { engine, db_id, .. } => {
      w.u8(engine as u8);
      w.u64(db_id.get());
    }
    ConnLeaseScope::Role {
      engine, role_id, ..
    } => {
      w.u8(engine as u8);
      w.u64(role_id.get());
    }
  }
}

/// Reads one connection quota scope.
fn read_scope(r: &mut Reader<'_>) -> Result<ConnLeaseScope> {
  let tag = read_u8(r)?;
  let org_id = OrgId::new(read_u64(r)?);
  match tag {
    b't' => Ok(ConnLeaseScope::Org { org_id }),
    b'e' => Ok(ConnLeaseScope::Engine {
      org_id,
      engine: EngineKind::from_tag(read_u8(r)?).ok_or(Error::CorruptValue)?,
    }),
    b'd' => {
      let engine = EngineKind::from_tag(read_u8(r)?).ok_or(Error::CorruptValue)?;
      let db_id = DatabaseId::new(read_u64(r)?);
      Ok(ConnLeaseScope::Database {
        org_id,
        engine,
        db_id,
      })
    }
    b'r' => {
      let engine = EngineKind::from_tag(read_u8(r)?).ok_or(Error::CorruptValue)?;
      let role_id = RoleId::new(read_u64(r)?);
      Ok(ConnLeaseScope::Role {
        org_id,
        engine,
        role_id,
      })
    }
    _ => Err(Error::CorruptValue),
  }
}
