//! Org metadata, allocation and destroy task codecs.

use core::mem::size_of;

use anydb_base::{EngineKind, OrgId, Tso};
use anydb_catalog::wire::{Reader, Writer, decode_timeout_ceiling, encode_timeout_ceiling};

use super::{
  FORMAT, ORG_FORMAT, expect_end, read_bool, read_text, read_u8, read_u32, read_u64, validate_name,
  write_text,
};
use crate::{
  error::{Error, Result},
  model::{
    EnabledEngineSet, EngineAllocation, OrgDestroyPhase, OrgDestroyStep, OrgDestroyTask, OrgMeta,
    OrgMetaRow,
  },
};

/// Encodes one org row.
pub(crate) fn encode_org(meta: &OrgMeta) -> Result<Vec<u8>> {
  validate_name(meta.name.as_str())?;
  let mut w = Writer::with_capacity(96);
  w.u8(ORG_FORMAT);
  write_meta(&mut w, meta)?;
  Ok(w.buf)
}

/// Decodes one org row.
pub(crate) fn decode_org(raw: &[u8]) -> Result<OrgMeta> {
  let mut r = Reader::new(raw);
  if read_u8(&mut r)? != ORG_FORMAT {
    return Err(Error::CorruptValue);
  }
  let meta = read_meta(&mut r)?;
  expect_end(&r)?;
  Ok(meta)
}

/// Encodes one org metadata row including its commit watermark.
pub(crate) fn encode_org_row(row: &OrgMetaRow) -> Result<Vec<u8>> {
  let mut raw = row.meta.encode()?;
  raw.extend_from_slice(&row.commit_ts.get().to_be_bytes());
  Ok(raw)
}

/// Decodes one org metadata row including its commit watermark.
pub(crate) fn decode_org_row(raw: &[u8]) -> Result<OrgMetaRow> {
  let split = raw
    .len()
    .checked_sub(size_of::<u64>())
    .ok_or(Error::CorruptValue)?;
  let (head, tail) = raw.split_at(split);
  let meta = OrgMeta::decode(head)?;
  let commit_raw: [u8; 8] = tail.try_into().map_err(|_| Error::CorruptValue)?;
  Ok(OrgMetaRow {
    meta,
    commit_ts: Tso::new(u64::from_be_bytes(commit_raw)),
  })
}

/// Encodes one engine allocation row.
pub(crate) fn encode_allocation(allocation: &EngineAllocation) -> Result<Vec<u8>> {
  let mut w = Writer::with_capacity(18);
  w.u8(FORMAT);
  w.u64(allocation.org_id.get());
  w.u8(allocation.engine as u8);
  w.u32(allocation.keyspace_id);
  w.u32(allocation.max_conn);
  Ok(w.buf)
}

/// Decodes one engine allocation row.
pub(crate) fn decode_allocation(raw: &[u8]) -> Result<EngineAllocation> {
  let mut r = Reader::new(raw);
  if read_u8(&mut r)? != FORMAT {
    return Err(Error::CorruptValue);
  }
  let org_id = OrgId::new(read_u64(&mut r)?);
  let engine = EngineKind::from_tag(read_u8(&mut r)?).ok_or(Error::CorruptValue)?;
  let keyspace_id = read_u32(&mut r)?;
  let max_conn = read_u32(&mut r)?;
  expect_end(&r)?;
  Ok(EngineAllocation {
    org_id,
    engine,
    keyspace_id,
    max_conn,
  })
}

/// Encodes one durable org-destroy task.
pub(crate) fn encode_destroy(task: &OrgDestroyTask) -> Result<Vec<u8>> {
  validate_name(task.name.as_str())?;
  if task.org_id.get() == 0 {
    return Err(Error::CorruptValue);
  }
  let mut w =
    Writer::with_capacity(1 + 8 + 1 + task.name.len() + 1 + 1 + 4 + task.step_li.len() * 9);
  w.u8(FORMAT);
  w.u64(task.org_id.get());
  write_text(&mut w, task.name.as_str())?;
  w.u8(task.phase.as_u8());
  w.u8(u8::from(task.dbs_cleared));
  w.u32(u32::try_from(task.step_li.len()).map_err(|_| Error::CorruptValue)?);
  for step in &task.step_li {
    w.u8(step.engine as u8);
    w.u64(step.reclaim_token);
  }
  Ok(w.buf)
}

/// Decodes one durable org-destroy task.
pub(crate) fn decode_destroy(raw: &[u8]) -> Result<OrgDestroyTask> {
  let mut r = Reader::new(raw);
  if read_u8(&mut r)? != FORMAT {
    return Err(Error::CorruptValue);
  }
  let org_id = OrgId::new(read_u64(&mut r)?);
  if org_id.get() == 0 {
    return Err(Error::CorruptValue);
  }
  let name = read_text(&mut r)?;
  validate_name(name.as_str())?;
  let phase = OrgDestroyPhase::from_u8(read_u8(&mut r)?).ok_or(Error::CorruptValue)?;
  let dbs_cleared = match read_u8(&mut r)? {
    0 => false,
    1 => true,
    _ => return Err(Error::CorruptValue),
  };
  let step_cnt = read_u32(&mut r)? as usize;
  if step_cnt > EngineKind::ALL.len() {
    return Err(Error::CorruptValue);
  }
  let mut step_li = Vec::with_capacity(step_cnt);
  for _ in 0..step_cnt {
    let engine = EngineKind::from_tag(read_u8(&mut r)?).ok_or(Error::CorruptValue)?;
    let reclaim_token = read_u64(&mut r)?;
    step_li.push(OrgDestroyStep {
      engine,
      reclaim_token,
    });
  }
  expect_end(&r)?;
  Ok(OrgDestroyTask {
    org_id,
    name,
    phase,
    dbs_cleared,
    step_li,
  })
}

/// Appends one org metadata payload without a format byte.
fn write_meta(w: &mut Writer, meta: &OrgMeta) -> Result<()> {
  w.u64(meta.org_id.get());
  write_text(w, meta.name.as_str())?;
  encode_timeout_ceiling(w, meta.timeout_ceiling);
  w.u32(meta.max_conn);
  w.u8(u8::from(meta.require_tls));
  w.u8(u8::from(meta.suspended));
  w.u8(meta.enabled_engine_set.raw());
  Ok(())
}

/// Reads one org metadata payload without a format byte.
fn read_meta(r: &mut Reader<'_>) -> Result<OrgMeta> {
  let org_id = OrgId::new(read_u64(r)?);
  let name = read_text(r)?;
  validate_name(name.as_str())?;
  let timeout_ceiling = decode_timeout_ceiling(r).map_err(|_| Error::CorruptValue)?;
  let max_conn = read_u32(r)?;
  let require_tls = read_bool(r)?;
  let suspended = read_bool(r)?;
  let enabled_engine_set =
    EnabledEngineSet::try_from_raw(read_u8(r)?).ok_or(Error::CorruptValue)?;
  Ok(OrgMeta {
    org_id,
    name,
    timeout_ceiling,
    max_conn,
    require_tls,
    suspended,
    enabled_engine_set,
  })
}
