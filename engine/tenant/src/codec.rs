//! Self-describing value codecs for tenant, allocation, role and ACL rows.
//!
//! Every value starts with a format byte and is length-delimited, so a
//! malformed value is rejected before any large allocation. Credentials are
//! encoded as a [`CredentialKind`] tag plus length-prefixed verifier bytes; no
//! plaintext password form exists in the record model.

use core::str;

use anydb_base::{
  AuthCredential, CredentialKind, EngineKind, RoleId, RoleScope, TenantId, TimeoutCeiling,
};
use hipstr::LocalHipStr;

use crate::{
  error::{Error, Result},
  model::{
    AclRecord, ConnLeaseSlice, EnabledEngineSet, EngineAllocation, PlatformRoleBinding, TenantMeta,
    TenantRole,
  },
};

/// Only value layout written by this crate.
const FORMAT_V1: u8 = 1;

/// Append-only writer with exact preallocation.
struct Writer {
  buf: Vec<u8>,
}

impl Writer {
  fn with_capacity(cap: usize) -> Self {
    Self {
      buf: Vec::with_capacity(cap),
    }
  }

  fn u8(&mut self, value: u8) {
    self.buf.push(value);
  }

  fn u32(&mut self, value: u32) {
    self.buf.extend_from_slice(&value.to_be_bytes());
  }

  fn i32(&mut self, value: i32) {
    self.buf.extend_from_slice(&value.to_be_bytes());
  }

  fn u64(&mut self, value: u64) {
    self.buf.extend_from_slice(&value.to_be_bytes());
  }

  fn raw(&mut self, raw: &[u8]) -> Result<()> {
    self.u32(u32::try_from(raw.len()).map_err(|_| Error::CorruptValue)?);
    self.buf.extend_from_slice(raw);
    Ok(())
  }

  fn text(&mut self, text: &str) -> Result<()> {
    self.raw(text.as_bytes())
  }
}

/// Bounds-checked reader.
struct Reader<'a> {
  data: &'a [u8],
  pos: usize,
}

impl<'a> Reader<'a> {
  fn new(data: &'a [u8]) -> Self {
    Self { data, pos: 0 }
  }

  fn take(&mut self, len: usize) -> Result<&'a [u8]> {
    let end = self.pos.checked_add(len).ok_or(Error::CorruptValue)?;
    let raw = self.data.get(self.pos..end).ok_or(Error::CorruptValue)?;
    self.pos = end;
    Ok(raw)
  }

  fn u8(&mut self) -> Result<u8> {
    self.take(1)?.first().copied().ok_or(Error::CorruptValue)
  }

  fn u32(&mut self) -> Result<u32> {
    let raw = self.take(4)?;
    let buf: [u8; 4] = raw.try_into().map_err(|_| Error::CorruptValue)?;
    Ok(u32::from_be_bytes(buf))
  }

  fn i32(&mut self) -> Result<i32> {
    Ok(self.u32()? as i32)
  }

  fn u64(&mut self) -> Result<u64> {
    let raw = self.take(8)?;
    let buf: [u8; 8] = raw.try_into().map_err(|_| Error::CorruptValue)?;
    Ok(u64::from_be_bytes(buf))
  }

  fn raw(&mut self) -> Result<&'a [u8]> {
    let len = usize::try_from(self.u32()?).map_err(|_| Error::CorruptValue)?;
    self.take(len)
  }

  fn text(&mut self) -> Result<LocalHipStr<'static>> {
    let raw = self.raw()?;
    let text = str::from_utf8(raw).map_err(|_| Error::CorruptValue)?;
    Ok(LocalHipStr::from(text))
  }

  fn expect_end(&self) -> Result<()> {
    if self.pos == self.data.len() {
      Ok(())
    } else {
      Err(Error::CorruptValue)
    }
  }
}

/// Exact byte length of one encoded tenant row.
fn tenant_len(meta: &TenantMeta) -> usize {
  1 + 8 + 4 + meta.name.len() + 48 + 4 + 1 + 1
}

/// Encodes one tenant row.
pub(crate) fn encode_tenant(meta: &TenantMeta) -> Result<Vec<u8>> {
  let mut w = Writer::with_capacity(tenant_len(meta));
  w.u8(FORMAT_V1);
  w.u64(meta.tenant_id.get());
  w.text(meta.name.as_str())?;
  encode_ceiling(&mut w, meta.timeout_ceiling);
  w.u32(meta.max_conn);
  w.u8(u8::from(meta.require_tls));
  w.u8(meta.enabled_engine_set.raw());
  Ok(w.buf)
}

/// Decodes one tenant row.
pub(crate) fn decode_tenant(raw: &[u8]) -> Result<TenantMeta> {
  let mut r = Reader::new(raw);
  if r.u8()? != FORMAT_V1 {
    return Err(Error::CorruptValue);
  }
  let tenant_id = TenantId::new(r.u64()?);
  let name = r.text()?;
  let timeout_ceiling = decode_ceiling(&mut r)?;
  let max_conn = r.u32()?;
  let require_tls = read_bool(&mut r)?;
  let enabled_engine_set = EnabledEngineSet::try_from_raw(r.u8()?).ok_or(Error::CorruptValue)?;
  r.expect_end()?;
  Ok(TenantMeta {
    tenant_id,
    name,
    timeout_ceiling,
    max_conn,
    require_tls,
    enabled_engine_set,
  })
}

/// Encodes one engine allocation row.
pub(crate) fn encode_allocation(allocation: &EngineAllocation) -> Result<Vec<u8>> {
  let mut w = Writer::with_capacity(18);
  w.u8(FORMAT_V1);
  w.u64(allocation.tenant_id.get());
  w.u8(allocation.engine as u8);
  w.u32(allocation.keyspace_id);
  w.u32(allocation.max_conn);
  Ok(w.buf)
}

/// Decodes one engine allocation row.
pub(crate) fn decode_allocation(raw: &[u8]) -> Result<EngineAllocation> {
  let mut r = Reader::new(raw);
  if r.u8()? != FORMAT_V1 {
    return Err(Error::CorruptValue);
  }
  let tenant_id = TenantId::new(r.u64()?);
  let engine = EngineKind::from_tag(r.u8()?).ok_or(Error::CorruptValue)?;
  let keyspace_id = r.u32()?;
  let max_conn = r.u32()?;
  r.expect_end()?;
  Ok(EngineAllocation {
    tenant_id,
    engine,
    keyspace_id,
    max_conn,
  })
}

/// Encodes one platform role binding row.
pub(crate) fn encode_binding(binding: &PlatformRoleBinding) -> Result<Vec<u8>> {
  let mut w = Writer::with_capacity(1 + 8 + 1 + 8 + 1 + 1);
  w.u8(FORMAT_V1);
  w.u64(binding.tenant_id.get());
  w.u8(binding.engine as u8);
  w.u64(binding.role_id.get());
  w.u8(binding.scope.to_u8());
  w.u8(u8::from(binding.enabled));
  Ok(w.buf)
}

/// Decodes one platform role binding row.
pub(crate) fn decode_binding(raw: &[u8]) -> Result<PlatformRoleBinding> {
  let mut r = Reader::new(raw);
  if r.u8()? != FORMAT_V1 {
    return Err(Error::CorruptValue);
  }
  let tenant_id = TenantId::new(r.u64()?);
  let engine = EngineKind::from_tag(r.u8()?).ok_or(Error::CorruptValue)?;
  let role_id = RoleId::new(r.u64()?);
  let scope = RoleScope::from_u8(r.u8()?).ok_or(Error::CorruptValue)?;
  let enabled = read_bool(&mut r)?;
  r.expect_end()?;
  Ok(PlatformRoleBinding {
    tenant_id,
    engine,
    role_id,
    scope,
    enabled,
  })
}

/// Encodes one durable connection quota slice.
pub(crate) fn encode_conn_lease(slice: &ConnLeaseSlice) -> Result<Vec<u8>> {
  let mut w = Writer::with_capacity(1 + 8 + 1 + 4 + 4 + 8);
  w.u8(FORMAT_V1);
  w.u64(slice.tenant_id.get());
  w.u8(slice.engine as u8);
  w.u32(slice.node_id);
  w.u32(slice.granted);
  w.u64(slice.expires_at_ms);
  Ok(w.buf)
}

/// Decodes one durable connection quota slice.
pub(crate) fn decode_conn_lease(raw: &[u8]) -> Result<ConnLeaseSlice> {
  let mut r = Reader::new(raw);
  if r.u8()? != FORMAT_V1 {
    return Err(Error::CorruptValue);
  }
  let tenant_id = TenantId::new(r.u64()?);
  let engine = EngineKind::from_tag(r.u8()?).ok_or(Error::CorruptValue)?;
  let node_id = r.u32()?;
  let granted = r.u32()?;
  let expires_at_ms = r.u64()?;
  r.expect_end()?;
  Ok(ConnLeaseSlice {
    tenant_id,
    engine,
    node_id,
    granted,
    expires_at_ms,
  })
}

/// Exact byte length of one encoded role row.
fn role_len(role: &TenantRole) -> usize {
  1 + 8 + 8 + 1 + 4 + role.name.len() + 1 + 1 + 1 + 1 + 4 + 48 + 1 + 4 + role.credential.byte_len()
}

/// Encodes one tenant role row, including its protocol verifier.
pub(crate) fn encode_role(role: &TenantRole) -> Result<Vec<u8>> {
  let mut w = Writer::with_capacity(role_len(role));
  w.u8(FORMAT_V1);
  w.u64(role.tenant_id.get());
  w.u64(role.role_id.get());
  w.u8(role.engine as u8);
  w.text(role.name.as_str())?;
  w.u8(role.scope.to_u8());
  w.u8(u8::from(role.can_login));
  w.u8(u8::from(role.bypass_rls));
  w.u8(u8::from(role.can_replicate));
  w.i32(role.conn_limit);
  encode_ceiling(&mut w, role.timeout_ceiling);
  encode_credential(&mut w, &role.credential)?;
  Ok(w.buf)
}

/// Decodes one tenant role row.
pub(crate) fn decode_role(raw: &[u8]) -> Result<TenantRole> {
  let mut r = Reader::new(raw);
  if r.u8()? != FORMAT_V1 {
    return Err(Error::CorruptValue);
  }
  let tenant_id = TenantId::new(r.u64()?);
  let role_id = RoleId::new(r.u64()?);
  let engine = EngineKind::from_tag(r.u8()?).ok_or(Error::CorruptValue)?;
  let name = r.text()?;
  let scope = RoleScope::from_u8(r.u8()?).ok_or(Error::CorruptValue)?;
  let can_login = read_bool(&mut r)?;
  let bypass_rls = read_bool(&mut r)?;
  let can_replicate = read_bool(&mut r)?;
  let conn_limit = r.i32()?;
  let timeout_ceiling = decode_ceiling(&mut r)?;
  let credential = decode_credential(&mut r)?;
  r.expect_end()?;
  Ok(TenantRole {
    tenant_id,
    role_id,
    engine,
    name,
    credential,
    scope,
    can_login,
    bypass_rls,
    can_replicate,
    conn_limit,
    timeout_ceiling,
  })
}

/// Exact byte length of one encoded ACL row.
fn acl_len(record: &AclRecord) -> usize {
  1 + 8 + 8 + 1 + 4 + record.pattern.len() + 8 + 1 + 4 + record.credential.byte_len()
}

/// Encodes one ACL row, including its protocol verifier.
pub(crate) fn encode_acl(record: &AclRecord) -> Result<Vec<u8>> {
  let mut w = Writer::with_capacity(acl_len(record));
  w.u8(FORMAT_V1);
  w.u64(record.tenant_id.get());
  w.u64(record.role_id.get());
  w.u8(record.engine as u8);
  w.text(record.pattern.as_str())?;
  w.u64(record.flag);
  encode_credential(&mut w, &record.credential)?;
  Ok(w.buf)
}

/// Decodes one ACL row.
pub(crate) fn decode_acl(raw: &[u8]) -> Result<AclRecord> {
  let mut r = Reader::new(raw);
  if r.u8()? != FORMAT_V1 {
    return Err(Error::CorruptValue);
  }
  let tenant_id = TenantId::new(r.u64()?);
  let role_id = RoleId::new(r.u64()?);
  let engine = EngineKind::from_tag(r.u8()?).ok_or(Error::CorruptValue)?;
  let pattern = r.text()?;
  let flag = r.u64()?;
  let credential = decode_credential(&mut r)?;
  r.expect_end()?;
  Ok(AclRecord {
    tenant_id,
    engine,
    role_id,
    pattern,
    flag,
    credential,
  })
}

/// Appends one timeout ceiling.
fn encode_ceiling(w: &mut Writer, ceiling: TimeoutCeiling) {
  w.u64(ceiling.statement_ms);
  w.u64(ceiling.transaction_ms);
  w.u64(ceiling.idle_in_txn_ms);
  w.u64(ceiling.lock_ms);
  w.u64(ceiling.idle_session_ms);
  w.u64(ceiling.lock_ttl_cap_ms);
}

/// Decodes one timeout ceiling.
fn decode_ceiling(r: &mut Reader<'_>) -> Result<TimeoutCeiling> {
  Ok(TimeoutCeiling {
    statement_ms: r.u64()?,
    transaction_ms: r.u64()?,
    idle_in_txn_ms: r.u64()?,
    lock_ms: r.u64()?,
    idle_session_ms: r.u64()?,
    lock_ttl_cap_ms: r.u64()?,
  })
}

/// Appends one tagged credential.
fn encode_credential(w: &mut Writer, credential: &AuthCredential) -> Result<()> {
  w.u8(credential.kind().as_u8());
  match credential {
    AuthCredential::None => Ok(()),
    AuthCredential::ScramSha256(raw)
    | AuthCredential::CachingSha2(raw)
    | AuthCredential::OracleVerifier(raw) => w.raw(raw),
    AuthCredential::MysqlNative(raw) => w.raw(raw),
    AuthCredential::Ed25519(raw) | AuthCredential::ValkeySha256(raw) => w.raw(raw),
  }
}

/// Decodes one tagged credential.
fn decode_credential(r: &mut Reader<'_>) -> Result<AuthCredential> {
  let kind = CredentialKind::from_u8(r.u8()?).ok_or(Error::CorruptValue)?;
  Ok(match kind {
    CredentialKind::None => AuthCredential::None,
    CredentialKind::ScramSha256 => AuthCredential::ScramSha256(r.raw()?.to_vec()),
    CredentialKind::MysqlNative => {
      let raw: [u8; 20] = r.raw()?.try_into().map_err(|_| Error::CorruptValue)?;
      AuthCredential::MysqlNative(raw)
    }
    CredentialKind::CachingSha2 => AuthCredential::CachingSha2(r.raw()?.to_vec()),
    CredentialKind::Ed25519 => {
      let raw: [u8; 32] = r.raw()?.try_into().map_err(|_| Error::CorruptValue)?;
      AuthCredential::Ed25519(raw)
    }
    CredentialKind::OracleVerifier => AuthCredential::OracleVerifier(r.raw()?.to_vec()),
    CredentialKind::ValkeySha256 => {
      let raw: [u8; 32] = r.raw()?.try_into().map_err(|_| Error::CorruptValue)?;
      AuthCredential::ValkeySha256(raw)
    }
  })
}

/// Reads one boolean byte.
fn read_bool(r: &mut Reader<'_>) -> Result<bool> {
  match r.u8()? {
    0 => Ok(false),
    1 => Ok(true),
    _ => Err(Error::CorruptValue),
  }
}
