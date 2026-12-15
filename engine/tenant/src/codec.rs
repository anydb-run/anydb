//! Self-describing value codecs for tenant, allocation, role and ACL rows.
//!
//! Every value starts with a format byte and is length-delimited, so a
//! malformed value is rejected before any large allocation. The byte primitives
//! are the shared [`anydb_catalog::wire`] writer and reader; this module only
//! owns the tenant record layout. Credentials are encoded as a
//! [`CredentialKind`] tag plus length-prefixed verifier bytes; no plaintext
//! password form exists in the record model.

use core::mem::size_of;

use anydb_base::{
  AuthCredential, CredentialKind, DatabaseId, EngineKind, LeaseOwnerId, NodeId, RoleId, RoleScope,
  TenantId, Tso, UserId,
};
use anydb_catalog::wire::{Reader, Writer, decode_timeout_ceiling, encode_timeout_ceiling};
use hipstr::LocalHipStr;

use crate::{
  error::{Error, Result},
  key::ConnLeaseScope,
  model::{
    AclDoc, AclDocKind, AclRecord, ConnLeaseSlice, EnabledEngineSet, EngineAllocation,
    PlatformRoleBinding, TenantMeta, TenantMetaRow, TenantRole,
  },
};

/// Only value layout written by this crate.
const FORMAT: u8 = 1;
const BOUND_ROLE_FORMAT: u8 = 2;

/// Encodes one tenant row.
pub(crate) fn encode_tenant(meta: &TenantMeta) -> Result<Vec<u8>> {
  validate_name(meta.name.as_str())?;
  let mut w = Writer::with_capacity(96);
  w.u8(FORMAT);
  write_meta(&mut w, meta)?;
  Ok(w.buf)
}

/// Decodes one tenant row.
pub(crate) fn decode_tenant(raw: &[u8]) -> Result<TenantMeta> {
  let mut r = Reader::new(raw);
  if read_u8(&mut r)? != FORMAT {
    return Err(Error::CorruptValue);
  }
  let meta = read_meta(&mut r)?;
  expect_end(&r)?;
  Ok(meta)
}

/// Encodes one tenant metadata row including its commit watermark.
pub(crate) fn encode_tenant_row(row: &TenantMetaRow) -> Result<Vec<u8>> {
  let mut raw = row.meta.encode()?;
  raw.extend_from_slice(&row.commit_ts.get().to_be_bytes());
  Ok(raw)
}

/// Decodes one tenant metadata row including its commit watermark.
pub(crate) fn decode_tenant_row(raw: &[u8]) -> Result<TenantMetaRow> {
  let split = raw
    .len()
    .checked_sub(size_of::<u64>())
    .ok_or(Error::CorruptValue)?;
  let (head, tail) = raw.split_at(split);
  let meta = TenantMeta::decode(head)?;
  let commit_raw: [u8; 8] = tail.try_into().map_err(|_| Error::CorruptValue)?;
  Ok(TenantMetaRow {
    meta,
    commit_ts: Tso::new(u64::from_be_bytes(commit_raw)),
  })
}

/// Encodes one engine allocation row.
pub(crate) fn encode_allocation(allocation: &EngineAllocation) -> Result<Vec<u8>> {
  let mut w = Writer::with_capacity(18);
  w.u8(FORMAT);
  w.u64(allocation.tenant_id.get());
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
  let tenant_id = TenantId::new(read_u64(&mut r)?);
  let engine = EngineKind::from_tag(read_u8(&mut r)?).ok_or(Error::CorruptValue)?;
  let keyspace_id = read_u32(&mut r)?;
  let max_conn = read_u32(&mut r)?;
  expect_end(&r)?;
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
  w.u8(FORMAT);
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
  if read_u8(&mut r)? != FORMAT {
    return Err(Error::CorruptValue);
  }
  let tenant_id = TenantId::new(read_u64(&mut r)?);
  let engine = EngineKind::from_tag(read_u8(&mut r)?).ok_or(Error::CorruptValue)?;
  let role_id = RoleId::new(read_u64(&mut r)?);
  let scope = RoleScope::from_u8(read_u8(&mut r)?).ok_or(Error::CorruptValue)?;
  let enabled = read_bool(&mut r)?;
  expect_end(&r)?;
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

/// Encodes one tenant role row, including its protocol verifier.
pub(crate) fn encode_role(role: &TenantRole) -> Result<Vec<u8>> {
  validate_role(role)?;
  let mut w = Writer::with_capacity(160);
  w.u8(if role.user_id.is_some() {
    BOUND_ROLE_FORMAT
  } else {
    FORMAT
  });
  w.u64(role.tenant_id.get());
  if let Some(user_id) = role.user_id {
    w.u64(user_id.get());
  }
  w.u64(role.role_id.get());
  w.u8(role.engine as u8);
  w.u32(role.pg_oid);
  write_text(&mut w, role.name.as_str())?;
  w.u8(role.scope.to_u8());
  w.u8(u8::from(role.allowed_db_id.is_some()));
  if let Some(db_id) = role.allowed_db_id {
    w.u64(db_id.get());
  }
  w.u8(u8::from(role.can_login));
  w.u8(u8::from(role.can_create_db));
  w.u8(u8::from(role.can_create_role));
  w.u8(u8::from(role.bypass_rls));
  w.u8(u8::from(role.can_replicate));
  w.i32(role.conn_limit);
  write_opt_u64(&mut w, role.valid_until_us);
  encode_timeout_ceiling(&mut w, role.timeout_ceiling);
  encode_credential(&mut w, &role.credential)?;
  Ok(w.buf)
}

/// Decodes one tenant role row.
pub(crate) fn decode_role(raw: &[u8]) -> Result<TenantRole> {
  let mut r = Reader::new(raw);
  let format = read_u8(&mut r)?;
  let tenant_id = TenantId::new(read_u64(&mut r)?);
  let user_id = match format {
    FORMAT => None,
    BOUND_ROLE_FORMAT => Some(UserId::new(read_u64(&mut r)?)),
    _ => return Err(Error::CorruptValue),
  };
  let role_id = RoleId::new(read_u64(&mut r)?);
  let engine = EngineKind::from_tag(read_u8(&mut r)?).ok_or(Error::CorruptValue)?;
  let pg_oid = read_u32(&mut r)?;
  let name = read_text(&mut r)?;
  let scope = RoleScope::from_u8(read_u8(&mut r)?).ok_or(Error::CorruptValue)?;
  let allowed_db_id = match read_u8(&mut r)? {
    0 => None,
    1 => Some(DatabaseId::new(read_u64(&mut r)?)),
    _ => return Err(Error::CorruptValue),
  };
  let role = TenantRole {
    user_id,
    tenant_id,
    role_id,
    engine,
    pg_oid,
    name,
    scope,
    allowed_db_id,
    can_login: read_bool(&mut r)?,
    can_create_db: read_bool(&mut r)?,
    can_create_role: read_bool(&mut r)?,
    bypass_rls: read_bool(&mut r)?,
    can_replicate: read_bool(&mut r)?,
    conn_limit: read_i32(&mut r)?,
    valid_until_us: read_opt_u64(&mut r)?,
    timeout_ceiling: decode_timeout_ceiling(&mut r).map_err(|_| Error::CorruptValue)?,
    credential: decode_credential(&mut r)?,
  };
  validate_role(&role)?;
  expect_end(&r)?;
  Ok(role)
}

/// Encodes the `pg_auth_members` flag bits.
#[inline]
pub(crate) fn encode_role_member_flag(
  admin_option: bool,
  inherit_option: bool,
  set_option: bool,
) -> [u8; 3] {
  [
    u8::from(admin_option),
    u8::from(inherit_option),
    u8::from(set_option),
  ]
}

/// Decodes the `pg_auth_members` flag bits.
pub(crate) fn decode_role_member_flag(raw: &[u8]) -> Result<(bool, bool, bool)> {
  match raw {
    [admin_option, inherit_option, set_option] => {
      Ok((*admin_option != 0, *inherit_option != 0, *set_option != 0))
    }
    _ => Err(Error::CorruptValue),
  }
}

/// Encodes one ACL row, including its protocol verifier.
pub(crate) fn encode_acl(record: &AclRecord) -> Result<Vec<u8>> {
  let mut w = Writer::with_capacity(96);
  w.u8(FORMAT);
  w.u64(record.tenant_id.get());
  w.u64(record.role_id.get());
  w.u8(record.engine as u8);
  write_text(&mut w, record.pattern.as_str())?;
  w.u64(record.flag);
  encode_credential(&mut w, &record.credential)?;
  Ok(w.buf)
}

/// Decodes one ACL row.
pub(crate) fn decode_acl(raw: &[u8]) -> Result<AclRecord> {
  let mut r = Reader::new(raw);
  if read_u8(&mut r)? != FORMAT {
    return Err(Error::CorruptValue);
  }
  let tenant_id = TenantId::new(read_u64(&mut r)?);
  let role_id = RoleId::new(read_u64(&mut r)?);
  let engine = EngineKind::from_tag(read_u8(&mut r)?).ok_or(Error::CorruptValue)?;
  let pattern = read_text(&mut r)?;
  let flag = read_u64(&mut r)?;
  let credential = decode_credential(&mut r)?;
  expect_end(&r)?;
  Ok(AclRecord {
    tenant_id,
    engine,
    role_id,
    pattern,
    flag,
    credential,
  })
}

/// Encodes one generic ACL document with every dynamic ACL fact.
pub(crate) fn encode_acl_doc(doc: &AclDoc) -> Result<Vec<u8>> {
  let mut w = Writer::with_capacity(
    64 + doc.verifier_li.len() * 32 + doc.selector_li.len() * 16 + doc.rule_raw.len(),
  );
  w.u8(FORMAT);
  w.u64(doc.tenant_id.get());
  w.u8(doc.engine as u8);
  w.u8(doc.kind.as_u8());
  write_text(&mut w, doc.name.as_str())?;
  w.u64(doc.commit_ts.get());
  w.u32(u32::try_from(doc.verifier_li.len()).map_err(|_| Error::CorruptValue)?);
  for credential in &doc.verifier_li {
    encode_credential(&mut w, credential)?;
  }
  w.u32(u32::try_from(doc.selector_li.len()).map_err(|_| Error::CorruptValue)?);
  for selector in &doc.selector_li {
    write_text(&mut w, selector.as_str())?;
  }
  w.u32(u32::try_from(doc.rbac_role_li.len()).map_err(|_| Error::CorruptValue)?);
  for role in &doc.rbac_role_li {
    write_text(&mut w, role.as_str())?;
  }
  write_raw(&mut w, doc.rule_raw.as_slice())?;
  Ok(w.buf)
}

/// Decodes one generic ACL document.
pub(crate) fn decode_acl_doc(raw: &[u8]) -> Result<AclDoc> {
  let mut r = Reader::new(raw);
  if read_u8(&mut r)? != FORMAT {
    return Err(Error::CorruptValue);
  }
  let tenant_id = TenantId::new(read_u64(&mut r)?);
  let engine = EngineKind::from_tag(read_u8(&mut r)?).ok_or(Error::CorruptValue)?;
  let kind = AclDocKind::from_u8(read_u8(&mut r)?).ok_or(Error::CorruptValue)?;
  let name = read_text(&mut r)?;
  let commit_ts = Tso::new(read_u64(&mut r)?);
  let verifier_cnt = usize::try_from(read_u32(&mut r)?).map_err(|_| Error::CorruptValue)?;
  if verifier_cnt > r.remaining() {
    return Err(Error::CorruptValue);
  }
  let mut verifier_li = Vec::with_capacity(verifier_cnt);
  for _ in 0..verifier_cnt {
    verifier_li.push(decode_credential(&mut r)?);
  }
  let selector_cnt = usize::try_from(read_u32(&mut r)?).map_err(|_| Error::CorruptValue)?;
  if selector_cnt > r.remaining() / 4 {
    return Err(Error::CorruptValue);
  }
  let mut selector_li = Vec::with_capacity(selector_cnt);
  for _ in 0..selector_cnt {
    selector_li.push(read_text(&mut r)?);
  }
  let role_cnt = usize::try_from(read_u32(&mut r)?).map_err(|_| Error::CorruptValue)?;
  if role_cnt > r.remaining() / 4 {
    return Err(Error::CorruptValue);
  }
  let mut rbac_role_li = Vec::with_capacity(role_cnt);
  for _ in 0..role_cnt {
    rbac_role_li.push(read_text(&mut r)?);
  }
  let rule_raw = read_raw(&mut r)?.to_vec();
  expect_end(&r)?;
  Ok(AclDoc {
    tenant_id,
    engine,
    kind,
    name,
    verifier_li,
    selector_li,
    rbac_role_li,
    rule_raw,
    commit_ts,
  })
}

/// Rejects a blank routing name or one containing the `role@tenant` separator.
fn validate_name(name: &str) -> Result<()> {
  if name.is_empty() || name.contains('@') {
    return Err(Error::CorruptValue);
  }
  Ok(())
}

/// Rejects a role name or connection limit that violates the persisted model.
fn validate_role(role: &TenantRole) -> Result<()> {
  validate_name(role.name.as_str())?;
  if role.conn_limit < -1 || role.user_id.is_some_and(|id| id.get() == 0) {
    return Err(Error::CorruptValue);
  }
  Ok(())
}

/// Appends one tenant metadata payload without a format byte.
fn write_meta(w: &mut Writer, meta: &TenantMeta) -> Result<()> {
  w.u64(meta.tenant_id.get());
  write_text(w, meta.name.as_str())?;
  encode_timeout_ceiling(w, meta.timeout_ceiling);
  w.u32(meta.max_conn);
  w.u8(u8::from(meta.require_tls));
  w.u8(meta.enabled_engine_set.raw());
  Ok(())
}

/// Reads one tenant metadata payload without a format byte.
fn read_meta(r: &mut Reader<'_>) -> Result<TenantMeta> {
  let tenant_id = TenantId::new(read_u64(r)?);
  let name = read_text(r)?;
  validate_name(name.as_str())?;
  let timeout_ceiling = decode_timeout_ceiling(r).map_err(|_| Error::CorruptValue)?;
  let max_conn = read_u32(r)?;
  let require_tls = read_bool(r)?;
  let enabled_engine_set =
    EnabledEngineSet::try_from_raw(read_u8(r)?).ok_or(Error::CorruptValue)?;
  Ok(TenantMeta {
    tenant_id,
    name,
    timeout_ceiling,
    max_conn,
    require_tls,
    enabled_engine_set,
  })
}

/// Appends one connection quota scope.
fn write_scope(w: &mut Writer, scope: ConnLeaseScope) {
  match scope {
    ConnLeaseScope::Tenant { .. } => w.u8(b't'),
    ConnLeaseScope::Engine { .. } => w.u8(b'e'),
    ConnLeaseScope::Database { .. } => w.u8(b'd'),
    ConnLeaseScope::Role { .. } => w.u8(b'r'),
  }
  w.u64(scope.tenant_id().get());
  match scope {
    ConnLeaseScope::Tenant { .. } => {}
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
  let tenant_id = TenantId::new(read_u64(r)?);
  match tag {
    b't' => Ok(ConnLeaseScope::Tenant { tenant_id }),
    b'e' => Ok(ConnLeaseScope::Engine {
      tenant_id,
      engine: EngineKind::from_tag(read_u8(r)?).ok_or(Error::CorruptValue)?,
    }),
    b'd' => {
      let engine = EngineKind::from_tag(read_u8(r)?).ok_or(Error::CorruptValue)?;
      let db_id = DatabaseId::new(read_u64(r)?);
      Ok(ConnLeaseScope::Database {
        tenant_id,
        engine,
        db_id,
      })
    }
    b'r' => {
      let engine = EngineKind::from_tag(read_u8(r)?).ok_or(Error::CorruptValue)?;
      let role_id = RoleId::new(read_u64(r)?);
      Ok(ConnLeaseScope::Role {
        tenant_id,
        engine,
        role_id,
      })
    }
    _ => Err(Error::CorruptValue),
  }
}

/// Appends one optional `u64`.
fn write_opt_u64(w: &mut Writer, value: Option<u64>) {
  match value {
    Some(raw) => {
      w.u8(1);
      w.u64(raw);
    }
    None => w.u8(0),
  }
}

/// Reads one optional `u64`.
fn read_opt_u64(r: &mut Reader<'_>) -> Result<Option<u64>> {
  match read_u8(r)? {
    0 => Ok(None),
    1 => Ok(Some(read_u64(r)?)),
    _ => Err(Error::CorruptValue),
  }
}

/// Appends one tagged credential.
fn encode_credential(w: &mut Writer, credential: &AuthCredential) -> Result<()> {
  w.u8(credential.kind().as_u8());
  match credential {
    AuthCredential::None => Ok(()),
    AuthCredential::ScramSha256(raw)
    | AuthCredential::CachingSha2(raw)
    | AuthCredential::OracleVerifier(raw) => write_raw(w, &raw[..]),
    AuthCredential::MysqlNative(raw) => write_raw(w, &raw[..]),
    AuthCredential::Ed25519(raw) | AuthCredential::ValkeySha256(raw) => write_raw(w, &raw[..]),
  }
}

/// Decodes one tagged credential.
fn decode_credential(r: &mut Reader<'_>) -> Result<AuthCredential> {
  let kind = CredentialKind::from_u8(read_u8(r)?).ok_or(Error::CorruptValue)?;
  Ok(match kind {
    CredentialKind::None => AuthCredential::None,
    CredentialKind::ScramSha256 => AuthCredential::ScramSha256(read_raw(r)?.to_vec()),
    CredentialKind::MysqlNative => AuthCredential::MysqlNative(read_fixed::<20>(r)?),
    CredentialKind::CachingSha2 => AuthCredential::CachingSha2(read_raw(r)?.to_vec()),
    CredentialKind::Ed25519 => AuthCredential::Ed25519(read_fixed::<32>(r)?),
    CredentialKind::OracleVerifier => AuthCredential::OracleVerifier(read_raw(r)?.to_vec()),
    CredentialKind::ValkeySha256 => AuthCredential::ValkeySha256(read_fixed::<32>(r)?),
  })
}

/// Reads one boolean byte.
fn read_bool(r: &mut Reader<'_>) -> Result<bool> {
  match read_u8(r)? {
    0 => Ok(false),
    1 => Ok(true),
    _ => Err(Error::CorruptValue),
  }
}

/// Reads one byte, mapping a truncated value to [`Error::CorruptValue`].
fn read_u8(r: &mut Reader<'_>) -> Result<u8> {
  r.u8().map_err(|_| Error::CorruptValue)
}

/// Reads one big-endian `u32`.
fn read_u32(r: &mut Reader<'_>) -> Result<u32> {
  r.u32().map_err(|_| Error::CorruptValue)
}

/// Reads one big-endian `i32`.
fn read_i32(r: &mut Reader<'_>) -> Result<i32> {
  r.i32().map_err(|_| Error::CorruptValue)
}

/// Reads one big-endian `u64`.
fn read_u64(r: &mut Reader<'_>) -> Result<u64> {
  r.u64().map_err(|_| Error::CorruptValue)
}

/// Reads one length-prefixed byte string.
fn read_raw<'a>(r: &mut Reader<'a>) -> Result<&'a [u8]> {
  r.raw().map_err(|_| Error::CorruptValue)
}

/// Reads one length-prefixed fixed-width credential payload.
fn read_fixed<const N: usize>(r: &mut Reader<'_>) -> Result<[u8; N]> {
  read_raw(r)?.try_into().map_err(|_| Error::CorruptValue)
}

/// Reads one fixed-width byte array.
fn read_array<const N: usize>(r: &mut Reader<'_>) -> Result<[u8; N]> {
  r.take(N)
    .map_err(|_| Error::CorruptValue)?
    .try_into()
    .map_err(|_| Error::CorruptValue)
}

/// Reads one length-prefixed UTF-8 string.
fn read_text(r: &mut Reader<'_>) -> Result<LocalHipStr<'static>> {
  r.text().map_err(|_| Error::CorruptValue)
}

/// Appends one length-prefixed byte string.
fn write_raw(w: &mut Writer, raw: &[u8]) -> Result<()> {
  w.raw(raw).map_err(|_| Error::CorruptValue)
}

/// Appends one length-prefixed UTF-8 string.
fn write_text(w: &mut Writer, text: &str) -> Result<()> {
  w.text(text).map_err(|_| Error::CorruptValue)
}

/// Rejects trailing bytes after the last field.
fn expect_end(r: &Reader<'_>) -> Result<()> {
  if r.is_empty() {
    Ok(())
  } else {
    Err(Error::CorruptValue)
  }
}
