//! Identity, role, membership, binding and ACL codecs.

use anydb_base::{DatabaseId, EngineKind, OrgId, RoleId, RoleScope, Tso, UserId};
use anydb_catalog::wire::{Reader, Writer, decode_timeout_ceiling, encode_timeout_ceiling};

use super::{
  FORMAT, ROLE_FORMAT, USER_FORMAT, decode_credential, encode_credential, expect_end, read_bool,
  read_i32, read_opt_u64, read_raw, read_text, read_u8, read_u32, read_u64, validate_name,
  validate_role, write_opt_u64, write_raw, write_text,
};
use crate::{
  error::{Error, Result},
  model::{AclDoc, AclDocKind, AclRecord, OrgRole, PlatformRoleBinding, UserRecord},
};

/// Encodes one platform role binding row.
pub(crate) fn encode_binding(binding: &PlatformRoleBinding) -> Result<Vec<u8>> {
  let mut w = Writer::with_capacity(1 + 8 + 1 + 8 + 1 + 1);
  w.u8(FORMAT);
  w.u64(binding.org_id.get());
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
  let org_id = OrgId::new(read_u64(&mut r)?);
  let engine = EngineKind::from_tag(read_u8(&mut r)?).ok_or(Error::CorruptValue)?;
  let role_id = RoleId::new(read_u64(&mut r)?);
  let scope = RoleScope::from_u8(read_u8(&mut r)?).ok_or(Error::CorruptValue)?;
  let enabled = read_bool(&mut r)?;
  expect_end(&r)?;
  Ok(PlatformRoleBinding {
    org_id,
    engine,
    role_id,
    scope,
    enabled,
  })
}

/// Encodes one user master record.
pub(crate) fn encode_user(user: &UserRecord) -> Result<Vec<u8>> {
  validate_name(user.name.as_str())?;
  if user.org_id.get() == 0 || user.user_id.get() == 0 {
    return Err(Error::CorruptValue);
  }
  if user.dedicated_db_id.is_some_and(|db_id| db_id.get() == 0) {
    return Err(Error::CorruptValue);
  }
  let mut w = Writer::with_capacity(24 + user.name.len());
  w.u8(USER_FORMAT);
  w.u64(user.org_id.get());
  w.u64(user.user_id.get());
  write_text(&mut w, user.name.as_str())?;
  w.u8(u8::from(user.disabled));
  write_opt_u64(&mut w, user.dedicated_db_id.map(DatabaseId::get));
  Ok(w.buf)
}

/// Decodes one user master record.
pub(crate) fn decode_user(raw: &[u8]) -> Result<UserRecord> {
  let mut r = Reader::new(raw);
  if read_u8(&mut r)? != USER_FORMAT {
    return Err(Error::CorruptValue);
  }
  let org_id = OrgId::new(read_u64(&mut r)?);
  let user_id = UserId::new(read_u64(&mut r)?);
  let name = read_text(&mut r)?;
  validate_name(name.as_str())?;
  let disabled = read_bool(&mut r)?;
  let dedicated_db_id = read_opt_u64(&mut r)?.map(DatabaseId::new);
  if org_id.get() == 0
    || user_id.get() == 0
    || dedicated_db_id.is_some_and(|db_id| db_id.get() == 0)
  {
    return Err(Error::CorruptValue);
  }
  expect_end(&r)?;
  Ok(UserRecord {
    org_id,
    user_id,
    name,
    disabled,
    dedicated_db_id,
  })
}

/// Encodes one org role row, including its protocol verifier.
pub(crate) fn encode_role(role: &OrgRole) -> Result<Vec<u8>> {
  validate_role(role)?;
  let mut w = Writer::with_capacity(160);
  w.u8(ROLE_FORMAT);
  w.u64(role.org_id.get());
  write_opt_u64(&mut w, role.user_id.map(UserId::get));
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

/// Decodes one org role row.
pub(crate) fn decode_role(raw: &[u8]) -> Result<OrgRole> {
  let mut r = Reader::new(raw);
  if read_u8(&mut r)? != ROLE_FORMAT {
    return Err(Error::CorruptValue);
  }
  let org_id = OrgId::new(read_u64(&mut r)?);
  let user_id = read_opt_u64(&mut r)?.map(UserId::new);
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
  let role = OrgRole {
    user_id,
    org_id,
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
  w.u64(record.org_id.get());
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
  let org_id = OrgId::new(read_u64(&mut r)?);
  let role_id = RoleId::new(read_u64(&mut r)?);
  let engine = EngineKind::from_tag(read_u8(&mut r)?).ok_or(Error::CorruptValue)?;
  let pattern = read_text(&mut r)?;
  let flag = read_u64(&mut r)?;
  let credential = decode_credential(&mut r)?;
  expect_end(&r)?;
  Ok(AclRecord {
    org_id,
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
  w.u64(doc.org_id.get());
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
  let org_id = OrgId::new(read_u64(&mut r)?);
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
    org_id,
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
