//! Database, tenant, role and object-level metadata codecs.

use super::*;

/// Encodes one database descriptor.
pub(crate) fn encode_database(meta: &DatabaseMeta) -> Result<Vec<u8>> {
  let mut w = wire::Writer::with_capacity(192);
  w.u8(FORMAT);
  w.u32(meta.pg_oid);
  w.text(meta.name.as_str())?;
  w.text(meta.datlocale.as_str())?;
  w.u8(u8::try_from(u32::from(meta.datlocprovider)).map_err(|_| Error::CorruptValue)?);
  w.i32(meta.encoding);
  w.text(meta.collate.as_str())?;
  w.text(meta.ctype.as_str())?;
  w.u64(meta.db_id.get());
  w.u64(meta.owner_role_id.get());
  wire::encode_timeout_ceiling(&mut w, meta.timeout_ceiling);
  w.u32(meta.max_conn);
  Ok(w.buf)
}

/// Decodes one database descriptor.
pub(crate) fn decode_database(raw: &[u8]) -> Result<DatabaseMeta> {
  let mut r = wire::Reader::new(raw);
  if r.u8()? != FORMAT {
    return Err(Error::CorruptValue);
  }
  let pg_oid = r.u32()?;
  let name = r.text()?;
  let datlocale = r.text()?;
  let datlocprovider = char::from_u32(u32::from(r.u8()?)).ok_or(Error::CorruptValue)?;
  let encoding = r.i32()?;
  let collate = r.text()?;
  let ctype = r.text()?;
  let db_id = DatabaseId::new(r.u64()?);
  let owner_role_id = RoleId::new(r.u64()?);
  let timeout_ceiling = wire::decode_timeout_ceiling(&mut r)?;
  let max_conn = r.u32()?;
  if !r.is_empty() {
    return Err(Error::CorruptValue);
  }
  Ok(DatabaseMeta {
    pg_oid,
    db_id,
    owner_role_id,
    name,
    datlocale,
    datlocprovider,
    encoding,
    collate,
    ctype,
    timeout_ceiling,
    max_conn,
  })
}

/// Encodes one tenant descriptor.
pub(crate) fn encode_tenant(meta: &TenantMeta) -> Result<Vec<u8>> {
  let mut w = wire::Writer::with_capacity(160);
  w.u8(FORMAT);
  w.u64(meta.tenant_id.get());
  w.text(meta.name.as_str())?;
  w.u64(meta.catalog_epoch);
  wire::encode_timeout_ceiling(&mut w, meta.timeout_ceiling);
  w.u8(u8::from(meta.require_tls));
  w.u32(meta.max_conn);
  Ok(w.buf)
}

/// Decodes one tenant descriptor.
pub(crate) fn decode_tenant(raw: &[u8]) -> Result<TenantMeta> {
  let mut r = wire::Reader::new(raw);
  if r.u8()? != FORMAT {
    return Err(Error::CorruptValue);
  }
  let tenant_id = TenantId::new(r.u64()?);
  let name = r.text()?;
  let catalog_epoch = r.u64()?;
  let timeout_ceiling = wire::decode_timeout_ceiling(&mut r)?;
  let require_tls = read_bool(&mut r)?;
  let max_conn = r.u32()?;
  if !r.is_empty() {
    return Err(Error::CorruptValue);
  }
  Ok(TenantMeta {
    tenant_id,
    name,
    catalog_epoch,
    timeout_ceiling,
    max_conn,
    require_tls,
  })
}

/// Encodes one tenant-scoped role descriptor.
pub(crate) fn encode_role(meta: &RoleMeta) -> Result<Vec<u8>> {
  let mut w = wire::Writer::with_capacity(192);
  w.u8(FORMAT);
  w.u64(meta.tenant_id.get());
  w.u64(meta.role_id.get());
  w.u32(meta.pg_oid);
  w.text(meta.name.as_str())?;
  w.u8(meta.scope.to_u8());
  match meta.allowed_db_id {
    Some(db_id) => {
      w.u8(1);
      w.u64(db_id.get());
    }
    None => w.u8(0),
  }
  w.u8(u8::from(meta.can_login));
  w.u8(u8::from(meta.can_create_db));
  w.u8(u8::from(meta.can_create_role));
  w.u8(u8::from(meta.bypass_rls));
  w.u8(u8::from(meta.can_replicate));
  w.i32(meta.conn_limit);
  match meta.valid_until_us {
    Some(valid_until_us) => {
      w.u8(1);
      w.i64(valid_until_us);
    }
    None => w.u8(0),
  }
  w.opt_raw(meta.scram_verifier.as_deref())?;
  wire::encode_timeout_ceiling(&mut w, meta.timeout_ceiling);
  Ok(w.buf)
}

/// Decodes one tenant-scoped role descriptor.
pub(crate) fn decode_role(raw: &[u8]) -> Result<RoleMeta> {
  let mut r = wire::Reader::new(raw);
  if r.u8()? != FORMAT {
    return Err(Error::CorruptValue);
  }
  let tenant_id = TenantId::new(r.u64()?);
  let role_id = RoleId::new(r.u64()?);
  let pg_oid = r.u32()?;
  let name = r.text()?;
  let scope = RoleScope::from_u8(r.u8()?).ok_or(Error::CorruptValue)?;
  let allowed_db_id = match r.u8()? {
    0 => None,
    1 => Some(DatabaseId::new(r.u64()?)),
    _ => return Err(Error::CorruptValue),
  };
  let can_login = read_bool(&mut r)?;
  let can_create_db = read_bool(&mut r)?;
  let can_create_role = read_bool(&mut r)?;
  let bypass_rls = read_bool(&mut r)?;
  let can_replicate = read_bool(&mut r)?;
  let conn_limit = r.i32()?;
  let valid_until_us = match r.u8()? {
    0 => None,
    1 => Some(r.i64()?),
    _ => return Err(Error::CorruptValue),
  };
  let scram_verifier = r.opt_raw()?;
  let timeout_ceiling = wire::decode_timeout_ceiling(&mut r)?;
  if !r.is_empty() {
    return Err(Error::CorruptValue);
  }
  Ok(RoleMeta {
    role_id,
    tenant_id,
    pg_oid,
    name,
    scope,
    allowed_db_id,
    can_login,
    can_create_db,
    can_create_role,
    bypass_rls,
    can_replicate,
    conn_limit,
    valid_until_us,
    scram_verifier,
    timeout_ceiling,
  })
}

/// Encodes the value of one role name index row, which is the role id.
pub(crate) fn encode_role_name(role_id: RoleId) -> [u8; 8] {
  role_id.get().to_be_bytes()
}

/// Decodes the value of one role name index row.
pub(crate) fn decode_role_name(raw: &[u8]) -> Result<RoleId> {
  let buf: [u8; 8] = raw.try_into().map_err(|_| Error::CorruptValue)?;
  Ok(RoleId::new(u64::from_be_bytes(buf)))
}

/// Encodes one membership flag set.
pub(crate) fn encode_role_member(meta: &RoleMemberMeta) -> [u8; 3] {
  [
    u8::from(meta.admin_option),
    u8::from(meta.inherit_option),
    u8::from(meta.set_option),
  ]
}

/// Decodes one membership flag set.
pub(crate) fn decode_role_member(raw: &[u8]) -> Result<RoleMemberMeta> {
  match raw {
    [admin_option, inherit_option, set_option] => Ok(RoleMemberMeta {
      admin_option: *admin_option != 0,
      inherit_option: *inherit_option != 0,
      set_option: *set_option != 0,
    }),
    _ => Err(Error::CorruptValue),
  }
}

/// Encodes one object-level metadata row.
///
/// The single canonical value is the format byte followed by the four-level
/// identity, the object name, its OID, the row revision and the opaque payload.
pub(crate) fn encode_meta_object(meta: &MetaObject) -> Result<Vec<u8>> {
  let mut w = wire::Writer::with_capacity(64 + meta.payload.len());
  w.u8(FORMAT);
  w.u64(meta.tenant_id.get());
  w.u64(meta.db_id.get());
  w.u64(meta.schema_id.get());
  w.u64(meta.object_id);
  w.text(meta.name.as_str())?;
  w.u32(meta.pg_oid);
  w.u64(meta.version);
  w.raw(meta.payload.as_slice())?;
  Ok(w.buf)
}

/// Decodes one object-level metadata row.
pub(crate) fn decode_meta_object(raw: &[u8]) -> Result<MetaObject> {
  let mut r = wire::Reader::new(raw);
  if r.u8()? != FORMAT {
    return Err(Error::CorruptValue);
  }
  let tenant_id = TenantId::new(r.u64()?);
  let db_id = DatabaseId::new(r.u64()?);
  let schema_id = SchemaId::new(r.u64()?);
  let object_id = r.u64()?;
  let name = r.text()?;
  let pg_oid = r.u32()?;
  let version = r.u64()?;
  let payload = r.raw()?.to_vec();
  if !r.is_empty() {
    return Err(Error::CorruptValue);
  }
  Ok(MetaObject {
    tenant_id,
    db_id,
    schema_id,
    object_id,
    name,
    pg_oid,
    version,
    payload,
  })
}
