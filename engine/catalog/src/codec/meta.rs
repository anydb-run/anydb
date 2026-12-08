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
  let flags = u8::from(meta.is_template) | (u8::from(meta.allow_connections) << 1);
  w.u8(flags);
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
  let (is_template, allow_connections) = if r.is_empty() {
    // Legacy rows predate both flags: not a template, connections allowed.
    (false, true)
  } else {
    let flags = r.u8()?;
    if flags & !3 != 0 {
      return Err(Error::CorruptValue);
    }
    ((flags & 1) != 0, (flags & 2) != 0)
  };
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
    is_template,
    allow_connections,
  })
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
