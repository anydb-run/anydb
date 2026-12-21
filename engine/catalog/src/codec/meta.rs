//! Database, org, role and object-level metadata codecs.

use super::*;

/// Encodes one database descriptor.
pub(crate) fn encode_database(meta: &DatabaseMeta) -> Result<Vec<u8>> {
  let mut w = wire::Writer::with_capacity(192);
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
  let extent_cnt =
    u32::try_from(meta.phys_extent_li.len()).map_err(|_| Error::CorruptValue)?;
  w.u32(extent_cnt);
  for extent in &meta.phys_extent_li {
    w.i64(extent.start_phys_id);
    w.i64(extent.end_phys_id);
  }
  w.i64(meta.phys_alloc_cursor);
  seal_value(w.buf)
}

/// Decodes one database descriptor.
pub(crate) fn decode_database(raw: &[u8]) -> Result<DatabaseMeta> {
  let mut r = wire::Reader::new(open_value(raw)?);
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
  let flags = r.u8()?;
  if flags & !3 != 0 {
    return Err(Error::CorruptValue);
  }
  let (is_template, allow_connections) = ((flags & 1) != 0, (flags & 2) != 0);
  let extent_cnt = bounded_len(r.u32()?, r.remaining(), 16)?;
  let mut phys_extent_li = Vec::with_capacity(extent_cnt);
  for _ in 0..extent_cnt {
    let start = r.i64()?;
    let end = r.i64()?;
    phys_extent_li.push(PhysExtent::new(start, end).map_err(|_| Error::CorruptValue)?);
  }
  let phys_alloc_cursor = r.i64()?;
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
    phys_extent_li,
    phys_alloc_cursor,
  })
}

/// Encodes one object-level metadata row.
///
/// The single canonical value is the four-level identity, the object name, its
/// OID, the row revision and the opaque payload inside one forward-compatible
/// envelope.
pub(crate) fn encode_meta_object(meta: &MetaObject) -> Result<Vec<u8>> {
  let mut w = wire::Writer::with_capacity(64 + meta.payload.len());
  w.u64(meta.org_id.get());
  w.u64(meta.db_id.get());
  w.u64(meta.schema_id.get());
  w.u64(meta.object_id);
  w.text(meta.name.as_str())?;
  w.u32(meta.pg_oid);
  w.u64(meta.version);
  w.raw(meta.payload.as_slice())?;
  seal_value(w.buf)
}

/// Decodes one object-level metadata row.
pub(crate) fn decode_meta_object(raw: &[u8]) -> Result<MetaObject> {
  let mut r = wire::Reader::new(open_value(raw)?);
  let org_id = OrgId::new(r.u64()?);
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
    org_id,
    db_id,
    schema_id,
    object_id,
    name,
    pg_oid,
    version,
    payload,
  })
}
