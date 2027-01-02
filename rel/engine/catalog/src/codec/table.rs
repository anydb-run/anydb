//! Framed table descriptor codec using `anyframe` headers, table-identity AAD,
//! and strict `icode` payloads.

use anydb_spi_type::{KeyspaceId, RowKeyAad, row_frame_crc32};
use anyframe::{ChecksumAlg, CompAlg, EncAlg, FrameSpec, decode_frame, encode_frame};

use super::{table_wire::*, *};
use crate::model::header::{
  OBJ_EXT_HDR_WORDS, OBJ_HEADER_EXT_LEN, OBJ_HEADER_FORMAT_VER, OBJ_HEADER_MAGIC,
  OBJ_INCOMPAT_FLAGS,
};

const AAD_TAG_LEN: usize = 4;
const MAX_OBJ_PAYLOAD_BYTES: usize = 64 * 1024 * 1024;

fn table_aad_crc(
  payload: &[u8],
  tag_pos: usize,
  keyspace_id: KeyspaceId,
  org_id: u64,
  db_id: u64,
  schema_id: u64,
  table_id: u64,
) -> Result<u32> {
  let mut aad_bytes = [0_u8; 32];
  aad_bytes[0..8].copy_from_slice(&org_id.to_le_bytes());
  aad_bytes[8..16].copy_from_slice(&db_id.to_le_bytes());
  aad_bytes[16..24].copy_from_slice(&schema_id.to_le_bytes());
  aad_bytes[24..32].copy_from_slice(&table_id.to_le_bytes());
  let aad = RowKeyAad::new(keyspace_id, &aad_bytes);
  row_frame_crc32(payload, tag_pos, aad).map_err(|_| Error::CorruptValue)
}

/// Encodes one table descriptor with no dialect extension under `KeyspaceId::DEFAULT`.
pub(crate) fn encode_table_meta(meta: &TableMeta, catalog_epoch: u64) -> Result<Vec<u8>> {
  encode_table_body(
    KeyspaceId::DEFAULT,
    meta,
    catalog_epoch,
    &TableExtList::default(),
  )
}

/// Encodes one table descriptor with no dialect extension bound to `keyspace_id`.
pub(crate) fn encode_table_meta_in(
  keyspace_id: KeyspaceId,
  meta: &TableMeta,
  catalog_epoch: u64,
) -> Result<Vec<u8>> {
  encode_table_body(keyspace_id, meta, catalog_epoch, &TableExtList::default())
}

/// Encodes one table descriptor together with its dialect extension records under `KeyspaceId::DEFAULT`.
pub(crate) fn encode_table_meta_with_ext(
  meta: &TableMeta,
  catalog_epoch: u64,
  ext_li: &TableExtList,
) -> Result<Vec<u8>> {
  encode_table_body(KeyspaceId::DEFAULT, meta, catalog_epoch, ext_li)
}

/// Encodes one table descriptor together with its dialect extension records bound to `keyspace_id`.
pub(crate) fn encode_table_meta_with_ext_in(
  keyspace_id: KeyspaceId,
  meta: &TableMeta,
  catalog_epoch: u64,
  ext_li: &TableExtList,
) -> Result<Vec<u8>> {
  encode_table_body(keyspace_id, meta, catalog_epoch, ext_li)
}

fn encode_table_body(
  keyspace_id: KeyspaceId,
  meta: &TableMeta,
  catalog_epoch: u64,
  ext_li: &TableExtList,
) -> Result<Vec<u8>> {
  let mut column_li = Vec::with_capacity(meta.column_li.len());
  for column in &meta.column_li {
    column_li.push(column_to_wire(column)?);
  }
  let mut ext_wire_li = Vec::with_capacity(ext_li.ext_li.len());
  for ext in &ext_li.ext_li {
    if let Some(wire) = ext_to_wire(ext)? {
      ext_wire_li.push(wire);
    }
  }
  let wire = TableWireRef {
    org_id: meta.org_id.get(),
    db_id: meta.db_id.get(),
    schema_id: meta.schema_id.get(),
    table_id: meta.table_id.get(),
    name: meta.name.as_str(),
    pg_oid: meta.pg_oid,
    phys_table_id: meta.phys_table_id,
    temporary: meta.temporary,
    unlogged: meta.unlogged,
    replica_identity: meta.replica_identity as u8,
    replica_identity_index_id: meta.replica_identity_index_id.map(IndexId::get),
    relallfrozen: meta.relallfrozen,
    identity_col: meta.identity_col.map(ColId::get),
    column_li,
    constraint_li: meta.constraint_li.iter().map(constraint_to_wire).collect(),
    foreign_key_li: meta
      .foreign_key_li
      .iter()
      .map(foreign_key_to_wire)
      .collect(),
    index_li: meta.index_li.iter().map(index_to_wire).collect(),
    tier_policy: tier_to_wire(meta.tier_policy),
    rls: meta.rls,
    force_rls: meta.force_rls,
    owner: meta.owner.get(),
    ext_li: ext_wire_li,
  };
  let body = icode::encode(&wire);
  let frame_payload_len = OBJ_HEADER_EXT_LEN
    .checked_add(body.len())
    .and_then(|n| n.checked_add(AAD_TAG_LEN))
    .ok_or(Error::CorruptValue)?;
  let mut frame_payload = Vec::with_capacity(frame_payload_len);
  frame_payload.extend_from_slice(&meta.table_version.to_le_bytes());
  frame_payload.extend_from_slice(&catalog_epoch.to_le_bytes());
  frame_payload.extend_from_slice(&body);
  let tag_pos = body.len();
  frame_payload.resize(frame_payload_len, 0);
  let aad_crc = table_aad_crc(
    &frame_payload[OBJ_HEADER_EXT_LEN..],
    tag_pos,
    keyspace_id,
    meta.org_id.get(),
    meta.db_id.get(),
    meta.schema_id.get(),
    meta.table_id.get(),
  )?;
  frame_payload[OBJ_HEADER_EXT_LEN + tag_pos..].copy_from_slice(&aad_crc.to_le_bytes());
  encode_frame(
    FrameSpec {
      magic: OBJ_HEADER_MAGIC,
      format_ver: OBJ_HEADER_FORMAT_VER,
      checksum_alg: ChecksumAlg::Crc32c,
      comp_alg: CompAlg::Raw,
      enc_alg: EncAlg::None,
      ext_hdr_words: OBJ_EXT_HDR_WORDS,
      compat_flags: 0,
      incompat_flags: OBJ_INCOMPAT_FLAGS,
    },
    &frame_payload,
  )
  .map_err(|_| Error::CorruptValue)
}

fn decode_verified_body(raw: &[u8]) -> Result<(ObjHeader, &[u8])> {
  let frame = decode_frame(
    raw,
    Some(OBJ_HEADER_MAGIC),
    OBJ_INCOMPAT_FLAGS,
    MAX_OBJ_PAYLOAD_BYTES,
  )
  .map_err(|_| Error::CorruptValue)?;
  let ext = frame
    .payload
    .get(..OBJ_HEADER_EXT_LEN)
    .ok_or(Error::CorruptValue)?;
  let header = ObjHeader::from_anyframe(frame.hdr, ext)?;
  let body_and_tag = frame
    .payload
    .get(OBJ_HEADER_EXT_LEN..)
    .ok_or(Error::CorruptValue)?;
  if body_and_tag.len() <= AAD_TAG_LEN {
    return Err(Error::CorruptValue);
  }
  Ok((header, body_and_tag))
}

/// Decodes and validates the versioned [`ObjHeader`] and payload integrity, returning `table_version`.
pub(crate) fn decode_table_version(raw: &[u8]) -> Result<u64> {
  let (header, _) = decode_verified_body(raw)?;
  Ok(header.table_version)
}

/// Decodes one table descriptor, ignoring any optional dialect extension.
pub(crate) fn decode_table_meta(raw: &[u8]) -> Result<TableMeta> {
  Ok(decode_table_meta_inner(None, raw)?.1)
}

/// Decodes one table descriptor while enforcing expected `(keyspace_id, org_id, db_id, schema_id, table_id)` AAD.
pub(crate) fn decode_table_meta_for(
  keyspace_id: KeyspaceId,
  org_id: OrgId,
  db_id: DatabaseId,
  schema_id: SchemaId,
  table_id: TableId,
  raw: &[u8],
) -> Result<TableMeta> {
  Ok(decode_table_meta_inner(Some((keyspace_id, org_id, db_id, schema_id, table_id)), raw)?.1)
}

/// Decodes one table descriptor together with its optional dialect extensions.
pub(crate) fn decode_table_meta_ext(raw: &[u8]) -> Result<(TableMeta, TableExtList)> {
  let (_, meta, ext_li) = decode_table_meta_inner(None, raw)?;
  Ok((meta, ext_li))
}

/// Decodes one table descriptor and extensions while enforcing expected table AAD.
pub(crate) fn decode_table_meta_ext_for(
  keyspace_id: KeyspaceId,
  org_id: OrgId,
  db_id: DatabaseId,
  schema_id: SchemaId,
  table_id: TableId,
  raw: &[u8],
) -> Result<(TableMeta, TableExtList)> {
  let (_, meta, ext_li) =
    decode_table_meta_inner(Some((keyspace_id, org_id, db_id, schema_id, table_id)), raw)?;
  Ok((meta, ext_li))
}

/// Decodes one table descriptor, its dialect extensions, and the catalog epoch in one pass.
pub(crate) fn decode_table_meta_ext_epoch(raw: &[u8]) -> Result<(TableMeta, TableExtList, u64)> {
  let (header, meta, ext_li) = decode_table_meta_inner(None, raw)?;
  Ok((meta, ext_li, header.catalog_epoch))
}

/// Decodes one table descriptor, extensions, and catalog epoch while enforcing expected table AAD.
pub(crate) fn decode_table_meta_ext_epoch_for(
  keyspace_id: KeyspaceId,
  org_id: OrgId,
  db_id: DatabaseId,
  schema_id: SchemaId,
  table_id: TableId,
  raw: &[u8],
) -> Result<(TableMeta, TableExtList, u64)> {
  let (header, meta, ext_li) =
    decode_table_meta_inner(Some((keyspace_id, org_id, db_id, schema_id, table_id)), raw)?;
  Ok((meta, ext_li, header.catalog_epoch))
}

type ExpectedTableAad = (KeyspaceId, OrgId, DatabaseId, SchemaId, TableId);

fn decode_table_meta_inner(
  expected: Option<ExpectedTableAad>,
  raw: &[u8],
) -> Result<(ObjHeader, TableMeta, TableExtList)> {
  let (header, body_and_tag) = decode_verified_body(raw)?;
  let tag_pos = body_and_tag
    .len()
    .checked_sub(AAD_TAG_LEN)
    .ok_or(Error::CorruptValue)?;
  let (body_raw, tag_raw) = body_and_tag.split_at(tag_pos);
  let stored_tag = u32::from_le_bytes(tag_raw.try_into().map_err(|_| Error::CorruptValue)?);
  let w: TableWireDec = decode_icode(body_raw)?;
  let keyspace_id = match expected {
    Some((ks, org, db, schema, tid)) => {
      if w.org_id != org.get()
        || w.db_id != db.get()
        || w.schema_id != schema.get()
        || w.table_id != tid.get()
      {
        return Err(Error::CorruptValue);
      }
      ks
    }
    None => KeyspaceId::DEFAULT,
  };
  let actual_tag = table_aad_crc(
    body_and_tag,
    tag_pos,
    keyspace_id,
    w.org_id,
    w.db_id,
    w.schema_id,
    w.table_id,
  )?;
  if actual_tag != stored_tag {
    return Err(Error::CorruptValue);
  }
  let replica_identity =
    ReplicaIdentity::from_repr(w.replica_identity).ok_or(Error::CorruptValue)?;
  let mut column_li = Vec::with_capacity(w.column_li.len());
  for col in w.column_li {
    column_li.push(column_from_wire(col)?);
  }
  let mut constraint_li = Vec::with_capacity(w.constraint_li.len());
  for c in w.constraint_li {
    constraint_li.push(constraint_from_wire(c)?);
  }
  let mut foreign_key_li = Vec::with_capacity(w.foreign_key_li.len());
  for fk in w.foreign_key_li {
    foreign_key_li.push(foreign_key_from_wire(fk)?);
  }
  let mut index_li = Vec::with_capacity(w.index_li.len());
  for idx in w.index_li {
    index_li.push(index_from_wire(idx)?);
  }
  let tier_policy = tier_from_wire(w.tier_policy)?;
  let mut ext_li = Vec::with_capacity(w.ext_li.len());
  for ext in w.ext_li {
    ext_li.push(ext_from_wire(ext)?);
  }
  let ext_li = TableExtList { ext_li };
  let meta = TableMeta {
    org_id: OrgId::new(w.org_id),
    db_id: DatabaseId::new(w.db_id),
    schema_id: SchemaId::new(w.schema_id),
    table_id: TableId::new(w.table_id),
    name: LocalHipStr::from(w.name),
    pg_oid: w.pg_oid,
    phys_table_id: w.phys_table_id,
    temporary: w.temporary,
    unlogged: w.unlogged,
    replica_identity,
    replica_identity_index_id: w.replica_identity_index_id.map(IndexId::new),
    relallfrozen: w.relallfrozen,
    table_version: header.table_version,
    identity_col: w.identity_col.map(ColId::new),
    column_li,
    constraint_li,
    foreign_key_li,
    index_li,
    tier_policy,
    rls: w.rls,
    force_rls: w.force_rls,
    owner: RoleId::new(w.owner),
  };
  let _layout = meta.handle_layout()?;
  Ok((header, meta, ext_li))
}
