//! Table, column, index, foreign-key and dialect-extension codec.

use core::num::NonZeroU32;

use super::*;

/// Tags decoded by the table envelope.
const TABLE_TLV_LI: [u16; 7] = [
  TAG_VALUE_BODY,
  TAG_PG_TABLE_EXT,
  TAG_MARIADB_TABLE_EXT,
  TAG_ORACLE_TABLE_EXT,
  TAG_ENUM_OID_EXT,
  TAG_PARTITION_EXT,
  TAG_NON_FINITE_NUMERIC_EXT,
];

/// Encodes one table descriptor with no dialect extension.
pub(crate) fn encode_table_meta(meta: &TableMeta, catalog_epoch: u64) -> Result<Vec<u8>> {
  encode_table_body(meta, catalog_epoch, &TableExtList::default())
}

/// Encodes one table descriptor together with its dialect extension records.
pub(crate) fn encode_table_meta_with_ext(
  meta: &TableMeta,
  catalog_epoch: u64,
  ext_li: &TableExtList,
) -> Result<Vec<u8>> {
  encode_table_body(meta, catalog_epoch, ext_li)
}

/// Encodes the canonical fixed body plus the optional TLV trailer.
///
/// The [`ObjHeader`] prefix stays first so the CDC path decodes the published
/// version and epoch without materializing the body. The rest of the value is
/// one envelope whose critical body item carries the fixed descriptor and
/// whose optional items carry the dialect extensions.
fn encode_table_body(
  meta: &TableMeta,
  catalog_epoch: u64,
  ext_li: &TableExtList,
) -> Result<Vec<u8>> {
  let header = ObjHeader {
    table_version: meta.table_version,
    catalog_epoch,
  }
  .encode();
  let mut w = wire::Writer::with_capacity(256);
  w.u64(meta.org_id.get());
  w.u64(meta.db_id.get());
  w.u64(meta.schema_id.get());
  w.u64(meta.table_id.get());
  w.text(meta.name.as_str())?;
  w.u32(meta.pg_oid);
  w.i64(meta.phys_table_id);
  match meta.scope_id {
    Some(scope) => {
      w.u8(1);
      w.u64(scope.get());
    }
    None => w.u8(0),
  }
  w.u8(u8::from(meta.temporary));
  w.u8(u8::from(meta.unlogged));
  w.u8(meta.replica_identity as u8);
  match meta.replica_identity_index_id {
    Some(index_id) => {
      w.u8(1);
      w.u64(index_id.get());
    }
    None => w.u8(0),
  }
  w.i64(meta.relallfrozen);
  match meta.identity_col {
    Some(col_id) => {
      w.u8(1);
      w.u32(col_id.get());
    }
    None => w.u8(0),
  }
  w.u32(u32::try_from(meta.column_li.len()).map_err(|_| Error::CorruptValue)?);
  for column in &meta.column_li {
    encode_column(&mut w, column)?;
  }
  w.u32(u32::try_from(meta.constraint_li.len()).map_err(|_| Error::CorruptValue)?);
  for constraint in &meta.constraint_li {
    encode_constraint(&mut w, constraint)?;
  }
  w.u32(u32::try_from(meta.foreign_key_li.len()).map_err(|_| Error::CorruptValue)?);
  for foreign in &meta.foreign_key_li {
    encode_foreign_key(&mut w, foreign)?;
  }
  w.u32(u32::try_from(meta.index_li.len()).map_err(|_| Error::CorruptValue)?);
  for index in &meta.index_li {
    encode_index(&mut w, index)?;
  }
  encode_tier(&mut w, meta.tier_policy);
  w.u8(u8::from(meta.rls));
  w.u8(u8::from(meta.force_rls));
  w.u64(meta.owner.get());
  let mut envelope = wire::EnvelopeWriter::new(FORMAT, 0);
  envelope.tlv(wire::tlv_critical(TAG_VALUE_BODY), &w.buf)?;
  encode_table_ext_li(&mut envelope, ext_li, meta)?;
  let sealed = envelope.finish()?;
  let mut out = Vec::with_capacity(OBJ_HEADER_LEN + sealed.len());
  out.extend_from_slice(&header);
  out.extend_from_slice(&sealed);
  Ok(out)
}

/// Appends every optional dialect extension as one TLV item, letting the
/// shared envelope carry its own length.
fn encode_table_ext_li(
  envelope: &mut wire::EnvelopeWriter,
  ext_li: &TableExtList,
  meta: &TableMeta,
) -> Result<()> {
  for ext in &ext_li.ext_li {
    // The enum binding is always re-derived from the column descriptors, so a
    // stale copy in the caller's list is never written twice.
    if !matches!(ext, TableExt::EnumOid(_)) {
      encode_one_ext(envelope, ext)?;
    }
  }
  if meta.column_li.iter().any(|col| col.enum_type_oid.is_some()) {
    encode_enum_oid_li(envelope, meta)?;
  }
  if meta
    .column_li
    .iter()
    .any(|col| col.has_non_finite_numeric)
  {
    encode_non_finite_numeric_li(envelope, meta)?;
  }
  Ok(())
}

/// Appends the `has_non_finite_numeric` column list when any column is marked.
fn encode_non_finite_numeric_li(
  envelope: &mut wire::EnvelopeWriter,
  meta: &TableMeta,
) -> Result<()> {
  let mut payload = wire::Writer::with_capacity(8);
  let cnt = meta
    .column_li
    .iter()
    .filter(|col| col.has_non_finite_numeric)
    .count();
  payload.u32(u32::try_from(cnt).map_err(|_| Error::CorruptValue)?);
  for col in &meta.column_li {
    if col.has_non_finite_numeric {
      payload.u32(col.col_id.get());
    }
  }
  envelope.tlv(TAG_NON_FINITE_NUMERIC_EXT, &payload.buf)?;
  Ok(())
}

/// Appends the enum binding record straight from the column descriptors.
///
/// Writing the list inline avoids building a temporary [`EnumOidExt`] (and its
/// heap buffer) on every table encode.
fn encode_enum_oid_li(envelope: &mut wire::EnvelopeWriter, meta: &TableMeta) -> Result<()> {
  let mut payload = wire::Writer::with_capacity(8);
  let cnt = meta
    .column_li
    .iter()
    .filter(|col| col.enum_type_oid.is_some())
    .count();
  payload.u32(u32::try_from(cnt).map_err(|_| Error::CorruptValue)?);
  for col in &meta.column_li {
    if let Some(oid) = col.enum_type_oid {
      payload.u32(col.col_id.get());
      payload.u32(oid);
    }
  }
  envelope.tlv(TAG_ENUM_OID_EXT, &payload.buf)?;
  Ok(())
}

/// Appends one dialect extension record through the envelope.
fn encode_one_ext(envelope: &mut wire::EnvelopeWriter, ext: &TableExt) -> Result<()> {
  let tag = match ext {
    TableExt::Pg(_) => TAG_PG_TABLE_EXT,
    TableExt::MariaDb(_) => TAG_MARIADB_TABLE_EXT,
    TableExt::Oracle(_) => TAG_ORACLE_TABLE_EXT,
    TableExt::EnumOid(_) => TAG_ENUM_OID_EXT,
    TableExt::Partition(_) => TAG_PARTITION_EXT,
  };
  let mut w = wire::Writer::with_capacity(32);
  match ext {
    TableExt::Pg(pg) => {
      w.raw(&pg.reloption_raw)?;
      w.u32(pg.toast_rel_id);
    }
    TableExt::MariaDb(mdb) => {
      w.text(mdb.engine.as_str())?;
      w.u8(mdb.row_format);
      w.text(mdb.charset.as_str())?;
      w.text(mdb.collate.as_str())?;
    }
    TableExt::Oracle(oracle) => {
      w.text(oracle.tablespace.as_str())?;
      w.u64(oracle.pdb_id);
      w.u8(u8::from(oracle.compress));
      w.u16(oracle.parallel_degree);
    }
    TableExt::EnumOid(enum_ext) => {
      w.u32(u32::try_from(enum_ext.entry_li.len()).map_err(|_| Error::CorruptValue)?);
      for (col_id, oid) in &enum_ext.entry_li {
        w.u32(col_id.get());
        w.u32(*oid);
      }
    }
    TableExt::Partition(part) => {
      w.u8(part.strategy);
      w.u32(part.hash_modulus);
      w.u32(u32::try_from(part.key_col_li.len()).map_err(|_| Error::CorruptValue)?);
      for col_id in &part.key_col_li {
        w.u32(col_id.get());
      }
      w.u8(1);
      w.raw(part.tree_raw.as_slice())?;
      w.u64(part.schema_epoch);
    }
  }
  envelope.tlv(tag, &w.buf)?;
  Ok(())
}

/// Decodes one dialect extension payload.
fn decode_one_ext(tag: u16, payload: &[u8]) -> Result<TableExt> {
  let mut payload = wire::Reader::new(payload);
  let ext = match tag {
    TAG_PG_TABLE_EXT => {
      let reloption_raw = payload.raw()?.to_vec();
      let toast_rel_id = payload.u32()?;
      TableExt::Pg(PgTableExt {
        reloption_raw,
        toast_rel_id,
      })
    }
    TAG_MARIADB_TABLE_EXT => TableExt::MariaDb(MariaDbTableExt {
      engine: payload.text()?,
      row_format: payload.u8()?,
      charset: payload.text()?,
      collate: payload.text()?,
    }),
    TAG_ORACLE_TABLE_EXT => TableExt::Oracle(OracleTableExt {
      tablespace: payload.text()?,
      pdb_id: payload.u64()?,
      compress: read_bool(&mut payload)?,
      parallel_degree: payload.u16()?,
    }),
    TAG_ENUM_OID_EXT => {
      let entry_n = bounded_len(payload.u32()?, payload.remaining(), ENUM_ENTRY_WIRE)?;
      let mut entry_li = Vec::with_capacity(entry_n);
      for _ in 0..entry_n {
        entry_li.push((ColId::new(payload.u32()?), payload.u32()?));
      }
      TableExt::EnumOid(EnumOidExt { entry_li })
    }
    TAG_PARTITION_EXT => {
      let strategy = payload.u8()?;
      let hash_modulus = payload.u32()?;
      let key_n = bounded_len(payload.u32()?, payload.remaining(), COL_ID_WIRE)?;
      let mut key_col_li = Vec::with_capacity(key_n);
      for _ in 0..key_n {
        key_col_li.push(ColId::new(payload.u32()?));
      }
      let has_tree = read_bool(&mut payload)?;
      let tree_raw = if has_tree {
        payload.raw()?.to_vec()
      } else {
        Vec::new()
      };
      let schema_epoch = payload.u64()?;
      TableExt::Partition(PartitionMeta {
        strategy,
        hash_modulus,
        key_col_li,
        tree_raw,
        schema_epoch,
      })
    }
    _ => return Err(Error::CorruptValue),
  };
  if !payload.is_empty() {
    return Err(Error::CorruptValue);
  }
  Ok(ext)
}

/// Appends the 26-byte tier trailer.
fn encode_tier(w: &mut wire::Writer, policy: TierPolicy) {
  w.u8(policy.tier.as_u8());
  w.u8(policy.write_policy.as_u8());
  w.u64(policy.cold_after_sec);
  w.u64(policy.cold_watermark_ts.get());
  w.u64(policy.cold_epoch.get());
}

/// Decodes the 26-byte tier trailer.
fn decode_tier(r: &mut wire::Reader<'_>) -> Result<TierPolicy> {
  let tier = StorageTier::from_u8(r.u8()?).ok_or(Error::CorruptValue)?;
  let write_policy = TierWritePolicy::from_u8(r.u8()?).ok_or(Error::CorruptValue)?;
  Ok(TierPolicy {
    tier,
    write_policy,
    cold_after_sec: r.u64()?,
    cold_watermark_ts: Tso::new(r.u64()?),
    cold_epoch: StorageEpoch::new(r.u64()?),
  })
}

/// Decodes only the object header and returns the published table version.
///
/// Reading a version never needs the column, constraint, index or extension
/// payloads, so a fence check avoids materializing the whole descriptor. The
/// envelope version is still validated: a value written by a different format
/// must fail here instead of reaching a full decode.
pub(crate) fn decode_table_version(raw: &[u8]) -> Result<u64> {
  let header = ObjHeader::decode(raw)?;
  // The envelope version is the first byte after the object header, so a
  // version probe never parses the descriptor body.
  if raw.get(OBJ_HEADER_LEN).copied() != Some(FORMAT) {
    return Err(Error::CorruptValue);
  }
  Ok(header.table_version)
}

/// Decodes one table descriptor, ignoring any optional dialect extension.
pub(crate) fn decode_table_meta(raw: &[u8]) -> Result<TableMeta> {
  Ok(decode_table_meta_inner(raw)?.1)
}

/// Decodes one table descriptor together with its optional dialect extensions.
pub(crate) fn decode_table_meta_ext(raw: &[u8]) -> Result<(TableMeta, TableExtList)> {
  let (_, meta, ext_li) = decode_table_meta_inner(raw)?;
  Ok((meta, ext_li))
}

/// Decodes one table descriptor, its dialect extensions and the catalog epoch
/// it was published under in a single pass.
pub(crate) fn decode_table_meta_ext_epoch(raw: &[u8]) -> Result<(TableMeta, TableExtList, u64)> {
  let (header, meta, ext_li) = decode_table_meta_inner(raw)?;
  Ok((meta, ext_li, header.catalog_epoch))
}

/// Decodes the fixed body plus the optional TLV trailer.
fn decode_table_meta_inner(raw: &[u8]) -> Result<(ObjHeader, TableMeta, TableExtList)> {
  let header = ObjHeader::decode(raw)?;
  let mut envelope =
    wire::EnvelopeReader::parse(raw.get(OBJ_HEADER_LEN..).ok_or(Error::CorruptValue)?)?;
  envelope.expect_ver(FORMAT)?;
  let mut body = None;
  let mut ext_li = Vec::new();
  let mut non_finite_col_li = Vec::new();
  while let Some(item) = envelope.next_tlv(&TABLE_TLV_LI)? {
    match item.id() {
      TAG_VALUE_BODY if body.replace(item.payload()).is_none() => {}
      TAG_VALUE_BODY => return Err(Error::CorruptValue),
      TAG_NON_FINITE_NUMERIC_EXT => {
        let mut payload = wire::Reader::new(item.payload());
        let cnt = bounded_len(payload.u32()?, payload.remaining(), COL_ID_WIRE)?;
        for _ in 0..cnt {
          non_finite_col_li.push(ColId::new(payload.u32()?));
        }
        if !payload.is_empty() {
          return Err(Error::CorruptValue);
        }
      }
      tag => ext_li.push(decode_one_ext(tag, item.payload())?),
    }
  }
  let mut r = wire::Reader::new(body.ok_or(Error::CorruptValue)?);
  let org_id = OrgId::new(r.u64()?);
  let db_id = DatabaseId::new(r.u64()?);
  let schema_id = SchemaId::new(r.u64()?);
  let table_id = TableId::new(r.u64()?);
  let name = r.text()?;
  let pg_oid = r.u32()?;
  let phys_table_id = r.i64()?;
  let scope_id = match r.u8()? {
    0 => None,
    1 => Some(ScopeId::new(r.u64()?)),
    _ => return Err(Error::CorruptValue),
  };
  let temporary = read_bool(&mut r)?;
  let unlogged = read_bool(&mut r)?;
  let replica_identity = ReplicaIdentity::from_repr(r.u8()?).ok_or(Error::CorruptValue)?;
  let replica_identity_index_id = match r.u8()? {
    0 => None,
    1 => Some(IndexId::new(r.u64()?)),
    _ => return Err(Error::CorruptValue),
  };
  let relallfrozen = r.i64()?;
  let identity_col = match r.u8()? {
    0 => None,
    1 => Some(ColId::new(r.u32()?)),
    _ => return Err(Error::CorruptValue),
  };
  let column_n = bounded_len(r.u32()?, r.remaining(), COLUMN_MIN_WIRE)?;
  let mut column_li = Vec::with_capacity(column_n);
  for _ in 0..column_n {
    column_li.push(decode_column(&mut r)?);
  }
  let constraint_n = bounded_len(r.u32()?, r.remaining(), CONSTRAINT_MIN_WIRE)?;
  let mut constraint_li = Vec::with_capacity(constraint_n);
  for _ in 0..constraint_n {
    constraint_li.push(decode_constraint(&mut r)?);
  }
  let foreign_n = bounded_len(r.u32()?, r.remaining(), FOREIGN_KEY_MIN_WIRE)?;
  let mut foreign_key_li = Vec::with_capacity(foreign_n);
  for _ in 0..foreign_n {
    foreign_key_li.push(decode_foreign_key(&mut r)?);
  }
  let index_n = bounded_len(r.u32()?, r.remaining(), INDEX_MIN_WIRE)?;
  let mut index_li = Vec::with_capacity(index_n);
  for _ in 0..index_n {
    index_li.push(decode_index(&mut r)?);
  }
  if r.remaining() < TIER_TRAILER_LEN {
    return Err(Error::CorruptValue);
  }
  let tier_policy = decode_tier(&mut r)?;
  let rls = read_bool(&mut r)?;
  let force_rls = read_bool(&mut r)?;
  let owner = RoleId::new(r.u64()?);
  if !r.is_empty() {
    return Err(Error::CorruptValue);
  }
  let ext_li = TableExtList { ext_li };
  if let Some(enum_ext) = ext_li.enum_oid() {
    for (col_id, oid) in &enum_ext.entry_li {
      if let Some(column) = column_li.iter_mut().find(|column| column.col_id == *col_id) {
        column.enum_type_oid = Some(*oid);
      }
    }
  }
  for col_id in non_finite_col_li {
    if let Some(column) = column_li.iter_mut().find(|column| column.col_id == col_id) {
      column.has_non_finite_numeric = true;
    }
  }
  let meta = TableMeta {
    org_id,
    db_id,
    schema_id,
    table_id,
    name,
    pg_oid,
    phys_table_id,
    scope_id,
    temporary,
    unlogged,
    replica_identity,
    replica_identity_index_id,
    relallfrozen,
    table_version: header.table_version,
    identity_col,
    column_li,
    constraint_li,
    foreign_key_li,
    index_li,
    tier_policy,
    rls,
    force_rls,
    owner,
  };
  let _ = meta.handle_layout()?;
  Ok((header, meta, ext_li))
}

pub fn encode_column(w: &mut wire::Writer, column: &ColumnMeta) -> Result<()> {
  w.u32(column.col_id.get());
  w.text(column.name.as_str())?;
  w.u32(column.pg_type.type_id());
  match column.elem_type {
    Some(elem) => {
      w.u8(1);
      w.u32(elem.type_id());
    }
    None => w.u8(0),
  }
  w.i32(column.typmod);
  w.u8(u8::from(column.not_null));
  match &column.default_val {
    Some(value) => {
      w.u8(1);
      encode_datum(w, value)?;
    }
    None => w.u8(0),
  }
  match &column.missing_val {
    Some(value) => {
      w.u8(1);
      encode_datum(w, value)?;
    }
    None => w.u8(0),
  }
  w.u8(column.attgenerated as u8);
  w.u8(u8::from(column.dropped));
  w.u8(column.state.as_u8());
  Ok(())
}

pub fn decode_column(r: &mut wire::Reader<'_>) -> Result<ColumnMeta> {
  let col_id = ColId::new(r.u32()?);
  let name = r.text()?;
  let pg_type = SqlType::from_type_id(r.u32()?).ok_or(Error::CorruptValue)?;
  let elem_type = match r.u8()? {
    0 => None,
    1 => Some(SqlType::from_type_id(r.u32()?).ok_or(Error::CorruptValue)?),
    _ => return Err(Error::CorruptValue),
  };
  let typmod = r.i32()?;
  let not_null = read_bool(r)?;
  let default_val = match r.u8()? {
    0 => None,
    1 => Some(decode_datum(r)?),
    _ => return Err(Error::CorruptValue),
  };
  let missing_val = match r.u8()? {
    0 => None,
    1 => Some(decode_datum(r)?),
    _ => return Err(Error::CorruptValue),
  };
  let attgenerated = GeneratedKind::from_repr(r.u8()?).ok_or(Error::CorruptValue)?;
  let dropped = read_bool(r)?;
  let state = SchemaState::from_repr(r.u8()?).ok_or(Error::CorruptValue)?;
  Ok(ColumnMeta {
    col_id,
    name,
    pg_type,
    elem_type,
    typmod,
    not_null,
    default_val,
    missing_val,
    attgenerated,
    dropped,
    enum_type_oid: None,
    state,
    has_non_finite_numeric: false,
  })
}

fn encode_constraint(w: &mut wire::Writer, constraint: &ConstraintMeta) -> Result<()> {
  w.text(constraint.name.as_str())?;
  w.u32(constraint.pg_oid.get());
  w.u8(constraint.kind as u8);
  w.u8(u8::from(constraint.conenforced));
  w.u8(u8::from(constraint.convalidated));
  w.u8(u8::from(constraint.conperiod));
  w.u32(u32::try_from(constraint.col_li.len()).map_err(|_| Error::CorruptValue)?);
  for column in &constraint.col_li {
    w.u32(column.get());
  }
  w.opt_raw(constraint.expr_raw.as_deref())?;
  Ok(())
}

fn decode_constraint(r: &mut wire::Reader<'_>) -> Result<ConstraintMeta> {
  let name = r.text()?;
  let pg_oid = NonZeroU32::new(r.u32()?).ok_or(Error::CorruptValue)?;
  let kind = ConstraintKind::from_repr(r.u8()?).ok_or(Error::CorruptValue)?;
  let conenforced = read_bool(r)?;
  let convalidated = read_bool(r)?;
  let conperiod = read_bool(r)?;
  let column_n = bounded_len(r.u32()?, r.remaining(), COL_ID_WIRE)?;
  let mut col_li = Vec::with_capacity(column_n);
  for _ in 0..column_n {
    col_li.push(ColId::new(r.u32()?));
  }
  let expr_raw = r.opt_raw()?;
  Ok(ConstraintMeta {
    name,
    pg_oid,
    kind,
    conenforced,
    convalidated,
    conperiod,
    col_li,
    expr_raw,
  })
}

fn encode_foreign_key(w: &mut wire::Writer, foreign: &ForeignKeyMeta) -> Result<()> {
  w.text(foreign.name.as_str())?;
  w.u32(foreign.pg_oid);
  w.u64(foreign.ref_schema_id.get());
  w.u64(foreign.ref_table_id.get());
  w.u32(u32::try_from(foreign.col_li.len()).map_err(|_| Error::CorruptValue)?);
  for column in &foreign.col_li {
    w.u32(column.get());
  }
  w.u32(u32::try_from(foreign.ref_col_li.len()).map_err(|_| Error::CorruptValue)?);
  for column in &foreign.ref_col_li {
    w.u32(column.get());
  }
  w.u8(foreign.on_delete as u8);
  w.u8(foreign.on_update as u8);
  w.u8(foreign.match_type as u8);
  w.u8(u8::from(foreign.deferrable));
  w.u8(u8::from(foreign.initially_deferred));
  Ok(())
}

fn decode_foreign_key(r: &mut wire::Reader<'_>) -> Result<ForeignKeyMeta> {
  let name = r.text()?;
  let pg_oid = r.u32()?;
  let ref_schema_id = SchemaId::new(r.u64()?);
  let ref_table_id = TableId::new(r.u64()?);
  let col_n = bounded_len(r.u32()?, r.remaining(), COL_ID_WIRE)?;
  let mut col_li = Vec::with_capacity(col_n);
  for _ in 0..col_n {
    col_li.push(ColId::new(r.u32()?));
  }
  let ref_n = bounded_len(r.u32()?, r.remaining(), COL_ID_WIRE)?;
  let mut ref_col_li = Vec::with_capacity(ref_n);
  for _ in 0..ref_n {
    ref_col_li.push(ColId::new(r.u32()?));
  }
  let on_delete = FkAction::from_repr(r.u8()?).ok_or(Error::CorruptValue)?;
  let on_update = FkAction::from_repr(r.u8()?).ok_or(Error::CorruptValue)?;
  let match_type = FkMatch::from_repr(r.u8()?).ok_or(Error::CorruptValue)?;
  let deferrable = read_bool(r)?;
  let initially_deferred = read_bool(r)?;
  Ok(ForeignKeyMeta {
    name,
    pg_oid,
    ref_schema_id,
    ref_table_id,
    col_li,
    ref_col_li,
    on_delete,
    on_update,
    match_type,
    deferrable,
    initially_deferred,
  })
}

/// Encodes one index descriptor into the shared catalog wire format.
pub fn encode_index(w: &mut wire::Writer, index: &IndexMeta) -> Result<()> {
  w.u64(index.index_id.get());
  w.text(index.name.as_str())?;
  w.u32(index.pg_oid);
  w.u32(u32::try_from(index.key_col_li.len()).map_err(|_| Error::CorruptValue)?);
  for column in &index.key_col_li {
    w.u32(column.get());
  }
  w.u32(u32::try_from(index.key_attr_li.len()).map_err(|_| Error::CorruptValue)?);
  for attr in &index.key_attr_li {
    w.text(attr.collation.as_str())?;
    w.text(attr.opclass.as_str())?;
  }
  w.u32(u32::try_from(index.include_col_li.len()).map_err(|_| Error::CorruptValue)?);
  for column in &index.include_col_li {
    w.u32(column.get());
  }
  w.u8(u8::from(index.unique));
  w.u8(u8::from(index.nulls_not_distinct));
  w.opt_raw(index.expr_raw.as_deref())?;
  w.opt_raw(index.pred_raw.as_deref())?;
  w.u8(index.state.as_u8());
  w.u8(index.kind.tag());
  w.raw(index.kind.raw())?;
  Ok(())
}

/// Decodes one index descriptor from the shared catalog wire format.
pub fn decode_index(r: &mut wire::Reader<'_>) -> Result<IndexMeta> {
  let index_id = IndexId::new(r.u64()?);
  let name = r.text()?;
  let pg_oid = r.u32()?;
  let key_n = bounded_len(r.u32()?, r.remaining(), COL_ID_WIRE)?;
  let mut key_col_li = Vec::with_capacity(key_n);
  for _ in 0..key_n {
    key_col_li.push(ColId::new(r.u32()?));
  }
  let attr_n = bounded_len(r.u32()?, r.remaining(), 8)?;
  let mut key_attr_li = Vec::with_capacity(attr_n);
  for _ in 0..attr_n {
    let collation = r.text()?;
    let opclass = r.text()?;
    key_attr_li.push(IndexKeyAttr { collation, opclass });
  }
  let include_n = bounded_len(r.u32()?, r.remaining(), COL_ID_WIRE)?;
  let mut include_col_li = Vec::with_capacity(include_n);
  for _ in 0..include_n {
    include_col_li.push(ColId::new(r.u32()?));
  }
  let unique = read_bool(r)?;
  let nulls_not_distinct = read_bool(r)?;
  let expr_raw = r.opt_raw()?;
  let pred_raw = r.opt_raw()?;
  let state = IndexState::from_repr(r.u8()?).ok_or(Error::CorruptValue)?;
  let kind = IndexKind::from_tag_raw(r.u8()?, r.raw()?.to_vec())?;
  Ok(IndexMeta {
    index_id,
    name,
    pg_oid,
    key_col_li,
    key_attr_li,
    include_col_li,
    unique,
    nulls_not_distinct,
    expr_raw,
    pred_raw,
    state,
    kind,
  })
}
