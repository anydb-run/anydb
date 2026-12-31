//! Database, object-level, and schema-diff metadata `icode` codecs.

use anydb_base::TimeoutCeiling;

use super::*;

#[derive(Clone, Copy, Default, icode::Encode, icode::Decode)]
#[icode(default)]
struct TimeoutCeilingWire {
  statement_ms: u64,
  transaction_ms: u64,
  idle_in_txn_ms: u64,
  lock_ms: u64,
  idle_session_ms: u64,
  lock_ttl_cap_ms: u64,
}

impl From<TimeoutCeiling> for TimeoutCeilingWire {
  fn from(c: TimeoutCeiling) -> Self {
    Self {
      statement_ms: c.statement_ms,
      transaction_ms: c.transaction_ms,
      idle_in_txn_ms: c.idle_in_txn_ms,
      lock_ms: c.lock_ms,
      idle_session_ms: c.idle_session_ms,
      lock_ttl_cap_ms: c.lock_ttl_cap_ms,
    }
  }
}

impl From<TimeoutCeilingWire> for TimeoutCeiling {
  fn from(w: TimeoutCeilingWire) -> Self {
    Self {
      statement_ms: w.statement_ms,
      transaction_ms: w.transaction_ms,
      idle_in_txn_ms: w.idle_in_txn_ms,
      lock_ms: w.lock_ms,
      idle_session_ms: w.idle_session_ms,
      lock_ttl_cap_ms: w.lock_ttl_cap_ms,
    }
  }
}

#[derive(icode::Encode)]
struct DatabaseWireRef<'a> {
  pg_oid: u32,
  db_id: u64,
  owner_role_id: u64,
  name: &'a str,
  datlocale: &'a str,
  datlocprovider: u8,
  encoding: i32,
  collate: &'a str,
  ctype: &'a str,
  timeout_ceiling: TimeoutCeilingWire,
  max_conn: u32,
  is_template: bool,
  allow_connections: bool,
  #[icode(default)]
  phys_extent_li: &'a [(i64, i64)],
  #[icode(default)]
  phys_alloc_cursor: i64,
}

#[derive(icode::Decode)]
struct DatabaseWireDec {
  pg_oid: u32,
  db_id: u64,
  owner_role_id: u64,
  name: String,
  datlocale: String,
  datlocprovider: u8,
  encoding: i32,
  collate: String,
  ctype: String,
  timeout_ceiling: TimeoutCeilingWire,
  max_conn: u32,
  is_template: bool,
  allow_connections: bool,
  #[icode(default)]
  phys_extent_li: Vec<(i64, i64)>,
  #[icode(default)]
  phys_alloc_cursor: i64,
}

#[derive(icode::Encode)]
struct MetaObjectWireRef<'a> {
  org_id: u64,
  db_id: u64,
  schema_id: u64,
  object_id: u64,
  name: &'a str,
  pg_oid: u32,
  version: u64,
  #[icode(default)]
  payload: &'a [u8],
}

#[derive(icode::Decode)]
struct MetaObjectWireDec {
  org_id: u64,
  db_id: u64,
  schema_id: u64,
  object_id: u64,
  name: String,
  pg_oid: u32,
  version: u64,
  #[icode(default)]
  payload: Vec<u8>,
}

#[derive(icode::Encode)]
struct SchemaDiffWireRef<'a> {
  version: u64,
  kind: u8,
  org_id: u64,
  db_id: u64,
  schema_id: u64,
  old_schema_id: Option<u64>,
  table_id: u64,
  old_table_id: Option<u64>,
  #[icode(default)]
  payload: &'a [u8],
}

#[derive(icode::Decode)]
struct SchemaDiffWireDec {
  version: u64,
  kind: u8,
  org_id: u64,
  db_id: u64,
  schema_id: u64,
  old_schema_id: Option<u64>,
  table_id: u64,
  old_table_id: Option<u64>,
  #[icode(default)]
  payload: Vec<u8>,
}

/// Encodes one database descriptor using a single `icode` pass.
pub(crate) fn encode_database(meta: &DatabaseMeta) -> Result<Vec<u8>> {
  let datlocprovider =
    u8::try_from(u32::from(meta.datlocprovider)).map_err(|_| Error::CorruptValue)?;
  let extent_li: Vec<(i64, i64)> = meta
    .phys_extent_li
    .iter()
    .map(|e| (e.start_phys_id, e.end_phys_id))
    .collect();
  let wire = DatabaseWireRef {
    pg_oid: meta.pg_oid,
    db_id: meta.db_id.get(),
    owner_role_id: meta.owner_role_id.get(),
    name: meta.name.as_str(),
    datlocale: meta.datlocale.as_str(),
    datlocprovider,
    encoding: meta.encoding,
    collate: meta.collate.as_str(),
    ctype: meta.ctype.as_str(),
    timeout_ceiling: TimeoutCeilingWire::from(meta.timeout_ceiling),
    max_conn: meta.max_conn,
    is_template: meta.is_template,
    allow_connections: meta.allow_connections,
    phys_extent_li: &extent_li,
    phys_alloc_cursor: meta.phys_alloc_cursor,
  };
  Ok(icode::encode(&wire))
}

/// Decodes one database descriptor from `icode`.
pub(crate) fn decode_database(raw: &[u8]) -> Result<DatabaseMeta> {
  let w: DatabaseWireDec = decode_icode(raw)?;
  let datlocprovider = char::from_u32(u32::from(w.datlocprovider)).ok_or(Error::CorruptValue)?;
  let mut phys_extent_li = Vec::with_capacity(w.phys_extent_li.len());
  for (start, end) in w.phys_extent_li {
    phys_extent_li.push(PhysExtent::new(start, end).map_err(|_| Error::CorruptValue)?);
  }
  Ok(DatabaseMeta {
    pg_oid: w.pg_oid,
    db_id: DatabaseId::new(w.db_id),
    owner_role_id: RoleId::new(w.owner_role_id),
    name: LocalHipStr::from(w.name),
    datlocale: LocalHipStr::from(w.datlocale),
    datlocprovider,
    encoding: w.encoding,
    collate: LocalHipStr::from(w.collate),
    ctype: LocalHipStr::from(w.ctype),
    timeout_ceiling: TimeoutCeiling::from(w.timeout_ceiling),
    max_conn: w.max_conn,
    is_template: w.is_template,
    allow_connections: w.allow_connections,
    phys_extent_li,
    phys_alloc_cursor: w.phys_alloc_cursor,
  })
}

/// Encodes one object-level metadata row using a single `icode` pass.
pub(crate) fn encode_meta_object(meta: &MetaObject) -> Result<Vec<u8>> {
  let wire = MetaObjectWireRef {
    org_id: meta.org_id.get(),
    db_id: meta.db_id.get(),
    schema_id: meta.schema_id.get(),
    object_id: meta.object_id,
    name: meta.name.as_str(),
    pg_oid: meta.pg_oid,
    version: meta.version,
    payload: &meta.payload,
  };
  Ok(icode::encode(&wire))
}

/// Decodes one object-level metadata row from `icode`.
pub(crate) fn decode_meta_object(raw: &[u8]) -> Result<MetaObject> {
  let w: MetaObjectWireDec = decode_icode(raw)?;
  Ok(MetaObject {
    org_id: OrgId::new(w.org_id),
    db_id: DatabaseId::new(w.db_id),
    schema_id: SchemaId::new(w.schema_id),
    object_id: w.object_id,
    name: LocalHipStr::from(w.name),
    pg_oid: w.pg_oid,
    version: w.version,
    payload: w.payload,
  })
}

/// Encodes one incremental [`SchemaDiff`] using a single `icode` pass.
pub(crate) fn encode_schema_diff(diff: &SchemaDiff) -> Result<Vec<u8>> {
  let wire = SchemaDiffWireRef {
    version: diff.version,
    kind: diff.kind as u8,
    org_id: diff.org_id.get(),
    db_id: diff.db_id.get(),
    schema_id: diff.schema_id.get(),
    old_schema_id: diff.old_schema_id.map(SchemaId::get),
    table_id: diff.table_id.get(),
    old_table_id: diff.old_table_id.map(TableId::get),
    payload: &diff.payload,
  };
  Ok(icode::encode(&wire))
}

/// Decodes one incremental [`SchemaDiff`] from `icode`.
pub(crate) fn decode_schema_diff(raw: &[u8]) -> Result<SchemaDiff> {
  let w: SchemaDiffWireDec = decode_icode(raw)?;
  let kind = SchemaDiffKind::from_repr(w.kind).ok_or(Error::CorruptValue)?;
  Ok(SchemaDiff {
    version: w.version,
    kind,
    org_id: OrgId::new(w.org_id),
    db_id: DatabaseId::new(w.db_id),
    schema_id: SchemaId::new(w.schema_id),
    old_schema_id: w.old_schema_id.map(SchemaId::new),
    table_id: TableId::new(w.table_id),
    old_table_id: w.old_table_id.map(TableId::new),
    payload: w.payload,
  })
}
