//! Table, column, constraint, index, foreign-key, and dialect-extension `icode` codecs.

use core::num::NonZeroU32;

use super::*;

#[derive(icode::Encode)]
struct ColumnWireRef<'a> {
  col_id: u32,
  name: &'a str,
  pg_type: u32,
  elem_type: Option<u32>,
  typmod: i32,
  not_null: bool,
  default_val: Option<Vec<u8>>,
  missing_val: Option<Vec<u8>>,
  attgenerated: u8,
  dropped: bool,
  state: u8,
  enum_type_oid: Option<u32>,
  has_non_finite_numeric: bool,
}

#[derive(icode::Decode)]
struct ColumnWireDec {
  col_id: u32,
  name: String,
  pg_type: u32,
  elem_type: Option<u32>,
  typmod: i32,
  not_null: bool,
  default_val: Option<Vec<u8>>,
  missing_val: Option<Vec<u8>>,
  attgenerated: u8,
  dropped: bool,
  state: u8,
  enum_type_oid: Option<u32>,
  has_non_finite_numeric: bool,
}

#[derive(icode::Encode)]
struct ConstraintWireRef<'a> {
  name: &'a str,
  pg_oid: u32,
  kind: u8,
  conenforced: bool,
  convalidated: bool,
  conperiod: bool,
  col_li: Vec<u32>,
  expr_raw: Option<&'a [u8]>,
}

#[derive(icode::Decode)]
struct ConstraintWireDec {
  name: String,
  pg_oid: u32,
  kind: u8,
  conenforced: bool,
  convalidated: bool,
  conperiod: bool,
  col_li: Vec<u32>,
  expr_raw: Option<Vec<u8>>,
}

#[derive(icode::Encode)]
struct ForeignKeyWireRef<'a> {
  name: &'a str,
  pg_oid: u32,
  ref_schema_id: u64,
  ref_table_id: u64,
  col_li: Vec<u32>,
  ref_col_li: Vec<u32>,
  on_delete: u8,
  on_update: u8,
  match_type: u8,
  deferrable: bool,
  initially_deferred: bool,
  parent_oid: u32,
}

#[derive(icode::Decode)]
struct ForeignKeyWireDec {
  name: String,
  pg_oid: u32,
  ref_schema_id: u64,
  ref_table_id: u64,
  col_li: Vec<u32>,
  ref_col_li: Vec<u32>,
  on_delete: u8,
  on_update: u8,
  match_type: u8,
  deferrable: bool,
  initially_deferred: bool,
  parent_oid: u32,
}

#[derive(icode::Encode)]
struct IndexKeyAttrWireRef<'a> {
  collation: &'a str,
  opclass: &'a str,
}

#[derive(icode::Decode)]
struct IndexKeyAttrWireDec {
  collation: String,
  opclass: String,
}

#[derive(icode::Encode)]
struct IndexWireRef<'a> {
  index_id: u64,
  name: &'a str,
  pg_oid: u32,
  key_col_li: Vec<u32>,
  key_attr_li: Vec<IndexKeyAttrWireRef<'a>>,
  include_col_li: Vec<u32>,
  unique: bool,
  nulls_not_distinct: bool,
  expr_raw: Option<&'a [u8]>,
  pred_raw: Option<&'a [u8]>,
  state: u8,
  kind_tag: u8,
  kind_raw: &'a [u8],
}

#[derive(icode::Decode)]
struct IndexWireDec {
  index_id: u64,
  name: String,
  pg_oid: u32,
  key_col_li: Vec<u32>,
  key_attr_li: Vec<IndexKeyAttrWireDec>,
  include_col_li: Vec<u32>,
  unique: bool,
  nulls_not_distinct: bool,
  expr_raw: Option<Vec<u8>>,
  pred_raw: Option<Vec<u8>>,
  state: u8,
  kind_tag: u8,
  kind_raw: Vec<u8>,
}

#[derive(Clone, Copy, Default, icode::Encode, icode::Decode)]
struct TierPolicyWire {
  tier: u8,
  write_policy: u8,
  cold_after_sec: u64,
  cold_watermark_ts: u64,
  cold_epoch: u64,
}

#[derive(icode::Encode)]
enum TableExtWireRef<'a> {
  Pg {
    reloption_raw: &'a [u8],
    toast_rel_id: u32,
  },
  MariaDb {
    engine: &'a str,
    row_format: u8,
    charset: &'a str,
    collate: &'a str,
  },
  Oracle {
    tablespace: &'a str,
    pdb_id: u64,
    compress: bool,
    parallel_degree: u16,
  },
  /// Reserved legacy unversioned partition tag. Never encoded; it keeps
  /// `PartitionV2` on wire tag `4`.
  ReservedPartition,
  PartitionV2 {
    strategy: u8,
    hash_modulus: u32,
    key_col_li: Vec<u32>,
    tree_raw: &'a [u8],
    schema_epoch: u64,
    hash_algo_version: u16,
    hash_layout_id: u16,
  },
}

// Keep the reserved variant live in type checks without ever encoding it.
const _: fn() -> TableExtWireRef<'static> = || TableExtWireRef::ReservedPartition;

#[derive(icode::Decode)]
enum TableExtWireDec {
  Pg {
    reloption_raw: Vec<u8>,
    toast_rel_id: u32,
  },
  MariaDb {
    engine: String,
    row_format: u8,
    charset: String,
    collate: String,
  },
  Oracle {
    tablespace: String,
    pdb_id: u64,
    compress: bool,
    parallel_degree: u16,
  },
  /// Reserved legacy unversioned partition tag rejected during decoding.
  ReservedPartition,
  PartitionV2 {
    strategy: u8,
    hash_modulus: u32,
    key_col_li: Vec<u32>,
    tree_raw: Vec<u8>,
    schema_epoch: u64,
    hash_algo_version: u16,
    hash_layout_id: u16,
  },
}

#[derive(icode::Encode)]
struct TableWireRef<'a> {
  org_id: u64,
  db_id: u64,
  schema_id: u64,
  table_id: u64,
  name: &'a str,
  pg_oid: u32,
  phys_table_id: i64,
  temporary: bool,
  unlogged: bool,
  replica_identity: u8,
  replica_identity_index_id: Option<u64>,
  relallfrozen: i64,
  identity_col: Option<u32>,
  column_li: Vec<ColumnWireRef<'a>>,
  constraint_li: Vec<ConstraintWireRef<'a>>,
  foreign_key_li: Vec<ForeignKeyWireRef<'a>>,
  index_li: Vec<IndexWireRef<'a>>,
  tier_policy: TierPolicyWire,
  rls: bool,
  force_rls: bool,
  owner: u64,
  ext_li: Vec<TableExtWireRef<'a>>,
}

#[derive(icode::Decode)]
struct TableWireDec {
  org_id: u64,
  db_id: u64,
  schema_id: u64,
  table_id: u64,
  name: String,
  pg_oid: u32,
  phys_table_id: i64,
  temporary: bool,
  unlogged: bool,
  replica_identity: u8,
  replica_identity_index_id: Option<u64>,
  relallfrozen: i64,
  identity_col: Option<u32>,
  column_li: Vec<ColumnWireDec>,
  constraint_li: Vec<ConstraintWireDec>,
  foreign_key_li: Vec<ForeignKeyWireDec>,
  index_li: Vec<IndexWireDec>,
  tier_policy: TierPolicyWire,
  rls: bool,
  force_rls: bool,
  owner: u64,
  ext_li: Vec<TableExtWireDec>,
}

fn column_to_wire(column: &ColumnMeta) -> Result<ColumnWireRef<'_>> {
  let default_val = column
    .default_val
    .as_ref()
    .map(datum_to_bytes)
    .transpose()?;
  let missing_val = column
    .missing_val
    .as_ref()
    .map(datum_to_bytes)
    .transpose()?;
  Ok(ColumnWireRef {
    col_id: column.col_id.get(),
    name: column.name.as_str(),
    pg_type: column.pg_type.type_id(),
    elem_type: column.elem_type.map(SqlType::type_id),
    typmod: column.typmod,
    not_null: column.not_null,
    default_val,
    missing_val,
    attgenerated: column.attgenerated as u8,
    dropped: column.dropped,
    state: column.state.as_u8(),
    enum_type_oid: column.enum_type_oid,
    has_non_finite_numeric: column.has_non_finite_numeric,
  })
}

fn column_from_wire(w: ColumnWireDec) -> Result<ColumnMeta> {
  let pg_type = SqlType::from_type_id(w.pg_type).ok_or(Error::CorruptValue)?;
  let elem_type = match w.elem_type {
    Some(id) => Some(SqlType::from_type_id(id).ok_or(Error::CorruptValue)?),
    None => None,
  };
  let default_val = w.default_val.as_deref().map(datum_from_bytes).transpose()?;
  let missing_val = w.missing_val.as_deref().map(datum_from_bytes).transpose()?;
  let attgenerated = GeneratedKind::from_repr(w.attgenerated).ok_or(Error::CorruptValue)?;
  let state = SchemaState::from_repr(w.state).ok_or(Error::CorruptValue)?;
  Ok(ColumnMeta {
    col_id: ColId::new(w.col_id),
    name: LocalHipStr::from(w.name),
    pg_type,
    elem_type,
    typmod: w.typmod,
    not_null: w.not_null,
    default_val,
    missing_val,
    attgenerated,
    dropped: w.dropped,
    enum_type_oid: w.enum_type_oid,
    state,
    has_non_finite_numeric: w.has_non_finite_numeric,
  })
}

fn index_to_wire(index: &IndexMeta) -> IndexWireRef<'_> {
  IndexWireRef {
    index_id: index.index_id.get(),
    name: index.name.as_str(),
    pg_oid: index.pg_oid,
    key_col_li: index.key_col_li.iter().map(|c| c.get()).collect(),
    key_attr_li: index
      .key_attr_li
      .iter()
      .map(|a| IndexKeyAttrWireRef {
        collation: a.collation.as_str(),
        opclass: a.opclass.as_str(),
      })
      .collect(),
    include_col_li: index.include_col_li.iter().map(|c| c.get()).collect(),
    unique: index.unique,
    nulls_not_distinct: index.nulls_not_distinct,
    expr_raw: index.expr_raw.as_deref(),
    pred_raw: index.pred_raw.as_deref(),
    state: index.state.as_u8(),
    kind_tag: index.kind.tag(),
    kind_raw: index.kind.raw(),
  }
}

fn index_from_wire(w: IndexWireDec) -> Result<IndexMeta> {
  let state = IndexState::from_u8(w.state).ok_or(Error::CorruptValue)?;
  let kind = IndexKind::from_tag_raw(w.kind_tag, w.kind_raw)?;
  Ok(IndexMeta {
    index_id: IndexId::new(w.index_id),
    name: LocalHipStr::from(w.name),
    pg_oid: w.pg_oid,
    key_col_li: w.key_col_li.into_iter().map(ColId::new).collect(),
    key_attr_li: w
      .key_attr_li
      .into_iter()
      .map(|a| IndexKeyAttr {
        collation: LocalHipStr::from(a.collation),
        opclass: LocalHipStr::from(a.opclass),
      })
      .collect(),
    include_col_li: w.include_col_li.into_iter().map(ColId::new).collect(),
    unique: w.unique,
    nulls_not_distinct: w.nulls_not_distinct,
    expr_raw: w.expr_raw,
    pred_raw: w.pred_raw,
    state,
    kind,
  })
}

fn constraint_to_wire(c: &ConstraintMeta) -> ConstraintWireRef<'_> {
  ConstraintWireRef {
    name: c.name.as_str(),
    pg_oid: c.pg_oid.get(),
    kind: c.kind as u8,
    conenforced: c.conenforced,
    convalidated: c.convalidated,
    conperiod: c.conperiod,
    col_li: c.col_li.iter().map(|col| col.get()).collect(),
    expr_raw: c.expr_raw.as_deref(),
  }
}

fn constraint_from_wire(w: ConstraintWireDec) -> Result<ConstraintMeta> {
  let pg_oid = NonZeroU32::new(w.pg_oid).ok_or(Error::CorruptValue)?;
  let kind = ConstraintKind::from_repr(w.kind).ok_or(Error::CorruptValue)?;
  Ok(ConstraintMeta {
    name: LocalHipStr::from(w.name),
    pg_oid,
    kind,
    conenforced: w.conenforced,
    convalidated: w.convalidated,
    conperiod: w.conperiod,
    col_li: w.col_li.into_iter().map(ColId::new).collect(),
    expr_raw: w.expr_raw,
  })
}

fn foreign_key_to_wire(f: &ForeignKeyMeta) -> ForeignKeyWireRef<'_> {
  ForeignKeyWireRef {
    name: f.name.as_str(),
    pg_oid: f.pg_oid,
    parent_oid: f.parent_oid.map_or(0, NonZeroU32::get),
    ref_schema_id: f.ref_schema_id.get(),
    ref_table_id: f.ref_table_id.get(),
    col_li: f.col_li.iter().map(|c| c.get()).collect(),
    ref_col_li: f.ref_col_li.iter().map(|c| c.get()).collect(),
    on_delete: f.on_delete as u8,
    on_update: f.on_update as u8,
    match_type: f.match_type as u8,
    deferrable: f.deferrable,
    initially_deferred: f.initially_deferred,
  }
}

fn foreign_key_from_wire(w: ForeignKeyWireDec) -> Result<ForeignKeyMeta> {
  let on_delete = FkAction::from_repr(w.on_delete).ok_or(Error::CorruptValue)?;
  let on_update = FkAction::from_repr(w.on_update).ok_or(Error::CorruptValue)?;
  let match_type = FkMatch::from_repr(w.match_type).ok_or(Error::CorruptValue)?;
  Ok(ForeignKeyMeta {
    name: LocalHipStr::from(w.name),
    pg_oid: w.pg_oid,
    parent_oid: NonZeroU32::new(w.parent_oid),
    ref_schema_id: SchemaId::new(w.ref_schema_id),
    ref_table_id: TableId::new(w.ref_table_id),
    col_li: w.col_li.into_iter().map(ColId::new).collect(),
    ref_col_li: w.ref_col_li.into_iter().map(ColId::new).collect(),
    on_delete,
    on_update,
    match_type,
    deferrable: w.deferrable,
    initially_deferred: w.initially_deferred,
  })
}

fn tier_to_wire(policy: TierPolicy) -> TierPolicyWire {
  TierPolicyWire {
    tier: policy.tier.as_u8(),
    write_policy: policy.write_policy.as_u8(),
    cold_after_sec: policy.cold_after_sec,
    cold_watermark_ts: policy.cold_watermark_ts.get(),
    cold_epoch: policy.cold_epoch.get(),
  }
}

fn tier_from_wire(w: TierPolicyWire) -> Result<TierPolicy> {
  let tier = StorageTier::from_u8(w.tier).ok_or(Error::CorruptValue)?;
  let write_policy = TierWritePolicy::from_u8(w.write_policy).ok_or(Error::CorruptValue)?;
  Ok(TierPolicy {
    tier,
    write_policy,
    cold_after_sec: w.cold_after_sec,
    cold_watermark_ts: Tso::new(w.cold_watermark_ts),
    cold_epoch: StorageEpoch::new(w.cold_epoch),
  })
}

fn ext_to_wire(ext: &TableExt) -> Result<Option<TableExtWireRef<'_>>> {
  match ext {
    TableExt::Pg(pg) => Ok(Some(TableExtWireRef::Pg {
      reloption_raw: &pg.reloption_raw,
      toast_rel_id: pg.toast_rel_id,
    })),
    TableExt::MariaDb(mdb) => Ok(Some(TableExtWireRef::MariaDb {
      engine: mdb.engine.as_str(),
      row_format: mdb.row_format,
      charset: mdb.charset.as_str(),
      collate: mdb.collate.as_str(),
    })),
    TableExt::Oracle(ora) => Ok(Some(TableExtWireRef::Oracle {
      tablespace: ora.tablespace.as_str(),
      pdb_id: ora.pdb_id,
      compress: ora.compress,
      parallel_degree: ora.parallel_degree,
    })),
    // Enum bindings are self-contained directly inside `ColumnMeta`.
    TableExt::EnumOid(_) => Ok(None),
    TableExt::Partition(part) => {
      part.validate_write()?;
      Ok(Some(TableExtWireRef::PartitionV2 {
        strategy: part.strategy,
        hash_modulus: part.hash_modulus,
        key_col_li: part.key_col_li.iter().map(|c| c.get()).collect(),
        tree_raw: &part.tree_raw,
        schema_epoch: part.schema_epoch,
        hash_algo_version: part.hash_algo_version,
        hash_layout_id: part.hash_layout_id,
      }))
    }
  }
}

fn ext_from_wire(w: TableExtWireDec) -> Result<TableExt> {
  match w {
    TableExtWireDec::Pg {
      reloption_raw,
      toast_rel_id,
    } => Ok(TableExt::Pg(PgTableExt {
      reloption_raw,
      toast_rel_id,
    })),
    TableExtWireDec::MariaDb {
      engine,
      row_format,
      charset,
      collate,
    } => Ok(TableExt::MariaDb(MariaDbTableExt {
      engine: LocalHipStr::from(engine),
      row_format,
      charset: LocalHipStr::from(charset),
      collate: LocalHipStr::from(collate),
    })),
    TableExtWireDec::Oracle {
      tablespace,
      pdb_id,
      compress,
      parallel_degree,
    } => Ok(TableExt::Oracle(OracleTableExt {
      tablespace: LocalHipStr::from(tablespace),
      pdb_id,
      compress,
      parallel_degree,
    })),
    TableExtWireDec::ReservedPartition => Err(Error::CorruptValue),
    TableExtWireDec::PartitionV2 {
      strategy,
      hash_modulus,
      key_col_li,
      tree_raw,
      schema_epoch,
      hash_algo_version,
      hash_layout_id,
    } => Ok(TableExt::Partition(PartitionMeta {
      strategy,
      hash_modulus,
      key_col_li: key_col_li.into_iter().map(ColId::new).collect(),
      tree_raw,
      schema_epoch,
      hash_algo_version,
      hash_layout_id,
    })),
  }
}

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

fn encode_table_body(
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
  let payload_len = u32::try_from(body.len()).map_err(|_| Error::CorruptValue)?;
  let mut out = Vec::with_capacity(OBJ_HEADER_LEN + body.len());
  out.resize(OBJ_HEADER_LEN, 0);
  out.extend_from_slice(&body);
  let payload_crc = ObjHeader::compute_payload_crc(&out)?;
  let mut header = ObjHeader::new(meta.table_version, catalog_epoch);
  header.payload_len = payload_len;
  header.payload_crc = payload_crc;
  out[..OBJ_HEADER_LEN].copy_from_slice(&header.encode());
  Ok(out)
}

fn decode_verified_body(raw: &[u8]) -> Result<(ObjHeader, &[u8])> {
  let header = ObjHeader::decode(raw)?;
  let body_raw = raw.get(OBJ_HEADER_LEN..).ok_or(Error::CorruptValue)?;
  if body_raw.is_empty() || body_raw.len() != header.payload_len as usize {
    return Err(Error::CorruptValue);
  }
  let actual_crc = ObjHeader::compute_payload_crc(raw)?;
  if actual_crc != header.payload_crc {
    return Err(Error::CorruptValue);
  }
  Ok((header, body_raw))
}

/// Decodes and validates the versioned [`ObjHeader`] and payload integrity, returning `table_version`.
pub(crate) fn decode_table_version(raw: &[u8]) -> Result<u64> {
  let (header, _) = decode_verified_body(raw)?;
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

/// Decodes one table descriptor, its dialect extensions, and the catalog epoch in one pass.
pub(crate) fn decode_table_meta_ext_epoch(raw: &[u8]) -> Result<(TableMeta, TableExtList, u64)> {
  let (header, meta, ext_li) = decode_table_meta_inner(raw)?;
  Ok((meta, ext_li, header.catalog_epoch))
}

fn decode_table_meta_inner(raw: &[u8]) -> Result<(ObjHeader, TableMeta, TableExtList)> {
  let (header, body_raw) = decode_verified_body(raw)?;
  let w: TableWireDec = decode_icode(body_raw)?;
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
  let _ = meta.handle_layout()?;
  Ok((header, meta, ext_li))
}

/// Encodes one column descriptor into `w` using `icode`.
pub fn encode_column(w: &mut wire::Writer, column: &ColumnMeta) -> Result<()> {
  let wire = column_to_wire(column)?;
  w.buf.extend_from_slice(&icode::encode(&wire));
  Ok(())
}

/// Decodes one column descriptor from `r` using `icode`.
pub fn decode_column(r: &mut wire::Reader<'_>) -> Result<ColumnMeta> {
  let len = r.remaining();
  let raw = r.take(len)?;
  let wire: ColumnWireDec = decode_icode(raw)?;
  column_from_wire(wire)
}

/// Encodes one index descriptor into `w` using `icode`.
pub fn encode_index(w: &mut wire::Writer, index: &IndexMeta) -> Result<()> {
  let wire = index_to_wire(index);
  w.buf.extend_from_slice(&icode::encode(&wire));
  Ok(())
}

/// Decodes one index descriptor from `r` using `icode`.
pub fn decode_index(r: &mut wire::Reader<'_>) -> Result<IndexMeta> {
  let len = r.remaining();
  let raw = r.take(len)?;
  let wire: IndexWireDec = decode_icode(raw)?;
  index_from_wire(wire)
}
