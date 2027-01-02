//! Wire representations and element converters for table, column, constraint,
//! index, foreign-key, and dialect-extension `icode` codecs.

use core::num::NonZeroU32;

use super::*;

#[derive(icode::Encode)]
pub(super) struct ColumnWireRef<'a> {
  pub(super) col_id: u32,
  pub(super) name: &'a str,
  pub(super) pg_type: u32,
  pub(super) elem_type: Option<u32>,
  pub(super) typmod: i32,
  pub(super) not_null: bool,
  pub(super) default_val: Option<Vec<u8>>,
  pub(super) missing_val: Option<Vec<u8>>,
  pub(super) attgenerated: u8,
  pub(super) dropped: bool,
  pub(super) state: u8,
  pub(super) enum_type_oid: Option<u32>,
  pub(super) has_non_finite_numeric: bool,
}

#[derive(icode::Decode)]
pub(super) struct ColumnWireDec {
  pub(super) col_id: u32,
  pub(super) name: String,
  pub(super) pg_type: u32,
  pub(super) elem_type: Option<u32>,
  pub(super) typmod: i32,
  pub(super) not_null: bool,
  pub(super) default_val: Option<Vec<u8>>,
  pub(super) missing_val: Option<Vec<u8>>,
  pub(super) attgenerated: u8,
  pub(super) dropped: bool,
  pub(super) state: u8,
  pub(super) enum_type_oid: Option<u32>,
  pub(super) has_non_finite_numeric: bool,
}

#[derive(icode::Encode)]
pub(super) struct ConstraintWireRef<'a> {
  pub(super) name: &'a str,
  pub(super) pg_oid: u32,
  pub(super) kind: u8,
  pub(super) conenforced: bool,
  pub(super) convalidated: bool,
  pub(super) conperiod: bool,
  pub(super) col_li: Vec<u32>,
  pub(super) expr_raw: Option<&'a [u8]>,
}

#[derive(icode::Decode)]
pub(super) struct ConstraintWireDec {
  pub(super) name: String,
  pub(super) pg_oid: u32,
  pub(super) kind: u8,
  pub(super) conenforced: bool,
  pub(super) convalidated: bool,
  pub(super) conperiod: bool,
  pub(super) col_li: Vec<u32>,
  pub(super) expr_raw: Option<Vec<u8>>,
}

#[derive(icode::Encode)]
pub(super) struct ForeignKeyWireRef<'a> {
  pub(super) name: &'a str,
  pub(super) pg_oid: u32,
  pub(super) ref_schema_id: u64,
  pub(super) ref_table_id: u64,
  pub(super) col_li: Vec<u32>,
  pub(super) ref_col_li: Vec<u32>,
  pub(super) on_delete: u8,
  pub(super) on_update: u8,
  pub(super) match_type: u8,
  pub(super) deferrable: bool,
  pub(super) initially_deferred: bool,
  pub(super) parent_oid: u32,
}

#[derive(icode::Decode)]
pub(super) struct ForeignKeyWireDec {
  pub(super) name: String,
  pub(super) pg_oid: u32,
  pub(super) ref_schema_id: u64,
  pub(super) ref_table_id: u64,
  pub(super) col_li: Vec<u32>,
  pub(super) ref_col_li: Vec<u32>,
  pub(super) on_delete: u8,
  pub(super) on_update: u8,
  pub(super) match_type: u8,
  pub(super) deferrable: bool,
  pub(super) initially_deferred: bool,
  pub(super) parent_oid: u32,
}

#[derive(icode::Encode)]
pub(super) struct IndexKeyAttrWireRef<'a> {
  pub(super) collation: &'a str,
  pub(super) opclass: &'a str,
}

#[derive(icode::Decode)]
pub(super) struct IndexKeyAttrWireDec {
  pub(super) collation: String,
  pub(super) opclass: String,
}

#[derive(icode::Encode)]
pub(super) struct IndexWireRef<'a> {
  pub(super) index_id: u64,
  pub(super) name: &'a str,
  pub(super) pg_oid: u32,
  pub(super) key_col_li: Vec<u32>,
  pub(super) key_attr_li: Vec<IndexKeyAttrWireRef<'a>>,
  pub(super) include_col_li: Vec<u32>,
  pub(super) unique: bool,
  pub(super) nulls_not_distinct: bool,
  pub(super) expr_raw: Option<&'a [u8]>,
  pub(super) pred_raw: Option<&'a [u8]>,
  pub(super) state: u8,
  pub(super) kind_tag: u8,
  pub(super) kind_raw: &'a [u8],
}

#[derive(icode::Decode)]
pub(super) struct IndexWireDec {
  pub(super) index_id: u64,
  pub(super) name: String,
  pub(super) pg_oid: u32,
  pub(super) key_col_li: Vec<u32>,
  pub(super) key_attr_li: Vec<IndexKeyAttrWireDec>,
  pub(super) include_col_li: Vec<u32>,
  pub(super) unique: bool,
  pub(super) nulls_not_distinct: bool,
  pub(super) expr_raw: Option<Vec<u8>>,
  pub(super) pred_raw: Option<Vec<u8>>,
  pub(super) state: u8,
  pub(super) kind_tag: u8,
  pub(super) kind_raw: Vec<u8>,
}

#[derive(Clone, Copy, Default, icode::Encode, icode::Decode)]
pub(super) struct TierPolicyWire {
  pub(super) tier: u8,
  pub(super) write_policy: u8,
  pub(super) cold_after_sec: u64,
  pub(super) cold_watermark_ts: u64,
  pub(super) cold_epoch: u64,
}

#[derive(icode::Encode)]
pub(super) enum TableExtWireRef<'a> {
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
pub(super) enum TableExtWireDec {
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
pub(super) struct TableWireRef<'a> {
  pub(super) org_id: u64,
  pub(super) db_id: u64,
  pub(super) schema_id: u64,
  pub(super) table_id: u64,
  pub(super) name: &'a str,
  pub(super) pg_oid: u32,
  pub(super) phys_table_id: i64,
  pub(super) temporary: bool,
  pub(super) unlogged: bool,
  pub(super) replica_identity: u8,
  pub(super) replica_identity_index_id: Option<u64>,
  pub(super) relallfrozen: i64,
  pub(super) identity_col: Option<u32>,
  pub(super) column_li: Vec<ColumnWireRef<'a>>,
  pub(super) constraint_li: Vec<ConstraintWireRef<'a>>,
  pub(super) foreign_key_li: Vec<ForeignKeyWireRef<'a>>,
  pub(super) index_li: Vec<IndexWireRef<'a>>,
  pub(super) tier_policy: TierPolicyWire,
  pub(super) rls: bool,
  pub(super) force_rls: bool,
  pub(super) owner: u64,
  pub(super) ext_li: Vec<TableExtWireRef<'a>>,
}

#[derive(icode::Decode)]
pub(super) struct TableWireDec {
  pub(super) org_id: u64,
  pub(super) db_id: u64,
  pub(super) schema_id: u64,
  pub(super) table_id: u64,
  pub(super) name: String,
  pub(super) pg_oid: u32,
  pub(super) phys_table_id: i64,
  pub(super) temporary: bool,
  pub(super) unlogged: bool,
  pub(super) replica_identity: u8,
  pub(super) replica_identity_index_id: Option<u64>,
  pub(super) relallfrozen: i64,
  pub(super) identity_col: Option<u32>,
  pub(super) column_li: Vec<ColumnWireDec>,
  pub(super) constraint_li: Vec<ConstraintWireDec>,
  pub(super) foreign_key_li: Vec<ForeignKeyWireDec>,
  pub(super) index_li: Vec<IndexWireDec>,
  pub(super) tier_policy: TierPolicyWire,
  pub(super) rls: bool,
  pub(super) force_rls: bool,
  pub(super) owner: u64,
  pub(super) ext_li: Vec<TableExtWireDec>,
}

pub(super) fn column_to_wire(column: &ColumnMeta) -> Result<ColumnWireRef<'_>> {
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

pub(super) fn column_from_wire(w: ColumnWireDec) -> Result<ColumnMeta> {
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

pub(super) fn index_to_wire(index: &IndexMeta) -> IndexWireRef<'_> {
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

pub(super) fn index_from_wire(w: IndexWireDec) -> Result<IndexMeta> {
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

pub(super) fn constraint_to_wire(c: &ConstraintMeta) -> ConstraintWireRef<'_> {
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

pub(super) fn constraint_from_wire(w: ConstraintWireDec) -> Result<ConstraintMeta> {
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

pub(super) fn foreign_key_to_wire(f: &ForeignKeyMeta) -> ForeignKeyWireRef<'_> {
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

pub(super) fn foreign_key_from_wire(w: ForeignKeyWireDec) -> Result<ForeignKeyMeta> {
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

pub(super) fn tier_to_wire(policy: TierPolicy) -> TierPolicyWire {
  TierPolicyWire {
    tier: policy.tier.as_u8(),
    write_policy: policy.write_policy.as_u8(),
    cold_after_sec: policy.cold_after_sec,
    cold_watermark_ts: policy.cold_watermark_ts.get(),
    cold_epoch: policy.cold_epoch.get(),
  }
}

pub(super) fn tier_from_wire(w: TierPolicyWire) -> Result<TierPolicy> {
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

pub(super) fn ext_to_wire(ext: &TableExt) -> Result<Option<TableExtWireRef<'_>>> {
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

pub(super) fn ext_from_wire(w: TableExtWireDec) -> Result<TableExt> {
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
