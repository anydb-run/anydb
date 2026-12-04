//! Self-describing binary codec for catalog metadata.
//!
//! Every object value starts with the fixed 16-byte [`ObjHeader`], so the CDC
//! invalidation path can decode an epoch without materializing the descriptor.
//! The remaining body is versioned and length-delimited; a malformed value is
//! rejected before any large allocation.

use core::str;

use anydb_base::{
  ColId, DatabaseId, IndexId, Oid, OwnedDatum, PgArray, PgInterval, PgNumeric, RoleId, RoleScope,
  SchemaId, ScopeId, SqlType, StorageEpoch, StorageTier, TableId, TenantId, TierPolicy,
  TierWritePolicy, TimeoutCeiling, Tso,
};
use hipstr::{LocalHipByt, LocalHipStr};
use ipnet::IpNet;
use jiff::Timestamp;
use uuid::Uuid;

use crate::{
  error::{Error, Result},
  model::{
    ColumnMeta, ConstraintKind, ConstraintMeta, DatabaseMeta, EnumOidExt, GeneratedKind,
    IndexKeyAttr, IndexMeta, IndexState, MariaDbTableExt, OBJ_HEADER_LEN, ObjHeader,
    OracleTableExt, PgTableExt, ReplicaIdentity, RoleMemberMeta, RoleMeta, TableExt, TableExtList,
    TableMeta, TenantMeta,
  },
};

/// Original body layout, still accepted on read.
const FORMAT_V1: u8 = 1;
/// Layout with the tier trailer and extended identity fields.
const FORMAT_V2: u8 = 2;
/// Layout with the tenant/database connection cap and timeout ceilings.
const FORMAT_V3: u8 = 3;
/// Table descriptor layout adding constraint OIDs and table RLS/owner metadata.
const FORMAT_V4: u8 = 4;
/// Table descriptor layout adding per-key collation and operator class metadata on indexes.
const FORMAT_V5: u8 = 5;
/// Table descriptor layout that freezes the fixed body and reserves the
/// optional dialect TLV trailer.
const FORMAT_V6: u8 = 6;
/// Table descriptor layout appending optional dialect TLV records after the
/// fixed `FORMAT_V6` body.
const FORMAT_V7: u8 = 7;
/// Body layout written by non-table metadata encoders.
const FORMAT: u8 = FORMAT_V3;
/// Encoded width of the [`TierPolicy`] trailer.
const TIER_TRAILER_LEN: usize = 26;

/// TLV tag of a [`PgTableExt`] record.
const TAG_PG_TABLE_EXT: u16 = 1;
/// TLV tag of a [`MariaDbTableExt`] record.
const TAG_MARIADB_TABLE_EXT: u16 = 2;
/// TLV tag of an [`OracleTableExt`] record.
const TAG_ORACLE_TABLE_EXT: u16 = 3;
/// TLV tag of an [`EnumOidExt`] record.
const TAG_ENUM_OID_EXT: u16 = 4;

/// Tag of one encoded [`OwnedDatum`].
mod datum_tag {
  pub const NULL: u8 = 0;
  pub const BOOL: u8 = 1;
  pub const INT1: u8 = 2;
  pub const UINT1: u8 = 3;
  pub const INT2: u8 = 4;
  pub const UINT2: u8 = 5;
  pub const INT4: u8 = 6;
  pub const UINT4: u8 = 7;
  pub const INT8: u8 = 8;
  pub const UINT8: u8 = 9;
  pub const INT128: u8 = 10;
  pub const UINT128: u8 = 11;
  pub const FLOAT4: u8 = 12;
  pub const FLOAT8: u8 = 13;
  pub const TEXT: u8 = 14;
  pub const BYTEA: u8 = 15;
  pub const UUID: u8 = 16;
  pub const TIMESTAMP: u8 = 17;
  pub const DATE: u8 = 18;
  pub const TIME: u8 = 19;
  pub const TIME_TZ: u8 = 20;
  pub const INTERVAL: u8 = 21;
  pub const VECTOR: u8 = 22;
  pub const OID: u8 = 23;
  pub const JSONB: u8 = 24;
  pub const INET: u8 = 25;
  pub const NUMERIC: u8 = 26;
  pub const ARRAY: u8 = 27;
}

/// Append-only writer.
struct Writer {
  buf: Vec<u8>,
}

impl Writer {
  fn new(header: &[u8]) -> Self {
    Self {
      buf: header.to_vec(),
    }
  }

  fn u8(&mut self, value: u8) {
    self.buf.push(value);
  }

  fn u16(&mut self, value: u16) {
    self.buf.extend_from_slice(&value.to_be_bytes());
  }

  fn u32(&mut self, value: u32) {
    self.buf.extend_from_slice(&value.to_be_bytes());
  }

  fn i32(&mut self, value: i32) {
    self.buf.extend_from_slice(&value.to_be_bytes());
  }

  fn u64(&mut self, value: u64) {
    self.buf.extend_from_slice(&value.to_be_bytes());
  }

  fn i64(&mut self, value: i64) {
    self.buf.extend_from_slice(&value.to_be_bytes());
  }

  fn i128(&mut self, value: i128) {
    self.buf.extend_from_slice(&value.to_be_bytes());
  }

  fn f32(&mut self, value: f32) {
    self.buf.extend_from_slice(&value.to_le_bytes());
  }

  fn raw(&mut self, raw: &[u8]) -> Result<()> {
    self.u32(u32::try_from(raw.len()).map_err(|_| Error::CorruptValue)?);
    self.buf.extend_from_slice(raw);
    Ok(())
  }

  fn text(&mut self, text: &str) -> Result<()> {
    self.raw(text.as_bytes())
  }

  fn opt_raw(&mut self, raw: Option<&[u8]>) -> Result<()> {
    match raw {
      Some(raw) => {
        self.u8(1);
        self.raw(raw)
      }
      None => {
        self.u8(0);
        Ok(())
      }
    }
  }
}

/// Bounds-checked reader.
struct Reader<'a> {
  data: &'a [u8],
  pos: usize,
}

impl<'a> Reader<'a> {
  fn new(data: &'a [u8]) -> Self {
    Self { data, pos: 0 }
  }

  fn take(&mut self, len: usize) -> Result<&'a [u8]> {
    let end = self.pos.checked_add(len).ok_or(Error::CorruptValue)?;
    let raw = self.data.get(self.pos..end).ok_or(Error::CorruptValue)?;
    self.pos = end;
    Ok(raw)
  }

  fn u8(&mut self) -> Result<u8> {
    self.take(1)?.first().copied().ok_or(Error::CorruptValue)
  }

  fn u16(&mut self) -> Result<u16> {
    let raw = self.take(2)?;
    let mut buf = [0_u8; 2];
    buf.copy_from_slice(raw);
    Ok(u16::from_be_bytes(buf))
  }

  fn u32(&mut self) -> Result<u32> {
    let raw = self.take(4)?;
    let mut buf = [0_u8; 4];
    buf.copy_from_slice(raw);
    Ok(u32::from_be_bytes(buf))
  }

  fn i32(&mut self) -> Result<i32> {
    Ok(self.u32()? as i32)
  }

  fn u64(&mut self) -> Result<u64> {
    let raw = self.take(8)?;
    let mut buf = [0_u8; 8];
    buf.copy_from_slice(raw);
    Ok(u64::from_be_bytes(buf))
  }

  fn i64(&mut self) -> Result<i64> {
    Ok(self.u64()? as i64)
  }

  fn i128(&mut self) -> Result<i128> {
    let raw = self.take(16)?;
    let mut buf = [0_u8; 16];
    buf.copy_from_slice(raw);
    Ok(i128::from_be_bytes(buf))
  }

  fn f32(&mut self) -> Result<f32> {
    let raw = self.take(4)?;
    let mut buf = [0_u8; 4];
    buf.copy_from_slice(raw);
    Ok(f32::from_le_bytes(buf))
  }

  fn raw(&mut self) -> Result<&'a [u8]> {
    let len = self.u32()? as usize;
    self.take(len)
  }

  fn text(&mut self) -> Result<LocalHipStr<'static>> {
    let raw = self.raw()?;
    let text = str::from_utf8(raw).map_err(|_| Error::CorruptValue)?;
    Ok(LocalHipStr::from(text))
  }

  fn opt_raw(&mut self) -> Result<Option<Vec<u8>>> {
    match self.u8()? {
      0 => Ok(None),
      1 => Ok(Some(self.raw()?.to_vec())),
      _ => Err(Error::CorruptValue),
    }
  }

  fn is_empty(&self) -> bool {
    self.pos == self.data.len()
  }
}

/// Encodes one table descriptor in the fixed `FORMAT_V5` layout, switching to
/// `FORMAT_V7` with an enum OID TLV record when any column is enum-typed.
pub(crate) fn encode_table_meta(meta: &TableMeta, catalog_epoch: u64) -> Result<Vec<u8>> {
  let Some(enum_ext) = EnumOidExt::of(meta) else {
    return encode_table_body(meta, catalog_epoch, FORMAT_V5, None);
  };
  let ext_li = TableExtList::new(vec![TableExt::EnumOid(enum_ext)]);
  encode_table_body(meta, catalog_epoch, FORMAT_V7, Some(&ext_li))
}

/// Encodes one table descriptor in `FORMAT_V6` when no extension is present,
/// or `FORMAT_V7` with the optional TLV trailer after the unchanged fixed body.
pub(crate) fn encode_table_meta_with_ext(
  meta: &TableMeta,
  catalog_epoch: u64,
  ext_li: &TableExtList,
) -> Result<Vec<u8>> {
  let enum_ext = EnumOidExt::of(meta);
  if ext_li.is_empty() && enum_ext.is_none() {
    return encode_table_body(meta, catalog_epoch, FORMAT_V6, None);
  }
  let mut merged = ext_li.ext_li.clone();
  merged.retain(|ext| !matches!(ext, TableExt::EnumOid(_)));
  if let Some(enum_ext) = enum_ext {
    merged.push(TableExt::EnumOid(enum_ext));
  }
  let merged = TableExtList::new(merged);
  encode_table_body(meta, catalog_epoch, FORMAT_V7, Some(&merged))
}

/// Encodes the shared table body; only the leading format byte and the
/// trailing TLV trailer depend on the version.
fn encode_table_body(
  meta: &TableMeta,
  catalog_epoch: u64,
  format: u8,
  ext_li: Option<&TableExtList>,
) -> Result<Vec<u8>> {
  let header = ObjHeader {
    table_version: meta.table_version,
    catalog_epoch,
  }
  .encode();
  let mut w = Writer::new(&header);
  w.u8(format);
  w.u64(meta.tenant_id.get());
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
  w.i64(meta.relallfrozen);
  w.u32(u32::try_from(meta.column_li.len()).map_err(|_| Error::CorruptValue)?);
  for column in &meta.column_li {
    encode_column(&mut w, column)?;
  }
  w.u32(u32::try_from(meta.constraint_li.len()).map_err(|_| Error::CorruptValue)?);
  for constraint in &meta.constraint_li {
    encode_constraint(&mut w, constraint)?;
  }
  w.u32(u32::try_from(meta.index_li.len()).map_err(|_| Error::CorruptValue)?);
  for index in &meta.index_li {
    encode_index(&mut w, index)?;
  }
  encode_tier(&mut w, meta.tier_policy);
  w.u8(u8::from(meta.rls));
  w.u8(u8::from(meta.force_rls));
  w.u64(meta.owner.get());
  if let Some(ext_li) = ext_li {
    encode_table_ext_li(&mut w, ext_li)?;
  }
  Ok(w.buf)
}

/// Appends every optional dialect extension as one `tag || len || payload`
/// TLV record. Unknown tags are skipped on read for forward compatibility.
fn encode_table_ext_li(w: &mut Writer, ext_li: &TableExtList) -> Result<()> {
  for ext in &ext_li.ext_li {
    let mut payload = Writer::new(&[]);
    let tag = match ext {
      TableExt::Pg(pg) => {
        payload.raw(&pg.reloption_raw)?;
        payload.u32(pg.toast_rel_id);
        TAG_PG_TABLE_EXT
      }
      TableExt::MariaDb(mdb) => {
        payload.text(mdb.engine.as_str())?;
        payload.u8(mdb.row_format);
        payload.text(mdb.charset.as_str())?;
        payload.text(mdb.collate.as_str())?;
        TAG_MARIADB_TABLE_EXT
      }
      TableExt::Oracle(oracle) => {
        payload.text(oracle.tablespace.as_str())?;
        payload.u64(oracle.pdb_id);
        payload.u8(u8::from(oracle.compress));
        payload.u16(oracle.parallel_degree);
        TAG_ORACLE_TABLE_EXT
      }
      TableExt::EnumOid(enum_ext) => {
        payload.u32(u32::try_from(enum_ext.entry_li.len()).map_err(|_| Error::CorruptValue)?);
        for (col_id, oid) in &enum_ext.entry_li {
          payload.u32(col_id.get());
          payload.u32(*oid);
        }
        TAG_ENUM_OID_EXT
      }
    };
    w.u16(tag);
    w.u32(u32::try_from(payload.buf.len()).map_err(|_| Error::CorruptValue)?);
    w.buf.extend_from_slice(&payload.buf);
  }
  Ok(())
}

/// Decodes the optional TLV trailer until the end of the value.
fn decode_table_ext_li(r: &mut Reader<'_>) -> Result<TableExtList> {
  let mut ext_li = Vec::new();
  while !r.is_empty() {
    let tag = r.u16()?;
    let len = usize::try_from(r.u32()?).map_err(|_| Error::CorruptValue)?;
    let mut payload = Reader::new(r.take(len)?);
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
        let entry_cnt = bounded_len(payload.u32()?, payload.data.len())?;
        let mut entry_li = Vec::with_capacity(entry_cnt);
        for _ in 0..entry_cnt {
          entry_li.push((ColId::new(payload.u32()?), payload.u32()?));
        }
        TableExt::EnumOid(EnumOidExt { entry_li })
      }
      // Unknown records stay readable so an older core can still decode a
      // value written by a newer dialect-aware core.
      _ => continue,
    };
    if !payload.is_empty() {
      return Err(Error::CorruptValue);
    }
    ext_li.push(ext);
  }
  Ok(TableExtList { ext_li })
}

/// Appends the 26-byte tier trailer.
fn encode_tier(w: &mut Writer, policy: TierPolicy) {
  w.u8(policy.tier.as_u8());
  w.u8(policy.write_policy.as_u8());
  w.u64(policy.cold_after_sec);
  w.u64(policy.cold_watermark_ts.get());
  w.u64(policy.cold_epoch.get());
}

/// Appends one timeout ceiling.
fn encode_ceiling(w: &mut Writer, ceiling: TimeoutCeiling) {
  w.u64(ceiling.statement_ms);
  w.u64(ceiling.transaction_ms);
  w.u64(ceiling.idle_in_txn_ms);
  w.u64(ceiling.lock_ms);
  w.u64(ceiling.idle_session_ms);
  w.u64(ceiling.lock_ttl_cap_ms);
}

/// Decodes one timeout ceiling.
fn decode_ceiling(r: &mut Reader<'_>) -> Result<TimeoutCeiling> {
  Ok(TimeoutCeiling {
    statement_ms: r.u64()?,
    transaction_ms: r.u64()?,
    idle_in_txn_ms: r.u64()?,
    lock_ms: r.u64()?,
    idle_session_ms: r.u64()?,
    lock_ttl_cap_ms: r.u64()?,
  })
}

/// Decodes the 26-byte tier trailer.
fn decode_tier(r: &mut Reader<'_>) -> Result<TierPolicy> {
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

/// Decodes one table descriptor, ignoring any optional dialect extension.
pub(crate) fn decode_table_meta(raw: &[u8]) -> Result<TableMeta> {
  Ok(decode_table_meta_inner(raw)?.0)
}

/// Decodes one table descriptor together with its optional dialect
/// extensions. `FORMAT_V6` and older values yield an empty extension list.
pub(crate) fn decode_table_meta_ext(raw: &[u8]) -> Result<(TableMeta, TableExtList)> {
  decode_table_meta_inner(raw)
}

/// Decodes the fixed body plus the optional `FORMAT_V7` TLV trailer.
fn decode_table_meta_inner(raw: &[u8]) -> Result<(TableMeta, TableExtList)> {
  let header = ObjHeader::decode(raw)?;
  let mut r = Reader::new(raw.get(OBJ_HEADER_LEN..).ok_or(Error::CorruptValue)?);
  let format = r.u8()?;
  if !(FORMAT_V1..=FORMAT_V7).contains(&format) {
    return Err(Error::CorruptValue);
  }
  let tenant_id = TenantId::new(r.u64()?);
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
  let replica_identity = ReplicaIdentity::from_u8(r.u8()?)?;
  let relallfrozen = r.i64()?;
  let column_n = bounded_len(r.u32()?, r.data.len())?;
  let mut column_li = Vec::with_capacity(column_n);
  for _ in 0..column_n {
    column_li.push(decode_column(&mut r)?);
  }
  let constraint_n = bounded_len(r.u32()?, r.data.len())?;
  let mut constraint_li = Vec::with_capacity(constraint_n);
  for _ in 0..constraint_n {
    constraint_li.push(decode_constraint(&mut r, format)?);
  }
  let index_n = bounded_len(r.u32()?, r.data.len())?;
  let mut index_li = Vec::with_capacity(index_n);
  for _ in 0..index_n {
    index_li.push(decode_index(&mut r, format)?);
  }
  let tier_policy = if format >= FORMAT_V2 {
    if r.data.len().saturating_sub(r.pos) < TIER_TRAILER_LEN {
      return Err(Error::CorruptValue);
    }
    decode_tier(&mut r)?
  } else {
    TierPolicy::HOT_ONLY
  };
  let (rls, force_rls, owner) = if format >= FORMAT_V4 {
    (
      read_bool(&mut r)?,
      read_bool(&mut r)?,
      RoleId::new(r.u64()?),
    )
  } else {
    (false, false, RoleId::new(0))
  };
  let ext_li = if format >= FORMAT_V7 {
    decode_table_ext_li(&mut r)?
  } else if !r.is_empty() {
    return Err(Error::CorruptValue);
  } else {
    TableExtList::default()
  };
  if let Some(enum_ext) = ext_li.enum_oid() {
    for (col_id, oid) in &enum_ext.entry_li {
      if let Some(column) = column_li.iter_mut().find(|column| column.col_id == *col_id) {
        column.enum_type_oid = Some(*oid);
      }
    }
  }
  let meta = TableMeta {
    tenant_id,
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
    relallfrozen,
    table_version: header.table_version,
    column_li,
    constraint_li,
    index_li,
    tier_policy,
    rls,
    force_rls,
    owner,
  };
  Ok((meta, ext_li))
}

fn encode_column(w: &mut Writer, column: &ColumnMeta) -> Result<()> {
  w.u32(column.col_id.get());
  w.text(column.name.as_str())?;
  w.u32(column.wire_oid().0);
  w.i32(column.typmod);
  w.u8(u8::from(column.not_null));
  match &column.default_val {
    Some(value) => {
      w.u8(1);
      encode_datum(w, value)?;
    }
    None => w.u8(0),
  }
  w.u8(column.attgenerated as u8);
  w.u8(u8::from(column.dropped));
  Ok(())
}

fn decode_column(r: &mut Reader<'_>) -> Result<ColumnMeta> {
  let col_id = ColId::new(r.u32()?);
  let name = r.text()?;
  let oid = Oid::new(r.u32()?);
  let (pg_type, elem_type) = match SqlType::element_type(oid) {
    Some(elem) => (SqlType::AnyArray, Some(elem)),
    None => (SqlType::from_oid(oid).ok_or(Error::CorruptValue)?, None),
  };
  let typmod = r.i32()?;
  let not_null = read_bool(r)?;
  let default_val = match r.u8()? {
    0 => None,
    1 => Some(decode_datum(r)?),
    _ => return Err(Error::CorruptValue),
  };
  let attgenerated = GeneratedKind::from_u8(r.u8()?)?;
  let dropped = read_bool(r)?;
  Ok(ColumnMeta {
    col_id,
    name,
    pg_type,
    elem_type,
    typmod,
    not_null,
    default_val,
    attgenerated,
    dropped,
    enum_type_oid: None,
  })
}

fn encode_constraint(w: &mut Writer, constraint: &ConstraintMeta) -> Result<()> {
  w.text(constraint.name.as_str())?;
  w.u32(constraint.pg_oid);
  w.u8(constraint.kind as u8);
  w.u8(u8::from(constraint.conenforced));
  w.u8(u8::from(constraint.conperiod));
  w.u32(u32::try_from(constraint.col_li.len()).map_err(|_| Error::CorruptValue)?);
  for column in &constraint.col_li {
    w.u32(column.get());
  }
  w.opt_raw(constraint.expr_raw.as_deref())
}

fn decode_constraint(r: &mut Reader<'_>, format: u8) -> Result<ConstraintMeta> {
  let name = r.text()?;
  let pg_oid = if format >= FORMAT_V4 { r.u32()? } else { 0 };
  let kind = ConstraintKind::from_u8(r.u8()?)?;
  let conenforced = read_bool(r)?;
  let conperiod = read_bool(r)?;
  let column_n = bounded_len(r.u32()?, r.data.len())?;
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
    conperiod,
    col_li,
    expr_raw,
  })
}

fn encode_index(w: &mut Writer, index: &IndexMeta) -> Result<()> {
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
  Ok(())
}

fn decode_index(r: &mut Reader<'_>, format: u8) -> Result<IndexMeta> {
  let index_id = IndexId::new(r.u64()?);
  let name = r.text()?;
  let pg_oid = r.u32()?;
  let key_n = bounded_len(r.u32()?, r.data.len())?;
  let mut key_col_li = Vec::with_capacity(key_n);
  for _ in 0..key_n {
    key_col_li.push(ColId::new(r.u32()?));
  }
  let key_attr_li = if format >= FORMAT_V5 {
    let attr_n = bounded_len(r.u32()?, r.data.len())?;
    let mut li = Vec::with_capacity(attr_n);
    for _ in 0..attr_n {
      let collation = r.text()?;
      let opclass = r.text()?;
      li.push(IndexKeyAttr { collation, opclass });
    }
    li
  } else {
    Vec::new()
  };
  let include_n = bounded_len(r.u32()?, r.data.len())?;
  let mut include_col_li = Vec::with_capacity(include_n);
  for _ in 0..include_n {
    include_col_li.push(ColId::new(r.u32()?));
  }
  let unique = read_bool(r)?;
  let nulls_not_distinct = read_bool(r)?;
  let expr_raw = r.opt_raw()?;
  let pred_raw = r.opt_raw()?;
  let state = IndexState::from_u8(r.u8()?)?;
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
  })
}

fn encode_datum(w: &mut Writer, value: &OwnedDatum) -> Result<()> {
  match value {
    OwnedDatum::Null => w.u8(datum_tag::NULL),
    OwnedDatum::Bool(value) => {
      w.u8(datum_tag::BOOL);
      w.u8(u8::from(*value));
    }
    OwnedDatum::Int1(value) => {
      w.u8(datum_tag::INT1);
      w.u8(*value as u8);
    }
    OwnedDatum::Uint1(value) => {
      w.u8(datum_tag::UINT1);
      w.u8(*value);
    }
    OwnedDatum::Int2(value) => {
      w.u8(datum_tag::INT2);
      w.i32(i32::from(*value));
    }
    OwnedDatum::Uint2(value) => {
      w.u8(datum_tag::UINT2);
      w.u32(u32::from(*value));
    }
    OwnedDatum::Int4(value) => {
      w.u8(datum_tag::INT4);
      w.i32(*value);
    }
    OwnedDatum::Uint4(value) => {
      w.u8(datum_tag::UINT4);
      w.u32(*value);
    }
    OwnedDatum::Int8(value) => {
      w.u8(datum_tag::INT8);
      w.i64(*value);
    }
    OwnedDatum::Uint8(value) => {
      w.u8(datum_tag::UINT8);
      w.u64(*value);
    }
    OwnedDatum::Int128(value) => {
      w.u8(datum_tag::INT128);
      w.i128(*value);
    }
    OwnedDatum::Uint128(value) => {
      w.u8(datum_tag::UINT128);
      w.i128(*value as i128);
    }
    OwnedDatum::Float4(value) => {
      w.u8(datum_tag::FLOAT4);
      w.f32(*value);
    }
    OwnedDatum::Float8(value) => {
      w.u8(datum_tag::FLOAT8);
      w.u64(value.to_bits());
    }
    OwnedDatum::Text(value) => {
      w.u8(datum_tag::TEXT);
      w.text(value.as_str())?;
    }
    OwnedDatum::Bytea(value) => {
      w.u8(datum_tag::BYTEA);
      w.raw(value.as_slice())?;
    }
    OwnedDatum::Uuid(value) => {
      w.u8(datum_tag::UUID);
      w.buf.extend_from_slice(value.as_bytes());
    }
    OwnedDatum::Timestamp(value) => {
      w.u8(datum_tag::TIMESTAMP);
      w.i64(value.as_microsecond());
    }
    OwnedDatum::Date(value) => {
      w.u8(datum_tag::DATE);
      w.i32(*value);
    }
    OwnedDatum::Time(value) => {
      w.u8(datum_tag::TIME);
      w.i64(*value);
    }
    OwnedDatum::TimeTz(value, offset) => {
      w.u8(datum_tag::TIME_TZ);
      w.i64(*value);
      w.i32(*offset);
    }
    OwnedDatum::Interval(value) => {
      w.u8(datum_tag::INTERVAL);
      w.i32(value.month);
      w.i32(value.day);
      w.i64(value.micro);
    }
    OwnedDatum::Vector(value) => {
      w.u8(datum_tag::VECTOR);
      w.u32(u32::try_from(value.len()).map_err(|_| Error::CorruptValue)?);
      for element in value {
        w.f32(*element);
      }
    }
    OwnedDatum::Oid(value) => {
      w.u8(datum_tag::OID);
      w.u32(*value);
    }
    OwnedDatum::Jsonb(value) => {
      w.u8(datum_tag::JSONB);
      w.raw(value.as_slice())?;
    }
    OwnedDatum::Inet(value) => {
      w.u8(datum_tag::INET);
      w.text(&value.to_string())?;
    }
    OwnedDatum::Numeric(value) => {
      w.u8(datum_tag::NUMERIC);
      w.text(&value.to_string())?;
    }
    OwnedDatum::Array(value) => {
      w.u8(datum_tag::ARRAY);
      w.raw(value.as_bytes())?;
    }
  }
  Ok(())
}

fn decode_datum(r: &mut Reader<'_>) -> Result<OwnedDatum> {
  Ok(match r.u8()? {
    datum_tag::NULL => OwnedDatum::Null,
    datum_tag::BOOL => OwnedDatum::Bool(read_bool(r)?),
    datum_tag::INT1 => OwnedDatum::Int1(r.u8()? as i8),
    datum_tag::UINT1 => OwnedDatum::Uint1(r.u8()?),
    datum_tag::INT2 => OwnedDatum::Int2(r.i32()? as i16),
    datum_tag::UINT2 => OwnedDatum::Uint2(r.u32()? as u16),
    datum_tag::INT4 => OwnedDatum::Int4(r.i32()?),
    datum_tag::UINT4 => OwnedDatum::Uint4(r.u32()?),
    datum_tag::INT8 => OwnedDatum::Int8(r.i64()?),
    datum_tag::UINT8 => OwnedDatum::Uint8(r.u64()?),
    datum_tag::INT128 => OwnedDatum::Int128(r.i128()?),
    datum_tag::UINT128 => OwnedDatum::Uint128(r.i128()? as u128),
    datum_tag::FLOAT4 => OwnedDatum::Float4(r.f32()?),
    datum_tag::FLOAT8 => OwnedDatum::Float8(f64::from_bits(r.u64()?)),
    datum_tag::TEXT => OwnedDatum::Text(r.text()?),
    datum_tag::BYTEA => OwnedDatum::Bytea(LocalHipByt::from(r.raw()?)),
    datum_tag::UUID => {
      let raw = r.take(16)?;
      let mut buf = [0_u8; 16];
      buf.copy_from_slice(raw);
      OwnedDatum::Uuid(Uuid::from_bytes(buf))
    }
    datum_tag::TIMESTAMP => {
      let micro = r.i64()?;
      OwnedDatum::Timestamp(Timestamp::from_microsecond(micro).map_err(|_| Error::CorruptValue)?)
    }
    datum_tag::DATE => OwnedDatum::Date(r.i32()?),
    datum_tag::TIME => OwnedDatum::Time(r.i64()?),
    datum_tag::TIME_TZ => OwnedDatum::TimeTz(r.i64()?, r.i32()?),
    datum_tag::INTERVAL => OwnedDatum::Interval(PgInterval {
      month: r.i32()?,
      day: r.i32()?,
      micro: r.i64()?,
    }),
    datum_tag::VECTOR => {
      let dim = r.u32()? as usize;
      if dim > r.data.len() / 4 {
        return Err(Error::CorruptValue);
      }
      let mut value = Vec::with_capacity(dim);
      for _ in 0..dim {
        value.push(r.f32()?);
      }
      OwnedDatum::Vector(value)
    }
    datum_tag::OID => OwnedDatum::Oid(r.u32()?),
    datum_tag::JSONB => OwnedDatum::Jsonb(LocalHipByt::from(r.raw()?)),
    datum_tag::INET => {
      let text = r.text()?;
      OwnedDatum::Inet(
        text
          .as_str()
          .parse::<IpNet>()
          .map_err(|_| Error::CorruptValue)?,
      )
    }
    datum_tag::NUMERIC => {
      let text = r.text()?;
      OwnedDatum::Numeric(
        text
          .as_str()
          .parse::<PgNumeric>()
          .map_err(|_| Error::CorruptValue)?,
      )
    }
    datum_tag::ARRAY => OwnedDatum::Array(
      PgArray::from_raw_bytes(LocalHipByt::from(r.raw()?)).ok_or(Error::CorruptValue)?,
    ),
    _ => return Err(Error::CorruptValue),
  })
}

/// Encodes one database descriptor.
pub(crate) fn encode_database(meta: &DatabaseMeta) -> Result<Vec<u8>> {
  let mut w = Writer::new(&[]);
  w.u8(FORMAT);
  w.u32(meta.pg_oid);
  w.text(meta.name.as_str())?;
  w.text(meta.datlocale.as_str())?;
  w.u8(meta.datlocprovider as u8);
  w.i32(meta.encoding);
  w.text(meta.collate.as_str())?;
  w.text(meta.ctype.as_str())?;
  w.u64(meta.db_id.get());
  w.u64(meta.owner_role_id.get());
  encode_ceiling(&mut w, meta.timeout_ceiling);
  w.u32(meta.max_conn);
  Ok(w.buf)
}

/// Decodes one database descriptor.
pub(crate) fn decode_database(raw: &[u8]) -> Result<DatabaseMeta> {
  let mut r = Reader::new(raw);
  let format = r.u8()?;
  if !(FORMAT_V1..=FORMAT_V3).contains(&format) {
    return Err(Error::CorruptValue);
  }
  let pg_oid = r.u32()?;
  let name = r.text()?;
  let datlocale = r.text()?;
  let datlocprovider = char::from_u32(u32::from(r.u8()?)).ok_or(Error::CorruptValue)?;
  let encoding = r.i32()?;
  let collate = r.text()?;
  let ctype = r.text()?;
  let (db_id, owner_role_id) = if format >= FORMAT_V2 {
    (DatabaseId::new(r.u64()?), RoleId::new(r.u64()?))
  } else {
    (DatabaseId::new(0), RoleId::new(0))
  };
  let (timeout_ceiling, max_conn) = if format >= FORMAT_V3 {
    (decode_ceiling(&mut r)?, r.u32()?)
  } else {
    (TimeoutCeiling::default(), 0)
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
  })
}

/// Encodes one tenant descriptor.
pub(crate) fn encode_tenant(meta: &TenantMeta) -> Result<Vec<u8>> {
  let mut w = Writer::new(&[]);
  w.u8(FORMAT);
  w.u64(meta.tenant_id.get());
  w.text(meta.name.as_str())?;
  w.u64(meta.catalog_epoch);
  encode_ceiling(&mut w, meta.timeout_ceiling);
  w.u8(u8::from(meta.require_tls));
  w.u32(meta.max_conn);
  Ok(w.buf)
}

/// Decodes one tenant descriptor.
pub(crate) fn decode_tenant(raw: &[u8]) -> Result<TenantMeta> {
  let mut r = Reader::new(raw);
  let format = r.u8()?;
  if !(FORMAT_V1..=FORMAT_V3).contains(&format) {
    return Err(Error::CorruptValue);
  }
  let tenant_id = TenantId::new(r.u64()?);
  let name = r.text()?;
  let catalog_epoch = r.u64()?;
  let timeout_ceiling = decode_ceiling(&mut r)?;
  let (require_tls, max_conn) = if format >= FORMAT_V3 {
    (read_bool(&mut r)?, r.u32()?)
  } else if format == FORMAT_V2 {
    (read_bool(&mut r)?, 0)
  } else {
    (false, 0)
  };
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
  let mut w = Writer::new(&[]);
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
  encode_ceiling(&mut w, meta.timeout_ceiling);
  Ok(w.buf)
}

/// Decodes one tenant-scoped role descriptor.
pub(crate) fn decode_role(raw: &[u8]) -> Result<RoleMeta> {
  let mut r = Reader::new(raw);
  let format = r.u8()?;
  // Roles first appear in `FORMAT_V3`; later versions keep the same body until
  // an explicit migration bumps the decoder together with the encoder.
  if !(FORMAT_V3..=FORMAT).contains(&format) {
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
  let timeout_ceiling = decode_ceiling(&mut r)?;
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

/// Reads one boolean byte.
fn read_bool(r: &mut Reader<'_>) -> Result<bool> {
  match r.u8()? {
    0 => Ok(false),
    1 => Ok(true),
    _ => Err(Error::CorruptValue),
  }
}

/// Rejects a length that cannot fit the remaining bytes.
fn bounded_len(len: u32, remain: usize) -> Result<usize> {
  let len = usize::try_from(len).map_err(|_| Error::CorruptValue)?;
  if len > remain {
    return Err(Error::CorruptValue);
  }
  Ok(len)
}

impl GeneratedKind {
  /// Decodes a raw discriminant.
  pub(crate) fn from_u8(raw: u8) -> Result<Self> {
    match raw {
      0 => Ok(Self::None),
      1 => Ok(Self::Stored),
      2 => Ok(Self::Virtual),
      _ => Err(Error::CorruptValue),
    }
  }
}

impl ReplicaIdentity {
  /// Decodes a raw discriminant.
  pub(crate) fn from_u8(raw: u8) -> Result<Self> {
    match raw {
      0 => Ok(Self::Default),
      1 => Ok(Self::Nothing),
      2 => Ok(Self::Full),
      3 => Ok(Self::Index),
      _ => Err(Error::CorruptValue),
    }
  }
}

impl ConstraintKind {
  /// Decodes a raw discriminant.
  pub(crate) fn from_u8(raw: u8) -> Result<Self> {
    match raw {
      0 => Ok(Self::Check),
      1 => Ok(Self::ForeignKey),
      2 => Ok(Self::PrimaryKey),
      3 => Ok(Self::Unique),
      4 => Ok(Self::Trigger),
      5 => Ok(Self::Exclusion),
      6 => Ok(Self::NotNull),
      _ => Err(Error::CorruptValue),
    }
  }
}
