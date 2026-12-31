//! Bind REFERENCES once, before publishing a table or validating historical rows.

use anydb_base::DatabaseId;
use anydb_catalog::{ForeignKeyMeta, IndexKeyAttr, IndexMeta};
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::TenantPlaneSpi;

use super::{
  context::{DdlCtx, resolve_object_schema},
  prelude::*,
};
use crate::{
  engine::OrgId,
  sql::exec_bridge::{check_fk_ref_priv, target_pk_col_li},
};

pub(super) struct Reference<'a> {
  pub(super) schema: Option<&'a str>,
  pub(super) table: &'a str,
  pub(super) columns: &'a [LocalHipStr<'static>],
}

pub(super) struct BoundReference {
  pub(super) meta: TableMeta,
  pub(super) schema: LocalHipStr<'static>,
  pub(super) columns: Vec<ColId>,
  pub(super) ref_index_oid: u32,
  pub(super) ref_is_pk: bool,
}

impl Reference<'_> {
  pub(super) fn bind<'c, B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
    self,
    engine: &EngineCtx<B, P>,
    auth: &SessionIdentity,
    child: &TableMeta,
    search_li: &[String],
    child_columns: impl ExactSizeIterator<Item = PgResult<&'c ColumnMeta>>,
  ) -> PgResult<BoundReference> {
    let (meta, schema) =
      resolve_ref_meta_for_ddl(engine, auth, child, self.schema, self.table, search_li)?;
    if child.temporary != meta.temporary || (child.temporary && child.schema_id != meta.schema_id) {
      return Err(pg_error(
        "42P16",
        "temporary tables may only have foreign key relationships within the same session",
      ));
    }
    if !child.unlogged && meta.unlogged {
      return Err(pg_error(
        "42P16",
        "constraints on permanent tables may reference only permanent tables",
      ));
    }
    let columns = resolve_ref_col_li_for_ddl(&meta, self.columns)?;
    if child_columns.len() != columns.len() {
      return Err(pg_error(
        "42830",
        "number of referencing and referenced columns for foreign key disagree",
      ));
    }
    let (ref_index_oid, ref_is_pk, matched_idx) =
      resolve_fk_candidate_index(engine, auth, &meta, &columns)?;
    check_fk_ref_priv(engine, auth, &meta, &columns)?;
    for (child_column, &id) in child_columns.zip(&columns) {
      let source = child_column?;
      let target = fk_column(&meta, id)?;
      if !fk_cols_compatible(source, target) {
        return Err(pg_error(
          "42804",
          format!(
            "foreign key constraint cannot be implemented: incompatible types {} and {}",
            source.pg_type.name(),
            target.pg_type.name()
          ),
        ));
      }
      if let Some(idx) = matched_idx {
        validate_fk_index_key_attr(engine, auth, idx, target)?;
      }
    }
    Ok(BoundReference {
      meta,
      schema,
      columns,
      ref_index_oid,
      ref_is_pk,
    })
  }

  pub(super) fn bind_columns<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
    self,
    ctx: &DdlCtx<'_, '_, B, P>,
    child: &TableMeta,
    columns: &[ColId],
  ) -> PgResult<BoundReference> {
    self.bind(
      ctx.engine,
      ctx.auth,
      child,
      ctx.search_li,
      columns.iter().map(|&id| fk_column(child, id)),
    )
  }
}

fn fk_column(meta: &TableMeta, id: ColId) -> PgResult<&ColumnMeta> {
  meta
    .column(id)
    .ok_or_else(|| internal("foreign key column missing from table descriptor"))
}

/// Bound foreign-key metadata `(constraint_oid, ref_index_oid, ref_is_pk)` per constraint.
pub(super) type ForeignKeyBinding = (u32, u32, bool);

/// Matched referenced index `(index_oid, is_primary_key, index_meta)`.
type CandidateIndexMatch<'a> = (u32, bool, Option<&'a IndexMeta>);

pub(super) fn bind_table_foreign_keys<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  ctx: &DdlCtx<'_, '_, B, P>,
  child: &mut TableMeta,
  keys: &mut [ForeignKey],
) -> PgResult<Vec<ForeignKeyBinding>> {
  // Both lists are produced in declaration order by parse_table_def.
  let mut constraints = child
    .constraint_li
    .iter()
    .filter(|c| c.kind == ConstraintKind::ForeignKey);
  let mut bindings = Vec::with_capacity(keys.len());
  for fk in keys {
    let con = constraints
      .next()
      .ok_or_else(|| internal("foreign key missing constraint descriptor"))?;
    let target = Reference {
      schema: fk.ref_schema.as_deref(),
      table: &fk.ref_table,
      columns: &fk.ref_col_name_li,
    }
    .bind_columns(ctx, child, &fk.col_li)?;
    fk.ref_schema = Some(target.schema);
    child.foreign_key_li.push(ForeignKeyMeta {
      name: fk.name.clone(),
      pg_oid: con.pg_oid.get(),
      parent_oid: None,
      ref_schema_id: target.meta.schema_id,
      ref_table_id: target.meta.table_id,
      col_li: fk.col_li.clone(),
      ref_col_li: target.columns,
      on_delete: fk.on_delete,
      on_update: fk.on_update,
      match_type: fk.match_type,
      deferrable: false,
      initially_deferred: false,
    });
    bindings.push((con.pg_oid.get(), target.ref_index_oid, target.ref_is_pk));
  }
  Ok(bindings)
}

fn resolve_ref_meta_for_ddl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
  auth: &SessionIdentity,
  self_meta: &TableMeta,
  schema: Option<&str>,
  name: &str,
  search_li: &[String],
) -> PgResult<(TableMeta, LocalHipStr<'static>)> {
  let org = OrgId::new(auth.tenant_id.get());
  let db = DatabaseId::new(auth.db_id.get());
  let dir = engine.catalog.dir.borrow();
  let parts = schema
    .into_iter()
    .chain([name])
    .map(str::to_owned)
    .collect::<Vec<_>>();
  let lookup = |sid, name: &str| {
    if sid == self_meta.schema_id && name == self_meta.name.as_str() {
      Some(self_meta)
    } else {
      dir.table_in(org, db, sid, name).map(|t| &t.meta)
    }
  };
  // Store the chosen schema so later sessions never resolve a homonym on their own path.
  resolve_object_schema(engine, auth, &parts, search_li, |sid, name| {
    lookup(sid, name).is_some()
  })
  .and_then(|(sid, name)| {
    Some((
      lookup(sid, &name)?.clone(),
      dir.schema_by_id(org, db, sid)?.name.clone(),
    ))
  })
  .ok_or_else(|| {
    pg_error(
      SQLSTATE_UNDEFINED_TABLE,
      format!("relation \"{name}\" does not exist"),
    )
  })
}

fn resolve_ref_col_li_for_ddl(
  ref_meta: &TableMeta,
  ref_col_name_li: &[LocalHipStr<'static>],
) -> PgResult<Vec<ColId>> {
  if ref_col_name_li.is_empty() {
    return target_pk_col_li(ref_meta)?
      .map(<[ColId]>::to_vec)
      .ok_or_else(|| {
        pg_error(
          "42830",
          format!(
            "there is no primary key for referenced table \"{}\"",
            ref_meta.name.as_str()
          ),
        )
      });
  }
  let mut out = Vec::with_capacity(ref_col_name_li.len());
  for name in ref_col_name_li {
    let Some(col) = ref_meta
      .column_li
      .iter()
      .find(|col| !col.dropped && col.name.as_str() == name.as_str())
    else {
      return Err(pg_error(
        SQLSTATE_UNDEFINED_COLUMN,
        format!(
          "column \"{}\" referenced in foreign key constraint does not exist",
          name.as_str()
        ),
      ));
    };
    out.push(col.col_id);
  }
  Ok(out)
}

fn same_col_set(cand_li: &[ColId], ref_col_li: &[ColId]) -> bool {
  cand_li.len() == ref_col_li.len() && ref_col_li.iter().all(|cid| cand_li.contains(cid))
}

fn db_collate_name<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
  auth: &SessionIdentity,
) -> Option<String> {
  let org_id = OrgId::new(auth.tenant_id.get());
  let db_id = DatabaseId::new(auth.db_id.get());
  engine
    .catalog
    .dir
    .borrow()
    .database_meta(org_id, db_id)
    .map(|meta| meta.collate.as_str().to_owned())
}

fn resolve_fk_candidate_index<'a, B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
  auth: &SessionIdentity,
  ref_meta: &'a TableMeta,
  ref_col_li: &[ColId],
) -> PgResult<CandidateIndexMatch<'a>> {
  if ref_col_li.is_empty() {
    return Err(pg_error(
      "42830",
      format!(
        r#"there is no unique constraint matching given keys for referenced table "{}""#,
        ref_meta.name
      ),
    ));
  }
  let has_dup = ref_col_li
    .iter()
    .enumerate()
    .any(|(i, cid)| ref_col_li[i + 1..].contains(cid));
  if has_dup {
    return Err(pg_error(
      "42830",
      "foreign key referenced-columns list must not contain duplicates",
    ));
  }
  if let Some(pk_con) = ref_meta.constraint_li.iter().find(|c| {
    c.kind == ConstraintKind::PrimaryKey && c.conenforced && same_col_set(&c.col_li, ref_col_li)
  }) {
    let pk_idx = ref_meta.index_li.iter().find(|idx| {
      idx.unique
        && idx.state.is_public()
        && idx.pred_raw.is_none()
        && idx.expr_raw.is_none()
        && idx.name.as_str() == pk_con.name.as_str()
        && same_col_set(&idx.key_col_li, ref_col_li)
    });
    return Ok((pk_idx.map_or(0, |idx| idx.pg_oid), true, pk_idx));
  }

  let db_coll = db_collate_name(engine, auth);
  let mut attr_err = None;
  for idx in &ref_meta.index_li {
    if !idx.unique
      || !idx.is_btree()
      || !idx.state.is_public()
      || idx.pred_raw.is_some()
      || idx.expr_raw.is_some()
      || !same_col_set(&idx.key_col_li, ref_col_li)
    {
      continue;
    }
    match check_index_key_attrs(ref_meta, idx, db_coll.as_deref()) {
      Ok(()) => return Ok((idx.pg_oid, false, Some(idx))),
      Err(err) => {
        if attr_err.is_none() {
          attr_err = Some(err);
        }
      }
    }
  }
  if let Some(err) = attr_err {
    return Err(err);
  }
  if ref_meta.constraint_li.iter().any(|c| {
    c.kind == ConstraintKind::Unique && c.conenforced && same_col_set(&c.col_li, ref_col_li)
  }) {
    return Ok((0, false, None));
  }
  Err(pg_error(
    "42830",
    format!(
      r#"there is no unique constraint matching given keys for referenced table "{}""#,
      ref_meta.name
    ),
  ))
}

fn check_index_key_attrs(
  ref_meta: &TableMeta,
  idx: &IndexMeta,
  db_coll: Option<&str>,
) -> PgResult<()> {
  for (pos, attr) in idx.key_attr_li.iter().enumerate() {
    let Some(&cid) = idx.key_col_li.get(pos) else {
      continue;
    };
    let target = fk_column(ref_meta, cid)?;
    validate_attr_for_col(target, attr, db_coll)?;
  }
  Ok(())
}

fn validate_fk_index_key_attr<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
  auth: &SessionIdentity,
  idx: &IndexMeta,
  target: &ColumnMeta,
) -> PgResult<()> {
  let Some(pos) = idx.key_col_li.iter().position(|&cid| cid == target.col_id) else {
    return Ok(());
  };
  let Some(attr) = idx.key_attr_li.get(pos) else {
    return Ok(());
  };
  let db_coll = db_collate_name(engine, auth);
  validate_attr_for_col(target, attr, db_coll.as_deref())
}

fn validate_attr_for_col(
  target: &ColumnMeta,
  attr: &IndexKeyAttr,
  db_coll: Option<&str>,
) -> PgResult<()> {
  if !is_default_btree_opclass(target.pg_type, attr.opclass.as_str()) {
    return Err(pg_error(
      "42804",
      format!(
        "foreign key constraint cannot be implemented: incompatible operator class \"{}\"",
        attr.opclass
      ),
    ));
  }
  let coll = attr.collation.as_str();
  if !coll.is_empty() && !coll.eq_ignore_ascii_case("default") {
    // Equality semantics only match the default index path when the explicit
    // collation is the database collation; any other collation would need an
    // equality operator the foreign-key probe cannot use.
    let matches_db = db_coll.is_some_and(|dc| coll.eq_ignore_ascii_case(dc));
    if !matches_db {
      return Err(pg_error(
        "42804",
        format!("foreign key constraint cannot be implemented: incompatible collation \"{coll}\""),
      ));
    }
  }
  Ok(())
}

pub(in crate::sql) fn is_default_btree_opclass(ty: SqlType, opclass: &str) -> bool {
  if opclass.is_empty() {
    return true;
  }
  let expected = match ty {
    SqlType::Bool => &["bool_ops"][..],
    SqlType::Bytea => &["bytea_ops"],
    SqlType::Char => &["char_ops"],
    SqlType::Name => &["name_ops"],
    SqlType::Int1 => &["int1_ops", "int2_ops"],
    SqlType::Int2 => &["int2_ops"],
    SqlType::Int4 => &["int4_ops"],
    SqlType::Int8 => &["int8_ops"],
    SqlType::Uint1 => &["uint1_ops"],
    SqlType::Uint2 => &["uint2_ops"],
    SqlType::Uint4 => &["uint4_ops"],
    SqlType::Uint8 => &["uint8_ops"],
    SqlType::Oid => &["oid_ops"],
    SqlType::Float4 | SqlType::BinaryFloat => &["float4_ops"],
    SqlType::Float8 | SqlType::BinaryDouble => &["float8_ops"],
    SqlType::Numeric => &["numeric_ops"],
    SqlType::Text => &["text_ops"],
    SqlType::Varchar => &["varchar_ops", "text_ops"],
    SqlType::Bpchar => &["bpchar_ops"],
    SqlType::Date => &["date_ops"],
    SqlType::Time => &["time_ops"],
    SqlType::TimeTz => &["timetz_ops"],
    SqlType::Timestamp => &["timestamp_ops"],
    SqlType::TimestampTz => &["timestamptz_ops"],
    SqlType::Interval => &["interval_ops"],
    SqlType::Uuid => &["uuid_ops"],
    SqlType::Hash16 => &["hash16_ops"],
    SqlType::Hash32 => &["hash32_ops"],
    SqlType::Inet => &["inet_ops"],
    SqlType::Cidr => &["cidr_ops", "inet_ops"],
    SqlType::MacAddr => &["macaddr_ops"],
    SqlType::MacAddr8 => &["macaddr8_ops"],
    SqlType::Bit => &["bit_ops"],
    SqlType::VarBit => &["varbit_ops"],
    SqlType::Jsonb => &["jsonb_ops"],
    _ if ty == SqlType::AnyArray || ty.array_element().is_some() => &["array_ops"],
    _ => &[],
  };
  expected
    .iter()
    .any(|name| opclass.eq_ignore_ascii_case(name))
}

pub(in crate::sql) fn fk_index_attr_default(meta: &TableMeta, index: &IndexMeta) -> bool {
  index.key_attr_li.iter().enumerate().all(|(pos, attr)| {
    (attr.collation.is_empty() || attr.collation.eq_ignore_ascii_case("default"))
      && index
        .key_col_li
        .get(pos)
        .and_then(|cid| meta.column(*cid))
        .is_some_and(|col| is_default_btree_opclass(col.pg_type, attr.opclass.as_str()))
  })
}

fn fk_cols_compatible(source: &ColumnMeta, target: &ColumnMeta) -> bool {
  if source.enum_type_oid != target.enum_type_oid {
    return false;
  }
  let src_elem = source.elem_type.or_else(|| source.pg_type.array_element());
  let dst_elem = target.elem_type.or_else(|| target.pg_type.array_element());
  if src_elem.is_some() || dst_elem.is_some() {
    let (Some(se), Some(de)) = (src_elem, dst_elem) else {
      return false;
    };
    return se == de
      || matches!(
        (se, de),
        (SqlType::Text, SqlType::Varchar) | (SqlType::Varchar, SqlType::Text)
      );
  }
  fk_types_compatible(source.pg_type, target.pg_type)
}

/// B-tree operator family shared by the default operator classes of several
/// built-in types. Types outside these families only compare equal to
/// themselves without an implicit cast.
#[derive(Clone, Copy, PartialEq, Eq)]
enum BtreeFamily {
  Integer,
  Unsigned,
  Float,
  Text,
}

/// Input type of the default B-tree operator class for `ty`.
///
/// PostgreSQL's `varchar_ops` and `cidr_ops` are not default operator classes:
/// `varchar` columns use `text_ops` and `cidr` columns use `inet_ops`, whose
/// operator class input types are `text` and `inet`.
fn fk_opclass_input_type(ty: SqlType) -> SqlType {
  match ty {
    SqlType::Varchar => SqlType::Text,
    SqlType::Cidr => SqlType::Inet,
    SqlType::BinaryFloat => SqlType::Float4,
    SqlType::BinaryDouble => SqlType::Float8,
    other => other,
  }
}

fn fk_family(ty: SqlType) -> Option<BtreeFamily> {
  match ty {
    SqlType::Int1 | SqlType::Int2 | SqlType::Int4 | SqlType::Int8 => Some(BtreeFamily::Integer),
    SqlType::Uint1 | SqlType::Uint2 | SqlType::Uint4 | SqlType::Uint8 => {
      Some(BtreeFamily::Unsigned)
    }
    SqlType::Float4 | SqlType::Float8 | SqlType::BinaryFloat | SqlType::BinaryDouble => {
      Some(BtreeFamily::Float)
    }
    SqlType::Text | SqlType::Varchar | SqlType::Name => Some(BtreeFamily::Text),
    _ => None,
  }
}

/// Whether the referenced default operator family contains a cross-type
/// equality operator between `ref_ty` and `child_ty` (and a self-equality
/// operator for the child type), allowing the probe to use the index directly.
fn fk_family_has_eq(ref_ty: SqlType, child_ty: SqlType) -> bool {
  let Some(family) = fk_family(ref_ty) else {
    return false;
  };
  fk_family(child_ty) == Some(family)
}

/// Whether PostgreSQL has an implicit cast from `source` to `target`.
fn fk_implicit_cast(source: SqlType, target: SqlType) -> bool {
  if source == target {
    return true;
  }
  let signed_rank = |ty: SqlType| match ty {
    SqlType::Int1 => Some(1),
    SqlType::Int2 => Some(2),
    SqlType::Int4 => Some(3),
    SqlType::Int8 => Some(4),
    _ => None,
  };
  let unsigned_rank = |ty: SqlType| match ty {
    SqlType::Uint1 => Some(1),
    SqlType::Uint2 => Some(2),
    SqlType::Uint4 => Some(3),
    SqlType::Uint8 => Some(4),
    _ => None,
  };
  if let (Some(source_rank), Some(target_rank)) = (signed_rank(source), signed_rank(target)) {
    return source_rank <= target_rank;
  }
  if let (Some(source_rank), Some(target_rank)) = (unsigned_rank(source), unsigned_rank(target)) {
    return source_rank <= target_rank;
  }
  let is_float = |ty: SqlType| {
    matches!(
      ty,
      SqlType::Float4 | SqlType::Float8 | SqlType::BinaryFloat | SqlType::BinaryDouble
    )
  };
  if (signed_rank(source).is_some() || unsigned_rank(source).is_some())
    && (target == SqlType::Numeric || is_float(target))
  {
    return true;
  }
  if source == SqlType::Numeric && is_float(target) {
    return true;
  }
  let text_like = |ty: SqlType| matches!(ty, SqlType::Text | SqlType::Varchar | SqlType::Bpchar);
  if text_like(source) && text_like(target) {
    return true;
  }
  if matches!(target, SqlType::Name)
    && matches!(source, SqlType::Text | SqlType::Varchar | SqlType::Bpchar)
  {
    return true;
  }
  if matches!(source, SqlType::Char | SqlType::Name) && target == SqlType::Text {
    return true;
  }
  matches!(
    (source, target),
    (SqlType::Cidr, SqlType::Inet)
      | (SqlType::Bit, SqlType::VarBit)
      | (SqlType::VarBit, SqlType::Bit)
      | (SqlType::Int2 | SqlType::Int4 | SqlType::Int8, SqlType::Oid)
      | (SqlType::MacAddr8, SqlType::MacAddr)
  )
}

fn fk_types_compatible(child_ty: SqlType, ref_ty: SqlType) -> bool {
  if child_ty == ref_ty {
    return true;
  }
  // A cross-type equality operator in the referenced index's operator family
  // can serve the probe directly, as for int2/int4/int8 and float4/float8.
  if fk_family_has_eq(ref_ty, child_ty) {
    return true;
  }
  // Otherwise PostgreSQL uses the operator class input type's primary
  // equality operator, requiring both columns to cast to it implicitly.
  let opcintype = fk_opclass_input_type(ref_ty);
  fk_implicit_cast(ref_ty, opcintype) && fk_implicit_cast(child_ty, opcintype)
}
