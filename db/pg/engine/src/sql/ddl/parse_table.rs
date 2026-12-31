//! CREATE TABLE element parsing.

use core::num::NonZeroU32;

use anydb_catalog::FkMatch;
use anydb_pg_parser::{Lexer, RefMatch, TokenKind};
use anydb_spi_kv::KvStore;
use anydb_spi_type::{CharacterWidth, TypeErr};
use ihash::{HashMap, HashMapExt};

use super::{
  alter_constraint::{check_inline_col_constraint_deferrable, check_table_constraint_deferrable},
  alter_table_util::parse_inline_constraint_name,
  context::node_list_part_li,
  parse_util::{collect_ident_list, column_type, node_list_name},
  prelude::*,
  table::{
    constraint::{
      TableKeyKind, UniqueSpec, index_key_supported, resolve_table_key_col_li,
      unsupported_unique_key, validate_pk_cols_supported,
    },
    like::{
      LikeExpandCtx, LikeExpandTarget, collect_reserved_constraint_names, expand_like_element,
      finalize_like_pk_index_li, resolve_source,
    },
  },
};
use crate::sql::dml_host::require_persistable_column_type;

/// Maps the parsed `MATCH` kind to the catalog match type.
fn fk_match(kind: Option<RefMatch>) -> FkMatch {
  match kind {
    Some(RefMatch::Full) => FkMatch::Full,
    Some(RefMatch::Partial) => FkMatch::Partial,
    Some(RefMatch::Simple) | None => FkMatch::Simple,
  }
}

/// Extracts the `(ref_table, ref_schema)` target of a `REFERENCES` clause.
pub(super) fn parse_ref_target(
  arena: &AstArena<'_>,
  table: NodeList,
) -> PgResult<(LocalHipStr<'static>, Option<LocalHipStr<'static>>)> {
  let part_li = node_list_part_li(arena, table);
  let Some(ref_tbl) = part_li.last().filter(|name| !name.is_empty()) else {
    return Err(pg_error(SQLSTATE_SYNTAX_ERROR, "missing object name"));
  };
  let ref_schema = match part_li.as_slice() {
    [schema, _] | [_, schema, _] => Some(LocalHipStr::from(schema.as_str())),
    _ => None,
  };
  Ok((LocalHipStr::from(ref_tbl.as_str()), ref_schema))
}

/// Maps the parsed `MATCH` kind to the catalog match type, rejecting `MATCH PARTIAL`.
pub(super) fn checked_fk_match(kind: Option<RefMatch>, enforced: bool) -> PgResult<FkMatch> {
  if !enforced {
    return Err(pg_error(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      "NOT ENFORCED foreign keys are not supported",
    ));
  }
  let matched = fk_match(kind);
  if matched == FkMatch::Partial {
    return Err(pg_error(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      "MATCH PARTIAL not yet implemented",
    ));
  }
  Ok(matched)
}

// --- parsing helpers -------------------------------------------------------

/// Inputs for parsing one `CREATE TABLE` element list.
pub(super) struct ParseTableReq<'a, 'ast, F, B: KvStore, P: TenantPlaneSpi + 'static> {
  pub(super) arena: &'a AstArena<'ast>,
  pub(super) def: &'a TableDef,
  pub(super) sql: &'a str,
  pub(super) plugin_reg: &'a PluginRegistry,
  pub(super) engine: &'a EngineCtx<B, P>,
  pub(super) auth: &'a SessionIdentity,
  pub(super) search_li: &'a [String],
  pub(super) enum_oid: F,
}

pub(super) struct ParsedTable {
  pub(super) name: String,
  pub(super) column_li: Vec<ColumnMeta>,
  pub(super) constraint_li: Vec<ParsedConstraint>,
  pub(super) index_li: Vec<IndexMeta>,
  pub(super) identity_col: Option<ColId>,
  pub(super) fk_li: Vec<ForeignKey>,
}

/// One constraint parsed from `CREATE TABLE`, before its catalog OID exists.
pub(super) struct ParsedConstraint {
  pub(super) name: LocalHipStr<'static>,
  pub(super) kind: ConstraintKind,
  pub(super) conenforced: bool,
  pub(super) convalidated: bool,
  pub(super) conperiod: bool,
  pub(super) col_li: Vec<ColId>,
  pub(super) expr_raw: Option<Vec<u8>>,
}

impl ParsedConstraint {
  /// Builds one enforced, non-period constraint.
  pub(super) fn new(
    name: LocalHipStr<'static>,
    kind: ConstraintKind,
    col_li: Vec<ColId>,
    expr_raw: Option<Vec<u8>>,
  ) -> Self {
    Self {
      name,
      kind,
      conenforced: true,
      convalidated: true,
      conperiod: false,
      col_li,
      expr_raw,
    }
  }

  /// Builds a PostgreSQL 17+ first-class `NOT NULL` constraint.
  pub(super) fn not_null(name: &str, col_li: Vec<ColId>) -> Self {
    Self::new(
      LocalHipStr::from(name),
      ConstraintKind::NotNull,
      col_li,
      None,
    )
  }

  /// Attaches the allocated catalog OID.
  pub(super) fn into_meta(self, pg_oid: NonZeroU32) -> ConstraintMeta {
    ConstraintMeta {
      name: self.name,
      pg_oid,
      kind: self.kind,
      conenforced: self.conenforced,
      convalidated: self.convalidated,
      conperiod: self.conperiod,
      col_li: self.col_li,
      expr_raw: self.expr_raw,
    }
  }
}

/// Whether `text` contains `name` as a SQL identifier token, ignoring literals and comments.
pub(super) fn ident_in_text(text: &str, name: &str) -> bool {
  if name.is_empty() {
    return false;
  }
  let mut lex = Lexer::new(text);
  while let Ok(tok) = lex.next_token() {
    match tok.kind {
      TokenKind::Eof => return false,
      TokenKind::Ident { name: tok_name, .. } if tok_name.as_str().eq_ignore_ascii_case(name) => {
        return true;
      }
      TokenKind::Keyword { text: kw, .. } if kw.eq_ignore_ascii_case(name) => return true,
      _ => {}
    }
  }
  false
}

/// Replaces SQL identifier tokens matching `from` with `to`, preserving literals and comments.
///
/// `LIKE` copies expressions that keep the source table qualifier, so the
/// cloned constraint or generated expression must point at the new relation.
pub(super) fn replace_ident(text: &str, from: &str, to: &str) -> String {
  if from.is_empty() || from.eq_ignore_ascii_case(to) {
    return String::from(text);
  }
  let mut lex = Lexer::new(text);
  let mut out = String::with_capacity(text.len());
  let mut cursor = 0_usize;
  loop {
    let Ok(tok) = lex.next_token() else {
      return String::from(text);
    };
    let quoted = match &tok.kind {
      TokenKind::Eof => break,
      TokenKind::Ident { name, quoted } if name.as_str().eq_ignore_ascii_case(from) => *quoted,
      TokenKind::Keyword { text: kw, .. } if kw.eq_ignore_ascii_case(from) => false,
      _ => continue,
    };
    let start = tok.span.start() as usize;
    let end = tok.span.end() as usize;
    if let Some(prefix) = text.get(cursor..start) {
      out.push_str(prefix);
    }
    if quoted {
      out.push('"');
      out.push_str(&to.replace('"', "\"\""));
      out.push('"');
    } else {
      out.push_str(to);
    }
    cursor = end;
  }
  if let Some(tail) = text.get(cursor..) {
    out.push_str(tail);
  }
  out
}

#[inline(never)]
pub(super) fn parse_table_def<F, B, P>(req: ParseTableReq<'_, '_, F, B, P>) -> PgResult<ParsedTable>
where
  F: Fn(&[&str]) -> Option<u32>,
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
{
  let ParseTableReq {
    arena,
    def,
    sql,
    plugin_reg,
    engine,
    auth,
    search_li,
    enum_oid,
  } = req;
  let table_name = node_list_name(arena, def.name)?;
  let mut column_li: Vec<ColumnMeta> = Vec::new();
  let mut constraint_li: Vec<ParsedConstraint> = Vec::new();
  let mut index_li = Vec::new();
  let mut fk_li: Vec<ForeignKey> = Vec::new();
  let mut identity_col = None;
  let mut inline_pk_li = Vec::new();
  let mut table_pk_li = Vec::new();
  let mut table_pk_name = None;
  let mut unique_li: Vec<UniqueSpec> = Vec::new();
  let mut col_by_name: HashMap<String, ColId> = HashMap::new();
  let mut like_pk_index_li = Vec::new();
  let element_slice = arena.list_slice(def.element_li);
  let reserved_constraint_name_li = collect_reserved_constraint_names(arena, element_slice);
  let dir = engine.catalog.dir.borrow();
  let like_ctx = LikeExpandCtx {
    dir: &dir,
    auth,
    search_li,
    table_name: &table_name,
    reserved_constraint_name_li: &reserved_constraint_name_li,
  };
  // PostgreSQL resolves all LIKE sources before checking for duplicate columns.
  // Keep declaration order and look up each source only once.
  let mut source_li = element_slice
    .iter()
    .filter_map(|id| match arena.node(*id) {
      Node::TableLike(like) => Some(resolve_source(&like_ctx, arena, like)),
      _ => None,
    })
    .collect::<PgResult<Vec<_>>>()?
    .into_iter();

  // Collect every declared column and its stable `ColId` before binding table
  // constraints so forward references and out-of-order constraints never drop
  // or shorten key columns.
  for id in element_slice {
    if let Node::TableLike(like) = arena.node(*id) {
      let source = source_li
        .next()
        .ok_or_else(|| pg_error(SQLSTATE_INTERNAL_ERROR, "missing resolved LIKE source"))?;
      expand_like_element(
        &like_ctx,
        source,
        like,
        LikeExpandTarget {
          column_li: &mut column_li,
          col_by_name: &mut col_by_name,
          constraint_li: &mut constraint_li,
          index_li: &mut index_li,
          identity_col: &mut identity_col,
          like_pk_index_li: &mut like_pk_index_li,
        },
      )?;
      continue;
    }
    let Node::Column(column) = arena.node(*id) else {
      continue;
    };
    let col_id = ColId::new(u32::try_from(column_li.len() + 1).unwrap_or(u32::MAX));
    let col_name = column.name.name.as_str();
    if col_by_name.insert(col_name.to_owned(), col_id).is_some() {
      return Err(pg_error(
        SQLSTATE_DUPLICATE_COLUMN,
        format!("column \"{col_name}\" specified more than once"),
      ));
    }
    let (mut ty, elem_type, serial, enum_type_oid, typmod) = match arena.node(column.type_name) {
      Node::Type(type_name) => {
        let enum_type_oid = if type_name.builtin.is_none() {
          let part_li = node_list_part_li(arena, type_name.name);
          let ref_li: Vec<&str> = part_li.iter().map(String::as_str).collect();
          enum_oid(&ref_li)
        } else {
          None
        };
        // A catalog enum stores its labels as text; resolving it through
        // the static map would reject a perfectly valid user type.
        let (ty, elem, serial) = if enum_type_oid.is_some() {
          if type_name.array_dim > 0 {
            (SqlType::AnyArray, Some(SqlType::Text), false)
          } else {
            (SqlType::Text, None, false)
          }
        } else {
          column_type(arena, type_name, Some(plugin_reg))?
        };
        (
          ty,
          elem,
          serial,
          enum_type_oid,
          column_typmod(arena, type_name, ty)?,
        )
      }
      _ => (SqlType::Text, None, false, None, -1),
    };
    if ty == SqlType::AnyArray
      && let Some(elem) = elem_type
    {
      // Keep the concrete array OID so drivers decode elements correctly.
      ty = elem.array_of();
    }
    let mut meta = ColumnMeta::new(col_id, col_name, ty);
    meta.typmod = typmod;
    if let Some(elem) = elem_type {
      meta = meta.with_elem_type(elem);
    }
    meta.enum_type_oid = enum_type_oid;
    let mut identity = serial;
    let mut primary = false;
    for constraint_id in arena.list_slice(column.constraint_li) {
      let Node::Constraint { span, node, .. } = arena.node(*constraint_id) else {
        continue;
      };
      check_inline_col_constraint_deferrable(arena, sql, node, *span)?;
      let inline = parse_inline_constraint_name(span.slice(sql));
      match node {
        Constraint::NotNull => meta.not_null = true,
        Constraint::Identity { .. } => identity = true,
        Constraint::PrimaryKey => {
          if primary || !inline_pk_li.is_empty() {
            return Err(pg_error(
              "42P16",
              format!("multiple primary keys for table \"{table_name}\" are not allowed"),
            ));
          }
          primary = true;
        }
        Constraint::Unique { nulls_not_distinct } => unique_li.push(UniqueSpec {
          key_li: vec![col_id],
          explicit_name: inline,
          nulls_not_distinct: *nulls_not_distinct,
        }),
        Constraint::Check(expr_id) => {
          let expr_sql = arena.expr(*expr_id).span().slice(sql);
          constraint_li.push(ParsedConstraint::new(
            LocalHipStr::from(inline.unwrap_or_else(|| format!("{table_name}_{col_name}_check"))),
            ConstraintKind::Check,
            vec![col_id],
            Some(expr_sql.as_bytes().to_vec()),
          ));
        }
        Constraint::Generated { expr, stored } => {
          meta.attgenerated = match stored {
            Some(false) => GeneratedKind::Virtual,
            _ => GeneratedKind::Stored,
          };
          let gen_sql = arena.expr(*expr).span().slice(sql);
          meta.default_val = Some(OwnedDatum::Text(LocalHipStr::from(gen_sql)));
        }
        Constraint::Default(expr) => {
          // A plain default keeps its source expression; the insert path
          // evaluates it once per row so volatile defaults stay correct.
          let default_sql = arena.expr(*expr).span().slice(sql);
          meta.default_val = Some(OwnedDatum::Text(LocalHipStr::from(default_sql)));
        }
        Constraint::References {
          table,
          column_li,
          match_type,
          on_update,
          on_delete,
          enforced,
        } => {
          let match_type = checked_fk_match(*match_type, enforced.unwrap_or(true))?;
          let (ref_table, ref_schema) = parse_ref_target(arena, *table)?;
          let ref_col_li: Vec<LocalHipStr<'static>> = collect_ident_list(arena, *column_li)
            .into_iter()
            .map(LocalHipStr::from)
            .collect();
          let fk_name = LocalHipStr::from(inline.unwrap_or_else(|| format!("{col_name}_fkey")));
          constraint_li.push(ParsedConstraint::new(
            fk_name.clone(),
            ConstraintKind::ForeignKey,
            vec![col_id],
            None,
          ));
          fk_li.push(ForeignKey {
            name: fk_name,
            col_li: vec![col_id],
            ref_table,
            ref_schema,
            ref_col_name_li: ref_col_li,
            on_update: fk_action(*on_update),
            on_delete: fk_action(*on_delete),
            match_type,
          });
        }
        _ => {}
      }
    }
    if primary {
      meta.not_null = true;
      inline_pk_li.push(col_id);
    }
    if identity {
      meta.not_null = true;
      identity_col = Some(col_id);
    }
    column_li.push(meta);
  }
  drop(dir);
  for id in element_slice {
    let Node::TableConstraint(constraint) = arena.node(*id) else {
      continue;
    };
    let explicit_name = constraint
      .name
      .as_ref()
      .map(|ident| ident.as_str().to_owned());
    check_table_constraint_deferrable(arena, sql, constraint)?;
    match &constraint.constraint {
      Constraint::PrimaryKey => {
        if !inline_pk_li.is_empty() || !table_pk_li.is_empty() {
          return Err(pg_error(
            "42P16",
            format!("multiple primary keys for table \"{table_name}\" are not allowed"),
          ));
        }
        table_pk_li = resolve_table_key_col_li(
          arena,
          constraint.column_li,
          &col_by_name,
          TableKeyKind::PrimaryKey,
        )?;
        table_pk_name = explicit_name;
      }
      Constraint::Unique { nulls_not_distinct } => {
        let key_li = resolve_table_key_col_li(
          arena,
          constraint.column_li,
          &col_by_name,
          TableKeyKind::Unique,
        )?;
        unique_li.push(UniqueSpec {
          key_li,
          explicit_name,
          nulls_not_distinct: *nulls_not_distinct,
        });
      }
      Constraint::Check(expr_id) => {
        let expr_sql = arena.expr(*expr_id).span().slice(sql);
        constraint_li.push(ParsedConstraint::new(
          LocalHipStr::from(
            explicit_name.unwrap_or_else(|| format!("{table_name}_check_{}", constraint_li.len())),
          ),
          ConstraintKind::Check,
          Vec::new(),
          Some(expr_sql.as_bytes().to_vec()),
        ));
      }
      Constraint::References {
        table,
        column_li: ref_col_node_li,
        match_type,
        on_update,
        on_delete,
        enforced,
      } => {
        let key_li = resolve_table_key_col_li(
          arena,
          constraint.column_li,
          &col_by_name,
          TableKeyKind::ForeignKey,
        )?;
        let match_type = checked_fk_match(*match_type, enforced.unwrap_or(true))?;
        let (ref_table, ref_schema) = parse_ref_target(arena, *table)?;
        let ref_col_name_li: Vec<LocalHipStr<'static>> =
          collect_ident_list(arena, *ref_col_node_li)
            .into_iter()
            .map(LocalHipStr::from)
            .collect();
        let fk_name = LocalHipStr::from(
          explicit_name.unwrap_or_else(|| format!("{table_name}_fkey_{}", fk_li.len())),
        );
        constraint_li.push(ParsedConstraint::new(
          fk_name.clone(),
          ConstraintKind::ForeignKey,
          key_li.clone(),
          None,
        ));
        fk_li.push(ForeignKey {
          name: fk_name,
          col_li: key_li,
          ref_table,
          ref_schema,
          ref_col_name_li,
          on_update: fk_action(*on_update),
          on_delete: fk_action(*on_delete),
          match_type,
        });
      }
      Constraint::NotNull => {
        let key_li = resolve_table_key_col_li(
          arena,
          constraint.column_li,
          &col_by_name,
          TableKeyKind::NotNull,
        )?;
        for col in &mut column_li {
          if key_li.contains(&col.col_id) {
            col.not_null = true;
          }
        }
      }
      _ => {}
    }
  }
  if column_li
    .iter()
    .any(|col| col.attgenerated != GeneratedKind::None)
  {
    let generated_name_li: Vec<String> = column_li
      .iter()
      .filter(|col| col.attgenerated != GeneratedKind::None)
      .map(|col| col.name.as_str().to_ascii_lowercase())
      .collect();
    for col in &column_li {
      if col.attgenerated == GeneratedKind::None {
        continue;
      }
      let Some(OwnedDatum::Text(expr)) = col.default_val.as_ref() else {
        continue;
      };
      if generated_name_li
        .iter()
        .any(|name| ident_in_text(expr.as_str(), name))
      {
        return Err(pg_error(
          "42P17",
          "A generated column cannot reference another generated column.",
        ));
      }
    }
  }
  if column_li.is_empty() && def.query.is_none() && element_slice.is_empty() {
    return Err(pg_error(
      SQLSTATE_SYNTAX_ERROR,
      "CREATE TABLE has no columns",
    ));
  }
  for col in &column_li {
    require_persistable_column_type(col.pg_type, col.elem_type)?;
  }
  let pk_li = if inline_pk_li.is_empty() {
    table_pk_li
  } else {
    inline_pk_li
  };
  let target_pk_col_li = pk_li.clone();
  if !pk_li.is_empty() {
    validate_pk_cols_supported(&column_li, &pk_li)?;
    for col in &mut column_li {
      if pk_li.contains(&col.col_id) {
        col.not_null = true;
      }
    }
    constraint_li.push(ParsedConstraint::new(
      LocalHipStr::from(table_pk_name.unwrap_or_else(|| format!("{table_name}_pkey"))),
      ConstraintKind::PrimaryKey,
      pk_li,
      None,
    ));
  }
  for col in &column_li {
    if col.not_null {
      constraint_li.push(ParsedConstraint::not_null(
        &format!("{}_{}_not_null", table_name, col.name.as_str()),
        vec![col.col_id],
      ));
    }
  }
  finalize_like_pk_index_li(like_pk_index_li, &target_pk_col_li, &mut index_li);
  for UniqueSpec {
    key_li,
    explicit_name,
    nulls_not_distinct,
  } in unique_li
  {
    let mut unsupported_ty = None;
    for col_id in &key_li {
      match column_li.iter().find(|col| col.col_id == *col_id) {
        Some(col) if index_key_supported(col.pg_type) => {}
        Some(col) => {
          unsupported_ty.get_or_insert(col.pg_type);
          break;
        }
        None => {
          unsupported_ty.get_or_insert(SqlType::Unknown);
          break;
        }
      }
    }
    if let Some(ty) = unsupported_ty {
      // A `UNIQUE` constraint must never succeed without an enforceable index.
      return Err(unsupported_unique_key(ty));
    }
    let suffix = key_li
      .iter()
      .map(|col| col.get().to_string())
      .collect::<Vec<_>>()
      .join("_");
    let index_name = explicit_name.unwrap_or_else(|| format!("{table_name}_u{suffix}"));
    constraint_li.push(ParsedConstraint::new(
      LocalHipStr::from(index_name.as_str()),
      ConstraintKind::Unique,
      key_li.clone(),
      None,
    ));
    let mut index = IndexMeta::new(IndexId::new(0), index_name.as_str(), 0, key_li);
    index.unique = true;
    index.nulls_not_distinct = nulls_not_distinct;
    index_li.push(index);
  }
  Ok(ParsedTable {
    name: table_name,
    column_li,
    constraint_li,
    index_li,
    identity_col,
    fk_li,
  })
}

/// Resolves the PostgreSQL type modifier of a declared column.
///
/// `varchar(n)`/`character(n)` store `n + VARHDRSZ`, `numeric(p,s)` packs both
/// fields, and time types store their fractional-second precision directly.
/// Types without a modifier stay at `-1`.
pub(super) fn column_typmod(
  arena: &AstArena<'_>,
  type_name: &TypeName,
  ty: SqlType,
) -> PgResult<i32> {
  // An array column carries the element type's modifier, so `varchar(3)[]`
  // and `bit(8)[]` keep their declared width.
  let family = if ty.is_array() || ty == SqlType::AnyArray {
    type_name.builtin.unwrap_or(ty)
  } else {
    ty
  };
  column_typmod_value(family, &typmod_value_li(arena, type_name)?)
}

/// Shared modifier encoding used by both the AST and rendered-source paths.
fn column_typmod_value(ty: SqlType, value_li: &[i32]) -> PgResult<i32> {
  match ty {
    SqlType::Varchar | SqlType::Bpchar => {
      CharacterWidth::modifier(ty, value_li).map_err(|err| match err {
        TypeErr::InvalidLen(_) => pg_error(SQLSTATE_SYNTAX_ERROR, "expected one character length"),
        _ => pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, "invalid character length"),
      })
    }
    SqlType::Numeric => {
      let [precision, scale] = match value_li {
        [] => return Ok(-1),
        [precision] => [*precision, 0],
        [precision, scale] => [*precision, *scale],
        _ => {
          return Err(pg_error(
            SQLSTATE_INVALID_PARAMETER_VALUE,
            "invalid numeric type modifier",
          ));
        }
      };
      if !(1..=1_000).contains(&precision)
        || !(-1_000..=1_000).contains(&scale)
        || scale > precision
      {
        return Err(pg_error(
          SQLSTATE_INVALID_PARAMETER_VALUE,
          "invalid numeric precision or scale",
        ));
      }
      let raw = (precision << 16) | (scale & 0xffff);
      Ok(raw.saturating_add(4))
    }
    SqlType::Timestamp | SqlType::TimestampTz | SqlType::Time | SqlType::TimeTz => {
      match value_li.first() {
        None => Ok(-1),
        Some(&precision) if (0..=6).contains(&precision) => Ok(precision),
        Some(_) => Err(pg_error(
          SQLSTATE_INVALID_PARAMETER_VALUE,
          "time precision must be between 0 and 6",
        )),
      }
    }
    SqlType::Bit | SqlType::VarBit => bit_typmod_value(ty, value_li.first().copied()),
    SqlType::Vector => match value_li.first() {
      None => Ok(-1),
      Some(&dim) if dim >= 1 => Ok(dim),
      Some(_) => Err(pg_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "vector dimension must be at least 1",
      )),
    },
    _ => Ok(-1),
  }
}

/// Reads every integer literal of a type modifier list.
fn typmod_value_li(arena: &AstArena<'_>, type_name: &TypeName) -> PgResult<Vec<i32>> {
  arena
    .list_slice(type_name.typmod_li)
    .iter()
    .map(|&id| typmod_value_of(arena, id))
    .collect()
}

/// Reads one signed integer literal of a type modifier.
fn typmod_value_of(arena: &AstArena<'_>, id: NodeId) -> PgResult<i32> {
  match arena.node(id) {
    Node::Expr(Expr::Literal {
      lit: Literal::Number { text, .. },
      ..
    }) => text
      .trim()
      .replace('_', "")
      .parse::<i32>()
      .map_err(|_| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, "invalid type modifier")),
    Node::Expr(Expr::Unary {
      op: UnaryOp::Plus,
      expr,
      ..
    }) => typmod_value_of(arena, expr.node()),
    Node::Expr(Expr::Unary {
      op: UnaryOp::Minus,
      expr,
      ..
    }) => typmod_value_of(arena, expr.node())?
      .checked_neg()
      .ok_or_else(|| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, "invalid type modifier")),
    _ => Err(pg_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "type modifier must be an integer",
    )),
  }
}

/// Validates an explicit bit width and applies the type's default.
fn bit_typmod_value(ty: SqlType, explicit: Option<i32>) -> PgResult<i32> {
  match ty {
    SqlType::Bit => match explicit.unwrap_or(1) {
      width if width < 1 => Err(pg_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "bit length must be at least 1",
      )),
      width => Ok(width),
    },
    SqlType::VarBit => match explicit {
      Some(width) if width < 1 => Err(pg_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "bit varying length must be at least 1",
      )),
      Some(width) => Ok(width),
      None => Ok(-1),
    },
    _ => Ok(-1),
  }
}
