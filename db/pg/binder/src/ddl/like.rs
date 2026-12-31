//! `CREATE TABLE ... (LIKE source ...)` expansion for the offline builder.

use core::str::from_utf8;

use anydb_base::{ColId, OwnedDatum, TableId};
use anydb_catalog::{ColumnMeta, ConstraintKind, ConstraintMeta, GeneratedKind, SchemaState};
use anydb_pg_parser::{Parsed, TableLike, TableLikeOptions};
use anydb_plan::{DefaultValue, Error, Result};
use ihash::{HashMap, HashMapExt, HashSet};

use super::{Builder, hip, name_text};

/// Rejects `LIKE` options the offline builder does not model.
fn reject_like_options(option: &TableLikeOptions) -> Result<()> {
  if option.comments {
    return Err(Error::Unsupported("LIKE option COMMENTS is not supported"));
  }
  if option.compression {
    return Err(Error::Unsupported(
      "LIKE option COMPRESSION is not supported",
    ));
  }
  if option.statistics {
    return Err(Error::Unsupported(
      "LIKE option STATISTICS is not supported",
    ));
  }
  if option.storage {
    return Err(Error::Unsupported("LIKE option STORAGE is not supported"));
  }
  Ok(())
}

/// Replaces whole-identifier occurrences of `from` with `to`.
fn replace_ident(text: &str, from: &str, to: &str) -> String {
  if from.is_empty() || from.eq_ignore_ascii_case(to) {
    return String::from(text);
  }
  let lower = text.to_ascii_lowercase();
  let needle = from.to_ascii_lowercase();
  let bytes = lower.as_bytes();
  let is_ident_byte = |byte: u8| byte.is_ascii_alphanumeric() || byte == b'_';
  let mut out = String::with_capacity(text.len());
  let mut start = 0;
  while let Some(pos) = lower.get(start..).and_then(|tail| tail.find(&needle)) {
    let idx = start + pos;
    let end = idx + needle.len();
    let before =
      idx == 0 || !is_ident_byte(bytes.get(idx.saturating_sub(1)).copied().unwrap_or(b' '));
    let after = end == bytes.len() || !is_ident_byte(bytes.get(end).copied().unwrap_or(b' '));
    if before && after {
      if let Some(prefix) = text.get(start..idx) {
        out.push_str(prefix);
      }
      out.push_str(to);
      start = end;
    } else {
      start = idx.saturating_add(1);
    }
  }
  if let Some(tail) = text.get(start..) {
    out.push_str(tail);
  }
  out
}

/// Reserves one non-conflicting object name inside the target namespace.
pub fn unique_name(base: &str, used: &mut HashSet<String>) -> String {
  if used.insert(String::from(base)) {
    return String::from(base);
  }
  for suffix in 1_u32..=u32::MAX {
    let candidate = format!("{base}_{suffix}");
    if used.insert(candidate.clone()) {
      return candidate;
    }
  }
  format!("{base}_x")
}

/// Target table context accumulated while expanding one `LIKE` element.
pub(super) struct LikeExpandCtx<'a> {
  pub(super) table_id: TableId,
  pub(super) table_name: &'a str,
  pub(super) column_li: &'a mut Vec<ColumnMeta>,
  pub(super) col_by_name: &'a mut HashMap<String, ColId>,
  pub(super) constraint_li: &'a mut Vec<ConstraintMeta>,
  pub(super) auto_id_col_li: &'a mut Vec<ColId>,
  pub(super) reserved_constraint_name_li: &'a HashSet<String>,
}

impl Builder {
  /// Expands one `LIKE` element at its declaration position.
  pub(super) fn expand_like_element(
    &mut self,
    parsed: &Parsed<'_>,
    like: &TableLike,
    ctx: LikeExpandCtx<'_>,
  ) -> Result<()> {
    let LikeExpandCtx {
      table_id,
      table_name,
      column_li,
      col_by_name,
      constraint_li,
      auto_id_col_li,
      reserved_constraint_name_li,
    } = ctx;
    reject_like_options(&like.option)?;
    let part_li = name_text(parsed, like.table);
    let (source_schema_id, source_name) = self.resolve_schema(&part_li)?;
    let Some(source_idx) = self.table_index(source_schema_id, &source_name) else {
      return Err(Error::UndefinedTable {
        name: source_name.into(),
      });
    };
    let source = self.table_li[source_idx].clone();
    let source_default_li: Vec<DefaultValue> = self
      .default_li
      .iter()
      .filter(|default| default.table_id == source.meta.table_id)
      .cloned()
      .collect();
    let source_table_name = source.meta.name.as_str().to_owned();
    let mut col_map: HashMap<ColId, ColId> = HashMap::new();
    for src_col in source.meta.column_li.iter().filter(|col| !col.dropped) {
      let new_col_id = ColId::new(u32::try_from(column_li.len() + 1).unwrap_or(u32::MAX));
      let col_name = src_col.name.as_str().to_owned();
      if col_by_name.insert(col_name.clone(), new_col_id).is_some() {
        return Err(super::table::ddl_diag_err(
          "42701",
          format!("column \"{col_name}\" specified more than once"),
        ));
      }
      let mut col = src_col.clone();
      col.col_id = new_col_id;
      col.dropped = false;
      col.missing_val = None;
      col.state = SchemaState::Public;
      let source_is_identity = source.meta.identity_col == Some(src_col.col_id)
        || source.auto_id_col_li.contains(&src_col.col_id);
      let source_is_generated = src_col.attgenerated != GeneratedKind::None;
      if like.option.generated && source_is_generated {
        col.attgenerated = src_col.attgenerated;
        if let Some(OwnedDatum::Text(expr)) = &src_col.default_val {
          col.default_val = Some(OwnedDatum::Text(hip(replace_ident(
            expr.as_str(),
            &source_table_name,
            table_name,
          ))));
        }
      } else {
        col.attgenerated = GeneratedKind::None;
        col.default_val = None;
      }
      if like.option.defaults && !source_is_identity && !source_is_generated {
        col.default_val = src_col.default_val.clone();
        for default in &source_default_li {
          if default.col_id != src_col.col_id {
            continue;
          }
          self.default_li.push(DefaultValue {
            table_id,
            col_id: new_col_id,
            expr: default.expr.clone(),
          });
        }
      }
      if like.option.identity && source_is_identity {
        if !auto_id_col_li.is_empty() {
          return Err(Error::Unsupported(
            "cannot copy identity column: target table already has an identity column",
          ));
        }
        auto_id_col_li.push(new_col_id);
      }
      col_map.insert(src_col.col_id, new_col_id);
      column_li.push(col);
    }
    if like.option.constraints {
      let mut used: HashSet<String> = constraint_li
        .iter()
        .map(|constraint| constraint.name.to_string())
        .collect();
      used.extend(reserved_constraint_name_li.iter().cloned());
      for constraint in &source.meta.constraint_li {
        if constraint.kind != ConstraintKind::Check {
          continue;
        }
        let col_li = constraint
          .col_li
          .iter()
          .map(|col_id| {
            col_map.get(col_id).copied().ok_or(Error::Internal(
              "LIKE check constraint references a dropped column",
            ))
          })
          .collect::<Result<Vec<_>>>()?;
        let expr_raw = constraint
          .expr_raw
          .as_deref()
          .map(from_utf8)
          .transpose()
          .map_err(|_| Error::Internal("invalid LIKE check expression"))?
          .map(|expr| replace_ident(expr, &source_table_name, table_name).into_bytes());
        let base = format!("{table_name}_{}", constraint.name);
        let name = unique_name(&base, &mut used);
        constraint_li.push(ConstraintMeta {
          name: hip(&name),
          pg_oid: self.alloc_oid()?,
          kind: ConstraintKind::Check,
          conenforced: constraint.conenforced,
          conperiod: constraint.conperiod,
          convalidated: constraint.convalidated,
          col_li,
          expr_raw,
        });
      }
    }
    Ok(())
  }
}
