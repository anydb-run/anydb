//! Enum type creation and alteration.

use anydb_base::SchemaId;
use anydb_catalog::{EnumLabelMeta, EnumTypeMeta};
use anydb_parser::{AlterTable, Node, Parsed, TypeDef};
use anydb_plan::{Error, Result};

use super::{Builder, first_quoted, hip, literal_of, name_text, quoted_li, value_position};

impl Builder {
  pub(super) fn create_enum(&mut self, parsed: &Parsed<'_>, def: &TypeDef) -> Result<()> {
    let part_li = name_text(parsed, def.name);
    let (schema_id, type_name) = self.resolve_schema(&part_li)?;
    if self
      .enum_li
      .iter()
      .any(|item| item.schema_id == schema_id && item.name.as_str() == type_name)
    {
      if def.if_not_exists {
        return Ok(());
      }
      return Err(Error::InvalidParameter("type already exists"));
    }
    let pg_oid = self.alloc_oid()?.get();
    let array_oid = self.alloc_oid()?.get();
    let mut label_li = Vec::new();
    for &element_id in parsed.arena.list_slice(def.element_li) {
      if let Some(label) = literal_of(parsed, element_id) {
        let label_oid = self.alloc_oid()?.get();
        label_li.push(EnumLabelMeta {
          name: hip(&label),
          pg_oid: label_oid,
          sort_order: label_li.len() as f32 + 1.0,
        });
      }
    }
    self.enum_li.push(EnumTypeMeta {
      pg_oid,
      array_oid,
      schema_id,
      name: hip(&type_name),
      label_li,
    });
    Ok(())
  }

  pub(super) fn enum_mut(&mut self, schema_id: SchemaId, name: &str) -> Option<&mut EnumTypeMeta> {
    self
      .enum_li
      .iter_mut()
      .find(|item| item.schema_id == schema_id && item.name.as_str() == name)
  }

  pub(super) fn apply_alter_type(
    &mut self,
    parsed: &Parsed<'_>,
    table: &AlterTable,
    sql: &str,
  ) -> Result<()> {
    let part_li = name_text(parsed, table.name);
    let (schema_id, type_name) = self.resolve_schema(&part_li)?;
    let mut rename_to = None;
    for &action_id in parsed.arena.list_slice(table.action_li) {
      let Node::AlterAction(action) = parsed.arena.node(action_id) else {
        continue;
      };
      let text = action.span.slice(sql);
      let lower = text.to_ascii_lowercase();
      if lower.starts_with("add value") {
        let Some(label) = first_quoted(text) else {
          continue;
        };
        let if_not_exists = lower.contains("if not exists");
        let exists = self
          .enum_mut(schema_id, &type_name)
          .is_some_and(|item| item.has_label(&label));
        if exists && if_not_exists {
          continue;
        }
        let pg_oid = self.alloc_oid()?;
        let position = value_position(&lower);
        let Some(enum_meta) = self.enum_mut(schema_id, &type_name) else {
          continue;
        };
        enum_meta.push_label(&label, pg_oid.get());
        if let Some((anchor, after)) = position
          && let Some(slot) = enum_meta
            .label_li
            .iter()
            .position(|item| item.name.as_str() == anchor)
        {
          let moved = enum_meta
            .label_li
            .pop()
            .ok_or(Error::Internal("enum label insertion lost its label"))?;
          let at = if after { slot + 1 } else { slot };
          enum_meta.label_li.insert(at, moved);
          enum_meta.renumber();
        }
      } else if lower.starts_with("rename value") {
        let quote_li = quoted_li(text);
        if quote_li.len() >= 2
          && let Some(enum_meta) = self.enum_mut(schema_id, &type_name)
          && let Some(label) = enum_meta
            .label_li
            .iter_mut()
            .find(|item| item.name.as_str() == quote_li[0])
        {
          label.name = hip(&quote_li[1]);
        }
      } else if lower.starts_with("rename to")
        && let Some(new_name) = quoted_li(text).first()
      {
        rename_to = Some(new_name.clone());
      }
    }
    if let Some(new_name) = rename_to
      && let Some(enum_meta) = self.enum_mut(schema_id, &type_name)
    {
      enum_meta.name = hip(&new_name);
    }
    Ok(())
  }
}
