//! Sequence creation and `ALTER TABLE` row-security toggles.

use anydb_parser::{AlterActionKind, AlterTable, Node, Parsed, SequenceDef};
use anydb_plan::{Result, SequenceMeta};

use super::{Builder, hip, name_text};

impl Builder {
  pub(super) fn create_sequence(&mut self, parsed: &Parsed<'_>, def: &SequenceDef) -> Result<()> {
    let part_li = name_text(parsed, def.name);
    let (schema_id, sequence_name) = self.resolve_schema(&part_li)?;
    let pg_oid = self.alloc_oid()?;
    self.sequence_li.push(SequenceMeta {
      pg_oid,
      schema_id,
      name: hip(&sequence_name),
      start: 1,
      increment: 1,
      min_value: i64::MIN,
      max_value: i64::MAX,
      cycle: false,
    });
    Ok(())
  }

  pub(super) fn apply_alter_table(
    &mut self,
    parsed: &Parsed<'_>,
    table: &AlterTable,
    sql: &str,
  ) -> Result<()> {
    let part_li = name_text(parsed, table.name);
    let (schema_id, table_name) = self.resolve_schema(&part_li)?;
    let mut rls = None;
    let mut force_rls = None;
    for &action_id in parsed.arena.list_slice(table.action_li) {
      let Node::AlterAction(action) = parsed.arena.node(action_id) else {
        continue;
      };
      if action.kind == AlterActionKind::RowLevelSecurity {
        let text = action.span.slice(sql).to_ascii_lowercase();
        if text.contains("disable") {
          rls = Some(false);
        } else if text.contains("no force") {
          force_rls = Some(false);
        } else if text.contains("force") {
          force_rls = Some(true);
        } else if text.contains("enable") {
          rls = Some(true);
        }
      }
    }
    if (rls.is_some() || force_rls.is_some())
      && let Some(table) = self.table_mut(schema_id, &table_name)
    {
      if let Some(enabled) = rls {
        table.meta.rls = enabled;
      }
      if let Some(forced) = force_rls {
        table.meta.force_rls = forced;
      }
    }
    Ok(())
  }
}
