//! Oracle trigger descriptors and row-image execution.
//!
//! `CREATE TRIGGER` is lowered by the same PL/SQL compiler as an anonymous
//! block. `:NEW.col` and `:OLD.col` become hidden scalar variables that the
//! engine initializes from the fired row, and only a `BEFORE ... FOR EACH ROW`
//! trigger may write `:NEW`. The runtime below binds those variables, runs the
//! compiled block on the shared routine VM, and returns the rewritten row to
//! [`anydb_trigger::TriggerRunner`] unchanged in shape.

use anydb_base::{ColId, OwnedDatum};
use anydb_catalog::TableMeta;
use anydb_sql_dialect::OracleDialect;
use anydb_sql_vm::{
  DeclareStmt, Error as VmError, RoutineBlock, RoutineExpr, RoutineHostSpi, RoutineOutput,
  RoutineStmt, RoutineVm,
};
use anydb_trigger::{Event, EventSet, Level, RowImage, RowView, Timing, TriggerMeta};

use crate::{Error, Result, compile::CompiledBlock, run};

/// Hidden prefix of every compiler-generated trigger variable.
pub(crate) const TRIGGER_HIDDEN: char = '\u{1}';

/// Hidden variable of `INSERTING`.
pub(crate) const EV_INSERTING: &str = "\u{1}trg:INSERTING";
/// Hidden variable of `UPDATING`.
pub(crate) const EV_UPDATING: &str = "\u{1}trg:UPDATING";
/// Hidden variable of `DELETING`.
pub(crate) const EV_DELETING: &str = "\u{1}trg:DELETING";

/// Hidden name of one row column.
#[must_use]
pub fn row_var_name(space: &str, col: &str) -> String {
  format!("{TRIGGER_HIDDEN}trg:{space}:{col}")
}

/// Hidden name of `UPDATING(col)`.
#[must_use]
pub fn updating_col_name(col: &str) -> String {
  format!("{TRIGGER_HIDDEN}trg:UPDATING:{col}")
}

/// Semantic kind of one event predicate variable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EventVarKind {
  /// `INSERTING`.
  Inserting,
  /// `UPDATING`.
  Updating,
  /// `UPDATING(col)`.
  UpdatingCol(String),
  /// `DELETING`.
  Deleting,
}

/// One hidden event predicate variable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventVar {
  /// Hidden VM variable name.
  pub name: String,
  /// Predicate represented by the variable.
  pub kind: EventVarKind,
}

/// One compiled Oracle trigger.
#[derive(Debug, Clone)]
pub struct CompiledTrigger {
  /// Folded trigger name.
  pub name: String,
  /// Folded target table name.
  pub table: String,
  /// `BEFORE`, `AFTER` or `INSTEAD OF`.
  pub timing: Timing,
  /// Statement or row granularity.
  pub level: Level,
  /// Watched events.
  pub event_set: EventSet,
  /// `UPDATE OF` columns, folded.
  pub update_col_li: Vec<String>,
  /// `REFERENCING OLD AS ...` alias, default `OLD`.
  pub old_alias: String,
  /// `REFERENCING NEW AS ...` alias, default `NEW`.
  pub new_alias: String,
  /// `:NEW` columns referenced by the body.
  pub new_col_li: Vec<String>,
  /// `:OLD` columns referenced by the body.
  pub old_col_li: Vec<String>,
  /// Event predicate variables referenced by the body.
  pub event_var_li: Vec<EventVar>,
  /// `WHEN (...)` source text, used by the runner for dispatch.
  pub when_text: Option<String>,
  /// Lowered `WHEN` predicate.
  pub when_expr: Option<RoutineExpr>,
  /// Statements evaluated before the predicate.
  pub when_prelude_li: Vec<RoutineStmt>,
  /// Declarations used by the predicate.
  pub when_decl_li: Vec<DeclareStmt>,
  /// Hidden row and event declarations injected into the body.
  pub pseudo_decl_li: Vec<DeclareStmt>,
  /// Compiled body.
  pub block: CompiledBlock,
}

impl CompiledTrigger {
  /// Builds the catalog descriptor without resolving `UPDATE OF` columns.
  #[must_use]
  pub fn meta(&self) -> TriggerMeta {
    let mut meta = TriggerMeta::new(
      &self.name,
      self.timing,
      self.level,
      self.event_set,
      &self.name,
    );
    meta.when_expr = self.when_text.as_deref().map(Into::into);
    meta
  }

  /// Builds the catalog descriptor, resolving `UPDATE OF` names to columns.
  #[must_use]
  pub fn meta_for(&self, table: &TableMeta) -> TriggerMeta {
    let mut meta = self.meta();
    meta.update_col_li = self
      .update_col_li
      .iter()
      .filter_map(|name| col_id_of(table, name))
      .collect();
    meta
  }

  /// Runs one row-level firing and returns the possibly rewritten `NEW` row.
  pub async fn run_row<H: RoutineHostSpi>(
    &self,
    host: &mut H,
    table: &TableMeta,
    event: Event,
    view: RowView<'_>,
    target_col_li: &[ColId],
  ) -> Result<Option<RowImage>> {
    let value_li = self.bind_value_li(table, event, view.old, view.new, target_col_li);
    let mut block = self.block.block.clone();
    set_decl_value_li(&mut block, &value_li);
    let capture_li: Vec<(String, String)> = self
      .new_col_li
      .iter()
      .map(|col| (row_var_name("NEW", col), capture_name(col)))
      .collect();
    let mut vm =
      RoutineVm::<run::HostBorrow<'_, H>, OracleDialect>::with_dialect(run::HostBorrow(host));
    for (_, capture) in &capture_li {
      run::declare(&mut vm, capture, OwnedDatum::Null, false, false)?;
    }
    run::append_capture(&mut block, &capture_li);
    vm.run(&block).await?;
    let mut rewritten = view.new.cloned();
    if let Some(row) = &mut rewritten {
      for (col, (_, capture)) in self.new_col_li.iter().zip(&capture_li) {
        if let Some(value) = run::read_var(&vm, capture) {
          write_col(table, col, row, value)?;
        }
      }
    }
    Ok(match (event, rewritten) {
      (Event::Delete, _) => view.old.cloned(),
      (_, Some(row)) => Some(row),
      (_, None) => view.old.cloned(),
    })
  }

  /// Runs one statement-level firing.
  pub async fn run_statement<H: RoutineHostSpi>(
    &self,
    host: &mut H,
    table: &TableMeta,
    event: Event,
  ) -> Result<()> {
    let value_li = self.bind_value_li(table, event, None, None, &[]);
    let mut block = self.block.block.clone();
    set_decl_value_li(&mut block, &value_li);
    let mut vm =
      RoutineVm::<run::HostBorrow<'_, H>, OracleDialect>::with_dialect(run::HostBorrow(host));
    vm.run(&block).await?;
    Ok(())
  }

  /// Evaluates the `WHEN (...)` predicate against one firing.
  ///
  /// The event is inferred from the present row images: no old row is an
  /// `INSERT`, no new row is a `DELETE`, and both are an `UPDATE`.
  pub async fn eval_when<H: RoutineHostSpi>(
    &self,
    host: &mut H,
    table: &TableMeta,
    old: Option<&RowImage>,
    new: Option<&RowImage>,
  ) -> Result<bool> {
    self.eval_when_with_target(host, table, old, new, &[]).await
  }

  /// Evaluates `WHEN (...)` with the statement's `SET` column list.
  ///
  /// `UPDATING(col)` follows Oracle's rule: the column is considered updated
  /// when it appears in the `SET` list, even if its value did not change.
  pub async fn eval_when_with_target<H: RoutineHostSpi>(
    &self,
    host: &mut H,
    table: &TableMeta,
    old: Option<&RowImage>,
    new: Option<&RowImage>,
    target_col_li: &[ColId],
  ) -> Result<bool> {
    let Some(expr) = &self.when_expr else {
      return Ok(true);
    };
    let event = match (old.is_some(), new.is_some()) {
      (false, true) => Event::Insert,
      (true, false) => Event::Delete,
      _ => Event::Update,
    };
    let value_li = self.bind_value_li(table, event, old, new, target_col_li);
    let mut decl_li = self.pseudo_decl_li.clone();
    decl_li.extend(self.when_decl_li.iter().cloned());
    let mut body_li = self.when_prelude_li.clone();
    body_li.push(RoutineStmt::Return(Some(Box::new(expr.clone()))));
    let mut block = RoutineBlock {
      label: None,
      decl_li,
      body_li,
      handler_li: Vec::new(),
    };
    set_decl_value_li(&mut block, &value_li);
    let mut vm =
      RoutineVm::<run::HostBorrow<'_, H>, OracleDialect>::with_dialect(run::HostBorrow(host));
    match vm.run(&block).await? {
      RoutineOutput::Scalar(OwnedDatum::Bool(value)) => Ok(value),
      RoutineOutput::Scalar(OwnedDatum::Null) => Ok(false),
      _ => Err(Error::Vm(VmError::NotBoolean)),
    }
  }

  fn bind_value_li(
    &self,
    table: &TableMeta,
    event: Event,
    old: Option<&RowImage>,
    new: Option<&RowImage>,
    target_col_li: &[ColId],
  ) -> Vec<(String, OwnedDatum)> {
    let mut value_li =
      Vec::with_capacity(self.new_col_li.len() + self.old_col_li.len() + self.event_var_li.len());
    for col in &self.new_col_li {
      let value = row_value(table, new, col);
      value_li.push((row_var_name("NEW", col), value));
    }
    for col in &self.old_col_li {
      let value = row_value(table, old, col);
      value_li.push((row_var_name("OLD", col), value));
    }
    for var in &self.event_var_li {
      value_li.push((
        var.name.clone(),
        OwnedDatum::Bool(event_value(
          &var.kind,
          table,
          event,
          old,
          new,
          target_col_li,
        )),
      ));
    }
    value_li
  }
}

fn event_value(
  kind: &EventVarKind,
  table: &TableMeta,
  event: Event,
  old: Option<&RowImage>,
  new: Option<&RowImage>,
  target_col_li: &[ColId],
) -> bool {
  match kind {
    EventVarKind::Inserting => event == Event::Insert,
    EventVarKind::Deleting => event == Event::Delete,
    EventVarKind::Updating => event == Event::Update,
    EventVarKind::UpdatingCol(col) => {
      if event != Event::Update {
        return false;
      }
      let Some(col_id) = col_id_of(table, col) else {
        return false;
      };
      if !target_col_li.is_empty() {
        return target_col_li.contains(&col_id);
      }
      let before = row_value(table, old, col);
      let after = row_value(table, new, col);
      before != after
    }
  }
}

fn row_value(table: &TableMeta, row: Option<&RowImage>, name: &str) -> OwnedDatum {
  let (Some(row), Some(index)) = (row, col_ordinal(table, name)) else {
    return OwnedDatum::Null;
  };
  row.val_li.get(index).cloned().unwrap_or(OwnedDatum::Null)
}

fn write_col(table: &TableMeta, name: &str, row: &mut RowImage, value: OwnedDatum) -> Result<()> {
  let Some(index) = col_ordinal(table, name) else {
    return Err(Error::UndefinedName(name.to_owned()));
  };
  let Some(slot) = row.val_li.get_mut(index) else {
    return Err(Error::Unsupported(
      "trigger row is shorter than the table shape",
    ));
  };
  *slot = value;
  Ok(())
}

fn col_ordinal(table: &TableMeta, name: &str) -> Option<usize> {
  table
    .column_li
    .iter()
    .position(|column| column.name.eq_ignore_ascii_case(name))
}

fn col_id_of(table: &TableMeta, name: &str) -> Option<ColId> {
  col_ordinal(table, name).and_then(|index| table.column_li.get(index).map(|column| column.col_id))
}

fn capture_name(col: &str) -> String {
  format!("{TRIGGER_HIDDEN}trg:cap:{col}")
}

fn set_decl_value_li(block: &mut RoutineBlock, value_li: &[(String, OwnedDatum)]) {
  for decl in &mut block.decl_li {
    if let Some((_, value)) = value_li.iter().find(|(name, _)| name == decl.name.as_str()) {
      decl.value = Some(RoutineExpr::Constant(value.clone()));
    }
  }
}
