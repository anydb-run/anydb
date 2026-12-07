//! Embedded SQL, `INTO`, diagnostics and transaction-control lowering.

use anydb_base::OwnedDatum;
use anydb_sql_vm::{
  AssignStmt, DeclareStmt, ExecuteStmt, GetDiagStmt, IfBranch, IfStmt, RoutineBlock, RoutineExpr,
  RoutinePlace, RoutineStmt, SqlSource,
};
use hipstr::LocalHipStr;

use super::{Compiler, assign_stmt, raise_diag, scope::Ty};
use crate::{
  ast::{DiagItem, FunctionKind, IntoAst, SqlAst, Target},
  error::{Error, Result},
};

/// One `INTO` clause awaiting lowering.
pub(super) struct IntoSpec<'a> {
  /// Statement source.
  pub(super) source: SqlSource,
  /// Bound arguments.
  pub(super) arg_li: Vec<RoutineExpr>,
  /// Static query output columns.
  pub(super) out_col_li: &'a [String],
  /// `INTO` targets.
  pub(super) into: &'a IntoAst,
}

impl Compiler {
  pub(super) fn lower_sql_stmt(
    &mut self,
    sql: &SqlAst,
    body: &mut Vec<RoutineStmt>,
    temp_li: &mut Vec<DeclareStmt>,
  ) -> Result<()> {
    let (text, arg_li) = self.sql_spec(sql, body, temp_li)?;
    let source = SqlSource::Static(text);
    match &sql.into {
      Some(into) => self.lower_into(
        IntoSpec {
          source,
          arg_li,
          out_col_li: &sql.out_col_li,
          into,
        },
        body,
        temp_li,
      ),
      None => {
        body.push(RoutineStmt::Execute(Box::new(ExecuteStmt {
          source,
          arg_li,
          into_li: Vec::new(),
          strict: false,
        })));
        Ok(())
      }
    }
  }

  pub(super) fn lower_into(
    &mut self,
    spec: IntoSpec<'_>,
    body: &mut Vec<RoutineStmt>,
    temp_li: &mut Vec<DeclareStmt>,
  ) -> Result<()> {
    let IntoSpec {
      source,
      arg_li,
      out_col_li,
      into,
    } = spec;
    let mut into_li = Vec::new();
    let mut record_flag_li = Vec::new();
    for target in &into.target_li {
      if let Target::Var(name) = target
        && let Some(bind) = self.lookup(name)
        && bind.ty == Ty::Record
      {
        let field_li = if out_col_li.is_empty() {
          self.record_decl_field_li(name)
        } else {
          out_col_li
            .iter()
            .map(|col| LocalHipStr::from(col.to_ascii_lowercase()))
            .collect()
        };
        for field in field_li {
          into_li.push(RoutinePlace::Field {
            base: Box::new(RoutinePlace::Variable(bind.vm_name.clone())),
            field,
          });
        }
        if let Some(flag) = self.record_flag_li.get(bind.vm_name.as_str()).cloned() {
          record_flag_li.push(flag);
        }
        continue;
      }
      into_li.push(self.lower_place(target, body, temp_li)?);
    }
    if into_li.is_empty() {
      body.push(RoutineStmt::Execute(Box::new(ExecuteStmt {
        source,
        arg_li,
        into_li: Vec::new(),
        strict: false,
      })));
      return Ok(());
    }
    if !into.strict {
      for place in &into_li {
        body.push(assign_stmt_place(
          place.clone(),
          RoutineExpr::Constant(OwnedDatum::Null),
        ));
      }
    }
    body.push(RoutineStmt::Execute(Box::new(ExecuteStmt {
      source,
      arg_li,
      into_li,
      strict: false,
    })));
    if into.strict {
      body.push(RoutineStmt::If(Box::new(IfStmt {
        branch_li: vec![IfBranch {
          condition: RoutineExpr::IsTruth {
            expr: Box::new(RoutineExpr::Found),
            expected: anydb_sql_vm::TruthValue::True,
            negated: true,
          },
          body: Box::new(RoutineBlock {
            label: None,
            decl_li: Vec::new(),
            body_li: vec![raise_diag(
              "P0002",
              LocalHipStr::from("query returned no row_li for SELECT INTO STRICT"),
            )],
            handler_li: Vec::new(),
          }),
        }],
        else_block: None,
      })));
    }
    for flag in record_flag_li {
      body.push(assign_stmt(
        &flag,
        RoutineExpr::Constant(OwnedDatum::Bool(true)),
      ));
    }
    Ok(())
  }

  pub(super) fn lower_place(
    &mut self,
    target: &Target,
    body: &mut Vec<RoutineStmt>,
    temp_li: &mut Vec<DeclareStmt>,
  ) -> Result<RoutinePlace> {
    match target {
      Target::Var(name) => {
        let Some(bind) = self.lookup(name) else {
          return Err(Error::UndefinedVar(name.clone()));
        };
        self.check_writable(bind, name)?;
        match bind.ty {
          Ty::Record => Err(Error::TypeMismatch(
            "a whole record can only be assigned by INTO".to_owned(),
          )),
          Ty::Array => Err(Error::Unsupported("whole-array assignment")),
          _ => Ok(RoutinePlace::Variable(bind.vm_name.clone())),
        }
      }
      Target::Field { base, field } => {
        let Some(bind) = self.lookup(base) else {
          return Err(Error::UndefinedVar(base.clone()));
        };
        self.check_writable(bind, base)?;
        if bind.ty != Ty::Record {
          return Err(Error::TypeMismatch(format!(
            "\"{base}\" is not a record variable"
          )));
        }
        Ok(RoutinePlace::Field {
          base: Box::new(RoutinePlace::Variable(bind.vm_name.clone())),
          field: LocalHipStr::from(field.to_ascii_lowercase()),
        })
      }
      Target::Index { base, index } => {
        let Some(bind) = self.lookup(base) else {
          return Err(Error::UndefinedVar(base.clone()));
        };
        self.check_writable(bind, base)?;
        if bind.ty != Ty::Array {
          return Err(Error::TypeMismatch(format!(
            "\"{base}\" is not an array variable"
          )));
        }
        let vm_name = bind.vm_name.clone();
        let index = self.lower_expr(index, body, temp_li)?;
        Ok(RoutinePlace::Index {
          base: Box::new(RoutinePlace::Variable(vm_name)),
          index: Box::new(index),
        })
      }
    }
  }

  fn check_writable(&self, bind: &super::scope::VarBind, name: &str) -> Result<()> {
    if bind.constant {
      return Err(Error::raise(
        "42601",
        format!("variable \"{name}\" is declared CONSTANT"),
      ));
    }
    Ok(())
  }

  pub(super) fn lower_get_diag(
    &mut self,
    stacked: bool,
    assign_li: &[(Target, DiagItem)],
    body: &mut Vec<RoutineStmt>,
    temp_li: &mut Vec<DeclareStmt>,
  ) -> Result<()> {
    let mut item_li = Vec::with_capacity(assign_li.len());
    for (target, item) in assign_li {
      if stacked {
        if *item == DiagItem::RowCount {
          return Err(Error::raise(
            "42601",
            "ROW_COUNT is not allowed in GET STACKED DIAGNOSTICS",
          ));
        }
      } else if *item != DiagItem::RowCount {
        return Err(Error::raise(
          "42601",
          "exception details are only available in GET STACKED DIAGNOSTICS",
        ));
      }
      item_li.push((diag_field(*item), self.lower_place(target, body, temp_li)?));
    }
    body.push(RoutineStmt::GetDiag(Box::new(GetDiagStmt {
      stacked,
      item_li,
    })));
    Ok(())
  }

  pub(super) fn lower_txn(&mut self, commit: bool, body: &mut Vec<RoutineStmt>) -> Result<()> {
    let static_ok = matches!(self.kind, FunctionKind::Procedure | FunctionKind::Do)
      && self.txn_forbidden == 0
      && !self.security_definer
      && !self.set_guc;
    let stmt = if commit {
      RoutineStmt::Commit
    } else {
      RoutineStmt::Rollback
    };
    if !static_ok {
      body.push(raise_diag(
        "2D000",
        LocalHipStr::from("invalid transaction termination"),
      ));
      return Ok(());
    }
    body.push(RoutineStmt::If(Box::new(IfStmt {
      branch_li: vec![IfBranch {
        condition: RoutineExpr::Variable(super::scope::vm_name(super::TXN_ALLOWED_VAR)),
        body: Box::new(RoutineBlock {
          label: None,
          decl_li: Vec::new(),
          body_li: vec![stmt],
          handler_li: Vec::new(),
        }),
      }],
      else_block: Some(Box::new(RoutineBlock {
        label: None,
        decl_li: Vec::new(),
        body_li: vec![raise_diag(
          "2D000",
          LocalHipStr::from("invalid transaction termination"),
        )],
        handler_li: Vec::new(),
      })),
    })));
    Ok(())
  }
}

fn assign_stmt_place(place: RoutinePlace, value: RoutineExpr) -> RoutineStmt {
  RoutineStmt::Assign(Box::new(AssignStmt { place, value }))
}

fn diag_field(item: DiagItem) -> anydb_sql_vm::DiagField {
  match item {
    DiagItem::ReturnedSqlstate => anydb_sql_vm::DiagField::SqlState,
    DiagItem::MessageText => anydb_sql_vm::DiagField::MessageText,
    DiagItem::ExceptionDetail => anydb_sql_vm::DiagField::Detail,
    DiagItem::ExceptionHint => anydb_sql_vm::DiagField::Hint,
    DiagItem::ExceptionContext => anydb_sql_vm::DiagField::Context,
    DiagItem::ColumnName => anydb_sql_vm::DiagField::ColumnName,
    DiagItem::ConstraintName => anydb_sql_vm::DiagField::ConstraintName,
    DiagItem::DatatypeName => anydb_sql_vm::DiagField::DatatypeName,
    DiagItem::TableName => anydb_sql_vm::DiagField::TableName,
    DiagItem::SchemaName => anydb_sql_vm::DiagField::SchemaName,
    DiagItem::RowCount => anydb_sql_vm::DiagField::RowCount,
  }
}
