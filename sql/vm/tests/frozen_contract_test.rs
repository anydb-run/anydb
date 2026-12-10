//! Frozen Stage 6A contracts: named records, multi-column `RETURN NEXT`,
//! stacked diagnostics, `TOO_MANY_ROWS`, `RAISE USING`, `NOT NULL` variables
//! and multi-condition handlers.

use core::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_base::OwnedDatum;
use anydb_sql_vm::{
  ArithOp, AssignStmt, DeclareStmt, DiagField, Diagnostic, Error, ExceptionHandler, ExceptionWhen,
  ExecuteStmt, ForStmt, GetDiagStmt, HandlerKind, RaiseFormat, RaiseLevel, RaiseOption, RaiseStmt,
  ReturnNextStmt, RoutineBlock, RoutineCursorSpi, RoutineExpr, RoutineHostSpi, RoutineOutput,
  RoutinePlace, RoutineStmt, RoutineVm, SqlSource, SqlState, VarKind, VarValue,
};
use hipstr::LocalHipStr;

fn state(code: &str) -> SqlState {
  SqlState::new(code).expect("valid test SQLSTATE")
}

fn block_on<F: Future>(future: F) -> F::Output {
  let mut future = pin!(future);
  let mut context = Context::from_waker(Waker::noop());
  loop {
    match future.as_mut().poll(&mut context) {
      Poll::Ready(value) => return value,
      Poll::Pending => {}
    }
  }
}

struct TestCursor {
  row_li: Vec<Vec<OwnedDatum>>,
  index: usize,
}

impl RoutineCursorSpi for TestCursor {
  fn col_name_li(&self) -> &[LocalHipStr<'static>] {
    &[]
  }

  async fn next_row(&mut self) -> anydb_sql_vm::Result<Option<Vec<OwnedDatum>>> {
    let row = self.row_li.get(self.index).cloned();
    if row.is_some() {
      self.index += 1;
    }
    Ok(row)
  }

  fn row_count(&self) -> u64 {
    self.index as u64
  }
}

#[derive(Default)]
struct TestHost {
  row_li: Vec<Vec<OwnedDatum>>,
  exec_li: Vec<String>,
  notice_li: Vec<Diagnostic>,
  savepoint_depth: usize,
}

impl RoutineHostSpi for TestHost {
  type Cursor = TestCursor;
  type Plan = ();

  async fn prepare(&mut self, _sql: &str, _arg_li: &[OwnedDatum]) -> anydb_sql_vm::Result<()> {
    Ok(())
  }

  async fn exec_plan(&mut self, _plan: &()) -> anydb_sql_vm::Result<u64> {
    Ok(0)
  }

  async fn open_cursor_plan(&mut self, _plan: ()) -> anydb_sql_vm::Result<Self::Cursor> {
    self.open_cursor("", &[]).await
  }

  async fn exec_sql(&mut self, sql: &str, _arg_li: &[OwnedDatum]) -> anydb_sql_vm::Result<u64> {
    self.exec_li.push(sql.to_owned());
    Ok(1)
  }

  async fn open_cursor(
    &mut self,
    _sql: &str,
    _arg_li: &[OwnedDatum],
  ) -> anydb_sql_vm::Result<Self::Cursor> {
    Ok(TestCursor {
      row_li: self.row_li.clone(),
      index: 0,
    })
  }

  async fn close_cursor(&mut self, _cursor: Self::Cursor) -> anydb_sql_vm::Result<()> {
    Ok(())
  }

  async fn eval_host_op(
    &mut self,
    _op: &anydb_sql_vm::HostOp,
    _arg_li: &[OwnedDatum],
  ) -> anydb_sql_vm::Result<OwnedDatum> {
    Ok(OwnedDatum::Int8(5))
  }

  async fn push_savepoint(&mut self) -> anydb_sql_vm::Result<()> {
    self.savepoint_depth += 1;
    Ok(())
  }

  async fn release_savepoint(&mut self) -> anydb_sql_vm::Result<()> {
    self.savepoint_depth = self.savepoint_depth.saturating_sub(1);
    Ok(())
  }

  async fn rollback_savepoint(&mut self) -> anydb_sql_vm::Result<()> {
    self.savepoint_depth = self.savepoint_depth.saturating_sub(1);
    Ok(())
  }

  fn savepoint_depth(&self) -> usize {
    self.savepoint_depth
  }

  async fn commit(&mut self) -> anydb_sql_vm::Result<()> {
    Ok(())
  }

  async fn rollback(&mut self) -> anydb_sql_vm::Result<()> {
    Ok(())
  }

  async fn emit_notice(&mut self, diagnostic: Diagnostic) -> anydb_sql_vm::Result<()> {
    self.notice_li.push(diagnostic);
    Ok(())
  }

  async fn checkpoint(&mut self) -> anydb_sql_vm::Result<()> {
    Ok(())
  }
}

fn int(value: i64) -> RoutineExpr {
  RoutineExpr::Constant(OwnedDatum::Int8(value))
}

fn text(value: &str) -> RoutineExpr {
  RoutineExpr::Constant(OwnedDatum::Text(value.into()))
}

fn var(name: &str) -> RoutineExpr {
  RoutineExpr::Variable(name.into())
}

fn block(body_li: Vec<RoutineStmt>) -> RoutineBlock {
  RoutineBlock {
    label: None,
    decl_li: Vec::new(),
    body_li,
    handler_li: Vec::new(),
  }
}

#[test]
fn named_record_and_multi_column_return_next() {
  let body = RoutineBlock {
    label: None,
    decl_li: vec![DeclareStmt {
      name: "rec".into(),
      kind: VarKind::Record {
        field_li: vec!["id".into(), "name".into()],
      },
      value: None,
      constant: false,
      not_null: false,
    }],
    body_li: vec![
      RoutineStmt::Assign(Box::new(AssignStmt {
        place: RoutinePlace::Field {
          base: Box::new(RoutinePlace::Variable("rec".into())),
          field: "id".into(),
        },
        value: int(7),
      })),
      RoutineStmt::Assign(Box::new(AssignStmt {
        place: RoutinePlace::Field {
          base: Box::new(RoutinePlace::Variable("rec".into())),
          field: "name".into(),
        },
        value: text("seven"),
      })),
      RoutineStmt::ReturnNext(Box::new(ReturnNextStmt {
        field_li: vec![
          RoutineExpr::Field {
            base: Box::new(var("rec")),
            field: "id".into(),
          },
          RoutineExpr::Field {
            base: Box::new(var("rec")),
            field: "name".into(),
          },
        ],
      })),
    ],
    handler_li: Vec::new(),
  };
  let mut vm = RoutineVm::new(TestHost::default());
  assert_eq!(
    block_on(vm.run(&body)).expect("record row is emitted"),
    RoutineOutput::Set(vec![vec![
      OwnedDatum::Int8(7),
      OwnedDatum::Text("seven".into())
    ]])
  );
}

#[test]
fn stacked_diagnostics_outside_a_handler_is_rejected() {
  let body = block(vec![RoutineStmt::GetDiag(Box::new(GetDiagStmt {
    stacked: true,
    item_li: vec![(DiagField::MessageText, RoutinePlace::Variable("v".into()))],
  }))]);
  let mut vm = RoutineVm::new(TestHost::default());
  vm.scope_mut()
    .declare("v", VarValue::Scalar(OwnedDatum::Null), false, false)
    .expect("target declaration succeeds");
  let err = block_on(vm.run(&body)).expect_err("stacked reads need a handler");
  assert_eq!(err, Error::StackedWithoutHandler);
  assert_eq!(
    err.sqlstate(),
    Some(SqlState::STACKED_DIAGNOSTICS_ACCESSED_WITHOUT_ACTIVE_HANDLER)
  );
}

#[test]
fn diag_fields_project_table_schema_and_datatype() {
  let handler_body = RoutineBlock {
    label: None,
    decl_li: Vec::new(),
    body_li: vec![RoutineStmt::GetDiag(Box::new(GetDiagStmt {
      stacked: true,
      item_li: vec![
        (DiagField::TableName, RoutinePlace::Variable("table".into())),
        (
          DiagField::SchemaName,
          RoutinePlace::Variable("schema".into()),
        ),
        (
          DiagField::DatatypeName,
          RoutinePlace::Variable("datatype".into()),
        ),
      ],
    }))],
    handler_li: Vec::new(),
  };
  let body = RoutineBlock {
    label: None,
    decl_li: Vec::new(),
    body_li: vec![RoutineStmt::Raise(Box::new(RaiseStmt {
      level: RaiseLevel::Exception,
      format: RaiseFormat::Condition,
      condition: Some(
        Diagnostic::new(state("23505"), "duplicate")
          .with_table_name("t")
          .with_schema_name("public")
          .with_datatype_name("int4"),
      ),
      message: None,
      arg_li: Vec::new(),
      using_li: Vec::new(),
    }))],
    handler_li: vec![ExceptionHandler {
      kind: HandlerKind::Exit,
      when: ExceptionWhen::CatchAll,
      body: Box::new(handler_body),
    }],
  };
  let mut vm = RoutineVm::new(TestHost::default());
  for name in ["table", "schema", "datatype"] {
    vm.scope_mut()
      .declare(name, VarValue::Scalar(OwnedDatum::Null), false, false)
      .expect("target declaration succeeds");
  }
  block_on(vm.run(&body)).expect("handler reads the stacked fields");
  assert_eq!(
    vm.scope().lookup("table"),
    Some(&VarValue::Scalar(OwnedDatum::Text("t".into())))
  );
  assert_eq!(
    vm.scope().lookup("schema"),
    Some(&VarValue::Scalar(OwnedDatum::Text("public".into())))
  );
  assert_eq!(
    vm.scope().lookup("datatype"),
    Some(&VarValue::Scalar(OwnedDatum::Text("int4".into())))
  );
}

#[test]
fn into_more_than_one_row_raises_too_many_rows() {
  let body = block(vec![RoutineStmt::Execute(Box::new(ExecuteStmt {
    source: SqlSource::Static("SELECT 1 UNION ALL SELECT 2".into()),
    arg_li: Vec::new(),
    into_li: vec![RoutinePlace::Variable("v".into())],
    strict: false,
  }))]);
  let host = TestHost {
    row_li: vec![vec![OwnedDatum::Int8(1)], vec![OwnedDatum::Int8(2)]],
    ..TestHost::default()
  };
  let mut vm = RoutineVm::new(host);
  vm.scope_mut()
    .declare("v", VarValue::Scalar(OwnedDatum::Null), false, false)
    .expect("target declaration succeeds");
  let err = block_on(vm.run(&body)).expect_err("two rows cannot fit one INTO target");
  assert_eq!(err, Error::TooManyRows);
  assert_eq!(err.sqlstate(), Some(SqlState::TOO_MANY_ROWS));
}

#[test]
fn raise_using_overrides_the_runtime_diagnostic() {
  let body = block(vec![RoutineStmt::Raise(Box::new(RaiseStmt {
    level: RaiseLevel::Exception,
    format: RaiseFormat::Message,
    condition: None,
    message: Some(text("base")),
    arg_li: Vec::new(),
    using_li: vec![
      (RaiseOption::Errcode, text("23505")),
      (RaiseOption::Message, text("unique")),
      (RaiseOption::Detail, text("dup key")),
      (RaiseOption::Hint, text("retry")),
      (RaiseOption::Table, text("t")),
      (RaiseOption::Schema, text("public")),
      (RaiseOption::Datatype, text("int4")),
      (RaiseOption::Column, text("id")),
      (RaiseOption::Constraint, text("t_pkey")),
    ],
  }))]);
  let mut vm = RoutineVm::new(TestHost::default());
  let Error::Raised(diag) = block_on(vm.run(&body)).expect_err("RAISE propagates") else {
    panic!("expected a raised diagnostic");
  };
  assert_eq!(diag.sqlstate, state("23505"));
  assert_eq!(diag.message.as_str(), "unique");
  assert_eq!(
    diag.detail.as_ref().map(|value| value.as_str()),
    Some("dup key")
  );
  assert_eq!(
    diag.hint.as_ref().map(|value| value.as_str()),
    Some("retry")
  );
  assert_eq!(
    diag.table_name.as_ref().map(|value| value.as_str()),
    Some("t")
  );
  assert_eq!(
    diag.schema_name.as_ref().map(|value| value.as_str()),
    Some("public")
  );
  assert_eq!(
    diag.datatype_name.as_ref().map(|value| value.as_str()),
    Some("int4")
  );
  assert_eq!(
    diag.column_name.as_ref().map(|value| value.as_str()),
    Some("id")
  );
  assert_eq!(
    diag.constraint_name.as_ref().map(|value| value.as_str()),
    Some("t_pkey")
  );
}

#[test]
fn not_null_variables_reject_null_on_declaration_and_assignment() {
  let decl_body = RoutineBlock {
    label: None,
    decl_li: vec![DeclareStmt {
      name: "x".into(),
      kind: VarKind::Scalar,
      value: None,
      constant: false,
      not_null: true,
    }],
    body_li: Vec::new(),
    handler_li: Vec::new(),
  };
  let mut vm = RoutineVm::new(TestHost::default());
  let err = block_on(vm.run(&decl_body)).expect_err("NULL declaration is rejected");
  assert_eq!(err, Error::NullValueNotAllowed("x".into()));
  assert_eq!(err.sqlstate(), Some(SqlState::NULL_VALUE_NOT_ALLOWED));

  let assign_body = RoutineBlock {
    label: None,
    decl_li: vec![DeclareStmt {
      name: "x".into(),
      kind: VarKind::Scalar,
      value: Some(int(1)),
      constant: false,
      not_null: true,
    }],
    body_li: vec![RoutineStmt::Assign(Box::new(AssignStmt {
      place: RoutinePlace::Variable("x".into()),
      value: RoutineExpr::Constant(OwnedDatum::Null),
    }))],
    handler_li: Vec::new(),
  };
  let mut vm = RoutineVm::new(TestHost::default());
  let err = block_on(vm.run(&assign_body)).expect_err("NULL assignment is rejected");
  assert_eq!(err, Error::NullValueNotAllowed("x".into()));
}

#[test]
fn handler_any_of_matches_each_condition() {
  let body = RoutineBlock {
    label: None,
    decl_li: Vec::new(),
    body_li: vec![RoutineStmt::Raise(Box::new(RaiseStmt::exception(
      Diagnostic::new(state("22012"), "division by zero"),
    )))],
    handler_li: vec![ExceptionHandler {
      kind: HandlerKind::Exit,
      when: ExceptionWhen::any_of(vec![
        ExceptionWhen::SqlState(SqlState::UNDEFINED_OBJECT),
        ExceptionWhen::SqlState(SqlState::DIVISION_BY_ZERO),
      ]),
      body: Box::new(block(vec![RoutineStmt::Execute(Box::new(ExecuteStmt {
        source: SqlSource::Static("caught".into()),
        arg_li: Vec::new(),
        into_li: Vec::new(),
        strict: false,
      }))])),
    }],
  };
  let mut vm = RoutineVm::new(TestHost::default());
  block_on(vm.run(&body)).expect("the second condition catches");
  assert_eq!(vm.host().exec_li, vec![String::from("caught")]);
}

fn raise_with(using_li: Vec<(RaiseOption, RoutineExpr)>) -> RoutineBlock {
  block(vec![RoutineStmt::Raise(Box::new(RaiseStmt {
    level: RaiseLevel::Exception,
    format: RaiseFormat::Message,
    condition: None,
    message: Some(text("base")),
    arg_li: Vec::new(),
    using_li,
  }))])
}

#[test]
fn raise_using_formats_scalar_values_as_text() {
  let body = raise_with(vec![
    (RaiseOption::Message, int(42)),
    (RaiseOption::Detail, text("dup key")),
    (RaiseOption::Constraint, int(7)),
  ]);
  let mut vm = RoutineVm::new(TestHost::default());
  let Error::Raised(diag) = block_on(vm.run(&body)).expect_err("RAISE propagates") else {
    panic!("expected a raised diagnostic");
  };
  assert_eq!(diag.message.as_str(), "42");
  assert_eq!(
    diag.detail.as_ref().map(|value| value.as_str()),
    Some("dup key")
  );
  assert_eq!(
    diag.constraint_name.as_ref().map(|value| value.as_str()),
    Some("7")
  );
}

#[test]
fn raise_using_null_keeps_message_and_clears_optional_fields() {
  let body = raise_with(vec![
    (
      RaiseOption::Message,
      RoutineExpr::Constant(OwnedDatum::Null),
    ),
    (RaiseOption::Detail, RoutineExpr::Constant(OwnedDatum::Null)),
    (RaiseOption::Hint, int(9)),
  ]);
  let mut vm = RoutineVm::new(TestHost::default());
  let Error::Raised(diag) = block_on(vm.run(&body)).expect_err("RAISE propagates") else {
    panic!("expected a raised diagnostic");
  };
  assert_eq!(diag.message.as_str(), "base");
  assert_eq!(diag.detail, None);
  assert_eq!(diag.hint.as_ref().map(|value| value.as_str()), Some("9"));
}

#[test]
fn raise_using_errcode_validates_and_uppercases_the_code() {
  let upper = raise_with(vec![(RaiseOption::Errcode, text("p0001"))]);
  let mut vm = RoutineVm::new(TestHost::default());
  let Error::Raised(diag) = block_on(vm.run(&upper)).expect_err("RAISE propagates") else {
    panic!("expected a raised diagnostic");
  };
  assert_eq!(diag.sqlstate, state("P0001"));

  let malformed = raise_with(vec![(RaiseOption::Errcode, text("nope"))]);
  let mut vm = RoutineVm::new(TestHost::default());
  let err = block_on(vm.run(&malformed)).expect_err("malformed SQLSTATE is rejected");
  assert_eq!(err, Error::InvalidSqlState("nope".into()));
  assert_eq!(err.sqlstate(), Some(SqlState::INVALID_PARAMETER_VALUE));
}

#[test]
fn uninitialized_array_is_sql_null() {
  let body = RoutineBlock {
    label: None,
    decl_li: vec![DeclareStmt {
      name: "a".into(),
      kind: VarKind::Array,
      value: None,
      constant: false,
      not_null: false,
    }],
    body_li: vec![RoutineStmt::Return(Some(Box::new(RoutineExpr::IsNull {
      expr: Box::new(var("a")),
      negated: false,
    })))],
    handler_li: Vec::new(),
  };
  let mut vm = RoutineVm::new(TestHost::default());
  assert_eq!(
    block_on(vm.run(&body)).expect("an unassigned array reads as NULL"),
    RoutineOutput::Scalar(OwnedDatum::Bool(true))
  );
}

#[test]
fn uninitialized_array_respects_not_null() {
  let body = RoutineBlock {
    label: None,
    decl_li: vec![DeclareStmt {
      name: "a".into(),
      kind: VarKind::Array,
      value: None,
      constant: false,
      not_null: true,
    }],
    body_li: Vec::new(),
    handler_li: Vec::new(),
  };
  let mut vm = RoutineVm::new(TestHost::default());
  let err = block_on(vm.run(&body)).expect_err("NULL array declaration is rejected");
  assert_eq!(err, Error::NullValueNotAllowed("a".into()));
  assert_eq!(err.sqlstate(), Some(SqlState::NULL_VALUE_NOT_ALLOWED));
}

#[test]
fn empty_record_declaration_is_accepted() {
  let body = RoutineBlock {
    label: None,
    decl_li: vec![DeclareStmt {
      name: "r".into(),
      kind: VarKind::Record {
        field_li: Vec::new(),
      },
      value: None,
      constant: false,
      not_null: false,
    }],
    body_li: Vec::new(),
    handler_li: Vec::new(),
  };
  let mut vm = RoutineVm::new(TestHost::default());
  assert_eq!(
    block_on(vm.run(&body)).expect("an unassigned record declaration is accepted"),
    RoutineOutput::Void
  );
}

#[test]
fn record_field_places_names_must_match_the_declared_schema_exactly() {
  let write = |declared: Vec<LocalHipStr<'static>>, field: &str| {
    let body = RoutineBlock {
      label: None,
      decl_li: vec![DeclareStmt {
        name: "r".into(),
        kind: VarKind::Record { field_li: declared },
        value: None,
        constant: false,
        not_null: false,
      }],
      body_li: vec![RoutineStmt::Assign(Box::new(AssignStmt {
        place: RoutinePlace::Field {
          base: Box::new(RoutinePlace::Variable("r".into())),
          field: field.into(),
        },
        value: int(1),
      }))],
      handler_li: Vec::new(),
    };
    let mut vm = RoutineVm::new(TestHost::default());
    block_on(vm.run(&body))
  };
  assert_eq!(
    write(vec!["id".into()], "name").expect_err("undeclared field write is rejected"),
    Error::BadPlace
  );
  assert_eq!(
    write(vec!["name".into()], "Name").expect_err("field lookup is case-sensitive"),
    Error::BadPlace
  );
  assert_eq!(
    write(Vec::new(), "f").expect_err("an empty record has no writable fields"),
    Error::BadPlace
  );
}

#[test]
fn record_field_read_matches_the_declared_name_exactly() {
  let body = RoutineBlock {
    label: None,
    decl_li: vec![DeclareStmt {
      name: "r".into(),
      kind: VarKind::Record {
        field_li: vec!["name".into()],
      },
      value: None,
      constant: false,
      not_null: false,
    }],
    body_li: vec![RoutineStmt::ReturnNext(Box::new(ReturnNextStmt {
      field_li: vec![RoutineExpr::Field {
        base: Box::new(var("r")),
        field: "NAME".into(),
      }],
    }))],
    handler_li: Vec::new(),
  };
  let mut vm = RoutineVm::new(TestHost::default());
  assert_eq!(
    block_on(vm.run(&body)).expect_err("field lookup is case-sensitive"),
    Error::BadPlace
  );
}

#[test]
fn for_loop_rejects_non_positive_step() {
  let make = |step: i64| {
    block(vec![RoutineStmt::For(Box::new(ForStmt {
      label: None,
      var: "i".into(),
      from: int(1),
      to: int(3),
      step: Some(RoutineExpr::Arithmetic {
        op: ArithOp::Add,
        left: Box::new(int(0)),
        right: Box::new(int(step)),
      }),
      reverse: false,
      body: Box::new(block(Vec::new())),
    }))])
  };
  for step in [0, -1] {
    let mut vm = RoutineVm::new(TestHost::default());
    assert_eq!(
      block_on(vm.run(&make(step))).expect_err("non-positive step is rejected"),
      Error::ValueOutOfRange
    );
  }
}
