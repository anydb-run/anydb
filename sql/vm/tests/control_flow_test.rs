use anydb_base::OwnedDatum;
use anydb_sql_vm::{
  ArithOp, CompareOp, Diagnostic, Error, ExceptionHandler, ExceptionWhen, IfBranch, LogicalOp,
  Result, RoutineBlock, RoutineCursorSpi, RoutineExpr, RoutineHostSpi, RoutineStmt, RoutineVm,
};

struct DemoCursor {
  row_li: Vec<Vec<OwnedDatum>>,
  index: usize,
  sql: String,
}

impl RoutineCursorSpi for DemoCursor {
  fn next_row(&mut self) -> Result<Option<Vec<OwnedDatum>>> {
    let row = self.row_li.get(self.index).cloned();
    if row.is_some() {
      self.index += 1;
    }
    Ok(row)
  }
}

#[derive(Default)]
struct DemoHost {
  executed_li: Vec<(String, Vec<OwnedDatum>)>,
  closed_li: Vec<String>,
  row_li: Vec<Vec<OwnedDatum>>,
}

impl DemoHost {
  fn with_row_li(row_li: Vec<Vec<OwnedDatum>>) -> Self {
    Self {
      row_li,
      ..Self::default()
    }
  }

  fn count(&self, sql: &str) -> usize {
    self
      .executed_li
      .iter()
      .filter(|(text, _)| text == sql)
      .count()
  }
}

impl RoutineHostSpi for DemoHost {
  type Cursor = DemoCursor;

  fn exec_sql(&mut self, sql: &str, arg_li: &[OwnedDatum]) -> Result<u64> {
    self.executed_li.push((sql.to_owned(), arg_li.to_vec()));
    Ok(arg_li.len() as u64)
  }

  fn open_cursor(&mut self, sql: &str, _arg_li: &[OwnedDatum]) -> Result<Self::Cursor> {
    Ok(DemoCursor {
      row_li: self.row_li.clone(),
      index: 0,
      sql: sql.to_owned(),
    })
  }

  fn close_cursor(&mut self, cursor: Self::Cursor) -> Result<()> {
    self.closed_li.push(cursor.sql);
    Ok(())
  }
}

fn int(value: i64) -> RoutineExpr {
  RoutineExpr::Constant(OwnedDatum::Int8(value))
}

fn var(name: &str) -> RoutineExpr {
  RoutineExpr::Variable(name.to_owned())
}

fn equal(left: RoutineExpr, right: RoutineExpr) -> RoutineExpr {
  RoutineExpr::Compare {
    op: CompareOp::Eq,
    left: Box::new(left),
    right: Box::new(right),
  }
}

fn add(left: RoutineExpr, right: RoutineExpr) -> RoutineExpr {
  RoutineExpr::Arithmetic {
    op: ArithOp::Add,
    left: Box::new(left),
    right: Box::new(right),
  }
}

fn exec(sql: &str) -> RoutineStmt {
  RoutineStmt::Execute {
    sql: sql.to_owned(),
    arg_li: Vec::new(),
  }
}

fn block(body_li: Vec<RoutineStmt>) -> RoutineBlock {
  RoutineBlock {
    body_li,
    handler_li: Vec::new(),
  }
}

#[test]
fn labelled_loop_honours_continue_and_exit() {
  let inner = block(vec![
    RoutineStmt::If {
      branch_li: vec![IfBranch {
        condition: equal(var("i"), int(3)),
        body: block(vec![RoutineStmt::Continue {
          label: Some("outer".into()),
        }]),
      }],
      else_block: None,
    },
    RoutineStmt::If {
      branch_li: vec![IfBranch {
        condition: equal(var("i"), int(6)),
        body: block(vec![RoutineStmt::Exit {
          label: Some("outer".into()),
        }]),
      }],
      else_block: None,
    },
    RoutineStmt::Assign {
      name: "n".into(),
      value: add(var("n"), int(1)),
    },
    exec("tick"),
  ]);
  let body = block(vec![RoutineStmt::For {
    label: Some("outer".into()),
    var: "i".into(),
    from: int(1),
    to: int(10),
    body: Box::new(inner),
  }]);

  let mut vm = RoutineVm::new(DemoHost::default());
  vm.scope_mut()
    .declare("n", OwnedDatum::Int8(0), false)
    .expect("counter declaration succeeds");
  assert!(vm.run(&body).expect("loop terminates").is_none());
  assert_eq!(vm.scope().lookup("n"), Some(&OwnedDatum::Int8(4)));
  assert_eq!(vm.host().count("tick"), 4);
  assert!(!vm.scope().contains("i"));
}

#[test]
fn unlabelled_exit_leaves_only_the_innermost_loop() {
  let inner = block(vec![
    RoutineStmt::If {
      branch_li: vec![IfBranch {
        condition: equal(var("j"), int(2)),
        body: block(vec![RoutineStmt::Exit { label: None }]),
      }],
      else_block: None,
    },
    exec("inner"),
  ]);
  let outer = block(vec![RoutineStmt::For {
    label: None,
    var: "i".into(),
    from: int(1),
    to: int(3),
    body: Box::new(block(vec![
      RoutineStmt::For {
        label: None,
        var: "j".into(),
        from: int(1),
        to: int(3),
        body: Box::new(inner),
      },
      exec("outer"),
    ])),
  }]);

  let mut vm = RoutineVm::new(DemoHost::default());
  vm.run(&outer).expect("nested loops terminate");
  assert_eq!(vm.host().count("inner"), 3);
  assert_eq!(vm.host().count("outer"), 3);
}

#[test]
fn while_loop_observes_three_valued_conditions() {
  let body = block(vec![RoutineStmt::While {
    label: None,
    condition: RoutineExpr::Logical {
      op: LogicalOp::Or,
      left: Box::new(RoutineExpr::Compare {
        op: CompareOp::Lt,
        left: Box::new(var("i")),
        right: Box::new(int(3)),
      }),
      right: Box::new(RoutineExpr::Not(Box::new(RoutineExpr::Constant(
        OwnedDatum::Null,
      )))),
    },
    body: Box::new(block(vec![
      RoutineStmt::Assign {
        name: "i".into(),
        value: add(var("i"), int(1)),
      },
      exec("step"),
    ])),
  }]);

  let mut vm = RoutineVm::new(DemoHost::default());
  vm.scope_mut()
    .declare("i", OwnedDatum::Int8(0), false)
    .expect("counter declaration succeeds");
  vm.run(&body).expect("while loop terminates");
  assert_eq!(vm.scope().lookup("i"), Some(&OwnedDatum::Int8(3)));
  assert_eq!(vm.host().count("step"), 3);
}

#[test]
fn return_stops_the_routine() {
  let body = block(vec![
    exec("before"),
    RoutineStmt::Return {
      value: Some(int(5)),
    },
    exec("after"),
  ]);
  let mut vm = RoutineVm::new(DemoHost::default());
  assert_eq!(vm.run(&body), Ok(Some(OwnedDatum::Int8(5))));
  assert_eq!(vm.host().count("before"), 1);
  assert_eq!(vm.host().count("after"), 0);
}

#[test]
fn loop_control_outside_a_loop_is_rejected() {
  let mut vm = RoutineVm::new(DemoHost::default());
  assert_eq!(
    vm.run(&block(vec![RoutineStmt::Exit { label: None }])),
    Err(Error::ControlOutsideLoop)
  );
  assert_eq!(
    vm.run(&block(vec![RoutineStmt::Continue {
      label: Some("missing".into()),
    }])),
    Err(Error::UndefinedLabel("missing".into()))
  );
}

#[test]
fn exception_handler_sees_block_variables() {
  let body = RoutineBlock {
    body_li: vec![
      RoutineStmt::Declare {
        name: "v".into(),
        value: Some(int(7)),
        constant: false,
      },
      RoutineStmt::Raise(Diagnostic::new("22012", "division by zero")),
    ],
    handler_li: vec![ExceptionHandler {
      when: ExceptionWhen::Class("22".into()),
      body: block(vec![RoutineStmt::Execute {
        sql: "handled".into(),
        arg_li: vec![var("v")],
      }]),
    }],
  };

  let mut vm = RoutineVm::new(DemoHost::default());
  assert!(
    vm.run(&body)
      .expect("handler catches the condition")
      .is_none()
  );
  assert_eq!(vm.host().executed_li.len(), 1);
  assert_eq!(vm.host().executed_li[0].1, vec![OwnedDatum::Int8(7)]);
}

#[test]
fn unhandled_and_other_conditions_dispatch_by_sqlstate() {
  let raise = RoutineStmt::Raise(Diagnostic::new("22012", "division by zero"));
  let unhandled = block(vec![raise.clone()]);
  let mut vm = RoutineVm::new(DemoHost::default());
  assert!(matches!(vm.run(&unhandled), Err(Error::Raised(_))));

  let others = RoutineBlock {
    body_li: vec![raise],
    handler_li: vec![ExceptionHandler {
      when: ExceptionWhen::CatchAll,
      body: block(vec![exec("caught")]),
    }],
  };
  let mut vm = RoutineVm::new(DemoHost::default());
  vm.run(&others).expect("OTHERS catches the condition");
  assert_eq!(vm.host().count("caught"), 1);

  let wrong_code = RoutineBlock {
    body_li: vec![RoutineStmt::Raise(Diagnostic::new(
      "23505",
      "duplicate key",
    ))],
    handler_li: vec![ExceptionHandler {
      when: ExceptionWhen::SqlState("22012".into()),
      body: block(vec![exec("caught")]),
    }],
  };
  let mut vm = RoutineVm::new(DemoHost::default());
  assert!(matches!(vm.run(&wrong_code), Err(Error::Raised(_))));
}

#[test]
fn cursor_fetch_updates_found_and_targets() {
  let host = DemoHost::with_row_li(vec![vec![
    OwnedDatum::Int8(1),
    OwnedDatum::Text("x".into()),
  ]]);
  let body = block(vec![
    RoutineStmt::OpenCursor {
      name: "c".into(),
      sql: "SELECT 1, 'x'".into(),
      arg_li: Vec::new(),
    },
    RoutineStmt::FetchCursor {
      name: "c".into(),
      into_li: vec!["a".into(), "b".into()],
    },
    RoutineStmt::Execute {
      sql: "first".into(),
      arg_li: vec![var("a"), var("b")],
    },
    RoutineStmt::FetchCursor {
      name: "c".into(),
      into_li: vec!["a".into(), "b".into()],
    },
    RoutineStmt::Execute {
      sql: "second".into(),
      arg_li: vec![var("a"), var("b")],
    },
    RoutineStmt::CloseCursor { name: "c".into() },
  ]);

  let mut vm = RoutineVm::new(host);
  vm.scope_mut()
    .declare("a", OwnedDatum::Null, false)
    .expect("target declaration succeeds");
  vm.scope_mut()
    .declare("b", OwnedDatum::Null, false)
    .expect("target declaration succeeds");
  vm.run(&body).expect("cursor lifecycle succeeds");
  assert!(!vm.found());
  assert!(!vm.cursor_is_open("c"));
  assert_eq!(vm.scope().lookup("a"), Some(&OwnedDatum::Int8(1)));
  assert_eq!(vm.host().closed_li, vec!["SELECT 1, 'x'".to_owned()]);
  assert_eq!(
    vm.host().executed_li[0].1,
    vec![OwnedDatum::Int8(1), OwnedDatum::Text("x".into())]
  );
  assert_eq!(vm.host().executed_li[1].1, vm.host().executed_li[0].1);
}

#[test]
fn cursor_errors_are_reported() {
  let body = block(vec![
    RoutineStmt::Declare {
      name: "only".into(),
      value: None,
      constant: false,
    },
    RoutineStmt::OpenCursor {
      name: "c".into(),
      sql: "SELECT 1, 2".into(),
      arg_li: Vec::new(),
    },
    RoutineStmt::FetchCursor {
      name: "c".into(),
      into_li: vec!["only".into()],
    },
  ]);
  let host = DemoHost::with_row_li(vec![vec![OwnedDatum::Int8(1), OwnedDatum::Int8(2)]]);
  let mut vm = RoutineVm::new(host);
  assert_eq!(vm.run(&body), Err(Error::RowWidth { got: 2, want: 1 }));

  let mut vm = RoutineVm::new(DemoHost::default());
  assert_eq!(
    vm.run(&block(vec![RoutineStmt::FetchCursor {
      name: "missing".into(),
      into_li: Vec::new(),
    }])),
    Err(Error::UndefinedCursor("missing".into()))
  );
}
