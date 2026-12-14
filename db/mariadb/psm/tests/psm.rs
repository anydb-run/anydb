use core::{
  future::{Future, ready},
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_base::{EngineKind, OwnedDatum};
use anydb_mariadb_parser::MariaDbParser;
use anydb_mariadb_psm::{ENGINE, Error, compile, is_routine_sql, routine_vm, trigger_dispatch};
use anydb_sql_ir::{IrStmt, SqlParserSpi, TxnStmt};
use anydb_sql_vm::{
  Diagnostic, HostOp, Result as VmResult, RoutineCursorSpi, RoutineHostSpi, RoutineOutput,
};
use anydb_trigger::{Event, Level, Timing, TriggerMask};
use hipstr::LocalHipStr;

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

struct DemoCursor {
  row_li: Vec<Vec<OwnedDatum>>,
  index: usize,
}

impl RoutineCursorSpi for DemoCursor {
  fn col_name_li(&self) -> &[LocalHipStr<'static>] {
    &[]
  }

  fn next_row(&mut self) -> impl Future<Output = VmResult<Option<Vec<OwnedDatum>>>> {
    let row = self.row_li.get(self.index).cloned();
    if row.is_some() {
      self.index += 1;
    }
    ready(Ok(row))
  }

  fn row_count(&self) -> u64 {
    self.index as u64
  }
}

#[derive(Default)]
struct DemoHost {
  row_li: Vec<Vec<OwnedDatum>>,
  executed_li: Vec<String>,
  savepoint_cnt: usize,
}

impl DemoHost {
  fn with_row_li(row_li: Vec<Vec<OwnedDatum>>) -> Self {
    Self {
      row_li,
      ..Self::default()
    }
  }
}

impl RoutineHostSpi for DemoHost {
  type Cursor = DemoCursor;
  type Plan = u32;

  fn prepare(&mut self, _sql: &str, _arg_li: &[OwnedDatum]) -> impl Future<Output = VmResult<u32>> {
    ready(Ok(0))
  }

  fn exec_plan(&mut self, _plan: &u32) -> impl Future<Output = VmResult<u64>> {
    ready(Ok(0))
  }

  fn open_cursor_plan(&mut self, _plan: u32) -> impl Future<Output = VmResult<DemoCursor>> {
    ready(Ok(DemoCursor {
      row_li: self.row_li.clone(),
      index: 0,
    }))
  }

  fn exec_sql(&mut self, sql: &str, _arg_li: &[OwnedDatum]) -> impl Future<Output = VmResult<u64>> {
    self.executed_li.push(sql.to_owned());
    ready(Ok(0))
  }

  fn open_cursor(
    &mut self,
    _sql: &str,
    _arg_li: &[OwnedDatum],
  ) -> impl Future<Output = VmResult<DemoCursor>> {
    ready(Ok(DemoCursor {
      row_li: self.row_li.clone(),
      index: 0,
    }))
  }

  fn close_cursor(&mut self, _cursor: DemoCursor) -> impl Future<Output = VmResult<()>> {
    ready(Ok(()))
  }

  fn eval_host_op(
    &mut self,
    _op: &HostOp,
    _arg_li: &[OwnedDatum],
  ) -> impl Future<Output = VmResult<OwnedDatum>> {
    ready(Ok(OwnedDatum::Null))
  }

  fn push_savepoint(&mut self) -> impl Future<Output = VmResult<()>> {
    self.savepoint_cnt += 1;
    ready(Ok(()))
  }

  fn release_savepoint(&mut self) -> impl Future<Output = VmResult<()>> {
    self.savepoint_cnt = self.savepoint_cnt.saturating_sub(1);
    ready(Ok(()))
  }

  fn rollback_savepoint(&mut self) -> impl Future<Output = VmResult<()>> {
    self.savepoint_cnt = self.savepoint_cnt.saturating_sub(1);
    ready(Ok(()))
  }

  fn savepoint_depth(&self) -> usize {
    self.savepoint_cnt
  }

  fn commit(&mut self) -> impl Future<Output = VmResult<()>> {
    ready(Ok(()))
  }

  fn rollback(&mut self) -> impl Future<Output = VmResult<()>> {
    ready(Ok(()))
  }

  fn emit_notice(&mut self, _diagnostic: Diagnostic) -> impl Future<Output = VmResult<()>> {
    ready(Ok(()))
  }

  fn checkpoint(&mut self) -> impl Future<Output = VmResult<()>> {
    ready(Ok(()))
  }
}

fn parse_block(sql: &str) -> anydb_sql_vm::RoutineBlock {
  let stmt_li = MariaDbParser::parse_sql(sql).expect("routine should parse");
  compile(&stmt_li[0]).expect("routine should compile")
}

fn run(sql: &str, host: DemoHost) -> RoutineOutput {
  let block = parse_block(sql);
  let mut vm = routine_vm(host);
  block_on(vm.run(&block)).expect("routine should run")
}

fn scalar(output: RoutineOutput) -> i64 {
  match output {
    RoutineOutput::Scalar(OwnedDatum::Int8(value)) => value,
    other => panic!("expected an int8 scalar, got {other:?}"),
  }
}

#[test]
fn routine_body_classification_and_trigger_dispatch_stay_typed() {
  assert_eq!(ENGINE, EngineKind::MariaDb);
  assert!(is_routine_sql(&IrStmt::Transaction(TxnStmt::Commit)));
  let mask = TriggerMask::of(Timing::Before, Level::Row, Event::Insert);
  assert!(trigger_dispatch(mask));
  assert!(!trigger_dispatch(TriggerMask::EMPTY));
}

#[test]
fn compilation_rejects_a_non_stored_program_statement() {
  assert!(matches!(
    compile(&IrStmt::Transaction(TxnStmt::Commit)),
    Err(Error::NotStoredProgram)
  ));
}

#[test]
fn loops_labels_and_repeat_semantics_run_on_the_shared_vm() {
  let output = run(
    r"
DELIMITER //
CREATE PROCEDURE p()
BEGIN
  DECLARE i INT DEFAULT 0;
  DECLARE j INT DEFAULT 0;
  lbl: LOOP
    SET i = i + 1;
    IF i < 3 THEN ITERATE lbl; END IF;
    LEAVE lbl;
  END LOOP lbl;
  REPEAT
    SET j = j + 1;
    IF j = 2 THEN ITERATE; END IF;
    SET i = i + 10;
  UNTIL j >= 3 END REPEAT;
  WHILE j > 0 DO SET j = j - 1; END WHILE;
  RETURN i * 100 + j;
END//
DELIMITER ;
",
    DemoHost::default(),
  );
  assert_eq!(scalar(output), 2300);
}

#[test]
fn cursor_fetch_and_not_found_handler_share_the_vm_cursor_stack() {
  let host = DemoHost::with_row_li(vec![vec![OwnedDatum::Int8(10)], vec![OwnedDatum::Int8(20)]]);
  let output = run(
    r"
DELIMITER //
CREATE PROCEDURE p()
BEGIN
  DECLARE v INT DEFAULT 0;
  DECLARE total INT DEFAULT 0;
  DECLARE done INT DEFAULT 0;
  DECLARE cur CURSOR FOR SELECT id FROM t;
  DECLARE CONTINUE HANDLER FOR NOT FOUND SET done = 1;
  OPEN cur;
  lbl: LOOP
    FETCH cur INTO v;
    IF done = 1 THEN LEAVE lbl; END IF;
    SET total = total + v;
  END LOOP lbl;
  CLOSE cur;
  RETURN total * 10 + done;
END//
DELIMITER ;
",
    host,
  );
  assert_eq!(scalar(output), 301);
}

#[test]
fn select_into_without_a_row_dispatches_the_handler() {
  let output = run(
    r"
DELIMITER //
CREATE PROCEDURE p()
BEGIN
  DECLARE v INT DEFAULT 0;
  DECLARE done INT DEFAULT 0;
  DECLARE CONTINUE HANDLER FOR NOT FOUND SET done = 1;
  SELECT id INTO v FROM t;
  SET v = 7;
  RETURN done * 10 + v;
END//
DELIMITER ;
",
    DemoHost::default(),
  );
  assert_eq!(scalar(output), 17);
}

#[test]
fn case_statement_lowers_to_nested_if() {
  let output = run(
    r"
DELIMITER //
CREATE PROCEDURE p()
BEGIN
  DECLARE x INT DEFAULT 2;
  DECLARE r INT DEFAULT 0;
  CASE x
    WHEN 1 THEN SET r = 10;
    WHEN 2 THEN SET r = 20;
    ELSE SET r = 30;
  END CASE;
  RETURN r;
END//
DELIMITER ;
",
    DemoHost::default(),
  );
  assert_eq!(scalar(output), 20);
}

#[test]
fn signal_is_caught_and_resignal_propagates() {
  let output = run(
    r"
DELIMITER //
CREATE PROCEDURE p()
BEGIN
  DECLARE done INT DEFAULT 0;
  DECLARE CONTINUE HANDLER FOR SQLEXCEPTION SET done = 1;
  SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'boom';
  RETURN done;
END//
DELIMITER ;
",
    DemoHost::default(),
  );
  assert_eq!(scalar(output), 1);

  let block = parse_block(
    r"
DELIMITER //
CREATE PROCEDURE p()
BEGIN
  DECLARE CONTINUE HANDLER FOR SQLEXCEPTION BEGIN RESIGNAL; END;
  SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'boom';
END//
DELIMITER ;
",
  );
  let mut vm = routine_vm(DemoHost::default());
  assert!(block_on(vm.run(&block)).is_err());
}

#[test]
fn function_return_produces_a_scalar_output() {
  let output = run(
    r"
DELIMITER //
CREATE FUNCTION add_one(n INT) RETURNS INT DETERMINISTIC
RETURN 5//
DELIMITER ;
",
    DemoHost::default(),
  );
  assert_eq!(output, RoutineOutput::Scalar(OwnedDatum::Int8(5)));
}
