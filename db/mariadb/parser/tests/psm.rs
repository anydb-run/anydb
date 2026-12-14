mod common;

use anydb_sql_ir::{
  IrExpr, IrStmt, PsmCondition, PsmDecl, PsmHandlerKind, PsmStmt, RoutineKind, TriggerEvent,
  TriggerTiming,
};

fn routine(sql: &str) -> anydb_sql_ir::RoutineDef {
  let stmt_li = common::parse(sql);
  let Some(IrStmt::CreateRoutine(def)) = stmt_li.into_iter().next() else {
    panic!("expected CREATE PROCEDURE or FUNCTION");
  };
  *def
}

#[test]
fn procedure_body_lowers_control_flow_declarations_and_cursors() {
  let def = routine(
    r"
DELIMITER //
CREATE DEFINER=`root`@`localhost` PROCEDURE p(IN n INT, OUT total INT)
BEGIN
  DECLARE i INT DEFAULT 0;
  DECLARE done INT DEFAULT 0;
  DECLARE cur CURSOR FOR SELECT id FROM t;
  DECLARE CONTINUE HANDLER FOR NOT FOUND SET done = 1;
  lbl: LOOP
    SET i = i + 1;
    IF i < 3 THEN ITERATE lbl; END IF;
    LEAVE lbl;
  END LOOP lbl;
  REPEAT SET i = i - 1; UNTIL i = 0 END REPEAT;
  CASE i WHEN 0 THEN SET total = 1; ELSE SET total = 2; END CASE;
  OPEN cur;
  FETCH cur INTO i;
  CLOSE cur;
  SELECT total INTO i FROM t;
END//
DELIMITER ;
",
  );
  assert_eq!(def.kind, RoutineKind::Procedure);
  assert_eq!(def.name.to_dotted(), "p");
  assert_eq!(def.param_li.len(), 2);
  assert!(def.definer.is_some());
  assert_eq!(def.body.decl_li.len(), 4);
  assert!(matches!(def.body.decl_li[0], PsmDecl::Var { .. }));
  assert!(matches!(def.body.decl_li[2], PsmDecl::Cursor { .. }));
  match &def.body.decl_li[3] {
    PsmDecl::Handler {
      kind,
      condition_li,
      body,
    } => {
      assert_eq!(*kind, PsmHandlerKind::Continue);
      assert_eq!(condition_li, &[PsmCondition::NotFound]);
      assert_eq!(body.stmt_li.len(), 1);
    }
    other => panic!("expected a handler, got {other:?}"),
  }
  let stmt_li = &def.body.stmt_li;
  assert!(matches!(&stmt_li[0], PsmStmt::Loop { label: Some(_), .. }));
  assert!(matches!(&stmt_li[1], PsmStmt::Repeat { .. }));
  assert!(matches!(&stmt_li[2], PsmStmt::Case { .. }));
  assert!(matches!(&stmt_li[3], PsmStmt::Open(_)));
  assert!(matches!(&stmt_li[4], PsmStmt::Fetch { .. }));
  assert!(matches!(&stmt_li[5], PsmStmt::Close(_)));
  assert!(matches!(&stmt_li[6], PsmStmt::SelectInto { .. }));
}

#[test]
fn function_keeps_its_return_type_and_single_statement_body() {
  let def = routine(
    r"
DELIMITER //
CREATE FUNCTION add_one(n INT) RETURNS INT DETERMINISTIC
RETURN n + 1;//
DELIMITER ;
",
  );
  assert_eq!(def.kind, RoutineKind::Function);
  assert!(def.returns.is_some());
  assert_eq!(def.body.stmt_li.len(), 1);
  assert!(matches!(
    def.body.stmt_li[0],
    PsmStmt::Return(Some(IrExpr::Binary { .. }))
  ));
}

#[test]
fn trigger_records_timing_event_and_table() {
  let stmt_li = common::parse(
    r"
DELIMITER //
CREATE TRIGGER trg BEFORE INSERT ON t FOR EACH ROW
BEGIN
  SET @x = 1;
END//
DELIMITER ;
",
  );
  let Some(IrStmt::CreateTrigger(def)) = stmt_li.into_iter().next() else {
    panic!("expected CREATE TRIGGER");
  };
  assert_eq!(def.name.to_dotted(), "trg");
  assert_eq!(def.timing, TriggerTiming::Before);
  assert_eq!(def.event, TriggerEvent::Insert);
  assert_eq!(def.table.to_dotted(), "t");
  assert_eq!(def.body.stmt_li.len(), 1);
}

#[test]
fn call_and_drop_routines_are_typed() {
  let stmt_li = common::parse("CALL p(1, 'x')");
  let Some(IrStmt::Call(call)) = stmt_li.into_iter().next() else {
    panic!("expected CALL");
  };
  assert_eq!(call.name.to_dotted(), "p");
  assert_eq!(call.arg_li.len(), 2);

  let stmt_li = common::parse("DROP PROCEDURE IF EXISTS p, q");
  let Some(IrStmt::DropRoutine {
    kind,
    name_li,
    if_exists,
  }) = stmt_li.into_iter().next()
  else {
    panic!("expected DROP PROCEDURE");
  };
  assert_eq!(kind, RoutineKind::Procedure);
  assert!(if_exists);
  assert_eq!(name_li.len(), 2);
}
