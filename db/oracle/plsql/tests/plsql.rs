use anydb_base::EngineKind;
use anydb_catalog::MetaKind;
use anydb_oracle_plsql::{
  ENGINE, Error, TRIGGER_META_KIND, compile, is_routine_sql, trigger_dispatch,
};
use anydb_sql_ir::{IrStmt, ShowStmt, ShowTarget, TxnStmt};
use anydb_trigger::{Event, Level, Timing, TriggerMask};

#[test]
fn routine_body_classification_covers_oracle_dml_and_transaction_control() {
  assert_eq!(ENGINE, EngineKind::Oracle);
  assert!(is_routine_sql(&IrStmt::Select(Box::default())));
  assert!(is_routine_sql(&IrStmt::Transaction(TxnStmt::Commit)));
  let show = IrStmt::Show(Box::new(ShowStmt {
    target: ShowTarget::VariableList,
    filter: None,
  }));
  assert!(!is_routine_sql(&show));
}

#[test]
fn trigger_dispatch_follows_the_phase_mask() {
  let mask = TriggerMask::of(Timing::Before, Level::Row, Event::Insert);
  assert!(trigger_dispatch(mask));
  assert!(!trigger_dispatch(TriggerMask::EMPTY));
  assert_eq!(TRIGGER_META_KIND, MetaKind::Trigger);
}

#[test]
fn compilation_reports_the_unimplemented_front_end() {
  assert!(matches!(
    compile(&IrStmt::Select(Box::default())),
    Err(Error::NotImplemented(_))
  ));
}
