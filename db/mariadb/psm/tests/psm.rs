use anydb_base::EngineKind;
use anydb_mariadb_psm::{ENGINE, Error, compile, is_routine_sql, trigger_dispatch};
use anydb_sql_ir::{IrStmt, TxnStmt};
use anydb_trigger::{Event, Level, Timing, TriggerMask};

#[test]
fn routine_body_classification_covers_dml_and_transaction_control() {
  assert_eq!(ENGINE, EngineKind::MariaDb);
  assert!(is_routine_sql(&IrStmt::Select(Box::default())));
  assert!(is_routine_sql(&IrStmt::Transaction(TxnStmt::Commit)));
}

#[test]
fn trigger_dispatch_follows_the_phase_mask() {
  let mask = TriggerMask::of(Timing::Before, Level::Row, Event::Insert);
  assert!(trigger_dispatch(mask));
  assert!(!trigger_dispatch(TriggerMask::EMPTY));
}

#[test]
fn compilation_reports_the_unimplemented_front_end() {
  assert!(matches!(
    compile(&IrStmt::Transaction(TxnStmt::Commit)),
    Err(Error::NotImplemented(_))
  ));
}
