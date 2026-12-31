use anydb_spi_cron::{CronAction, CronEngineKind, CronErr, parse_action};

#[test]
fn cron_err_retryable_and_action_parsing() {
  assert!(CronErr::KeyLocked.is_retryable());
  assert!(!CronErr::EpochFenced.is_retryable());
  assert!(!CronErr::ClaimFenced.is_retryable());
  assert!(!CronErr::Store(Box::from("key locked")).is_retryable());

  let worker = parse_action("ops", "worker:///ops/cert/scan").unwrap();
  match worker {
    CronAction::WorkerFn { target, .. } => {
      assert_eq!(&*target, "ops/cert/scan");
    }
    CronAction::EngineCmd { .. } | CronAction::TriggerEvent { .. } => panic!("expected WorkerFn"),
  }

  for bad in [
    "worker:///",
    "worker:///../escape",
    "worker:///ops//scan",
    "worker:///ops/\x01scan",
    "worker:///ops/\x7fscan",
  ] {
    assert!(
      matches!(
        parse_action("ops", bad),
        Err(CronErr::InvalidExpr(ref msg)) if &**msg == "invalid worker target"
      ),
      "expected InvalidExpr for {bad:?}"
    );
  }

  let sql = parse_action("ops", "SELECT 1").unwrap();
  match sql {
    CronAction::EngineCmd {
      engine,
      db_name,
      cmd,
    } => {
      assert_eq!(engine, CronEngineKind::Pg);
      assert_eq!(&*db_name, "ops");
      assert_eq!(&*cmd, "SELECT 1");
    }
    CronAction::WorkerFn { .. } | CronAction::TriggerEvent { .. } => {
      panic!("expected EngineCmd");
    }
  }
}
