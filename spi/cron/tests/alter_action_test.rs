use anydb_spi_cron::{CronAction, CronAlterReq, CronEngineKind, CronErr};
use anydb_spi_type::{JobId, TenantId};

fn alter_req(db_name: Option<&str>, command: Option<&str>) -> CronAlterReq {
  let Some(job_id) = JobId::new(1) else {
    unreachable!("literal 1 is non-zero");
  };
  let Some(tenant_id) = TenantId::new(1) else {
    unreachable!("literal 1 is non-zero");
  };
  CronAlterReq {
    tenant_id,
    job_id,
    expr: None,
    db_name: db_name.map(Box::from),
    username: None,
    command: command.map(Box::from),
    active: None,
    now_sec: 0,
  }
}

#[test]
fn engine_cmd_apply_action_variants() {
  let base = CronAction::EngineCmd {
    engine: CronEngineKind::Pg,
    db_name: Box::from("app"),
    cmd: Box::from("SELECT 1"),
  };

  let mut act = base.clone();
  assert!(alter_req(None, None).apply_action(&mut act).is_ok());
  assert_eq!(act, base);

  let mut act = base.clone();
  assert!(
    alter_req(None, Some("SELECT 2"))
      .apply_action(&mut act)
      .is_ok()
  );
  assert_eq!(
    act,
    CronAction::EngineCmd {
      engine: CronEngineKind::Pg,
      db_name: Box::from("app"),
      cmd: Box::from("SELECT 2"),
    }
  );

  let mut act = base.clone();
  assert!(alter_req(Some("ops"), None).apply_action(&mut act).is_ok());
  assert_eq!(
    act,
    CronAction::EngineCmd {
      engine: CronEngineKind::Pg,
      db_name: Box::from("ops"),
      cmd: Box::from("SELECT 1"),
    }
  );

  let mut act = base;
  assert!(
    alter_req(Some("ops"), Some("VACUUM"))
      .apply_action(&mut act)
      .is_ok()
  );
  assert_eq!(
    act,
    CronAction::EngineCmd {
      engine: CronEngineKind::Pg,
      db_name: Box::from("ops"),
      cmd: Box::from("VACUUM"),
    }
  );
}

#[test]
fn worker_fn_apply_action_variants_and_errors() {
  let base = CronAction::WorkerFn {
    target: Box::from("jobs/daily"),
    payload: vec![1, 2],
  };

  let mut act = base.clone();
  assert!(alter_req(None, None).apply_action(&mut act).is_ok());
  assert_eq!(act, base);

  let mut act = base.clone();
  assert!(
    alter_req(None, Some("  worker:///jobs/hourly  "))
      .apply_action(&mut act)
      .is_ok()
  );
  assert_eq!(
    act,
    CronAction::WorkerFn {
      target: Box::from("jobs/hourly"),
      payload: vec![1, 2],
    }
  );

  for req in [
    alter_req(Some("app"), None),
    alter_req(Some("app"), Some("worker:///jobs/hourly")),
    alter_req(None, Some("jobs/hourly")),
    alter_req(None, Some("   worker:///   ")),
    alter_req(None, Some("worker:///../escape")),
  ] {
    let mut act = base.clone();
    let err = req.apply_action(&mut act);
    assert!(matches!(err, Err(CronErr::InvalidExpr(_))));
    assert_eq!(act, base);
  }
}

#[test]
fn trigger_event_apply_action_variants_and_errors() {
  let base = CronAction::TriggerEvent {
    topic: Box::from("cert.renew"),
    payload: vec![9],
  };

  let mut act = base.clone();
  assert!(alter_req(None, None).apply_action(&mut act).is_ok());
  assert_eq!(act, base);

  let mut act = base.clone();
  assert!(
    alter_req(None, Some("cert.deploy"))
      .apply_action(&mut act)
      .is_ok()
  );
  assert_eq!(
    act,
    CronAction::TriggerEvent {
      topic: Box::from("cert.deploy"),
      payload: vec![9],
    }
  );

  for req in [
    alter_req(Some("app"), None),
    alter_req(Some("app"), Some("cert.deploy")),
  ] {
    let mut act = base.clone();
    let err = req.apply_action(&mut act);
    assert!(matches!(err, Err(CronErr::InvalidExpr(_))));
    assert_eq!(act, base);
  }
}
