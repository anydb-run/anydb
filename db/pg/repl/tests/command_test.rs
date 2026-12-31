//! Replication command parser coverage.

use anydb_pg_proto::PgOutputVersion;
use anydb_pg_repl::{BaseBackupReq, Error, Origin, ReplCommand, SnapshotAction, parse};

#[test]
fn parses_identify_and_timeline() {
  assert_eq!(
    parse("IDENTIFY_SYSTEM").expect("identify"),
    ReplCommand::IdentifySystem
  );
  assert_eq!(
    parse("  timeline_history 2 ").expect("timeline"),
    ReplCommand::TimelineHistory { timeline: 2 }
  );
}

#[test]
fn parses_create_slot_with_every_option() {
  let command = parse(
    "CREATE_REPLICATION_SLOT \"slot one\" TEMPORARY LOGICAL pgoutput \
     (SNAPSHOT 'export', TWO_PHASE true, FAILOVER)",
  )
  .expect("create slot");
  let ReplCommand::CreateSlot(req) = command else {
    panic!("expected CREATE_REPLICATION_SLOT");
  };
  assert_eq!(req.name.as_ref(), "slot one");
  assert!(req.temporary);
  assert_eq!(req.plugin.as_ref(), "pgoutput");
  assert_eq!(req.option.snapshot, SnapshotAction::Export);
  assert!(req.option.two_phase);
  assert!(req.option.failover);
}

#[test]
fn snapshot_use_and_nothing_are_distinct() {
  for (text, expected) in [
    ("SNAPSHOT 'use'", SnapshotAction::Use),
    ("SNAPSHOT 'nothing'", SnapshotAction::Nothing),
  ] {
    let sql = format!("CREATE_REPLICATION_SLOT s LOGICAL pgoutput ({text})");
    let ReplCommand::CreateSlot(req) = parse(&sql).expect("slot") else {
      panic!("expected CREATE_REPLICATION_SLOT");
    };
    assert_eq!(req.option.snapshot, expected);
  }
}

#[test]
fn parses_start_replication_option() {
  let command = parse(
    "START_REPLICATION SLOT s LOGICAL 0/16B6C50 \
     (proto_version '4', publication_names 'p1,p2', origin 'none', binary true, two_phase)",
  )
  .expect("start");
  let ReplCommand::StartReplication(req) = command else {
    panic!("expected START_REPLICATION");
  };
  assert_eq!(req.slot_name.as_deref(), Some("s"));
  assert_eq!(req.start_lsn, 0x16B6C50);
  assert_eq!(req.option.proto_version, PgOutputVersion::V4);
  let name_li: Vec<&str> = req
    .option
    .publication_li
    .iter()
    .map(|name| name.as_ref())
    .collect();
  assert_eq!(name_li, vec!["p1", "p2"]);
  assert_eq!(req.option.origin, Origin::None);
  assert!(req.option.binary);
  assert!(req.option.two_phase);
}

#[test]
fn unquotes_publication_names() {
  let command = parse(
    r#"START_REPLICATION SLOT s LOGICAL 0/0 (proto_version '1', publication_names '"pub1","pub""2"', origin 'none')"#,
  )
  .expect("start");
  let ReplCommand::StartReplication(req) = command else {
    panic!("expected START_REPLICATION");
  };
  let name_li: Vec<&str> = req
    .option
    .publication_li
    .iter()
    .map(|name| name.as_ref())
    .collect();
  assert_eq!(name_li, vec!["pub1", "pub\"2"]);
}

#[test]
fn keeps_commas_inside_quoted_publication_names() {
  let command = parse(
    r#"START_REPLICATION SLOT s LOGICAL 0/0 (proto_version '1', publication_names '"a,b",c', origin 'none')"#,
  )
  .expect("start");
  let ReplCommand::StartReplication(req) = command else {
    panic!("expected START_REPLICATION");
  };
  let name_li: Vec<&str> = req
    .option
    .publication_li
    .iter()
    .map(|name| name.as_ref())
    .collect();
  assert_eq!(name_li, vec!["a,b", "c"]);
}

#[test]
fn rejects_the_unimplemented_reserve_wal_option() {
  let error = parse("CREATE_REPLICATION_SLOT s LOGICAL pgoutput (RESERVE_WAL true)")
    .expect_err("RESERVE_WAL has no persisted implementation");
  assert!(matches!(
    error,
    Error::Unsupported("RESERVE_WAL slot option")
  ));
}

#[test]
fn rejects_reserve_wal_with_and_without_a_value() {
  for sql in [
    "CREATE_REPLICATION_SLOT s LOGICAL pgoutput (RESERVE_WAL)",
    "CREATE_REPLICATION_SLOT s LOGICAL pgoutput (RESERVE_WAL false)",
  ] {
    let error = parse(sql).expect_err("RESERVE_WAL has no persisted implementation");
    assert!(matches!(
      error,
      Error::Unsupported("RESERVE_WAL slot option")
    ));
  }
}

#[test]
fn rejects_snapshot_without_a_value() {
  let error = parse("CREATE_REPLICATION_SLOT s LOGICAL pgoutput (SNAPSHOT)")
    .expect_err("bare SNAPSHOT has no default");
  let Error::Syntax(message) = &error else {
    panic!("unexpected error: {error}");
  };
  assert!(message.contains("SNAPSHOT"), "unexpected error: {error}");
}

#[test]
fn rejects_duplicate_slot_option() {
  for sql in [
    "CREATE_REPLICATION_SLOT s LOGICAL pgoutput (SNAPSHOT 'use', SNAPSHOT 'export')",
    "CREATE_REPLICATION_SLOT s LOGICAL pgoutput (TWO_PHASE true, TWO_PHASE false)",
    "CREATE_REPLICATION_SLOT s LOGICAL pgoutput (FAILOVER, FAILOVER false)",
  ] {
    let error = parse(sql).expect_err("duplicate options must be rejected");
    let Error::Syntax(message) = &error else {
      panic!("unexpected error: {error}");
    };
    assert!(message.contains("duplicate"), "unexpected error: {error}");
  }
}

#[test]
fn rejects_physical_replication() {
  let err = parse("CREATE_REPLICATION_SLOT s PHYSICAL").expect_err("physical slot rejected");
  assert!(matches!(
    err,
    Error::Unsupported("physical replication slot")
  ));
  let err = parse("START_REPLICATION 0/10").expect_err("physical stream rejected");
  assert!(matches!(
    err,
    Error::Unsupported("physical replication stream")
  ));
}

#[test]
fn parses_base_backup_without_options() {
  let command = parse("BASE_BACKUP").expect("bare BASE_BACKUP");
  assert_eq!(command, ReplCommand::BaseBackup(BaseBackupReq::default()));
  let ReplCommand::BaseBackup(req) = command else {
    panic!("expected BASE_BACKUP");
  };
  assert!(req.manifest, "the manifest is returned by default");
  assert!(!req.incremental);
  assert!(!req.progress);
  assert_eq!(req.label, None);
  assert_eq!(req.parent_root_epoch, None);
  assert_eq!(req.checkpoint, None);
  assert_eq!(req.target, None);
}

#[test]
fn parses_base_backup_with_options() {
  let command =
    parse("BASE_BACKUP (LABEL 'nightly', INCREMENTAL, PARENT_ROOT_EPOCH 1, MANIFEST 'yes')")
      .expect("BASE_BACKUP with options");
  let ReplCommand::BaseBackup(req) = command else {
    panic!("expected BASE_BACKUP");
  };
  assert_eq!(req.label.as_deref(), Some("nightly"));
  assert!(req.incremental);
  assert_eq!(req.parent_root_epoch, Some(1));
  assert!(req.manifest);

  let command =
    parse("BASE_BACKUP (MANIFEST 'no', PROGRESS true, CHECKPOINT 'fast', TARGET '/tmp/rec')")
      .expect("BASE_BACKUP with manifest off");
  let ReplCommand::BaseBackup(req) = command else {
    panic!("expected BASE_BACKUP");
  };
  assert!(!req.manifest);
  assert!(req.progress);
  assert_eq!(req.checkpoint.as_deref(), Some("fast"));
  assert_eq!(req.target.as_deref(), Some("/tmp/rec"));
}

#[test]
fn rejects_invalid_base_backup_options() {
  for sql in [
    "BASE_BACKUP (UNKNOWN 'x')",
    "BASE_BACKUP (CHECKPOINT 'slow')",
    "BASE_BACKUP (PARENT_ROOT_EPOCH 'one')",
    "BASE_BACKUP (LABEL)",
    "BASE_BACKUP (LABEL 'a', LABEL 'b')",
    "BASE_BACKUP (INCREMENTAL, INCREMENTAL false)",
  ] {
    let error = parse(sql).expect_err("invalid BASE_BACKUP option must be rejected");
    assert!(
      matches!(error, Error::Syntax(_)),
      "expected Syntax for `{sql}`, got {error:?}"
    );
  }
}

#[test]
fn rejects_unknown_and_malformed_command() {
  let err = parse("IDENTIFY_SYSTEM extra").expect_err("trailing token rejected");
  assert!(
    matches!(err, Error::Syntax(_)),
    "expected Syntax, got {err:?}"
  );
  let err = parse("START_REPLICATION SLOT s LOGICAL 0/0 (unknown 'x')")
    .expect_err("unknown option rejected");
  assert!(
    matches!(err, Error::Syntax(_)),
    "expected Syntax, got {err:?}"
  );
  let err = parse("CREATE_REPLICATION_SLOT").expect_err("missing slot name rejected");
  assert!(
    matches!(err, Error::Syntax(_)),
    "expected Syntax, got {err:?}"
  );
  let err = parse("START_REPLICATION SLOT s LOGICAL 0/0 (proto_version '9')")
    .expect_err("unsupported proto_version rejected");
  assert!(matches!(
    err,
    Error::Unsupported("pgoutput protocol version")
  ));
}

#[test]
fn parses_drop_and_read_slot() {
  assert_eq!(
    parse("DROP_REPLICATION_SLOT s WAIT").expect("drop"),
    ReplCommand::DropSlot {
      name: "s".into(),
      wait: true
    }
  );
  assert_eq!(
    parse("READ_REPLICATION_SLOT s").expect("read"),
    ReplCommand::ReadSlot { name: "s".into() }
  );
}
