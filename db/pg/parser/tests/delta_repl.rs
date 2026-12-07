//! Issue 15 delta: replication command parsing.

use anydb_parser::{ReplicationCmd, ReplicationKind, parse_replication_cmd};

mod common;

/// Parses `sql` as a replication command, failing the test when rejected.
macro_rules! repl {
  ($sql:expr) => {
    match parse_replication_cmd($sql) {
      Ok(cmd) => cmd,
      Err(error) => {
        unreachable!("{}: {error}", $sql);
      }
    }
  };
}

#[test]
fn replication_protocol() {
  let cmd = repl!("IDENTIFY_SYSTEM");
  assert!(matches!(cmd, ReplicationCmd::IdentifySystem { .. }));

  let cmd = repl!("TIMELINE_HISTORY 42");
  let ReplicationCmd::TimelineHistory { tli, .. } = cmd else {
    unreachable!("expected TIMELINE_HISTORY");
  };
  assert_eq!(tli, 42);

  let cmd = repl!(
    "CREATE_REPLICATION_SLOT slot1 TEMPORARY LOGICAL pgoutput (SNAPSHOT 'export', TWO_PHASE)"
  );
  let ReplicationCmd::CreateSlot(slot) = cmd else {
    unreachable!("expected CREATE_REPLICATION_SLOT");
  };
  assert!(slot.temporary);
  assert_eq!(slot.kind, ReplicationKind::Logical);
  assert_eq!(slot.plugin, Some("pgoutput"));
  assert_eq!(slot.option_li.len(), 2);
  assert_eq!(slot.option_li[0].name, "SNAPSHOT");
  assert_eq!(slot.option_li[0].value.as_deref(), Some("export"));
  assert_eq!(slot.option_li[1].name, "TWO_PHASE");
  assert!(slot.option_li[1].value.is_none());

  let cmd = repl!("CREATE_REPLICATION_SLOT slot2 PHYSICAL EXPORT_SNAPSHOT");
  let ReplicationCmd::CreateSlot(slot) = cmd else {
    unreachable!("expected CREATE_REPLICATION_SLOT");
  };
  assert!(!slot.temporary);
  assert_eq!(slot.kind, ReplicationKind::Physical);
  assert!(slot.plugin.is_none());
  assert_eq!(slot.option_li.len(), 1);
  assert_eq!(slot.option_li[0].name, "EXPORT_SNAPSHOT");

  let cmd = repl!("CREATE_REPLICATION_SLOT slot2 PHYSICAL RESERVE_WAL");
  let ReplicationCmd::CreateSlot(slot) = cmd else {
    unreachable!("expected CREATE_REPLICATION_SLOT");
  };
  assert_eq!(slot.option_li.len(), 1);
  assert_eq!(slot.option_li[0].name, "RESERVE_WAL");

  for flag in ["NOEXPORT_SNAPSHOT", "USE_SNAPSHOT"] {
    let sql = format!("CREATE_REPLICATION_SLOT slot3 LOGICAL pgoutput {flag}");
    let cmd = repl!(sql.as_str());
    let ReplicationCmd::CreateSlot(slot) = cmd else {
      unreachable!("expected CREATE_REPLICATION_SLOT");
    };
    assert_eq!(slot.option_li.len(), 1);
    assert_eq!(slot.option_li[0].name, flag);
  }

  let cmd = repl!("DROP_REPLICATION_SLOT slot1 WAIT");
  let ReplicationCmd::DropSlot(slot) = cmd else {
    unreachable!("expected DROP_REPLICATION_SLOT");
  };
  assert_eq!(slot.slot_name, "slot1");
  assert!(slot.wait);

  let cmd = repl!(
    "START_REPLICATION SLOT slot1 LOGICAL 0/16B6C50 (proto_version '1', publication_names 'pub')"
  );
  let ReplicationCmd::StartReplication(start) = cmd else {
    unreachable!("expected START_REPLICATION");
  };
  assert_eq!(start.slot_name, Some("slot1"));
  assert_eq!(start.kind, Some(ReplicationKind::Logical));
  assert_eq!(start.lsn, "0/16B6C50");
  assert_eq!(start.option_li.len(), 2);
  assert_eq!(start.option_li[0].value.as_deref(), Some("1"));
  assert_eq!(start.option_li[1].value.as_deref(), Some("pub"));

  let cmd = repl!("START_REPLICATION PHYSICAL 0/0");
  let ReplicationCmd::StartReplication(start) = cmd else {
    unreachable!("expected START_REPLICATION");
  };
  assert!(start.slot_name.is_none());
  assert_eq!(start.kind, Some(ReplicationKind::Physical));
  assert_eq!(start.lsn, "0/0");
  assert!(start.option_li.is_empty());

  let cmd = repl!("START_REPLICATION PHYSICAL 0/16B3748 TIMELINE 1");
  let ReplicationCmd::StartReplication(start) = cmd else {
    unreachable!("expected START_REPLICATION");
  };
  assert_eq!(start.lsn, "0/16B3748");
  assert_eq!(start.timeline, Some(1));
}

#[test]
fn replication_protocol_errors() {
  for sql in [
    "START_REPLICATION PHYSICAL not_an_lsn",
    "START_REPLICATION PHYSICAL 0/zzz",
    "START_REPLICATION PHYSICAL 0/123456789",
    "START_REPLICATION SLOT s LOGICAL 0/0 (proto_version '1' publication_names 'pub')",
    "CREATE_REPLICATION_SLOT s",
    "CREATE_REPLICATION_SLOT s PHYSICAL bogus",
  ] {
    assert!(parse_replication_cmd(sql).is_err(), "{sql}");
  }
}

#[test]
fn replication_commands_accept_semicolons_and_boolean_options() {
  let cmd = repl!("IDENTIFY_SYSTEM;");
  assert!(matches!(cmd, ReplicationCmd::IdentifySystem { .. }));

  let cmd = repl!("DROP_REPLICATION_SLOT slot1;");
  let ReplicationCmd::DropSlot(slot) = cmd else {
    unreachable!("expected DROP_REPLICATION_SLOT");
  };
  assert_eq!(slot.slot_name, "slot1");

  let cmd =
    repl!("CREATE_REPLICATION_SLOT slot1 LOGICAL pgoutput (TWO_PHASE true, RESERVE_WAL off)");
  let ReplicationCmd::CreateSlot(slot) = cmd else {
    unreachable!("expected CREATE_REPLICATION_SLOT");
  };
  assert_eq!(slot.option_li[0].value.as_deref(), Some("true"));
  assert_eq!(slot.option_li[1].value.as_deref(), Some("off"));

  let cmd = repl!("CREATE_REPLICATION_SLOT slot1 LOGICAL pgoutput (SNAPSHOT 'it''s')");
  let ReplicationCmd::CreateSlot(slot) = cmd else {
    unreachable!("expected CREATE_REPLICATION_SLOT");
  };
  assert_eq!(slot.option_li[0].value.as_deref(), Some("it's"));
}
