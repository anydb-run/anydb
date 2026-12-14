use anydb_mariadb_parser::MariaDbParser;
use anydb_sql_ir::{IrStmt, ShowTarget, SqlParserSpi};

fn target(sql: &str) -> ShowTarget {
  let mut stmt_li = MariaDbParser::parse_sql(sql).expect("SHOW statement should parse");
  let Some(IrStmt::Show(show)) = stmt_li.pop() else {
    panic!("expected a SHOW statement");
  };
  show.target
}

#[test]
fn master_status_and_binary_logs_are_typed() {
  assert_eq!(target("SHOW MASTER STATUS"), ShowTarget::MasterStatus);
  assert_eq!(target("SHOW BINARY LOGS"), ShowTarget::BinaryLogs);
}

#[test]
fn binlog_events_parse_optional_filters() {
  assert_eq!(
    target("SHOW BINLOG EVENTS"),
    ShowTarget::BinlogEvents {
      log_name: None,
      from_pos: None,
      limit: None,
      offset: None,
    }
  );
  assert_eq!(
    target("SHOW BINLOG EVENTS IN 'mariadb-bin.000001' FROM 123 LIMIT 5, 10"),
    ShowTarget::BinlogEvents {
      log_name: Some("mariadb-bin.000001".to_owned()),
      from_pos: Some(123),
      limit: Some(10),
      offset: Some(5),
    }
  );
  assert_eq!(
    target("SHOW BINLOG EVENTS FROM 4 LIMIT 2"),
    ShowTarget::BinlogEvents {
      log_name: None,
      from_pos: Some(4),
      limit: Some(2),
      offset: None,
    }
  );
}
