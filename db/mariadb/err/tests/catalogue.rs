//! MariaDB 13 catalogue coverage and deterministic ordering.

use anydb_mariadb_err::{MARIADB_ERR_CNT, err_iter, lookup_errno, lookup_symbol};

#[test]
fn upstream_numbers_and_sqlstates_are_preserved() {
  let case_li = [
    (1000_u32, "ER_HASHCHK", "HY000", ""),
    (1061, "ER_DUP_KEYNAME", "42000", "S1009"),
    (1062, "ER_DUP_ENTRY", "23000", "S1009"),
    (1064, "ER_PARSE_ERROR", "42000", "s1009"),
    (1146, "ER_NO_SUCH_TABLE", "42S02", ""),
    (1213, "ER_LOCK_DEADLOCK", "40001", ""),
    (1365, "ER_DIVISION_BY_ZERO", "22012", ""),
    (1900, "ER_UNUSED_18", "HY000", ""),
  ];
  for (errno, symbol, sqlstate, jdbc_sqlstate) in case_li {
    let Some(entry) = lookup_errno(errno) else {
      panic!("missing errno {errno}");
    };
    assert_eq!(entry.symbol, symbol, "errno {errno}");
    assert_eq!(entry.sqlstate, sqlstate, "errno {errno}");
    assert_eq!(entry.jdbc_sqlstate, jdbc_sqlstate, "errno {errno}");
  }
}

#[test]
fn start_error_number_gap_is_respected() {
  let Some(last_mysql) = lookup_symbol("ER_LAST_MYSQL_ERROR_MESSAGE") else {
    panic!("missing ER_LAST_MYSQL_ERROR_MESSAGE");
  };
  let Some(first_mariadb) = lookup_symbol("ER_UNUSED_18") else {
    panic!("missing ER_UNUSED_18");
  };
  assert_eq!(last_mysql.errno, 1880);
  assert_eq!(first_mariadb.errno, 1900);
  assert!(lookup_errno(1899).is_none());
}

#[test]
fn every_entry_has_a_well_formed_sqlstate() {
  for entry in err_iter() {
    assert_eq!(entry.sqlstate.len(), 5, "{}", entry.symbol);
    assert!(
      entry
        .sqlstate
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric()),
      "{} has SQLSTATE {}",
      entry.symbol,
      entry.sqlstate
    );
    assert!(
      entry.jdbc_sqlstate.is_empty()
        || (entry.jdbc_sqlstate.len() == 5
          && entry
            .jdbc_sqlstate
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric())),
      "{} has JDBC SQLSTATE {}",
      entry.symbol,
      entry.jdbc_sqlstate
    );
  }
}

#[test]
fn catalogue_is_sorted_complete_and_unique() {
  assert_eq!(MARIADB_ERR_CNT, 1407);
  assert_eq!(err_iter().count(), MARIADB_ERR_CNT);
  assert!(err_iter().map(|entry| entry.errno).is_sorted());
  let mut symbol_li = err_iter().map(|entry| entry.symbol).collect::<Vec<_>>();
  symbol_li.sort_unstable();
  let before = symbol_li.len();
  symbol_li.dedup();
  assert_eq!(before, symbol_li.len());
  for entry in err_iter() {
    let Some(by_symbol) = lookup_symbol(entry.symbol) else {
      panic!("missing symbol {}", entry.symbol);
    };
    assert_eq!(by_symbol.errno, entry.errno, "{}", entry.symbol);
  }
}

#[test]
fn unknown_codes_return_none() {
  assert!(lookup_errno(0).is_none());
  assert!(lookup_errno(999).is_none());
  assert!(lookup_errno(6000).is_none());
  assert!(lookup_symbol("ER_NOT_A_REAL_ERROR").is_none());
}
