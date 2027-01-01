//! Wire-boundary helpers moved from the former separate bridge crate.

use core::mem::size_of;
use std::borrow::Cow;

use anydb_pg_proto::{
  FLAT_NULL_START, FieldDescription, FlatRowBatch, FormatCode, PgResult, ProtoError, is_repl_cmd,
};
use anydb_spi_type::SqlType;

#[test]
fn replication_scanner_matches_pg19_repl_scanner() {
  const CMD_LI: [&str; 7] = [
    "ALTER_REPLICATION_SLOT slot",
    "IDENTIFY_SYSTEM",
    "TIMELINE_HISTORY 1",
    "CREATE_REPLICATION_SLOT slot LOGICAL pgoutput",
    "DROP_REPLICATION_SLOT slot",
    "START_REPLICATION SLOT slot LOGICAL 0/0",
    "READ_REPLICATION_SLOT slot",
  ];
  for cmd in CMD_LI {
    assert!(is_repl_cmd(cmd), "expected replication command: {cmd}");
  }
  assert!(is_repl_cmd("  identify_system"));
  assert!(is_repl_cmd("\u{000b}IDENTIFY_SYSTEM"));
  assert!(!is_repl_cmd("SELECT 1"));
  assert!(!is_repl_cmd("IDENTIFY_SYSTEM_X"));
  assert!(!is_repl_cmd("START_REPLICATIONX"));
  // `$` and every byte at or above `0x80` belong to `ident_cont`, so these are
  // SQL identifiers rather than replication commands.
  assert!(!is_repl_cmd("IDENTIFY_SYSTEM$1"));
  assert!(!is_repl_cmd("IDENTIFY_SYSTEMé"));
  // PostgreSQL trims only ASCII `[ \t\n\r\x0b\x0c]`, not Unicode spaces.
  assert!(!is_repl_cmd("\u{00a0}IDENTIFY_SYSTEM"));
  assert!(!is_repl_cmd("BASE_BACKUP"));
}

const _: () = assert!(size_of::<PgResult<()>>() <= size_of::<usize>());

#[test]
fn flat_row_batch_checked_accessors_fail_closed_on_corrupt_spans() {
  let valid = FlatRowBatch {
    col_li: vec![
      FieldDescription::new("a", SqlType::Text, FormatCode::Text),
      FieldDescription::new("b", SqlType::Text, FormatCode::Text),
    ],
    flat_buf: b"hello",
    flat_span_li: &[(0, 5), (FLAT_NULL_START, 0)],
    row_cnt: 1,
    col_cnt: 2,
    cmd_tag: Cow::Borrowed("SELECT 1"),
    suspended: false,
  };
  assert!(valid.validate_spans().is_ok());
  assert_eq!(
    valid.try_row_spans(0).unwrap(),
    &[(0, 5), (FLAT_NULL_START, 0)]
  );
  let row_batch = valid.try_to_row_batch().unwrap();
  assert_eq!(row_batch.row_li.len(), 1);
  assert_eq!(row_batch.row_li[0][0], Some(b"hello".as_slice()));
  assert_eq!(row_batch.row_li[0][1], None);

  // Undescribed batches carry an empty `col_li` while keeping `col_cnt > 0`.
  let undescribed = FlatRowBatch {
    col_li: Vec::new(),
    ..valid.clone()
  };
  assert!(undescribed.try_to_row_batch().is_ok());

  // Zero-column batches must not panic in `try_to_row_batch`.
  let zero_col = FlatRowBatch {
    col_li: Vec::new(),
    flat_buf: b"",
    flat_span_li: &[],
    row_cnt: 2,
    col_cnt: 0,
    cmd_tag: Cow::Borrowed("SELECT 2"),
    suspended: false,
  };
  assert_eq!(zero_col.try_to_row_batch().unwrap().row_li.len(), 2);

  // Out-of-bounds cell span fails closed instead of degrading to SQL NULL.
  let oob_cell = FlatRowBatch {
    flat_span_li: &[(0, 6), (FLAT_NULL_START, 0)],
    ..valid.clone()
  };
  assert!(matches!(
    oob_cell.try_row_spans(0),
    Err(ProtoError::BadValue("flat row span"))
  ));
  assert!(matches!(
    oob_cell.try_to_row_batch(),
    Err(ProtoError::BadValue("flat row span"))
  ));

  // Arithmetic overflow on `(pos, len)` fails closed.
  let overflow_cell = FlatRowBatch {
    flat_span_li: &[(u32::MAX - 1, 10), (FLAT_NULL_START, 0)],
    ..valid.clone()
  };
  if usize::BITS == 32 {
    assert!(matches!(
      overflow_cell.try_to_row_batch(),
      Err(ProtoError::TooLarge)
    ));
  } else {
    assert!(matches!(
      overflow_cell.try_to_row_batch(),
      Err(ProtoError::BadValue("flat row span"))
    ));
  }

  // Row/span count mismatch and column count mismatch fail closed.
  let short_spans = FlatRowBatch {
    row_cnt: 2,
    ..valid.clone()
  };
  assert!(matches!(
    short_spans.try_row_spans(0),
    Err(ProtoError::BadValue("flat row span count"))
  ));
  assert!(matches!(
    short_spans.try_to_row_batch(),
    Err(ProtoError::BadValue("flat row span count"))
  ));
  assert!(matches!(
    valid.try_row_spans(1),
    Err(ProtoError::BadValue("flat row index"))
  ));

  let col_mismatch = FlatRowBatch {
    col_li: vec![FieldDescription::new("a", SqlType::Text, FormatCode::Text)],
    ..valid
  };
  assert!(matches!(
    col_mismatch.try_to_row_batch(),
    Err(ProtoError::BadValue("flat row column count"))
  ));
}
