//! `COPY` option parsing and formatting primitives.

use std::error;

use anydb_base::{OwnedDatum, TimeoutBudget};
use anydb_exec::{CopyParser, CopyToExec, ExecContext, PhysExec, ValuesExec};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_plan::ir::{CopyConfig, CopyFormat};
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use hio::MockRuntime;

use crate::support::pull;

type TestResult = Result<(), Box<dyn error::Error>>;

fn text(value: &str) -> OwnedDatum {
  OwnedDatum::Text(value.into())
}

async fn copy_out(exec: &mut PhysExec<ScopedMemKvStore>) -> Result<String, Box<dyn error::Error>> {
  let mut ctx =
    ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
  let mut payload = String::new();
  while let Some(chunk) = pull(exec, &mut ctx).await? {
    for row in chunk.row_iter().collect::<Vec<_>>() {
      if let Some(OwnedDatum::Text(text)) = row.first() {
        payload.push_str(text.as_str());
      }
    }
  }
  Ok(payload)
}

#[test]
fn copy_parser_applies_header_null_quote_escape_and_force_null() -> TestResult {
  let col_ty = [SqlType::Int4, SqlType::Text];
  let mut config = CopyConfig::new(CopyFormat::Csv);
  config.header = true;
  config.null_str = "NULL".into();
  config.quote = b'#';
  config.escape = b'!';
  config.force_null_idx_li = vec![1];
  let data = b"id,val\n1,#NULL#\n2,NULL\n3,#a!#b#\n";
  let mut parser = CopyParser::new(&config, &col_ty)?;
  let mut pos = 0;
  let row1 = parser.next_row_final(data, &mut pos)?.ok_or("first row")?;
  assert_eq!(row1[0], OwnedDatum::Int4(1));
  assert_eq!(row1[1], OwnedDatum::Null);
  let row2 = parser.next_row_final(data, &mut pos)?.ok_or("second row")?;
  assert_eq!(row2[0], OwnedDatum::Int4(2));
  assert_eq!(row2[1], OwnedDatum::Null);
  let row3 = parser.next_row_final(data, &mut pos)?.ok_or("third row")?;
  assert_eq!(row3[0], OwnedDatum::Int4(3));
  assert_eq!(row3[1], text("a#b"));
  assert!(parser.next_row_final(data, &mut pos)?.is_none());
  Ok(())
}

#[test]
fn copy_parser_applies_header_text_null_and_force_not_null() -> TestResult {
  let col_ty = [SqlType::Int4, SqlType::Text];
  let mut text_config = CopyConfig::new(CopyFormat::Text);
  text_config.header = true;
  text_config.null_str = "NULL".into();
  let data = b"id\tval\r\n1\tNULL\r\n2\tN\r\n";
  let mut parser = CopyParser::new(&text_config, &col_ty)?;
  let mut pos = 0;
  let row1 = parser.next_row_final(data, &mut pos)?.ok_or("first row")?;
  assert_eq!(row1[1], OwnedDatum::Null);
  let row2 = parser.next_row_final(data, &mut pos)?.ok_or("second row")?;
  assert_eq!(row2[1], text("N"));

  let mut csv_config = CopyConfig::new(CopyFormat::Csv);
  csv_config.null_str = "NULL".into();
  csv_config.force_not_null_idx_li = vec![1];
  let data = b"1,\"NULL\"\n2,NULL\n";
  let mut parser = CopyParser::new(&csv_config, &col_ty)?;
  let mut pos = 0;
  assert_eq!(
    parser.next_row_final(data, &mut pos)?.ok_or("row")?[1],
    text("NULL")
  );
  assert_eq!(
    parser.next_row_final(data, &mut pos)?.ok_or("row")?[1],
    text("NULL")
  );
  Ok(())
}

#[test]
fn copy_parser_matches_text_null_ignoring_cr() -> TestResult {
  let col_ty = [SqlType::Int4, SqlType::Text, SqlType::Text];
  let mut config = CopyConfig::new(CopyFormat::Text);
  config.null_str = "NULL".into();
  let data = b"1\tNUL\rL\tplain\r\n2\tNULL\tN\r\n";
  let mut parser = CopyParser::new(&config, &col_ty)?;
  let mut pos = 0;
  let row1 = parser.next_row_final(data, &mut pos)?.ok_or("first row")?;
  assert_eq!(row1[1], OwnedDatum::Null);
  let row2 = parser.next_row_final(data, &mut pos)?.ok_or("second row")?;
  assert_eq!(row2[1], OwnedDatum::Null);
  assert_eq!(row2[2], text("N"));
  Ok(())
}

#[test]
fn copy_to_exec_emits_header_and_honors_csv_options() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let input: Box<PhysExec<ScopedMemKvStore>> = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Text, SqlType::Text],
      vec![vec![text("a#b"), OwnedDatum::Null]],
    )));
    let mut config = CopyConfig::new(CopyFormat::Csv);
    config.header = true;
    config.null_str = "NULL".into();
    config.quote = b'#';
    config.escape = b'!';
    let mut exec = PhysExec::CopyTo(Box::new(
      CopyToExec::new(input, CopyFormat::Csv)
        .with_config(config)
        .with_header_name_li(vec![String::from("c1"), String::from("c2")]),
    ));
    assert_eq!(copy_out(&mut exec).await?, "c1,c2\n#a!#b#,NULL\n");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn copy_to_exec_emits_text_header_and_null_token() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let input: Box<PhysExec<ScopedMemKvStore>> = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Text, SqlType::Text],
      vec![vec![text("1"), OwnedDatum::Null]],
    )));
    let mut config = CopyConfig::new(CopyFormat::Text);
    config.header = true;
    config.null_str = "NULL".into();
    let mut exec = PhysExec::CopyTo(Box::new(
      CopyToExec::new(input, CopyFormat::Text)
        .with_config(config)
        .with_header_name_li(vec![String::from("id"), String::from("val")]),
    ));
    assert_eq!(copy_out(&mut exec).await?, "id\tval\n1\tNULL\n");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
