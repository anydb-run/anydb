//! Incremental COPY parser boundary and bytea regressions.

use std::error;

use anydb_base::OwnedDatum;
use anydb_exec::CopyParser;
use anydb_plan::ir::{CopyConfig, CopyFormat};
use anydb_spi_type::SqlType;

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn copy_parser_waits_for_unescaped_line_end() -> TestResult {
  for (format, raw) in [
    (CopyFormat::Text, b"a\\\nb\n".as_slice()),
    (CopyFormat::Csv, b"\"a\nb\"\r\n"),
  ] {
    let config = CopyConfig::new(format);
    let mut parser = CopyParser::new(&config, &[SqlType::Text])?;
    let mut pos = 0;
    for end in 0..raw.len() {
      assert!(parser.next_row(&raw[..end], &mut pos)?.is_none());
      assert_eq!(pos, 0);
    }
    assert_eq!(
      parser.next_row(raw, &mut pos)?,
      Some(vec![OwnedDatum::Text("a\nb".into())])
    );
    assert_eq!(pos, raw.len());
  }

  // Hardened CSV parser rejects a stray `\r` before an opening quote.
  let csv_cfg = CopyConfig::new(CopyFormat::Csv);
  let mut csv_parser = CopyParser::new(&csv_cfg, &[SqlType::Text])?;
  let mut pos = 0;
  assert!(csv_parser.next_row(b"\r\"a\nb\"\r\n", &mut pos).is_err());
  Ok(())
}

#[test]
fn copy_bytea_preserves_already_unescaped_bytes() -> TestResult {
  let config = CopyConfig::new(CopyFormat::Text);
  let mut parser = CopyParser::new(&config, &[SqlType::Bytea])?;
  let raw = b"\\\\xff01\n\\377\n\\\\123\n";
  let mut pos = 0;
  for bytes in [b"\xff\x01".as_slice(), b"\xff", br"\123"] {
    let row = parser.next_row(raw, &mut pos)?.ok_or("missing bytea")?;
    assert_eq!(row[0], OwnedDatum::Bytea(bytes.to_vec().into()));
  }
  assert_eq!(pos, raw.len());
  Ok(())
}

#[test]
fn copy_end_marker_persists_across_chunks() -> TestResult {
  let config = CopyConfig::new(CopyFormat::Text);
  let mut parser = CopyParser::new(&config, &[SqlType::Text])?;
  let mut pos = 0;
  assert!(parser.next_row(b"\\.\r", &mut pos)?.is_none());
  assert!(!parser.ended());
  assert!(parser.next_row(b"\\.\r\nnext\n", &mut pos)?.is_none());
  assert!(parser.ended());
  assert!(parser.next_row_final(b"tail", &mut 0)?.is_none());
  Ok(())
}
