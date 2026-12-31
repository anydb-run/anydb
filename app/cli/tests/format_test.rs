//! Table, CSV and JSON formatting tests.

use anydb_base::OidMap;
use anydb_cli::{
  cfg::OutputFormat,
  error::Error,
  format::{Column, ResultSet, write_result},
};
use anydb_pg_proto::FormatCode;
use anydb_spi_type::SqlType;

fn column(name: &str, sql_type: SqlType) -> Column {
  Column {
    name: String::from(name),
    type_oid: OidMap::oid(sql_type).get(),
    format: FormatCode::Text,
  }
}

fn render(set: &ResultSet, format: OutputFormat) -> String {
  let mut out = Vec::new();
  write_result(&mut out, set, format).expect("format result");
  String::from_utf8(out).expect("utf8")
}

#[test]
fn json_preserves_native_numbers_and_null() {
  let set = ResultSet {
    column_li: vec![
      column("id", SqlType::Int8),
      column("score", SqlType::Float8),
      column("name", SqlType::Text),
      column("flag", SqlType::Bool),
    ],
    row_li: vec![vec![
      Some(b"42".to_vec()),
      Some(b"0.5".to_vec()),
      Some(b"a\"b".to_vec()),
      Some(b"t".to_vec()),
    ]],
    tag: Some(String::from("SELECT 1")),
    empty_query: false,
    notice_li: Vec::new(),
  };
  let text = render(&set, OutputFormat::Json);
  assert!(text.contains("\"id\":42"), "unexpected JSON: {text}");
  assert!(text.contains("\"score\":0.5"), "unexpected JSON: {text}");
  assert!(
    text.contains("\"name\":\"a\\\"b\""),
    "unexpected JSON: {text}"
  );
  assert!(text.contains("\"flag\":true"), "unexpected JSON: {text}");
}

#[test]
fn json_quotes_invalid_numeric_text() {
  let set = ResultSet {
    column_li: vec![column("id", SqlType::Int4)],
    row_li: vec![vec![Some(b"1e".to_vec())]],
    tag: None,
    empty_query: false,
    notice_li: Vec::new(),
  };
  let text = render(&set, OutputFormat::Json);
  assert!(text.contains("\"id\":\"1e\""), "unexpected JSON: {text}");
}

#[test]
fn json_binary_cells_are_hex_strings() {
  let set = ResultSet {
    column_li: vec![Column {
      name: String::from("raw"),
      type_oid: OidMap::oid(SqlType::Bytea).get(),
      format: FormatCode::Binary,
    }],
    row_li: vec![vec![Some(vec![0xab, 0x01])]],
    tag: None,
    empty_query: false,
    notice_li: Vec::new(),
  };
  let text = render(&set, OutputFormat::Json);
  assert!(text.contains("\"raw\":\"ab01\""), "unexpected JSON: {text}");
}

#[test]
fn csv_quotes_commas_and_quotes() {
  let set = ResultSet {
    column_li: vec![column("a", SqlType::Text), column("b", SqlType::Text)],
    row_li: vec![vec![Some(b"x,y".to_vec()), Some(b"say \"hi\"".to_vec())]],
    tag: None,
    empty_query: false,
    notice_li: Vec::new(),
  };
  let text = render(&set, OutputFormat::Csv);
  assert_eq!(text, "a,b\n\"x,y\",\"say \"\"hi\"\"\"\n");
}

#[test]
fn empty_result_without_a_tag_is_rejected() {
  let set = ResultSet {
    column_li: Vec::new(),
    row_li: Vec::new(),
    tag: None,
    empty_query: false,
    notice_li: Vec::new(),
  };
  let mut out = Vec::new();
  let err = write_result(&mut out, &set, OutputFormat::Json)
    .expect_err("result without completion tag must fail");
  assert!(
    matches!(err, Error::Wire(ref msg) if msg == "result set has no completion tag"),
    "unexpected write_result error: {err:?}"
  );
}

#[test]
fn empty_result_is_a_tag_object_in_json() {
  let set = ResultSet {
    column_li: Vec::new(),
    row_li: Vec::new(),
    tag: Some(String::from("CREATE ORG")),
    empty_query: false,
    notice_li: Vec::new(),
  };
  let text = render(&set, OutputFormat::Json);
  assert_eq!(text, "{\"tag\":\"CREATE ORG\"}\n");
}

#[test]
fn completion_tag_is_rendered_in_every_format() {
  let set = ResultSet {
    tag: Some(String::from("CREATE ORG")),
    ..ResultSet::default()
  };
  for (format, expected) in [
    (OutputFormat::Table, "CREATE ORG\n"),
    (OutputFormat::Csv, "tag\nCREATE ORG\n"),
    (OutputFormat::Json, "{\"tag\":\"CREATE ORG\"}\n"),
  ] {
    assert_eq!(render(&set, format), expected);
  }
}

#[test]
fn empty_query_renders_nothing_in_every_format() {
  let set = ResultSet {
    empty_query: true,
    ..ResultSet::default()
  };
  for format in [OutputFormat::Table, OutputFormat::Csv, OutputFormat::Json] {
    assert_eq!(render(&set, format), "");
  }
}

#[test]
fn incomplete_result_is_rejected_in_every_format() {
  let set = ResultSet::default();
  for format in [OutputFormat::Table, OutputFormat::Csv, OutputFormat::Json] {
    let mut out = Vec::new();
    let err = write_result(&mut out, &set, format)
      .expect_err("incomplete result without tag must fail in every format");
    assert!(
      matches!(err, Error::Wire(ref msg) if msg == "result set has no completion tag"),
      "unexpected {format:?} error: {err:?}"
    );
  }
}
