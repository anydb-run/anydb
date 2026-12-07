use anydb_mariadb_proto::{
  BinaryDate, BinaryDateTime, BinaryRow, BinaryTime, BinaryValue, COLUMN_FLAG_NOT_NULL,
  COLUMN_FLAG_PRIMARY_KEY, COLUMN_FLAG_UNSIGNED, ColumnDefinition41, Error, MYSQL_TYPE_BLOB,
  MYSQL_TYPE_DATE, MYSQL_TYPE_DATETIME, MYSQL_TYPE_DOUBLE, MYSQL_TYPE_FLOAT, MYSQL_TYPE_INT24,
  MYSQL_TYPE_LONG, MYSQL_TYPE_LONGLONG, MYSQL_TYPE_TIME, MYSQL_TYPE_VAR_STRING, TextRow,
  encode_binary_row, encode_text_row, text_column,
};

fn column(name: &'static [u8], column_type: u8, flag: u16) -> ColumnDefinition41<'static> {
  ColumnDefinition41 {
    catalog: b"def",
    schema: b"app",
    table: b"item",
    org_table: b"item",
    name,
    org_name: name,
    character_set: 0x2d,
    column_length: 1024,
    column_type,
    flag,
    decimal: 0,
  }
}

#[test]
fn column_definition_round_trips_with_flag() {
  let column = column(
    b"amount",
    MYSQL_TYPE_LONGLONG,
    COLUMN_FLAG_UNSIGNED | COLUMN_FLAG_NOT_NULL | COLUMN_FLAG_PRIMARY_KEY,
  );
  let mut wire = Vec::new();
  column.encode(&mut wire).expect("column encodes");
  let decoded = ColumnDefinition41::decode(&wire).expect("column decodes");
  assert_eq!(decoded, column);
  assert!(decoded.is_unsigned());
  assert!(decoded.is_primary_key());
  assert!(!decoded.is_nullable());

  let text = text_column(b"note", b"app", b"item");
  assert!(text.is_nullable());
  assert_eq!(text.name, b"note");
}

#[test]
fn text_row_round_trips_null_and_empty_value() {
  let value_li: [Option<&[u8]>; 4] = [Some(b"alpha"), None, Some(b""), Some(&[0xff, 0x00])];
  let mut wire = Vec::new();
  encode_text_row(&value_li, &mut wire);

  let row = TextRow::decode(&wire, value_li.len()).expect("text row decodes");
  assert_eq!(row.len(), 4);
  assert!(!row.is_empty());
  let decoded_li: Vec<_> = row
    .value_iter()
    .map(|value| value.expect("value decodes"))
    .collect();
  assert_eq!(decoded_li.as_slice(), value_li.as_slice());
  assert_eq!(row.get(0).expect("index in range"), Some(&b"alpha"[..]));
  assert_eq!(row.get(1).expect("index in range"), None);
  assert!(matches!(
    row.get(4),
    Err(Error::BadValue("text row column index"))
  ));
}

#[test]
fn text_row_rejects_a_value_count_mismatch() {
  let mut wire = Vec::new();
  encode_text_row(&[Some(b"a"), Some(b"b")], &mut wire);
  assert!(matches!(TextRow::decode(&wire, 1), Err(Error::Trailing(2))));
  assert!(TextRow::decode(&wire, 2).is_ok());
}

#[test]
fn binary_row_round_trips_every_value_family() {
  let column_li = [
    column(b"i", MYSQL_TYPE_LONG, 0),
    column(b"u", MYSQL_TYPE_LONGLONG, COLUMN_FLAG_UNSIGNED),
    column(b"f", MYSQL_TYPE_FLOAT, 0),
    column(b"d", MYSQL_TYPE_DOUBLE, 0),
    column(b"s", MYSQL_TYPE_VAR_STRING, 0),
    column(b"date", MYSQL_TYPE_DATE, 0),
    column(b"dt", MYSQL_TYPE_DATETIME, 0),
    column(b"t", MYSQL_TYPE_TIME, 0),
    column(b"b", MYSQL_TYPE_BLOB, 0),
    column(b"n", MYSQL_TYPE_VAR_STRING, 0),
  ];
  let value_li = [
    BinaryValue::Int(-12345),
    BinaryValue::Uint(u64::MAX),
    BinaryValue::Float(1.5),
    BinaryValue::Double(-2.25),
    BinaryValue::Raw(b"hello"),
    BinaryValue::Date(BinaryDate {
      year: 2026,
      month: 12,
      day: 7,
    }),
    BinaryValue::DateTime(BinaryDateTime {
      year: 2026,
      month: 12,
      day: 7,
      hour: 8,
      minute: 9,
      second: 10,
      micro: 11,
    }),
    BinaryValue::Time(BinaryTime {
      negative: false,
      day: 1,
      hour: 2,
      minute: 3,
      second: 4,
      micro: 5,
    }),
    BinaryValue::Raw(&[0x00, 0x01, 0xfe]),
    BinaryValue::Null,
  ];
  let mut wire = Vec::new();
  encode_binary_row(&column_li, &value_li, &mut wire).expect("binary row encodes");
  let row = BinaryRow::decode(&wire, &column_li).expect("binary row decodes");
  assert_eq!(row.len(), column_li.len());
  assert!(!row.is_null(0));
  assert!(row.is_null(9));
  let decoded_li: Vec<_> = row
    .value_iter()
    .map(|value| value.expect("value decodes"))
    .collect();
  assert_eq!(decoded_li.as_slice(), value_li.as_slice());
}

#[test]
fn binary_row_carries_mediumint_in_four_bytes() {
  let column_li = [
    column(b"s", MYSQL_TYPE_INT24, 0),
    column(b"u", MYSQL_TYPE_INT24, COLUMN_FLAG_UNSIGNED),
  ];
  let value_li = [BinaryValue::Int(-8_388_608), BinaryValue::Uint(16_777_215)];
  let mut wire = Vec::new();
  encode_binary_row(&column_li, &value_li, &mut wire).expect("binary row encodes");
  // One header byte, one bitmap byte and two four-byte integers.
  assert_eq!(wire.len(), 1 + 1 + 4 + 4);
  let row = BinaryRow::decode(&wire, &column_li).expect("binary row decodes");
  let decoded_li: Vec<_> = row
    .value_iter()
    .map(|value| value.expect("value decodes"))
    .collect();
  assert_eq!(decoded_li.as_slice(), value_li.as_slice());
}

#[test]
fn binary_row_null_bitmap_uses_the_two_reserved_bit() {
  let column_li = [
    column(b"a", MYSQL_TYPE_VAR_STRING, 0),
    column(b"b", MYSQL_TYPE_LONG, 0),
  ];
  let value_li = [BinaryValue::Null, BinaryValue::Int(7)];
  let mut wire = Vec::new();
  encode_binary_row(&column_li, &value_li, &mut wire).expect("binary row encodes");
  assert_eq!(wire[1], 0b0000_0100);
  let row = BinaryRow::decode(&wire, &column_li).expect("binary row decodes");
  assert!(row.is_null(0));
  assert!(!row.is_null(1));
  let decoded_li: Vec<_> = row
    .value_iter()
    .map(|value| value.expect("value decodes"))
    .collect();
  assert_eq!(decoded_li.as_slice(), value_li.as_slice());
}

#[test]
fn binary_row_rejects_truncation_and_type_mismatch() {
  let column_li = [column(b"i", MYSQL_TYPE_LONG, 0)];
  let value_li = [BinaryValue::Int(99)];
  let mut wire = Vec::new();
  encode_binary_row(&column_li, &value_li, &mut wire).expect("binary row encodes");
  let short = &wire[..wire.len() - 1];
  assert!(matches!(
    BinaryRow::decode(short, &column_li),
    Err(Error::Eof { .. })
  ));

  let mismatch = [BinaryValue::Raw(b"text")];
  assert!(matches!(
    encode_binary_row(&column_li, &mismatch, &mut wire),
    Err(Error::BadValue("value is not an integer"))
  ));
}
