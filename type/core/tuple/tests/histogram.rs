use anydb_base::{Datum, SqlDecimal};
use anydb_tuple::histogram_value;

#[test]
fn histogram_projects_numeric_and_infinite_dates() {
  let decimal: SqlDecimal = "-123.0625".parse().unwrap();
  assert_eq!(histogram_value(Datum::Numeric(&decimal)), Some(-123.0625));
  assert_eq!(
    histogram_value(Datum::Date(i32::MIN)),
    Some(i64::MIN as f64)
  );
  assert_eq!(
    histogram_value(Datum::Date(i32::MAX)),
    Some(i64::MAX as f64)
  );
  assert_eq!(histogram_value(Datum::Date(-1)), Some(-1.0));
  assert_eq!(histogram_value(Datum::Null), None);
  assert_eq!(histogram_value(Datum::Text("42")), None);
}
