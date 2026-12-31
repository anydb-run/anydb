//! r4d2a: set-returning table functions follow the argument's real shape.
//!
//! `generate_series` keeps `NULL` empty, stops at integer boundaries and runs
//! in the float domain for float or decimal arguments; `generate_subscripts`
//! never folds a `NULL` dimension into a bound; `unnest` spreads arrays and
//! keeps scalars whole; JSON `\uDxxx\uDxxx` pairs restore their astral
//! character.

use anydb_base::{OwnedDatum, SqlArray, SqlDecimal};
use anydb_exec::{Error, datum_element_li, generate_series, generate_subscripts, json_each_col_li};
use anydb_spi_type::SqlType;

fn int_series(arg_li: &[OwnedDatum]) -> Vec<i64> {
  generate_series(arg_li)
    .expect("series")
    .into_iter()
    .map(|value| match value {
      OwnedDatum::Int8(value) => value,
      other => panic!("expected int8 element, got {other:?}"),
    })
    .collect()
}

fn text_array(value_li: &[&str]) -> OwnedDatum {
  let elem_li: Vec<OwnedDatum> = value_li
    .iter()
    .map(|value| OwnedDatum::Text((*value).into()))
    .collect();
  OwnedDatum::Array(SqlArray::from_owned_slice(SqlType::Text, &elem_li).expect("array"))
}

fn unnest_li(value: &OwnedDatum) -> Vec<OwnedDatum> {
  match datum_element_li(value) {
    Ok(item_li) => item_li,
    Err(err) => panic!("unnest failed: {err:?}"),
  }
}

#[test]
fn generate_series_null_argument_yields_empty() {
  assert!(int_series(&[OwnedDatum::Null, OwnedDatum::Int8(5)]).is_empty());
  assert!(int_series(&[OwnedDatum::Int8(1), OwnedDatum::Null]).is_empty());
  assert!(int_series(&[OwnedDatum::Int8(1), OwnedDatum::Int8(5), OwnedDatum::Null]).is_empty());
}

#[test]
fn generate_series_stops_at_integer_boundary() {
  let top = i64::MAX;
  assert_eq!(
    int_series(&[OwnedDatum::Int8(top - 2), OwnedDatum::Int8(top)]),
    vec![top - 2, top - 1, top]
  );
  let bottom = i64::MIN;
  assert_eq!(
    int_series(&[
      OwnedDatum::Int8(bottom + 2),
      OwnedDatum::Int8(bottom),
      OwnedDatum::Int8(-1)
    ]),
    vec![bottom + 2, bottom + 1, bottom]
  );
}

#[test]
fn generate_series_descending_step_and_float_domain() {
  assert_eq!(
    int_series(&[
      OwnedDatum::Int8(5),
      OwnedDatum::Int8(1),
      OwnedDatum::Int8(-2)
    ]),
    vec![5, 3, 1]
  );
  let float_li = generate_series(&[
    OwnedDatum::Float8(1.5),
    OwnedDatum::Float8(4.5),
    OwnedDatum::Float8(1.5),
  ])
  .expect("float series");
  let value_li: Vec<f64> = float_li
    .into_iter()
    .map(|value| match value {
      OwnedDatum::Float8(value) => value,
      other => panic!("expected float8 element, got {other:?}"),
    })
    .collect();
  assert_eq!(value_li, vec![1.5, 3.0, 4.5]);
  // A decimal argument routes the whole series into the float domain.
  let decimal_li = generate_series(&[
    OwnedDatum::Numeric(SqlDecimal::small(1, 1)),
    OwnedDatum::Int8(1),
  ])
  .expect("decimal series");
  assert!(
    decimal_li
      .into_iter()
      .all(|value| matches!(value, OwnedDatum::Float8(_)))
  );
}

#[test]
fn generate_series_zero_step_fails() {
  let error = generate_series(&[
    OwnedDatum::Int8(1),
    OwnedDatum::Int8(5),
    OwnedDatum::Int8(0),
  ])
  .expect_err("zero step");
  assert!(matches!(error, Error::Invalid(_)));
}

#[test]
fn generate_subscripts_null_and_wide_dimension_yield_empty() {
  let array = text_array(&["a", "b", "c"]);
  let empty: Vec<OwnedDatum> = Vec::new();
  assert_eq!(
    generate_subscripts(&[OwnedDatum::Null, OwnedDatum::Int4(1)]).expect("subscripts"),
    empty
  );
  assert_eq!(
    generate_subscripts(&[array.clone(), OwnedDatum::Null]).expect("subscripts"),
    empty
  );
  // An unsigned dimension beyond `i64` stays empty instead of truncating.
  assert_eq!(
    generate_subscripts(&[array.clone(), OwnedDatum::Uint8(u64::MAX)]).expect("subscripts"),
    empty
  );
  let indexed = generate_subscripts(&[array, OwnedDatum::Int4(1)]).expect("subscripts");
  assert_eq!(
    indexed,
    vec![
      OwnedDatum::Int4(1),
      OwnedDatum::Int4(2),
      OwnedDatum::Int4(3)
    ]
  );
}

#[test]
fn unnest_spreads_arrays_and_keeps_scalars_whole() {
  assert_eq!(
    unnest_li(&text_array(&["a", "b"])),
    vec![OwnedDatum::Text("a".into()), OwnedDatum::Text("b".into())]
  );
  // A scalar spreads itself once, even when its text wears array braces.
  assert_eq!(
    unnest_li(&OwnedDatum::Text("{a,b}".into())),
    vec![OwnedDatum::Text("{a,b}".into())]
  );
  assert!(unnest_li(&OwnedDatum::Null).is_empty());
  assert_eq!(unnest_li(&OwnedDatum::Int8(7)), vec![OwnedDatum::Int8(7)]);
}

#[test]
fn json_each_combines_utf16_surrogate_pair() {
  // A key goes through the string unescaper, where a `\uDxxx\uDxxx` pair
  // must restore one astral character instead of two replacement marks.
  let raw = "{\"\\ud834\\udd1e\":1,\"k\":2}";
  let col_li = json_each_col_li(Some(OwnedDatum::Text(raw.into()))).expect("json_each");
  assert_eq!(col_li.len(), 2);
  let OwnedDatum::Text(key) = &col_li[0][0] else {
    panic!("expected a text key");
  };
  assert_eq!(key.as_str(), "\u{1d11e}");
  assert_eq!(col_li[0][1], OwnedDatum::Text("k".into()));
}
