//! Issue 07e: `array_to_json` and target-list `jsonb_array_elements`.

use anydb_base::{Datum, JsonbDoc, OwnedDatum, SqlArray};
use anydb_expr::FuncId;
use anydb_spi_type::SqlType;

use crate::support::call_params as call;

fn jsonb(value: &str) -> OwnedDatum {
  OwnedDatum::Jsonb(JsonbDoc::from_json_str(value).expect("json"))
}

#[test]
fn array_to_json_renders_elements() {
  let item_li = [jsonb(r#"{"a":1}"#), jsonb(r#"{"b":2}"#)];
  let array = SqlArray::from_owned_slice(SqlType::Jsonb, &item_li).expect("array");
  let out = call(FuncId::ArrayToJson, &[Datum::Array(array.as_ref())]).expect("array_to_json");
  assert_eq!(
    out,
    OwnedDatum::Text(String::from(r#"[{"a":1},{"b":2}]"#).into())
  );
}

#[test]
fn jsonb_array_elements_expands_to_an_array() {
  let doc = jsonb(r#"[{"a":1}, 2, "x"]"#);
  let OwnedDatum::Jsonb(raw) = &doc else {
    panic!("expected jsonb, got {doc:?}");
  };
  let out = call(FuncId::JsonbArrayElements, &[Datum::Jsonb(raw.as_ref())]).expect("elements");
  let OwnedDatum::Array(array) = &out else {
    panic!("expected array, got {out:?}");
  };
  let view = array.as_ref();
  assert_eq!(view.len(), 3);
  let text_li: Vec<String> = (0..view.len())
    .map(|index| {
      let OwnedDatum::Jsonb(raw) = view.get_owned(index).expect("element") else {
        panic!("expected jsonb element");
      };
      raw.to_json_string()
    })
    .collect();
  assert_eq!(text_li, vec![r#"{"a":1}"#, "2", r#""x""#]);

  let out = call(
    FuncId::JsonbArrayElementsText,
    &[Datum::Jsonb(raw.as_ref())],
  )
  .expect("elements text");
  let OwnedDatum::Array(array) = &out else {
    panic!("expected array, got {out:?}");
  };
  let view = array.as_ref();
  let text_li: Vec<String> = (0..view.len())
    .map(|index| match view.get_owned(index).expect("element") {
      OwnedDatum::Text(text) => text.to_string(),
      other => panic!("expected text element, got {other:?}"),
    })
    .collect();
  assert_eq!(text_li, vec![r#"{"a":1}"#, "2", "x"]);
}
