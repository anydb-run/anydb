//! JSONB constructors/mutators and array/math/temporal built-ins.

use std::str::FromStr;

use anydb_base::{Datum, JsonbDoc, OwnedDatum, PgArray, PgInterval};
use anydb_expr::{Error, EvalCtx, ExprId, ExprIr, ExprNode, FuncId, eval_row};
use jiff::Timestamp;

fn call(id: FuncId, param_li: &[Datum<'_>]) -> Result<OwnedDatum, Error> {
  let mut node_li = Vec::with_capacity(param_li.len() + 1);
  let mut arg_li = Vec::with_capacity(param_li.len());
  for index in 0..param_li.len() {
    let slot = u32::try_from(index).expect("slot");
    node_li.push(ExprNode::Param(slot));
    arg_li.push(ExprId(slot));
  }
  let root = ExprId(u32::try_from(node_li.len()).expect("root"));
  let len = u32::try_from(arg_li.len()).expect("arg count");
  node_li.push(ExprNode::FuncCall { id, arg_li: 0..len });
  let ir = ExprIr::new(&node_li, &arg_li);
  let ctx = EvalCtx::new(&[], param_li);
  eval_row(&ir, root, &ctx).map(Datum::into_owned)
}

fn jsonb_text(value: &OwnedDatum) -> String {
  let OwnedDatum::Jsonb(raw) = value else {
    panic!("expected jsonb, got {value:?}");
  };
  let doc = JsonbDoc::from_raw_bytes(raw.clone()).expect("jsonb document");
  doc.to_json_string()
}

fn array_text(value: &OwnedDatum) -> String {
  let OwnedDatum::Array(array) = value else {
    panic!("expected array, got {value:?}");
  };
  let mut out = Vec::new();
  array.as_ref().write_pg_text(&mut out);
  String::from_utf8(out).expect("utf8")
}

#[test]
fn jsonb_constructors_and_mutators() {
  let object = call(
    FuncId::JsonbBuildObject,
    &[
      Datum::Text("a"),
      Datum::Int4(1),
      Datum::Text("b"),
      Datum::Int4(2),
    ],
  )
  .expect("build object");
  assert_eq!(jsonb_text(&object), r#"{"a":1,"b":2}"#);

  let array = call(
    FuncId::JsonbBuildArray,
    &[Datum::Int4(1), Datum::Text("x"), Datum::Null],
  )
  .expect("build array");
  assert_eq!(jsonb_text(&array), r#"[1,"x",null]"#);

  let scalar = call(FuncId::ToJsonb, &[Datum::Int4(7)]).expect("to_jsonb");
  assert_eq!(jsonb_text(&scalar), "7");

  let target = JsonbDoc::from_json_str(r#"{"a":{"b":1},"c":null}"#).expect("target");
  let path = PgArray::from_text_slice(&["a", "b"]);
  let patch = JsonbDoc::from_json_str("2").expect("patch");
  let updated = call(
    FuncId::JsonbSet,
    &[
      Datum::Jsonb(target.as_bytes()),
      Datum::Array(path.as_ref()),
      Datum::Jsonb(patch.as_bytes()),
    ],
  )
  .expect("jsonb_set");
  assert_eq!(jsonb_text(&updated), r#"{"a":{"b":2},"c":null}"#);

  let stripped =
    call(FuncId::JsonbStripNulls, &[Datum::Jsonb(target.as_bytes())]).expect("jsonb_strip_nulls");
  assert_eq!(jsonb_text(&stripped), r#"{"a":{"b":1}}"#);

  let list = JsonbDoc::from_json_str("[1,3]").expect("list");
  let insert_path = PgArray::from_text_slice(&["1"]);
  let inserted = call(
    FuncId::JsonbInsert,
    &[
      Datum::Jsonb(list.as_bytes()),
      Datum::Array(insert_path.as_ref()),
      Datum::Jsonb(patch.as_bytes()),
    ],
  )
  .expect("jsonb_insert");
  assert_eq!(jsonb_text(&inserted), "[1,2,3]");
}

#[test]
fn array_string_helpers() {
  let split = call(
    FuncId::StringToArray,
    &[Datum::Text("a,b,c"), Datum::Text(",")],
  )
  .expect("string_to_array");
  assert_eq!(array_text(&split), "{a,b,c}");

  let array = PgArray::from_text_slice(&["x", "y", "z"]);
  let joined = call(
    FuncId::ArrayToString,
    &[Datum::Array(array.as_ref()), Datum::Text("-")],
  )
  .expect("array_to_string");
  assert_eq!(joined, OwnedDatum::Text("x-y-z".into()));

  let number_li = PgArray::from_i32_slice(&[10, 20, 20, 30]);
  let positions = call(
    FuncId::ArrayPositions,
    &[Datum::Array(number_li.as_ref()), Datum::Int4(20)],
  )
  .expect("array_positions");
  assert_eq!(array_text(&positions), "{2,3}");

  let removed = call(
    FuncId::ArrayRemove,
    &[Datum::Array(number_li.as_ref()), Datum::Int4(20)],
  )
  .expect("array_remove");
  assert_eq!(array_text(&removed), "{10,30}");
}

#[test]
fn width_bucket_and_date_bin() {
  let bucket = call(
    FuncId::WidthBucket,
    &[
      Datum::Float8(5.0),
      Datum::Float8(0.0),
      Datum::Float8(10.0),
      Datum::Int4(4),
    ],
  )
  .expect("width_bucket");
  assert_eq!(bucket, OwnedDatum::Int4(3));

  let threshold = PgArray::from_f64_slice(&[0.0, 10.0, 20.0]);
  let array_bucket = call(
    FuncId::WidthBucket,
    &[Datum::Float8(15.0), Datum::Array(threshold.as_ref())],
  )
  .expect("width_bucket array");
  assert_eq!(array_bucket, OwnedDatum::Int4(2));

  let source = Timestamp::from_str("2024-01-01T00:17:00Z").expect("source");
  let origin = Timestamp::from_str("2024-01-01T00:00:00Z").expect("origin");
  let stride = PgInterval {
    month: 0,
    day: 0,
    micro: 15 * 60 * 1_000_000,
  };
  let bin = call(
    FuncId::DateBin,
    &[
      Datum::Interval(stride),
      Datum::Timestamp(source),
      Datum::Timestamp(origin),
    ],
  )
  .expect("date_bin");
  assert_eq!(
    bin,
    OwnedDatum::Timestamp(Timestamp::from_str("2024-01-01T00:15:00Z").expect("bin"))
  );
}

#[test]
fn at_time_zone_builtin_converts_wall_clock() {
  let instant = Timestamp::from_str("2024-01-01T12:00:00Z").expect("instant");
  let local = call(
    FuncId::Timezone,
    &[Datum::Text("Asia/Shanghai"), Datum::Timestamp(instant)],
  )
  .expect("timezone");
  assert_eq!(
    local,
    OwnedDatum::Timestamp(Timestamp::from_str("2024-01-01T20:00:00Z").expect("local"))
  );
}

#[test]
fn jsonb_set_accepts_text_path() {
  let target = JsonbDoc::from_json_str(r#"{"a":1}"#).expect("target");
  let patch = JsonbDoc::from_json_str("9").expect("patch");
  let updated = call(
    FuncId::JsonbSet,
    &[
      Datum::Jsonb(target.as_bytes()),
      Datum::Text("{a}"),
      Datum::Jsonb(patch.as_bytes()),
    ],
  )
  .expect("jsonb_set text path");
  assert_eq!(jsonb_text(&updated), r#"{"a":9}"#);
}
