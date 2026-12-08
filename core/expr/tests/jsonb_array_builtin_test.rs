//! JSONB constructors/mutators and array/math/temporal built-ins.

use std::str::FromStr;

use anydb_base::{Datum, JsonbDoc, OwnedDatum, SqlArray, SqlInterval, SqlType};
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
fn jsonb_constructor_and_mutator() {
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
  let path = SqlArray::from_text_slice(&["a", "b"]).unwrap();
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
  let insert_path = SqlArray::from_text_slice(&["1"]).unwrap();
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
fn array_string_helper() {
  let split = call(
    FuncId::StringToArray,
    &[Datum::Text("a,b,c"), Datum::Text(",")],
  )
  .expect("string_to_array");
  assert_eq!(array_text(&split), "{a,b,c}");

  let array = SqlArray::from_text_slice(&["x", "y", "z"]).unwrap();
  let joined = call(
    FuncId::ArrayToString,
    &[Datum::Array(array.as_ref()), Datum::Text("-")],
  )
  .expect("array_to_string");
  assert_eq!(joined, OwnedDatum::Text("x-y-z".into()));

  let number_li = SqlArray::from_i32_slice(&[10, 20, 20, 30]).unwrap();
  let position = call(
    FuncId::ArrayPositions,
    &[Datum::Array(number_li.as_ref()), Datum::Int4(20)],
  )
  .expect("array_positions");
  assert_eq!(array_text(&position), "{2,3}");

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

  let threshold = SqlArray::from_f64_slice(&[0.0, 10.0, 20.0]).unwrap();
  let array_bucket = call(
    FuncId::WidthBucket,
    &[Datum::Float8(15.0), Datum::Array(threshold.as_ref())],
  )
  .expect("width_bucket array");
  assert_eq!(array_bucket, OwnedDatum::Int4(2));

  let source = Timestamp::from_str("2024-01-01T00:17:00Z").expect("source");
  let origin = Timestamp::from_str("2024-01-01T00:00:00Z").expect("origin");
  let stride = SqlInterval {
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

fn cast_text_to_interval(raw: &'static str) -> Result<OwnedDatum, Error> {
  let node_li = [
    ExprNode::Text(raw),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Interval,
      type_mod: -1,
    },
  ];
  let ir = ExprIr::new(&node_li, &[]);
  let ctx = EvalCtx::new(&[], &[]);
  eval_row(&ir, ExprId(1), &ctx).map(Datum::into_owned)
}

#[test]
fn jsonb_pg19_edge_case() {
  let bytea_doc = call(FuncId::ToJsonb, &[Datum::Bytea(b"\x01\xab")]).expect("to_jsonb bytea");
  assert_eq!(jsonb_text(&bytea_doc), r#""\\x01ab""#);

  let nan_doc = call(FuncId::ToJsonb, &[Datum::Float8(f64::NAN)]).expect("to_jsonb nan");
  assert_eq!(jsonb_text(&nan_doc), r#""NaN""#);
  let inf_doc = call(FuncId::ToJsonb, &[Datum::Float8(f64::INFINITY)]).expect("to_jsonb inf");
  assert_eq!(jsonb_text(&inf_doc), r#""Infinity""#);
  let ninf_doc = call(FuncId::ToJsonb, &[Datum::Float4(f32::NEG_INFINITY)]).expect("to_jsonb -inf");
  assert_eq!(jsonb_text(&ninf_doc), r#""-Infinity""#);

  let target = JsonbDoc::from_json_str(r#"{"a":1}"#).expect("target");
  let patch = JsonbDoc::from_json_str("2").expect("patch");
  let empty_path = SqlArray::empty(SqlType::Text);

  let unchanged_empty = call(
    FuncId::JsonbSet,
    &[
      Datum::Jsonb(target.as_bytes()),
      Datum::Array(empty_path.as_ref()),
      Datum::Jsonb(patch.as_bytes()),
    ],
  )
  .expect("jsonb_set empty path");
  assert_eq!(jsonb_text(&unchanged_empty), r#"{"a":1}"#);

  let no_intermediate = call(
    FuncId::JsonbSet,
    &[
      Datum::Jsonb(target.as_bytes()),
      Datum::Text("{b,c}"),
      Datum::Jsonb(patch.as_bytes()),
      Datum::Bool(true),
    ],
  )
  .expect("jsonb_set missing intermediate");
  assert_eq!(jsonb_text(&no_intermediate), r#"{"a":1}"#);

  let null_flag = call(
    FuncId::JsonbSet,
    &[
      Datum::Jsonb(target.as_bytes()),
      Datum::Text("{a}"),
      Datum::Jsonb(patch.as_bytes()),
      Datum::Null,
    ],
  )
  .expect("jsonb_set null flag");
  assert_eq!(null_flag, OwnedDatum::Null);

  let bad_flag = call(
    FuncId::JsonbInsert,
    &[
      Datum::Jsonb(target.as_bytes()),
      Datum::Text("{b}"),
      Datum::Jsonb(patch.as_bytes()),
      Datum::Int4(1),
    ],
  );
  assert!(matches!(bad_flag, Err(Error::TypeMismatch { .. })));

  let dup_key = call(
    FuncId::JsonbInsert,
    &[
      Datum::Jsonb(target.as_bytes()),
      Datum::Text("{a}"),
      Datum::Jsonb(patch.as_bytes()),
      Datum::Bool(false),
    ],
  );
  assert!(matches!(dup_key, Err(Error::InvalidArgument(_))));
  assert_eq!(dup_key.unwrap_err().sqlstate(), "22023");

  let arr_doc = JsonbDoc::from_json_str("[10,20]").expect("arr");
  let ins_prepend = call(
    FuncId::JsonbInsert,
    &[
      Datum::Jsonb(arr_doc.as_bytes()),
      Datum::Text("{-9}"),
      Datum::Jsonb(patch.as_bytes()),
      Datum::Bool(true),
    ],
  )
  .expect("jsonb_insert prepend");
  assert_eq!(jsonb_text(&ins_prepend), "[2,10,20]");

  let ins_append = call(
    FuncId::JsonbInsert,
    &[
      Datum::Jsonb(arr_doc.as_bytes()),
      Datum::Text("{2}"),
      Datum::Jsonb(patch.as_bytes()),
      Datum::Bool(true),
    ],
  )
  .expect("jsonb_insert append");
  assert_eq!(jsonb_text(&ins_append), "[10,20,2]");
}

#[test]
fn timezone_both_direction_dst_and_interval_clock() {
  // TIMESTAMPTZ -> TIMESTAMP
  let utc_instant = Timestamp::from_str("2024-07-15T16:00:00Z").expect("instant");
  let ny_wall = call(
    FuncId::Timezone,
    &[
      Datum::Text("America/New_York"),
      Datum::Timestamp(utc_instant),
    ],
  )
  .expect("timezone");
  assert_eq!(
    ny_wall,
    OwnedDatum::Timestamp(Timestamp::from_str("2024-07-15T12:00:00Z").expect("wall"))
  );

  // TIMESTAMP -> TIMESTAMPTZ (DST summer EDT = UTC-4, winter EST = UTC-5)
  let summer_wall = Timestamp::from_str("2024-07-15T12:00:00Z").expect("summer wall");
  let summer_utc = call(
    FuncId::TimestampToTz,
    &[
      Datum::Text("America/New_York"),
      Datum::Timestamp(summer_wall),
    ],
  )
  .expect("timestamp_to_tz summer");
  assert_eq!(summer_utc, OwnedDatum::Timestamp(utc_instant));

  let winter_wall = Timestamp::from_str("2024-01-15T12:00:00Z").expect("winter wall");
  let winter_utc = call(
    FuncId::TimestampToTz,
    &[
      Datum::Text("America/New_York"),
      Datum::Timestamp(winter_wall),
    ],
  )
  .expect("timestamp_to_tz winter");
  assert_eq!(
    winter_utc,
    OwnedDatum::Timestamp(Timestamp::from_str("2024-01-15T17:00:00Z").expect("winter utc"))
  );

  // DateBinTs preserves Timestamp semantics.
  let stride = SqlInterval {
    month: 0,
    day: 0,
    micro: 15 * 60 * 1_000_000,
  };
  let bin_ts = call(
    FuncId::DateBinTs,
    &[
      Datum::Interval(stride),
      Datum::Timestamp(Timestamp::from_str("2024-01-01T00:17:00Z").expect("src")),
      Datum::Timestamp(Timestamp::from_str("2024-01-01T00:00:00Z").expect("orig")),
    ],
  )
  .expect("date_bin_ts");
  assert_eq!(
    bin_ts,
    OwnedDatum::Timestamp(Timestamp::from_str("2024-01-01T00:15:00Z").expect("binned"))
  );

  // Interval clock sign applies to entire duration (-01:30:00 = -90m) and uppercase units work.
  assert_eq!(
    cast_text_to_interval("-01:30:00").expect("-01:30:00"),
    OwnedDatum::Interval(SqlInterval {
      month: 0,
      day: 0,
      micro: -5_400_000_000,
    })
  );
  assert_eq!(
    cast_text_to_interval("2 DAYS 500 MS").expect("2 DAYS 500 MS"),
    OwnedDatum::Interval(SqlInterval {
      month: 0,
      day: 2,
      micro: 500_000,
    })
  );
  assert!(cast_text_to_interval("abc:00:00").is_err());
  assert!(cast_text_to_interval("-01:-30:00").is_err());

  // A comma may separate the unit from the following field.
  assert_eq!(
    cast_text_to_interval("1 year, 2 months").expect("comma units"),
    OwnedDatum::Interval(SqlInterval {
      month: 14,
      day: 0,
      micro: 0,
    })
  );
  assert_eq!(
    cast_text_to_interval("1 day, 02:00:00").expect("comma day"),
    OwnedDatum::Interval(SqlInterval {
      month: 0,
      day: 1,
      micro: 7_200_000_000,
    })
  );
}

#[test]
fn width_bucket_edge_case() {
  // Descending bounds return positive 1-based bucket numbers.
  assert_eq!(
    call(
      FuncId::WidthBucket,
      &[
        Datum::Float8(8.0),
        Datum::Float8(10.0),
        Datum::Float8(0.0),
        Datum::Int4(4),
      ],
    )
    .expect("desc inside"),
    OwnedDatum::Int4(1)
  );
  assert_eq!(
    call(
      FuncId::WidthBucket,
      &[
        Datum::Float8(2.0),
        Datum::Float8(10.0),
        Datum::Float8(0.0),
        Datum::Int4(4),
      ],
    )
    .expect("desc low"),
    OwnedDatum::Int4(4)
  );
  assert_eq!(
    call(
      FuncId::WidthBucket,
      &[
        Datum::Float8(11.0),
        Datum::Float8(10.0),
        Datum::Float8(0.0),
        Datum::Int4(4),
      ],
    )
    .expect("desc above first"),
    OwnedDatum::Int4(0)
  );
  assert_eq!(
    call(
      FuncId::WidthBucket,
      &[
        Datum::Float8(0.0),
        Datum::Float8(10.0),
        Datum::Float8(0.0),
        Datum::Int4(4),
      ],
    )
    .expect("desc <= second"),
    OwnedDatum::Int4(5)
  );
  // NaN operand: count+1 ascending, 0 descending.
  assert_eq!(
    call(
      FuncId::WidthBucket,
      &[
        Datum::Float8(f64::NAN),
        Datum::Float8(0.0),
        Datum::Float8(10.0),
        Datum::Int4(4),
      ],
    )
    .expect("nan asc"),
    OwnedDatum::Int4(5)
  );
  assert_eq!(
    call(
      FuncId::WidthBucket,
      &[
        Datum::Float8(f64::NAN),
        Datum::Float8(10.0),
        Datum::Float8(0.0),
        Datum::Int4(4),
      ],
    )
    .expect("nan desc"),
    OwnedDatum::Int4(0)
  );

  // Equal bounds -> 22023 InvalidArgument; non-finite bounds -> InvalidArgument; i32::MAX overflow -> NumericOutOfRange.
  let equal = call(
    FuncId::WidthBucket,
    &[
      Datum::Float8(1.0),
      Datum::Float8(5.0),
      Datum::Float8(5.0),
      Datum::Int4(4),
    ],
  );
  assert!(matches!(equal, Err(Error::InvalidArgument(_))));
  assert!(matches!(
    call(
      FuncId::WidthBucket,
      &[
        Datum::Float8(1.0),
        Datum::Float8(f64::INFINITY),
        Datum::Float8(5.0),
        Datum::Int4(4),
      ],
    ),
    Err(Error::InvalidArgument(_))
  ));
  assert!(matches!(
    call(
      FuncId::WidthBucket,
      &[
        Datum::Float8(10.0),
        Datum::Float8(0.0),
        Datum::Float8(5.0),
        Datum::Int4(i32::MAX),
      ],
    ),
    Err(Error::NumericOutOfRange(_))
  ));

  // 2-arg array thresholds: reject empty, NULL, NaN; NaN operand returns len.
  let empty_thresh = SqlArray::empty(SqlType::Float8);
  assert!(matches!(
    call(
      FuncId::WidthBucket,
      &[Datum::Float8(1.0), Datum::Array(empty_thresh.as_ref())],
    ),
    Err(Error::InvalidArgument(_))
  ));
  let null_thresh = SqlArray::from_owned_slice(
    SqlType::Float8,
    &[OwnedDatum::Float8(1.0), OwnedDatum::Null],
  )
  .expect("null thresh");
  assert!(matches!(
    call(
      FuncId::WidthBucket,
      &[Datum::Float8(0.0), Datum::Array(null_thresh.as_ref())],
    ),
    Err(Error::InvalidArgument(_))
  ));
  let nan_thresh = SqlArray::from_f64_slice(&[1.0, f64::NAN]).unwrap();
  assert!(matches!(
    call(
      FuncId::WidthBucket,
      &[Datum::Float8(0.0), Datum::Array(nan_thresh.as_ref())],
    ),
    Err(Error::InvalidArgument(_))
  ));
  let valid_thresh = SqlArray::from_f64_slice(&[0.0, 10.0, 20.0]).unwrap();
  assert_eq!(
    call(
      FuncId::WidthBucket,
      &[Datum::Float8(f64::NAN), Datum::Array(valid_thresh.as_ref())],
    )
    .expect("nan operand array"),
    OwnedDatum::Int4(3)
  );

  // Rounding clamp when op < second rounds ratio * count to count, and infinite span split.
  assert_eq!(
    call(
      FuncId::WidthBucket,
      &[
        Datum::Float8(1.0 - f64::EPSILON / 2.0),
        Datum::Float8(0.0),
        Datum::Float8(1.0),
        Datum::Int4(10),
      ],
    )
    .expect("rounding clamp asc"),
    OwnedDatum::Int4(10)
  );
  assert_eq!(
    call(
      FuncId::WidthBucket,
      &[
        Datum::Float8(0.0),
        Datum::Float8(-f64::MAX),
        Datum::Float8(f64::MAX),
        Datum::Int4(4),
      ],
    )
    .expect("infinite span asc"),
    OwnedDatum::Int4(3)
  );
  assert_eq!(
    call(
      FuncId::WidthBucket,
      &[
        Datum::Float8(0.0),
        Datum::Float8(f64::MAX),
        Datum::Float8(-f64::MAX),
        Datum::Int4(4),
      ],
    )
    .expect("infinite span desc"),
    OwnedDatum::Int4(3)
  );
}

#[test]
fn array_null_and_empty_pg19_edge_case() {
  // (NULL::int[])[1:2] -> NULL
  assert_eq!(
    call(
      FuncId::ArraySlice,
      &[Datum::Null, Datum::Int4(1), Datum::Int4(2)],
    )
    .expect("null slice"),
    OwnedDatum::Null
  );

  // Open-ended array slicing: arr[2:], arr[:3], arr[:]
  let full = SqlArray::from_i32_slice(&[10, 20, 30, 40]).unwrap();
  assert_eq!(
    array_text(
      &call(
        FuncId::ArraySlice,
        &[Datum::Array(full.as_ref()), Datum::Int4(2), Datum::Null],
      )
      .expect("arr[2:]")
    ),
    "{20,30,40}"
  );
  assert_eq!(
    array_text(
      &call(
        FuncId::ArraySlice,
        &[Datum::Array(full.as_ref()), Datum::Null, Datum::Int4(3)],
      )
      .expect("arr[:3]")
    ),
    "{10,20,30}"
  );
  assert_eq!(
    array_text(
      &call(
        FuncId::ArraySlice,
        &[Datum::Array(full.as_ref()), Datum::Null, Datum::Null],
      )
      .expect("arr[:]")
    ),
    "{10,20,30,40}"
  );

  // Empty array slices to '{}'
  let empty = SqlArray::empty(SqlType::Int4);
  let empty_slice = call(
    FuncId::ArraySlice,
    &[Datum::Array(empty.as_ref()), Datum::Int4(1), Datum::Int4(2)],
  )
  .expect("empty slice");
  assert_eq!(array_text(&empty_slice), "{}");

  // string_to_array PG19 NULL & empty edge cases
  assert_eq!(
    call(FuncId::StringToArray, &[Datum::Null, Datum::Text(",")]).expect("null text"),
    OwnedDatum::Null
  );
  let empty_split =
    call(FuncId::StringToArray, &[Datum::Text(""), Datum::Text(",")]).expect("empty text");
  assert_eq!(array_text(&empty_split), "{}");
  let empty_delim = call(
    FuncId::StringToArray,
    &[Datum::Text("abc"), Datum::Text("")],
  )
  .expect("empty delim");
  assert_eq!(array_text(&empty_delim), "{abc}");
  let null_delim =
    call(FuncId::StringToArray, &[Datum::Text("a,b"), Datum::Null]).expect("null delim");
  assert_eq!(array_text(&null_delim), r#"{a,",",b}"#);
  let empty_null_delim =
    call(FuncId::StringToArray, &[Datum::Text(""), Datum::Null]).expect("empty null delim");
  assert_eq!(array_text(&empty_null_delim), "{}");
  let null_null_str = call(
    FuncId::StringToArray,
    &[Datum::Text("a,b"), Datum::Text(","), Datum::Null],
  )
  .expect("null null_str");
  assert_eq!(array_text(&null_null_str), "{a,b}");

  // array_to_string PG19 NULL behavior
  let arr_with_null = SqlArray::from_owned_slice(
    SqlType::Int4,
    &[OwnedDatum::Int4(1), OwnedDatum::Null, OwnedDatum::Int4(2)],
  )
  .expect("arr with null");
  assert_eq!(
    call(
      FuncId::ArrayToString,
      &[Datum::Array(arr_with_null.as_ref()), Datum::Text(",")],
    )
    .expect("skip null"),
    OwnedDatum::Text("1,2".into())
  );
  assert_eq!(
    call(
      FuncId::ArrayToString,
      &[
        Datum::Array(arr_with_null.as_ref()),
        Datum::Text(","),
        Datum::Null
      ],
    )
    .expect("skip null with explicit null"),
    OwnedDatum::Text("1,2".into())
  );
  assert_eq!(
    call(
      FuncId::ArrayToString,
      &[
        Datum::Array(arr_with_null.as_ref()),
        Datum::Text(","),
        Datum::Text("?")
      ],
    )
    .expect("replace null"),
    OwnedDatum::Text("1,?,2".into())
  );
  assert_eq!(
    call(
      FuncId::ArrayToString,
      &[Datum::Array(arr_with_null.as_ref()), Datum::Null],
    )
    .expect("null delim"),
    OwnedDatum::Null
  );

  // array_positions / array_remove with NULL needle
  let arr_null = SqlArray::from_owned_slice(
    SqlType::Int4,
    &[
      OwnedDatum::Int4(1),
      OwnedDatum::Null,
      OwnedDatum::Int4(2),
      OwnedDatum::Null,
    ],
  )
  .expect("arr nulls");
  let null_pos = call(
    FuncId::ArrayPositions,
    &[Datum::Array(arr_null.as_ref()), Datum::Null],
  )
  .expect("array_positions null");
  assert_eq!(array_text(&null_pos), "{2,4}");
  let removed = call(
    FuncId::ArrayRemove,
    &[Datum::Array(arr_null.as_ref()), Datum::Null],
  )
  .expect("array_remove null");
  assert_eq!(array_text(&removed), "{1,2}");
}
