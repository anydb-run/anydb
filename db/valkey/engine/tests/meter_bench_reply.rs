#[path = "../examples/meter_bench/check.rs"]
mod check;

use check::*;

#[test]
fn accepts_matching_replies_and_counts_them() {
  let out = b"+OK\r\n$2\r\nv1\r\n*2\r\n$1\r\na\r\n$1\r\nb\r\n";
  let expected = [
    Expect::Ok,
    Expect::Bulk(b"v1".to_vec()),
    Expect::BulkArray(vec![b"a".to_vec(), b"b".to_vec()]),
  ];
  assert_eq!(
    check_replies("point_read", 1, "measured", 8, &expected, out).unwrap(),
    3
  );
}

#[test]
fn rejects_error_reply_with_scenario_round_and_position() {
  let out = b"+OK\r\n-ERR boom\r\n";
  let expected = [Expect::Ok, Expect::Bulk(b"v1".to_vec())];
  let err = check_replies("script", 2, "measured", 16, &expected, out).unwrap_err();
  assert!(err.contains("scenario=script"));
  assert!(err.contains("rep=2"));
  assert!(err.contains("cmd=17"));
  assert!(err.contains("error reply"));
  assert!(err.contains("ERR boom"));
}

#[test]
fn rejects_missing_reply_frame() {
  let out = b"+OK\r\n";
  let expected = [Expect::Ok, Expect::Ok];
  let err = check_replies("batch_command", 0, "measured", 8, &expected, out).unwrap_err();
  assert!(err.contains("scenario=batch_command"));
  assert!(err.contains("rep=0"));
  assert!(err.contains("cmd=9"));
  assert!(err.contains("missing reply"));
}

#[test]
fn rejects_extra_reply_frame() {
  let out = b"+OK\r\n+OK\r\n";
  let expected = [Expect::Ok];
  let err = check_replies("overwrite_write", 1, "warmup", 0, &expected, out).unwrap_err();
  assert!(err.contains("cmd=1"));
  assert!(err.contains("unexpected extra reply"));
}

#[test]
fn rejects_missing_prefill_value() {
  let out = b"$-1\r\n";
  let expected = [Expect::Bulk(b"v3".to_vec())];
  let err = check_replies("point_read", 0, "measured", 0, &expected, out).unwrap_err();
  assert!(err.contains("null bulk"));
  assert!(err.contains("v3"));
}

#[test]
fn rejects_truncated_reply_frame() {
  let out = b"$2\r\nv";
  let expected = [Expect::Bulk(b"v1".to_vec())];
  let err = check_replies("script", 0, "measured", 0, &expected, out).unwrap_err();
  assert!(err.contains("reply decode failed"));
}
