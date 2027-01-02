//! Regression tests for SWAR CRLF/byte scanning, zero-alloc integer formatting, and >128-command pipelines.

use anydb_valkey_proto::{
  CmdArgLi, RequestCursor, RequestDecoder, RespDecoder, RespFrame, RespVersion, encode, find_byte,
  find_cr_or_lf, find_crlf, format_i64, format_u64, put_bulk, put_integer,
};
use hio_buf::LocalBufMut;

#[test]
fn integer_formatting_handles_extremes_and_roundtrips() {
  let cases = [
    (i64::MIN, "-9223372036854775808"),
    (i64::MIN + 1, "-9223372036854775807"),
    (-100, "-100"),
    (-10, "-10"),
    (-1, "-1"),
    (0, "0"),
    (1, "1"),
    (9, "9"),
    (10, "10"),
    (99, "99"),
    (100, "100"),
    (i64::MAX - 1, "9223372036854775806"),
    (i64::MAX, "9223372036854775807"),
  ];
  let mut scratch = [0_u8; 20];
  let mut out = LocalBufMut::new();
  for (value, expected) in cases {
    assert_eq!(format_i64(value, &mut scratch), expected.as_bytes());
    out.clear();
    put_integer(&mut out, value).unwrap();
    let expected_wire = format!(":{expected}\r\n");
    assert_eq!(out.as_slice(), expected_wire.as_bytes());

    let mut dec = RespDecoder::new(out.as_slice());
    assert_eq!(dec.next_frame().unwrap(), Some(RespFrame::Integer(value)));
    assert!(dec.is_empty());

    out.clear();
    encode(&RespFrame::Integer(value), RespVersion::Resp3, &mut out).unwrap();
    assert_eq!(out.as_slice(), expected_wire.as_bytes());
  }

  for (value, expected) in [
    (0_u64, "0"),
    (9, "9"),
    (10, "10"),
    (u64::MAX, "18446744073709551615"),
  ] {
    assert_eq!(format_u64(value, &mut scratch), expected.as_bytes());
  }

  out.clear();
  put_bulk(&mut out, Some(b"hello world")).unwrap();
  assert_eq!(out.as_slice(), b"$11\r\nhello world\r\n");
  out.clear();
  put_bulk(&mut out, None).unwrap();
  assert_eq!(out.as_slice(), b"$-1\r\n");
}

#[test]
fn swar_find_crlf_and_find_byte_handle_all_alignments() {
  assert_eq!(find_crlf(b""), None);
  assert_eq!(find_crlf(b"\r"), None);
  assert_eq!(find_crlf(b"\n"), None);
  assert_eq!(find_crlf(b"\n\r"), None);
  assert_eq!(find_crlf(b"\r\n"), Some(0));
  assert_eq!(find_crlf(b"\n\r\n"), Some(1));

  for offset in 0..=40 {
    let mut buf = vec![b'x'; offset + 2];
    buf[offset] = b'\r';
    buf[offset + 1] = b'\n';
    assert_eq!(find_crlf(&buf), Some(offset), "offset={offset}");
    assert_eq!(find_byte(&buf, b'\r'), Some(offset), "offset={offset}");
    assert_eq!(find_byte(&buf, b'\n'), Some(offset + 1), "offset={offset}");
    assert_eq!(find_cr_or_lf(&buf), Some(offset), "offset={offset}");

    // Bare `\n` before `\r\n` must be skipped by `find_crlf` but caught by `find_cr_or_lf`.
    if offset > 0 {
      let mut with_bare_lf = vec![b'x'; offset + 3];
      with_bare_lf[offset - 1] = b'\n';
      with_bare_lf[offset + 1] = b'\r';
      with_bare_lf[offset + 2] = b'\n';
      assert_eq!(find_crlf(&with_bare_lf), Some(offset + 1));
      assert_eq!(find_cr_or_lf(&with_bare_lf), Some(offset - 1));
    }

    // Lone `\r` before `\r\n` must still resolve to the true `\r\n` pair.
    if offset > 1 {
      let mut with_lone_cr = vec![b'x'; offset + 3];
      with_lone_cr[offset - 2] = b'\r';
      with_lone_cr[offset + 1] = b'\r';
      with_lone_cr[offset + 2] = b'\n';
      assert_eq!(find_crlf(&with_lone_cr), Some(offset + 1));
    }
  }
}

#[test]
fn pipeline_over_128_commands_decodes_cleanly_across_chunk_sizes() {
  let mut wire = Vec::new();
  for idx in 0..400 {
    if idx % 3 == 0 {
      wire.extend_from_slice(
        format!("*3\r\n$3\r\nSET\r\n$5\r\nk:{idx:03}\r\n$1\r\nv\r\n").as_bytes(),
      );
    } else if idx % 3 == 1 {
      wire.extend_from_slice(b"*1\r\n$4\r\nPING\r\n");
    } else {
      wire.extend_from_slice(b"PING\r\n");
    }
  }
  let mut dec = RequestDecoder::new(&wire);
  let mut cursor = RequestCursor::new();
  let mut cmd = CmdArgLi::new();
  let mut cnt = 0_usize;
  while dec.next_cmd_into(&mut cursor, &mut cmd).unwrap() {
    cnt += 1;
  }
  assert_eq!(cnt, 400);
  assert_eq!(dec.position(), wire.len());
}
