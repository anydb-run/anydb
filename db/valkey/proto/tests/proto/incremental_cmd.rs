//! Tests for incremental half-packet cursor resume, reusable `CmdArgLi` slot
//! capacity, and malformed frame rejection.

use anydb_valkey_proto::{
  AuthArg, AuthPair, CmdArg, CmdArgLi, CmdLimit, Error, HelloArg, INLINE_MAX_BYTES,
  MAX_AGGREGATE_LEN, MAX_BULK_LEN, RequestCursor, RequestDecoder, RespCmdCursor, RespDecoder,
  RespVersion,
};

type MalformedCase<'a> = (&'a [u8], fn(&Error) -> bool);

/// Feeds `raw` in chunks of `step` bytes, compacting consumed prefixes after
/// each complete command just like the connection read loop.
fn decode_compacted(raw: &[u8], step: usize) -> Vec<Vec<Vec<u8>>> {
  let mut pending = Vec::new();
  let mut cursor = RequestCursor::new();
  let mut out = Vec::new();
  let initial_cap = CmdArgLi::new().capacity();
  let mut offset = 0;

  while offset < raw.len() {
    let next = (offset + step).min(raw.len());
    pending.extend_from_slice(&raw[offset..next]);
    offset = next;

    let consumed = {
      let mut decoder = RequestDecoder::new(&pending);
      let mut cmd = CmdArgLi::new();
      loop {
        match decoder.next_cmd_into(&mut cursor, &mut cmd) {
          Ok(true) => {
            out.push(cmd.arg_li().iter().map(|a| a.as_bytes().to_vec()).collect());
          }
          Ok(false) | Err(Error::Incomplete) => break decoder.position(),
          Err(err) => panic!("unexpected decode error at step {step}: {err:?}"),
        }
      }
    };
    pending.drain(..consumed);
  }
  assert!(
    pending.is_empty(),
    "trailing unconsumed bytes at step {step}"
  );
  assert!(initial_cap >= 8);
  out
}

#[test]
fn fragmented_resp_and_inline_resume_across_every_byte_split() {
  let mut wire = Vec::new();
  wire.extend_from_slice(b"*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n");
  wire.extend_from_slice(b"PING\r\n");
  wire.extend_from_slice(b"\r\n\r\n");
  wire.extend_from_slice(b"*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n");
  wire.extend_from_slice(b"SET \"a b\" c\r\n");
  wire.extend_from_slice(b"*2\r\n$4\r\nECHO\r\n$0\r\n\r\n");

  let expected = vec![
    vec![b"SET".to_vec(), b"key".to_vec(), b"value".to_vec()],
    vec![b"PING".to_vec()],
    vec![b"GET".to_vec(), b"key".to_vec()],
    vec![b"SET".to_vec(), b"a b".to_vec(), b"c".to_vec()],
    vec![b"ECHO".to_vec(), b"".to_vec()],
  ];

  for step in [1, 2, 3, 4, 5, 7, 13, 31, wire.len()] {
    assert_eq!(decode_compacted(&wire, step), expected, "step={step}");
  }
}

#[test]
fn cursor_tracks_mid_header_mid_bulk_and_mid_crlf_state() {
  let full = b"*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n";
  let mut cursor = RequestCursor::new();
  let mut cmd = CmdArgLi::new();

  // Split mid array header `*3` (before `\r\n`).
  let mut dec = RequestDecoder::new(&full[..2]);
  assert!(matches!(
    dec.next_cmd_into(&mut cursor, &mut cmd),
    Err(Error::Incomplete)
  ));
  assert_eq!(dec.position(), 0);
  assert_eq!(cursor.resp().remaining(), None);

  // Split mid bulk length `$3` of element 1 after element 0 completed.
  let mut dec = RequestDecoder::new(&full[..15]);
  assert!(matches!(
    dec.next_cmd_into(&mut cursor, &mut cmd),
    Err(Error::Incomplete)
  ));
  assert_eq!(dec.position(), 0);
  assert_eq!(cursor.resp().remaining(), Some(2));
  assert_eq!(cursor.resp().bulk_len(), None);
  assert_eq!(cursor.resp().offset(), 13);

  // Split mid bulk payload of element 2 (`va`).
  let mut dec = RequestDecoder::new(&full[..28]);
  assert!(matches!(
    dec.next_cmd_into(&mut cursor, &mut cmd),
    Err(Error::Incomplete)
  ));
  assert_eq!(dec.position(), 0);
  assert_eq!(cursor.resp().remaining(), Some(1));
  assert_eq!(cursor.resp().bulk_len(), Some(5));
  assert_eq!(cursor.resp().offset(), 26);

  // Split mid trailing CRLF (`value\r`).
  let mut dec = RequestDecoder::new(&full[..full.len() - 1]);
  assert!(matches!(
    dec.next_cmd_into(&mut cursor, &mut cmd),
    Err(Error::Incomplete)
  ));
  assert_eq!(dec.position(), 0);
  assert_eq!(cursor.resp().remaining(), Some(1));
  assert_eq!(cursor.resp().bulk_len(), Some(5));
  assert_eq!(cursor.resp().offset(), 26);

  // Final byte completes the command and resets cursor to idle.
  let mut dec = RequestDecoder::new(full);
  assert!(dec.next_cmd_into(&mut cursor, &mut cmd).unwrap());
  assert_eq!(dec.position(), full.len());
  assert_eq!(cmd.name(), Some(b"SET".as_slice()));
  assert_eq!(cmd.rest()[0].as_bytes(), b"key");
  assert_eq!(cmd.rest()[1].as_bytes(), b"value");
  assert_eq!(cursor.resp().remaining(), None);
  assert_eq!(cursor.resp().bulk_len(), None);
  assert_eq!(cursor.resp().offset(), 0);
}

#[test]
fn leading_blank_lines_and_large_multi_arg_half_packets_resume_cleanly() {
  let mut wire = Vec::from(b"\r\n\r\n");
  // 25 arguments (>8 inline slots) exercises overflow span recovery on split.
  wire.extend_from_slice(b"*25\r\n$4\r\nMSET\r\n");
  let mut expected = vec![b"MSET".to_vec()];
  for i in 0..12 {
    let k = format!("k{i:02}");
    let v = format!("val{i:02}");
    wire.extend_from_slice(format!("${}\r\n{k}\r\n${}\r\n{v}\r\n", k.len(), v.len()).as_bytes());
    expected.push(k.into_bytes());
    expected.push(v.into_bytes());
  }

  for step in [1, 3, 7, 19, 64] {
    let decoded = decode_compacted(&wire, step);
    assert_eq!(decoded, vec![expected.clone()], "step={step}");
  }
}

#[test]
fn resp_decoder_next_cmd_into_resumes_incrementally() {
  let raw = b"*2\r\n$3\r\nGET\r\n$4\r\nname\r\n";
  let mut cursor = RespCmdCursor::new();
  let mut cmd = CmdArgLi::new();

  // Mid-payload of element 0 (`GET`): both elements are still awaiting completion.
  let mut d1 = RespDecoder::new(&raw[..10]);
  assert!(matches!(
    d1.next_cmd_into(&mut cursor, &mut cmd),
    Err(Error::Incomplete)
  ));
  assert_eq!(d1.position(), 0);
  assert_eq!(cursor.remaining(), Some(2));
  assert_eq!(cursor.bulk_len(), Some(3));
  assert_eq!(cursor.offset(), 8);

  // Mid-header of element 1 (`$4`): element 0 completed, one element remains.
  let mut d2 = RespDecoder::new(&raw[..15]);
  assert!(matches!(
    d2.next_cmd_into(&mut cursor, &mut cmd),
    Err(Error::Incomplete)
  ));
  assert_eq!(d2.position(), 0);
  assert_eq!(cursor.remaining(), Some(1));
  assert_eq!(cursor.bulk_len(), None);
  assert_eq!(cursor.offset(), 13);

  let mut d3 = RespDecoder::new(raw);
  assert!(d3.next_cmd_into(&mut cursor, &mut cmd).unwrap());
  assert_eq!(d3.position(), raw.len());
  assert_eq!(cmd.name(), Some(b"GET".as_slice()));
  assert_eq!(cmd.rest()[0].as_bytes(), b"name");
}

#[test]
fn reusable_slot_capacity_does_not_grow_in_steady_state_pipelining() {
  let small_batch = b"*2\r\n$3\r\nGET\r\n$1\r\nk\r\n\
*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n\
PING\r\n"
    .repeat(64);
  let mut decoder = RequestDecoder::new(&small_batch);
  let mut cursor = RequestCursor::new();
  let mut cmd = CmdArgLi::new();
  let base_cap = cmd.capacity();
  let mut count = 0_usize;
  while decoder.next_cmd_into(&mut cursor, &mut cmd).unwrap() {
    count += 1;
    assert_eq!(
      cmd.capacity(),
      base_cap,
      "small-arity pipeline must never allocate overflow slots"
    );
  }
  assert_eq!(count, 64 * 3);

  // Large-arity (21 args) pipeline warms capacity once on command #1, then stays flat.
  let mut big_one = b"*21\r\n$4\r\nMSET\r\n".to_vec();
  for i in 0..10 {
    big_one.extend_from_slice(format!("$2\r\nk{i}\r\n$2\r\nv{i}\r\n").as_bytes());
  }
  let big_batch = big_one.repeat(32);
  let mut decoder = RequestDecoder::new(&big_batch);
  let mut cursor = RequestCursor::new();
  let mut cmd = CmdArgLi::new();
  assert!(decoder.next_cmd_into(&mut cursor, &mut cmd).unwrap());
  let warmed_cap = cmd.capacity();
  assert!(warmed_cap >= 21);

  let mut big_count = 1_usize;
  while decoder.next_cmd_into(&mut cursor, &mut cmd).unwrap() {
    big_count += 1;
    assert_eq!(
      cmd.capacity(),
      warmed_cap,
      "steady-state overflow pipeline must not reallocate"
    );
  }
  assert_eq!(big_count, 32);

  // Mixed small commands after big commands preserve overflow capacity without growth.
  let mut mixed = RequestDecoder::new(b"*2\r\n$3\r\nGET\r\n$1\r\nk\r\nPING\r\n");
  while mixed.next_cmd_into(&mut cursor, &mut cmd).unwrap() {
    assert_eq!(cmd.capacity(), warmed_cap);
  }
}

#[test]
fn malformed_lengths_and_frames_are_rejected_strictly() {
  let mut cursor = RequestCursor::new();
  let mut cmd = CmdArgLi::new();

  let over_agg = format!("*{}\r\n", MAX_AGGREGATE_LEN + 1);
  let over_bulk = format!("*1\r\n${}\r\n", MAX_BULK_LEN + 1);
  let over_hdr = format!("*{}", "0".repeat(INLINE_MAX_BYTES + 2));
  let over_bulk_hdr = format!("*1\r\n${}", "0".repeat(INLINE_MAX_BYTES + 2));
  let over_inline = vec![b'a'; INLINE_MAX_BYTES + 1];

  let cases: &[MalformedCase<'_>] = &[
    (b"*-1\r\n", |e| matches!(e, Error::Command)),
    (b"*-2\r\n", |e| matches!(e, Error::Length)),
    (over_agg.as_bytes(), |e| matches!(e, Error::Length)),
    (b"*1\r\n$-1\r\n", |e| matches!(e, Error::Command)),
    (b"*1\r\n$-2\r\n", |e| matches!(e, Error::Length)),
    (over_bulk.as_bytes(), |e| matches!(e, Error::Length)),
    (b"*1\r\n$3\r\nGETxy", |e| matches!(e, Error::Length)),
    (b"*1\r\n:42\r\n", |e| matches!(e, Error::Command)),
    (b"*1\r\n?42\r\n", |e| matches!(e, Error::TypeByte(b'?'))),
    (over_hdr.as_bytes(), |e| matches!(e, Error::Length)),
    (over_bulk_hdr.as_bytes(), |e| matches!(e, Error::Length)),
    (&over_inline, |e| matches!(e, Error::InlineTooLong)),
  ];

  for (raw, check) in cases {
    cursor.reset();
    cmd.clear();
    let mut dec = RequestDecoder::new(raw);
    let err = dec.next_cmd_into(&mut cursor, &mut cmd).unwrap_err();
    assert!(check(&err), "unexpected error {err:?} for {raw:?}");
  }

  // `*0\r\n` decodes as an empty command rather than an error.
  cursor.reset();
  let mut dec = RequestDecoder::new(b"*0\r\n");
  assert!(dec.next_cmd_into(&mut cursor, &mut cmd).unwrap());
  assert!(cmd.is_empty());
  assert_eq!(dec.position(), 4);
}

#[test]
fn simple_string_command_args_and_unauth_limits_are_rejected() {
  let mut cursor = RequestCursor::new();
  let mut cmd = CmdArgLi::new();

  let mut dec = RequestDecoder::new(b"*1\r\n+PING\r\n");
  assert!(matches!(
    dec.next_cmd_into(&mut cursor, &mut cmd),
    Err(Error::Command)
  ));
  assert!(cmd.is_empty());
  assert_eq!(cursor.resp().remaining(), None);

  let mut dec = RequestDecoder::new(b"*11\r\n");
  assert!(matches!(
    dec.next_cmd_into_limited(&mut cursor, &mut cmd, CmdLimit::UNAUTH),
    Err(Error::Length)
  ));

  let mut dec = RequestDecoder::new(b"*1\r\n$16385\r\n");
  assert!(matches!(
    dec.next_cmd_into_limited(&mut cursor, &mut cmd, CmdLimit::UNAUTH),
    Err(Error::Length)
  ));
}

#[test]
fn direct_core_arg_helpers_parse_hello_and_auth() {
  let hello = CmdArgLi::from_inline(b"hElLo 3 AUTH alice secret SETNAME c1").unwrap();
  assert_eq!(
    hello.parse_hello_args().unwrap(),
    HelloArg {
      version: Some(RespVersion::Resp3),
      auth: Some(AuthPair {
        user: b"alice",
        pass: b"secret",
      }),
      setname: Some(b"c1"),
    }
  );
  let auth = CmdArgLi::from_arg_li(vec![CmdArg::Borrowed(b"aUtH"), CmdArg::Borrowed(b"tok")]);
  assert_eq!(
    auth.parse_auth_args().unwrap(),
    AuthArg {
      user: None,
      pass: b"tok",
    }
  );
}

#[test]
fn leading_spaces_before_multibulk_decode_as_resp_even_when_split() {
  let wire = b"  \t*1\r\n$4\r\nPING\r\n\t *2\r\n$3\r\nGET\r\n$1\r\nk\r\n";
  for step in [1, 2, 3, 5, 64] {
    assert_eq!(
      decode_compacted(wire, step),
      vec![vec![b"PING".to_vec()], vec![b"GET".to_vec(), b"k".to_vec()]],
      "step={step}"
    );
  }
}

#[test]
fn gv7_21_custom_max_bulk_enforced_across_split_pending_state() {
  assert_eq!(CmdLimit::DEFAULT.max_bulk, MAX_BULK_LEN);
  assert_eq!(MAX_BULK_LEN, 16 * 1024 * 1024);

  let limit = CmdLimit {
    max_bulk: 64,
    ..CmdLimit::DEFAULT
  };
  let mut cursor = RequestCursor::new();
  let mut cmd = CmdArgLi::new();

  // Split mid-command (`SET` + key complete, value bulk header arrives in second chunk)
  // so `PendingState::collect_remaining_spans` validates against `limit.max_bulk`.
  let ok_wire = format!(
    "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$64\r\n{}\r\n",
    "x".repeat(64)
  );
  let mut dec = RequestDecoder::new(&ok_wire.as_bytes()[..16]);
  assert!(matches!(
    dec.next_cmd_into_limited(&mut cursor, &mut cmd, limit),
    Err(Error::Incomplete)
  ));
  let mut dec = RequestDecoder::new(ok_wire.as_bytes());
  assert!(matches!(
    dec.next_cmd_into_limited(&mut cursor, &mut cmd, limit),
    Ok(true)
  ));
  assert_eq!(cmd.arg_li().len(), 3);
  assert_eq!(cmd.arg_li()[2].as_bytes().len(), 64);

  cursor.reset();
  cmd.clear();
  let bad_wire = b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$65\r\n";
  let mut dec = RequestDecoder::new(&bad_wire[..16]);
  assert!(matches!(
    dec.next_cmd_into_limited(&mut cursor, &mut cmd, limit),
    Err(Error::Incomplete)
  ));
  let mut dec = RequestDecoder::new(bad_wire);
  assert!(matches!(
    dec.next_cmd_into_limited(&mut cursor, &mut cmd, limit),
    Err(Error::Length)
  ));
}
