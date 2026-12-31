use pg_bytea::{decode, decode_hex, decode_owned, encode, encode_hex, error::Error, write};

#[test]
fn all_octet_and_append() {
  let raw: Vec<_> = (0..=255).collect();
  let expected: String = raw.iter().map(|b| format!("{b:02x}")).collect();
  assert_eq!(encode_hex(&raw), expected);
  assert_eq!(decode_hex(expected.as_bytes()).unwrap(), raw);
  let mut buf = vec![77];
  write(&raw, &mut buf);
  assert_eq!(&buf[1..], format!(r"\x{expected}").as_bytes());
  assert_eq!(decode_owned(&buf[1..]).unwrap(), raw);
  assert_eq!(
    decode_owned(encode(&raw).to_ascii_uppercase().as_bytes()).unwrap(),
    raw
  );
  assert_eq!(encode(&[]), r"\x");
}

#[test]
fn borrowed_and_reused() {
  let plain = b"abc\xff";
  let mut buf = Vec::with_capacity(32);
  let ptr = buf.as_ptr();
  assert_eq!(decode(plain, &mut buf).unwrap().as_ptr(), plain.as_ptr());
  assert_eq!(decode(br"hi\000\\\377!", &mut buf).unwrap(), b"hi\0\\\xff!");
  assert_eq!(decode(br"\x00Ab", &mut buf).unwrap().as_ptr(), ptr);
  assert_eq!(decode(br"\x", &mut buf).unwrap(), b"");
  assert_eq!(decode_owned(br"\\x12").unwrap(), br"\x12");
}

#[test]
fn prefixed_whitespace_between_pairs() {
  let mut buf = Vec::new();
  for ws in [' ', '\t', '\r', '\n'] {
    for raw in [
      format!("\\x{ws}4142"),
      format!("\\x4142{ws}"),
      format!("\\x41{ws}42"),
      format!("\\x{ws}41{ws}42{ws}"),
      format!("\\X{ws}41{ws}42{ws}"),
    ] {
      assert_eq!(decode(raw.as_bytes(), &mut buf).unwrap(), [0x41, 0x42]);
      assert_eq!(decode_owned(raw.as_bytes()).unwrap(), [0x41, 0x42]);
    }
    for bad in [format!("\\x4{ws}1"), format!("\\x41{ws}4{ws}2")] {
      assert_eq!(decode(bad.as_bytes(), &mut buf), Err(Error::Digit));
      assert!(buf.is_empty());
    }
  }
  assert_eq!(decode(br"\x4", &mut buf), Err(Error::OddLength));
  assert!(buf.is_empty());
  assert_eq!(decode(br"\x414", &mut buf), Err(Error::OddLength));
  assert!(buf.is_empty());
  assert_eq!(decode(br"\x41gg", &mut buf), Err(Error::Digit));
  assert!(buf.is_empty());
  assert_eq!(decode(b"\\x4 ", &mut buf), Err(Error::Digit));
  assert!(buf.is_empty());
  assert_eq!(decode_hex(b"41 42 43"), Err(Error::Digit));
}

#[test]
fn reject_and_clear() {
  let mut buf = vec![9];
  for bad in [
    br"\400".as_slice(),
    br"\777",
    br"a\1",
    br"a\01",
    br"a\",
    br"x\0a0",
    br"x\008",
  ] {
    assert_eq!(decode(bad, &mut buf), Err(Error::Escape));
    assert!(buf.is_empty());
  }
  assert_eq!(decode(br"\x0", &mut buf), Err(Error::OddLength));
  assert_eq!(decode(br"\x00ffgg", &mut buf), Err(Error::Digit));
  assert!(buf.is_empty());
  for byte in 0..=u8::MAX {
    for pair in [[byte, b'1'], [b'F', byte]] {
      assert_eq!(decode_hex(&pair).is_ok(), byte.is_ascii_hexdigit());
    }
  }
}

#[test]
fn octal_range() {
  for v in 0..512 {
    let raw = format!("\\{v:03o}");
    assert_eq!(
      decode_owned(raw.as_bytes()).ok(),
      u8::try_from(v).ok().map(|b| vec![b])
    );
  }
}

#[test]
fn dense_escape_transition_and_invalid_suffix() {
  let mut raw = br"\000\377\\".repeat(2048);
  let mut expected = b"\0\xff\\".repeat(2048);
  raw.extend_from_slice(br"z\012tail");
  expected.extend_from_slice(b"z\ntail");
  let mut scratch = Vec::new();
  assert_eq!(decode(&raw, &mut scratch).unwrap(), expected);
  raw.extend_from_slice(br"\377\78");
  assert_eq!(decode(&raw, &mut scratch), Err(Error::Escape));
  assert!(scratch.is_empty());
}

#[test]
fn append_across_hex_block_boundary() {
  let raw: Vec<u8> = (0..=255).rev().collect();
  let expected: String = raw.iter().map(|b| format!("{b:02x}")).collect();
  for len in 0..=raw.len() {
    let mut buf = vec![255];
    write(&raw[..len], &mut buf);
    assert_eq!(&buf[..3], b"\xff\\x");
    assert_eq!(&buf[3..], &expected.as_bytes()[..2 * len]);
  }
}

#[test]
fn append_to_string() {
  let mut out = String::from("字节 ");
  pg_bytea::append_hex(&[0, 255, 16], &mut out);
  assert_eq!(out, "字节 00ff10");
}

#[test]
fn streaming_and_single_digits() {
  for byte in 0..=255 {
    assert_eq!(
      pg_bytea::hex_digit(byte).map(u32::from),
      char::from(byte).to_digit(16)
    );
  }
  let input: Vec<_> = (0..=255).cycle().take(1025).collect();
  for len in [0, 1, 255, 256, 257, 1025] {
    let mut out = Vec::new();
    pg_bytea::write_hex_to(&input[..len], &mut out).unwrap();
    assert_eq!(out, pg_bytea::encode_hex(&input[..len]).as_bytes());
  }
  assert!(pg_bytea::write_hex_to(&input, &mut &mut [0; 3][..]).is_err());
}
