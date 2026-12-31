use record_boundary::Scanner;

fn csv() -> Scanner {
  Scanner::csv(b',', b'"', b'"')
}

fn check(scanner: Scanner, expected: &[&[u8]]) {
  let raw = expected.concat();
  let mut boundary = Vec::new();
  let mut len = 0;
  for &row in expected {
    len += row.len();
    if row.ends_with(b"\n") {
      boundary.push(len);
    }
  }
  assert_eq!(scanner.clone().split(&raw).collect::<Vec<_>>(), expected);
  // All two-cut partitions include empty chunks at either end.
  for first in 0..=len {
    for second in first..=len {
      let mut scan = scanner.clone();
      let mut hit = Vec::new();
      let mut pos = 0;
      for limit in [first, second, len] {
        while let Some(n) = scan.feed(&raw[pos..limit]) {
          assert!(n != 0);
          pos += n;
          hit.push(pos);
        }
        pos = limit;
      }
      assert_eq!(hit, boundary, "{first}, {second}");
    }
  }
  let mut scan = scanner;
  let mut hit = Vec::new();
  for (i, byte) in raw.chunks(1).enumerate() {
    if let Some(n) = scan.feed(byte) {
      hit.push(i + n);
    }
  }
  assert_eq!(hit, boundary);
}

#[test]
fn arbitrary_chunk_boundary() {
  check(
    csv(),
    &[b"\n", b"1,\"a\nb\",\"c\"\"d\"\r\n", b"ab\"c,\n", b"last"],
  );
  check(csv(), &[b"\r\"a\nb\"\r\n", b",,\n", b"\"x\ny"]);
  check(
    Scanner::csv(b'|', b'\'', b'\\'),
    &[b"a|'b\\'\nc'|d\n", b"'x\\\\'\n", b"raw\xff"],
  );
  check(
    Scanner::text(b'\\'),
    &[b"a\\\nb\n", b"c\\\\\n", b"\r\n", b"d\\"],
  );
}

#[test]
fn no_phantom_row_or_implicit_eof() {
  assert_eq!(csv().split(b"").next(), None);
  assert_eq!(csv().split(b"\n\n").count(), 2);
  let mut scan = csv();
  assert_eq!(scan.feed(b"\"open\n"), None);
  assert_eq!(scan.feed(b"still open\n"), None);
  scan.reset();
  assert_eq!(scan.feed(b"a\n"), Some(2));
  assert_eq!(scan.feed(b"\"a\""), None);
  assert_eq!(scan.feed(b""), None);
  assert_eq!(scan.feed(b"\"b\"\n"), Some(4));
}

#[test]
fn long_fragment() {
  let mut scan = csv();
  assert_eq!(scan.feed(b"\""), None);
  for _ in 0..1024 {
    assert_eq!(scan.feed(&[b'\n'; 1024]), None);
  }
  assert_eq!(scan.feed(b"\"\n"), Some(2));
}

#[test]
fn field_start_survives_chunk_and_carriage_return() {
  check(
    csv(),
    &[b"abc,\r\r\"in\nside\",d\n", b"ab\r\"x\n", b"next\n"],
  );
  check(csv(), &[b"\"a\"\r,\r\"b\nc\"\r\n", b"x,\"end\""]);
  check(csv(), &[b"a,\"1\"x\"\n", b"x\r\r\"y\n"]);
}
