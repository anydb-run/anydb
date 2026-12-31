use core::fmt::{self, Write as _};

use byte_hex::{
  Error, combine_utf16_surrogate, decode_hex_array, decode_hex4, encode_hex_32,
  encode_hex_into_fixed, encode_hex_slice, fmt_hex, hex_digit, hex_pair, hex_pair_upper,
  write_hex_fmt,
};

struct FixedSink {
  buf: [u8; 64],
  len: usize,
}

impl FixedSink {
  fn new() -> Self {
    Self {
      buf: [0; 64],
      len: 0,
    }
  }
}

impl fmt::Write for FixedSink {
  fn write_str(&mut self, s: &str) -> fmt::Result {
    let bytes = s.as_bytes();
    let end = self.len.checked_add(bytes.len()).ok_or(fmt::Error)?;
    if end > self.buf.len() {
      return Err(fmt::Error);
    }
    self.buf[self.len..end].copy_from_slice(bytes);
    self.len = end;
    Ok(())
  }
}

#[test]
fn core_encoding_helpers_work_without_alloc() {
  let digest = [0xab_u8; 32];
  let encoded = encode_hex_32(&digest);
  assert_eq!(decode_hex_array::<32>(&encoded), Some(digest));
  assert_eq!(decode_hex_array::<31>(&encoded), None);
  assert_eq!(decode_hex_array::<32>(&encoded[..63]), None);

  let mut fixed = [0_u8; 6];
  assert_eq!(
    encode_hex_into_fixed(&[0x00, 0xab, 0xff], &mut fixed),
    Some(6)
  );
  assert_eq!(&fixed, b"00abff");
  assert_eq!(encode_hex_into_fixed(&[0x00, 0xab], &mut [0_u8; 3]), None);
  assert_eq!(encode_hex_slice(&[0xde, 0xad], &mut [0_u8; 4]), Some(4));
  assert_eq!(hex_pair(0x7f), *b"7f");
  assert_eq!(hex_pair_upper(0x7f), *b"7F");
  assert_eq!(hex_pair_upper(0x00), *b"00");
  assert_eq!(hex_pair_upper(0xff), *b"FF");

  for byte in 0..=u8::MAX {
    let expected = char::from(byte).to_digit(16).map(|digit| digit as u8);
    assert_eq!(hex_digit(byte), expected);
  }

  let mut pos = 1;
  assert_eq!(decode_hex4(b"x12ABz", &mut pos), Some(0x12ab));
  assert_eq!(pos, 5);
  assert_eq!(decode_hex4(b"12", &mut pos), None);
  assert_eq!(combine_utf16_surrogate(0xd83d, 0xde00), Some('\u{1f600}'));
  assert_eq!(combine_utf16_surrogate(0xd83d, 0x0041), None);

  let mut sink = FixedSink::new();
  assert!(write_hex_fmt(b"\x00\xff\x10", &mut sink).is_ok());
  assert_eq!(&sink.buf[..sink.len], b"00ff10");

  let mut fmt_sink = FixedSink::new();
  assert!(write!(fmt_sink, "{}", HexDisplay(&[0x12, 0x34])).is_ok());
  assert_eq!(&fmt_sink.buf[..fmt_sink.len], b"1234");
}

struct HexDisplay<'a>(&'a [u8]);

impl fmt::Display for HexDisplay<'_> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt_hex(self.0, f)
  }
}

#[test]
fn error_display_is_available_without_alloc() {
  let mut buf = FixedSink::new();
  assert!(write!(buf, "{}", Error::OddLength).is_ok());
  assert_eq!(&buf.buf[..buf.len], b"odd number of hexadecimal digits");
}
