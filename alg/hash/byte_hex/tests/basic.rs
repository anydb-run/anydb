#![cfg(feature = "std")]

use byte_hex::{
  Error, append_hex, decode_hex, decode_hex_array, decode_hex_into, encode_hex, encode_hex_32,
  encode_hex_into_fixed, encode_hex_slice, hex_digit, hex_pair, hex_pair_upper, write_hex_fmt,
  write_hex_to,
};

#[test]
fn round_trips_every_octet() {
  let raw: Vec<u8> = (0..=255).collect();
  let expected: String = raw.iter().map(|byte| format!("{byte:02x}")).collect();
  assert_eq!(encode_hex(&raw), expected);
  assert_eq!(decode_hex(expected.as_bytes()).ok(), Some(raw));
  let mut appended = String::from("prefix ");
  append_hex(&[0, 255, 16], &mut appended);
  assert_eq!(appended, "prefix 00ff10");
}

#[test]
fn rejects_odd_length_and_non_digits() {
  let mut out = vec![9];
  assert_eq!(decode_hex_into(b"0", &mut out), Err(Error::OddLength));
  assert_eq!(decode_hex_into(b"00ffgg", &mut out), Err(Error::Digit));
  assert!(out.is_empty());
  for byte in 0..=u8::MAX {
    let expected = char::from(byte).to_digit(16).map(|digit| digit as u8);
    assert_eq!(hex_digit(byte), expected);
  }
}

#[test]
fn stack_helpers_and_streaming() {
  let digest = [0xab_u8; 32];
  let encoded = encode_hex_32(&digest);
  assert_eq!(decode_hex_array::<32>(&encoded), Some(digest));
  assert_eq!(decode_hex_array::<31>(&encoded), None);
  assert_eq!(decode_hex_array::<32>(&encoded[..63]), None);

  let input: Vec<_> = (0..=255).cycle().take(1025).collect();
  for len in [0, 1, 255, 256, 257, 1025] {
    let mut out = Vec::new();
    assert!(write_hex_to(&input[..len], &mut out).is_ok());
    assert_eq!(out, encode_hex(&input[..len]).as_bytes());
  }
  assert!(write_hex_to(&input, &mut &mut [0_u8; 3][..]).is_err());

  assert_eq!(hex_pair(0xab), *b"ab");
  assert_eq!(hex_pair_upper(0xab), *b"AB");
  assert_eq!(hex_pair_upper(0x00), *b"00");
  assert_eq!(hex_pair_upper(0x9a), *b"9A");
  assert_eq!(hex_pair_upper(0xff), *b"FF");
  let mut slice_buf = [0_u8; 6];
  assert_eq!(
    encode_hex_slice(&[0x00, 0xab, 0xff], &mut slice_buf),
    Some(6)
  );
  assert_eq!(&slice_buf, b"00abff");
  assert_eq!(encode_hex_slice(&[0x00, 0xab], &mut [0_u8; 3]), None);

  let mut fixed_buf = [0_u8; 8];
  assert_eq!(
    encode_hex_into_fixed(&[0x12, 0xab, 0xef], &mut fixed_buf),
    Some(6)
  );
  assert_eq!(&fixed_buf[..6], b"12abef");
  assert_eq!(encode_hex_into_fixed(&[0x12, 0xab], &mut [0_u8; 3]), None);

  let mut sink = String::new();
  assert!(write_hex_fmt(&input[..100], &mut sink).is_ok());
  assert_eq!(sink, encode_hex(&input[..100]));
}
