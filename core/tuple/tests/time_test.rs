//! Row v2 integer widths, `Duration` payloads and packed MySQL `Time`.

use anydb_tuple::{
  MyTime, decode_duration, decode_my_time, decode_v2_i64, decode_v2_u64, encode_duration,
  encode_my_time, encode_v2_i64, encode_v2_u64,
};

type TestResult = Result<(), anydb_tuple::Error>;

#[test]
fn v2_integer_uses_the_minimal_width() -> TestResult {
  let signed_li: [(i64, &[u8]); 6] = [
    (0, &[0x00]),
    (-1, &[0xFF]),
    (127, &[0x7F]),
    (-128, &[0x80]),
    (128, &[0x80, 0x00]),
    (32_768, &[0x00, 0x80, 0x00, 0x00]),
  ];
  for (value, expected) in signed_li {
    let mut raw = Vec::new();
    encode_v2_i64(value, &mut raw);
    assert_eq!(raw, expected, "{value}");
    assert_eq!(decode_v2_i64(&raw)?, value);
  }

  let unsigned_li: [(u64, &[u8]); 4] = [
    (0, &[0x00]),
    (255, &[0xFF]),
    (256, &[0x00, 0x01]),
    (u32::MAX as u64 + 1, &[0, 0, 0, 0, 1, 0, 0, 0]),
  ];
  for (value, expected) in unsigned_li {
    let mut raw = Vec::new();
    encode_v2_u64(value, &mut raw);
    assert_eq!(raw, expected, "{value}");
    assert_eq!(decode_v2_u64(&raw)?, value);
  }
  Ok(())
}

#[test]
fn v2_integer_rejects_corrupt_width() {
  assert!(decode_v2_i64(&[1, 2, 3]).is_err());
  assert!(decode_v2_u64(&[1, 2, 3, 4, 5]).is_err());
}

#[test]
fn duration_uses_the_minimal_signed_width() -> TestResult {
  let mut positive = Vec::new();
  encode_duration(1_500, &mut positive);
  assert_eq!(positive, [0xDC, 0x05]);
  assert_eq!(decode_duration(&positive)?, 1_500);

  let mut negative = Vec::new();
  encode_duration(-1_500, &mut negative);
  assert_eq!(negative, [0x24, 0xFA]);
  assert_eq!(decode_duration(&negative)?, -1_500);
  Ok(())
}

#[test]
fn my_time_matches_tikv_packed_u64() -> TestResult {
  let time = MyTime {
    year: 2020,
    month: 2,
    day: 2,
    hour: 0,
    minute: 0,
    second: 0,
    micro: 0,
  };
  assert_eq!(time.pack(), 0x19A5_8400_0000_0000);
  assert_eq!(MyTime::unpack(time.pack()), time);

  let stamped = MyTime {
    year: 2023,
    month: 11,
    day: 14,
    hour: 22,
    minute: 13,
    second: 20,
    micro: 123_456,
  };
  assert_eq!(stamped.pack(), 0x19B1_9D63_5401_E240);
  assert_eq!(MyTime::unpack(stamped.pack()), stamped);

  let mut raw = Vec::new();
  encode_my_time(stamped, &mut raw);
  assert_eq!(raw.len(), 8);
  assert_eq!(decode_my_time(&raw)?, stamped);
  Ok(())
}

#[test]
fn my_time_zero_is_the_empty_payload() -> TestResult {
  assert_eq!(MyTime::ZERO.pack(), 0);
  assert_eq!(MyTime::unpack(0), MyTime::ZERO);
  let mut raw = Vec::new();
  encode_my_time(MyTime::ZERO, &mut raw);
  assert_eq!(raw, [0x00]);
  assert_eq!(decode_my_time(&raw)?, MyTime::ZERO);
  Ok(())
}
