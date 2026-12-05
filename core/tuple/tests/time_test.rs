//! Row v2 integer widths, `Duration` payloads and packed MySQL `Time`.

use anydb_tuple::{
  Error, MyTime, decode_duration, decode_my_time, decode_v2_i64, decode_v2_u64, encode_duration,
  encode_my_time, encode_v2_i64, encode_v2_u64,
};

type TestResult = Result<(), Error>;

/// Builds the TiKV chunk `Time(u64)` layout with zero `fsp` bits.
const fn pack_chunk(time: MyTime) -> u64 {
  ((time.year as u64) << 50)
    | ((time.month as u64) << 46)
    | ((time.day as u64) << 41)
    | ((time.hour as u64) << 36)
    | ((time.minute as u64) << 30)
    | ((time.second as u64) << 24)
    | ((time.micro as u64) << 4)
}

fn civil(year: u32, month: u32, day: u32) -> MyTime {
  MyTime {
    year,
    month,
    day,
    ..MyTime::default()
  }
}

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
  let mut raw = Vec::new();
  encode_my_time(time, &mut raw);
  assert_eq!(raw, 0x19A5_8400_0000_0000_u64.to_le_bytes());
  assert_eq!(decode_my_time(&raw)?, time);

  let stamped = MyTime {
    year: 2023,
    month: 11,
    day: 14,
    hour: 22,
    minute: 13,
    second: 20,
    micro: 123_456,
  };
  let mut raw = Vec::new();
  encode_my_time(stamped, &mut raw);
  assert_eq!(raw, 0x19B1_9D63_5401_E240_u64.to_le_bytes());
  assert_eq!(raw.len(), 8);
  assert_eq!(decode_my_time(&raw)?, stamped);
  Ok(())
}

#[test]
fn my_time_zero_is_the_empty_payload() -> TestResult {
  let zero = MyTime::default();
  let mut raw = Vec::new();
  encode_my_time(zero, &mut raw);
  assert_eq!(raw, [0x00]);
  assert_eq!(decode_my_time(&raw)?, zero);
  Ok(())
}

#[test]
fn my_time_unpack_matches_the_row_v2_layout() {
  assert_eq!(MyTime::unpack(0), MyTime::default());
  let stamped = MyTime {
    year: 2023,
    month: 11,
    day: 14,
    hour: 22,
    minute: 13,
    second: 20,
    micro: 123_456,
  };
  assert_eq!(MyTime::unpack(0x19B1_9D63_5401_E240), stamped);
}

#[test]
fn chunk_pack_decodes_the_time_layout() {
  let stamped = MyTime {
    year: 2024,
    month: 2,
    day: 29,
    hour: 23,
    minute: 59,
    second: 58,
    micro: 123_456,
  };
  assert_eq!(MyTime::unpack_chunk_bits(pack_chunk(stamped)), stamped);
  assert_eq!(MyTime::unpack_chunk_bits(0), MyTime::default());

  let saturated = MyTime::unpack_chunk_bits(u64::MAX);
  assert_eq!(saturated.year, 0x3FFF);
  assert_eq!(saturated.month, 0x0F);
  assert_eq!(saturated.day, 0x1F);
  assert_eq!(saturated.hour, 0x1F);
  assert_eq!(saturated.minute, 0x3F);
  assert_eq!(saturated.second, 0x3F);
  assert_eq!(saturated.micro, 0xF_FFFF);
}

#[test]
fn unix_day_tracks_the_civil_calendar() -> TestResult {
  let case_li = [
    (civil(1970, 1, 1), 0),
    (civil(1970, 1, 2), 1),
    (civil(1969, 12, 31), -1),
    (civil(2000, 2, 29), 11_016),
    (civil(2024, 2, 29), 19_782),
  ];
  for (time, expected) in case_li {
    assert_eq!(time.to_unix_day()?, expected, "{time:?}");
  }
  Ok(())
}

#[test]
fn unix_day_rejects_invalid_calendar_fields() {
  let invalid_li = [
    civil(0, 1, 1),
    civil(2024, 0, 1),
    civil(2024, 13, 1),
    civil(2024, 2, 30),
    civil(2023, 2, 29),
    civil(1900, 2, 29),
    civil(2024, 4, 31),
    MyTime {
      hour: 24,
      ..civil(2024, 1, 1)
    },
    MyTime {
      minute: 60,
      ..civil(2024, 1, 1)
    },
    MyTime {
      second: 60,
      ..civil(2024, 1, 1)
    },
    MyTime {
      micro: 1_000_000,
      ..civil(2024, 1, 1)
    },
  ];
  for time in invalid_li {
    assert!(
      matches!(time.to_unix_day(), Err(Error::Temporal(_))),
      "{time:?}"
    );
    assert!(
      matches!(time.to_unix_micro(), Err(Error::Temporal(_))),
      "{time:?}"
    );
  }
}

#[test]
fn unix_micro_tracks_subsecond_precision() -> TestResult {
  let case_li = [
    (civil(1970, 1, 1), 0_i64),
    (
      MyTime {
        second: 1,
        micro: 1,
        ..civil(1970, 1, 1)
      },
      1_000_001,
    ),
    (
      MyTime {
        year: 1969,
        month: 12,
        day: 31,
        hour: 23,
        minute: 59,
        second: 59,
        micro: 999_999,
      },
      -1,
    ),
    (
      MyTime {
        year: 2024,
        month: 2,
        day: 29,
        hour: 12,
        minute: 34,
        second: 56,
        micro: 789_012,
      },
      19_782 * 86_400_000_000 + (12 * 3_600 + 34 * 60 + 56) * 1_000_000 + 789_012,
    ),
  ];
  for (time, expected) in case_li {
    assert_eq!(time.to_unix_micro()?, expected, "{time:?}");
  }
  Ok(())
}
