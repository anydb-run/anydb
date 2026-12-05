use anydb_int::{
  ExtInt, ExtIntError, Int8, Int16, Int32, Int64, Int128, Uint8, Uint16, Uint32, Uint64, Uint128,
};

fn assert_round_trip<T: ExtInt>(text: &str, value: T) {
  assert_eq!(T::parse_text(text), Ok(value));
  assert_eq!(value.to_string(), text);
}

#[test]
fn checked_arithmetic_reports_overflow() {
  assert_eq!(Int8::new(127).checked_add(Int8::new(1)), None);
  assert_eq!(Int8::new(-128).checked_sub(Int8::new(1)), None);
  assert_eq!(Uint8::new(255).checked_add(Uint8::new(1)), None);
  assert_eq!(Uint8::new(0).checked_sub(Uint8::new(1)), None);
  assert_eq!(Int16::new(i16::MAX).checked_add(Int16::new(1)), None);
  assert_eq!(Int32::new(i32::MIN).checked_sub(Int32::new(1)), None);
  assert_eq!(Int64::new(i64::MAX).checked_mul(Int64::new(2)), None);
  assert_eq!(
    Int128::new(i128::MAX).try_add(Int128::new(1)),
    Err(ExtIntError::OutOfRange)
  );
  assert_eq!(
    Uint128::new(u128::MAX).try_mul(Uint128::new(2)),
    Err(ExtIntError::OutOfRange)
  );
}

#[test]
fn checked_neg_rejects_unsigned_nonzero() {
  assert_eq!(Int8::new(-128).checked_neg(), None);
  assert_eq!(Int8::new(7).checked_neg(), Some(Int8::new(-7)));
  assert_eq!(Int16::new(-128).checked_neg(), Some(Int16::new(128)));
  assert_eq!(Uint8::new(0).checked_neg(), Some(Uint8::new(0)));
  assert_eq!(Uint8::new(1).checked_neg(), None);
}

#[test]
fn division_and_remainder_avoid_overflow_trap() {
  assert_eq!(
    Int8::new(1).try_div(Int8::new(0)),
    Err(ExtIntError::DivisionByZero)
  );
  assert_eq!(
    Int8::new(-128).try_div(Int8::new(-1)),
    Err(ExtIntError::OutOfRange)
  );
  assert_eq!(
    Int8::new(-128).checked_rem(Int8::new(-1)),
    Some(Int8::new(0))
  );
  assert_eq!(Int8::new(-7).checked_div(Int8::new(2)), Some(Int8::new(-3)));
  assert_eq!(
    Int16::new(i16::MIN).try_div(Int16::new(-1)),
    Err(ExtIntError::OutOfRange)
  );
  assert_eq!(
    Int16::new(i16::MIN).checked_rem(Int16::new(-1)),
    Some(Int16::new(0))
  );
  assert_eq!(
    Uint8::new(255).checked_rem(Uint8::new(10)),
    Some(Uint8::new(5))
  );
}

#[test]
fn shift_checks_width_and_sign() {
  assert_eq!(Uint8::new(1).checked_shl(7), Some(Uint8::new(128)));
  assert_eq!(Uint8::new(1).checked_shl(8), None);
  assert_eq!(Int8::new(-8).checked_shr(1), Some(Int8::new(-4)));
  assert_eq!(Uint8::new(128).checked_shr(7), Some(Uint8::new(1)));
  assert_eq!(Int64::new(1).checked_shl(63), Some(Int64::new(i64::MIN)));
  assert_eq!(Int64::new(1).checked_shl(64), None);
  assert_eq!(Int64::new(-8).checked_shr(1), Some(Int64::new(-4)));
}

#[test]
fn bit_operation_keeps_full_mask() {
  assert_eq!(
    Uint8::new(0b1010).bit_and(Uint8::new(0b0110)),
    Uint8::new(0b0010)
  );
  assert_eq!(
    Uint8::new(0b1010).bit_or(Uint8::new(0b0110)),
    Uint8::new(0b1110)
  );
  assert_eq!(
    Uint8::new(0b1010).bit_xor(Uint8::new(0b0110)),
    Uint8::new(0b1100)
  );
  assert_eq!(Uint8::new(0b1010).bit_not(), Uint8::new(0b1111_0101));
  assert_eq!(Int16::new(0).bit_not(), Int16::new(-1));
}

#[test]
fn text_parse_trims_and_checks_bound() {
  assert_eq!(Int8::parse_text(" \t-128\n"), Ok(Int8::new(-128)));
  assert_eq!(Int8::parse_text("+7"), Ok(Int8::new(7)));
  assert_eq!(Int8::parse_text("128"), Err(ExtIntError::OutOfRange));
  assert_eq!(Int8::parse_text(""), Err(ExtIntError::InvalidInput));
  assert_eq!(Int8::parse_text("-"), Err(ExtIntError::InvalidInput));
  assert_eq!(Int8::parse_text("1_0"), Err(ExtIntError::InvalidInput));
  assert_eq!(Uint8::parse_text("-1"), Err(ExtIntError::InvalidInput));
  assert_eq!(Uint8::parse_text("256"), Err(ExtIntError::OutOfRange));
  assert_eq!(Int16::parse_text("-32768"), Ok(Int16::new(i16::MIN)));
  assert_eq!(Int16::parse_text("32768"), Err(ExtIntError::OutOfRange));
  assert_eq!(Int32::parse_text("2147483647"), Ok(Int32::new(i32::MAX)));
  assert_eq!(
    Int64::parse_text("-9223372036854775808"),
    Ok(Int64::new(i64::MIN))
  );
  assert_eq!(
    Int128::parse_text(&i128::MIN.to_string()),
    Ok(Int128::new(i128::MIN))
  );
  assert_eq!(
    Uint128::parse_text(&u128::MAX.to_string()),
    Ok(Uint128::new(u128::MAX))
  );
}

#[test]
fn text_format_is_exact() {
  assert_eq!(Int8::new(-42).to_string(), "-42");
  assert_eq!(Uint8::new(0).to_string(), "0");
  assert_eq!(Int16::new(i16::MIN).to_string(), i16::MIN.to_string());
  assert_eq!(Int32::new(i32::MAX).to_string(), i32::MAX.to_string());
  assert_eq!(Int64::new(i64::MIN).to_string(), i64::MIN.to_string());
  assert_eq!(Int128::new(i128::MIN).to_string(), i128::MIN.to_string());
  assert_eq!(Uint128::new(u128::MAX).to_string(), u128::MAX.to_string());
  assert_eq!(format!("{}", Int8::new(5)), "5");
}

#[test]
fn binary_codec_is_fixed_width_big_endian() {
  let mut pair = [0_u8; 2];
  assert_eq!(Int16::new(-2).encode_be(&mut pair), Ok(()));
  assert_eq!(pair, [0xFF, 0xFE]);
  assert_eq!(Int16::decode_be(&pair), Ok(Int16::new(-2)));
  assert_eq!(Uint16::new(0x1234).encode_be(&mut pair), Ok(()));
  assert_eq!(pair, [0x12, 0x34]);
  assert_eq!(Uint16::decode_be(&pair), Ok(Uint16::new(0x1234)));
  assert_eq!(
    Uint16::decode_be(&pair[..1]),
    Err(ExtIntError::InvalidInput)
  );
  assert_eq!(
    Uint16::new(1).encode_be(&mut [0_u8; 1]),
    Err(ExtIntError::BufferTooSmall)
  );

  let mut quad = [0_u8; 4];
  assert_eq!(Int32::new(-2).encode_be(&mut quad), Ok(()));
  assert_eq!(quad, [0xFF, 0xFF, 0xFF, 0xFE]);
  assert_eq!(Int32::decode_be(&quad), Ok(Int32::new(-2)));

  let mut wide = [0_u8; 16];
  assert_eq!(Int128::new(-2).encode_be(&mut wide), Ok(()));
  assert_eq!(Int128::decode_be(&wide), Ok(Int128::new(-2)));
}

#[test]
fn conversion_checks_every_bound() {
  assert_eq!(Int8::from_i128(128), Err(ExtIntError::OutOfRange));
  assert_eq!(Uint8::from_i128(-1), Err(ExtIntError::OutOfRange));
  assert_eq!(Uint8::from_u128(256), Err(ExtIntError::OutOfRange));
  assert_eq!(
    Int16::from_i128(i128::from(i16::MAX) + 1),
    Err(ExtIntError::OutOfRange)
  );
  assert_eq!(
    Int32::from_u128(u128::from(u32::MAX) + 1),
    Err(ExtIntError::OutOfRange)
  );
  assert_eq!(
    Int64::from_i128(i128::from(i64::MIN) - 1),
    Err(ExtIntError::OutOfRange)
  );
  assert_eq!(Uint128::from_i128(-1), Err(ExtIntError::OutOfRange));
  assert_eq!(Uint128::new(u128::MAX).to_i128(), None);
  assert_eq!(Uint128::new(u128::MAX).to_u128(), Some(u128::MAX));
  assert_eq!(Uint8::new(255).to_i128(), Some(255));
  assert_eq!(Int8::new(-1).to_u128(), None);
}

#[test]
fn every_width_text_round_trip() {
  assert_round_trip("-128", Int8::new(i8::MIN));
  assert_round_trip("127", Int8::new(i8::MAX));
  assert_round_trip("255", Uint8::new(u8::MAX));
  assert_round_trip("-32768", Int16::new(i16::MIN));
  assert_round_trip("65535", Uint16::new(u16::MAX));
  assert_round_trip("-2147483648", Int32::new(i32::MIN));
  assert_round_trip("4294967295", Uint32::new(u32::MAX));
  assert_round_trip("-9223372036854775808", Int64::new(i64::MIN));
  assert_round_trip("18446744073709551615", Uint64::new(u64::MAX));
  assert_round_trip(&i128::MIN.to_string(), Int128::new(i128::MIN));
  assert_round_trip(&u128::MAX.to_string(), Uint128::new(u128::MAX));
}

#[test]
fn invalid_suffix_wins_over_overflow_classification() {
  // Malformed text must keep the same error regardless of how many leading
  // digits precede the invalid byte.
  for text in [
    "128abc",
    "9999999999999999999999999999999999999999abc",
    "1000000000000000000000000000000000000000.5",
    "340282366920938463463374607431768211456xyz",
    "340282366920938463463374607431768211455xyz",
  ] {
    assert_eq!(
      Int128::parse_text(text),
      Err(ExtIntError::InvalidInput),
      "{text}"
    );
  }
  // A pure digit overflow still reports `OutOfRange`.
  assert_eq!(
    Uint128::parse_text("340282366920938463463374607431768211456"),
    Err(ExtIntError::OutOfRange)
  );
  assert_eq!(
    Uint128::parse_text("9999999999999999999999999999999999999999"),
    Err(ExtIntError::OutOfRange)
  );
  assert_eq!(
    Uint128::parse_text(&u128::MAX.to_string()),
    Ok(Uint128::new(u128::MAX))
  );
}

#[test]
fn parse_ignores_leading_zero_and_folds_wide_chunk() {
  assert_eq!(
    Uint8::parse_text("000000000000000000000000000255"),
    Ok(Uint8::new(255))
  );
  assert_eq!(Uint128::parse_text("000"), Ok(Uint128::new(0)));
  assert_eq!(
    Uint64::parse_text("18446744073709551616"),
    Err(ExtIntError::OutOfRange)
  );
  assert_eq!(
    Uint128::parse_text("18446744073709551616"),
    Ok(Uint128::new(u64::MAX as u128 + 1))
  );
  assert_eq!(
    Uint128::parse_text("0000000000000000000018446744073709551616"),
    Ok(Uint128::new(1_u128 << 64))
  );
  // 38 significant digits exercise the 19-digit chunk fold without overflow.
  let wide = "12345678901234567890123456789012345678";
  assert_eq!(Uint128::parse_text(wide).unwrap().to_string(), wide);
}

#[test]
fn display_honours_width_alignment_fill_and_sign() {
  assert_eq!(format!("{:05}", Int8::new(7)), "00007");
  assert_eq!(format!("{:+}", Int8::new(7)), "+7");
  assert_eq!(format!("{:>6}", Uint32::new(42)), "    42");
  assert_eq!(format!("{:<6}|", Uint32::new(42)), "42    |");
  assert_eq!(format!("{:^6}", Int8::new(-3)), "  -3  ");
  assert_eq!(format!("{:>7}", Int16::new(-32768)), " -32768");
}

#[test]
fn memcomparable_encoding_preserves_value_order() {
  let signed = [i8::MIN, -100, -1, 0, 1, 100, i8::MAX];
  let mut prev = [0_u8; 1];
  for (idx, value) in signed.into_iter().enumerate() {
    let mut buf = [0_u8; 1];
    Int8::new(value).encode_memcmp(&mut buf).unwrap();
    if idx > 0 {
      assert!(prev < buf, "{prev:?} !< {buf:?}");
    }
    assert_eq!(Int8::decode_memcmp(&buf), Ok(Int8::new(value)));
    prev = buf;
  }

  let unsigned = [0_u8, 1, 127, 128, 255];
  let mut prev = [0_u8; 1];
  for (idx, value) in unsigned.into_iter().enumerate() {
    let mut buf = [0_u8; 1];
    Uint8::new(value).encode_memcmp(&mut buf).unwrap();
    if idx > 0 {
      assert!(prev < buf);
    }
    assert_eq!(Uint8::decode_memcmp(&buf), Ok(Uint8::new(value)));
    prev = buf;
  }

  let mut pair = [0_u8; 2];
  Int16::new(-1).encode_memcmp(&mut pair).unwrap();
  assert_eq!(pair, [0x7F, 0xFF]);
  assert_eq!(Int16::decode_memcmp(&pair), Ok(Int16::new(-1)));
  assert_eq!(
    Int16::decode_memcmp(&pair[..1]),
    Err(ExtIntError::InvalidInput)
  );

  let mut wide = [0_u8; 16];
  Int128::new(-2).encode_memcmp(&mut wide).unwrap();
  assert_eq!(&wide[..1], &[0x7F]);
  assert_eq!(Int128::decode_memcmp(&wide), Ok(Int128::new(-2)));
  assert_eq!(
    Int128::decode_memcmp(&wide[..15]),
    Err(ExtIntError::InvalidInput)
  );
}
