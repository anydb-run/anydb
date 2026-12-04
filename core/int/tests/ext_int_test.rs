use anydb_int::{ExtInt, ExtIntError, Int8, Int128, Uint8, Uint16, Uint32, Uint64, Uint128};

#[test]
fn checked_arithmetic_reports_overflow() {
  assert_eq!(Int8::new(127).checked_add(Int8::new(1)), None);
  assert_eq!(Int8::new(-128).checked_sub(Int8::new(1)), None);
  assert_eq!(Uint8::new(255).checked_add(Uint8::new(1)), None);
  assert_eq!(Uint8::new(0).checked_sub(Uint8::new(1)), None);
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
    Uint8::new(255).checked_rem(Uint8::new(10)),
    Some(Uint8::new(5))
  );
}

#[test]
fn shift_checks_width_and_sign() {
  assert_eq!(Uint8::new(1).checked_shl(7), Some(Uint8::new(128)));
  assert_eq!(Uint8::new(1).checked_shl(8), None);
  assert_eq!(Uint8::new(1).try_shl(8), Err(ExtIntError::InvalidShift));
  assert_eq!(Int8::new(-8).checked_shr(1), Some(Int8::new(-4)));
  assert_eq!(Uint8::new(128).checked_shr(7), Some(Uint8::new(1)));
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
  assert_eq!(
    Int128::parse_text(Int128::MIN_TEXT),
    Ok(Int128::new(i128::MIN))
  );
  assert_eq!(
    Uint128::parse_text(Uint128::MAX_TEXT),
    Ok(Uint128::new(u128::MAX))
  );
}

#[test]
fn text_format_is_zero_copy_and_exact() {
  assert_eq!(Int8::new(-42).text(), "-42");
  assert_eq!(Uint8::new(0).text(), "0");
  assert_eq!(Int128::new(i128::MIN).text(), Int128::MIN_TEXT);
  assert_eq!(Uint128::new(u128::MAX).text(), Uint128::MAX_TEXT);
  assert_eq!(format!("{}", Int8::new(5)), "5");
}

#[test]
fn binary_codec_is_fixed_width_big_endian() {
  let mut buf = [0_u8; 2];
  assert_eq!(Uint16::new(0x1234).encode_be(&mut buf), Ok(()));
  assert_eq!(buf, [0x12, 0x34]);
  assert_eq!(Uint16::decode_be(&buf), Ok(Uint16::new(0x1234)));
  assert_eq!(Uint16::decode_be(&buf[..1]), Err(ExtIntError::InvalidInput));
  assert_eq!(
    Uint16::new(1).encode_be(&mut [0_u8; 1]),
    Err(ExtIntError::BufferTooSmall)
  );

  let mut wide = [0_u8; 16];
  assert_eq!(Int128::new(-2).encode_be(&mut wide), Ok(()));
  assert_eq!(Int128::decode_be(&wide), Ok(Int128::new(-2)));
}

#[test]
fn conversion_checks_every_bound() {
  assert_eq!(Int8::from_i128(128), Err(ExtIntError::OutOfRange));
  assert_eq!(Uint8::from_i128(-1), Err(ExtIntError::OutOfRange));
  assert_eq!(Uint8::from_u128(256), Err(ExtIntError::OutOfRange));
  assert_eq!(Uint128::from_i128(-1), Err(ExtIntError::OutOfRange));
  assert_eq!(Uint128::new(u128::MAX).to_i128(), None);
  assert_eq!(Uint128::new(u128::MAX).to_u128(), Some(u128::MAX));
  assert_eq!(Uint8::new(255).convert::<Int128>(), Ok(Int128::new(255)));
  assert_eq!(
    Int128::new(-5).convert::<Uint8>(),
    Err(ExtIntError::OutOfRange)
  );
  assert_eq!(
    Uint128::new(u128::MAX).convert::<Uint128>(),
    Ok(Uint128::new(u128::MAX))
  );
}

#[test]
fn every_width_text_round_trip() {
  assert_eq!(Int8::parse_text("-128").unwrap().text(), "-128");
  assert_eq!(Uint8::parse_text("255").unwrap().text(), "255");
  assert_eq!(Uint16::parse_text("65535").unwrap().text(), "65535");
  assert_eq!(
    Uint32::parse_text("4294967295").unwrap().text(),
    "4294967295"
  );
  assert_eq!(
    Uint64::parse_text("18446744073709551615").unwrap().text(),
    "18446744073709551615"
  );
  assert_eq!(
    Int128::parse_text(Int128::MIN_TEXT).unwrap().text(),
    Int128::MIN_TEXT
  );
  assert_eq!(
    Uint128::parse_text(Uint128::MAX_TEXT).unwrap().text(),
    Uint128::MAX_TEXT
  );
}

#[test]
fn hash32_folds_wide_value() {
  assert_eq!(Uint8::new(0x12).hash32(), 0x12);
  assert_eq!(Uint128::new((1_u128 << 32) | 1).hash32(), 0);
  assert!(Uint8::new(0).is_zero());
  assert!(Int8::new(-1).is_negative());
}

#[test]
fn hash32_matches_hashint8_negative() {
  // `hashint8(-1)` is `0xFFFF_FFFF`; the sign-aware fold must agree.
  assert_eq!(Int128::new(-1).hash32(), 0xFFFF_FFFF);
  // `hashint8(-(1 << 40))` XORs the low word with the inverted high word.
  assert_eq!(Int128::new(-(1_i128 << 40)).hash32(), 0x0000_00FF);
}
