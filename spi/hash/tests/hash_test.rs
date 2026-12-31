//! Integration tests for fixed-width binary hash types (`anydb_hash`).

use core::mem::{align_of, size_of};

use anydb_hash::{Hash16, Hash32, HashError};

#[test]
fn hash16_parse_and_display_roundtrip() {
  let raw = [
    0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff,
  ];
  let hash = Hash16::new(raw);
  let expected = "\\x00112233445566778899aabbccddeeff";
  assert_eq!(format!("{hash}"), expected);
  assert_eq!(Hash16::parse_text(expected), Ok(hash));
  assert_eq!(
    Hash16::parse_text("  \\X00112233445566778899AABBCCDDEEFF \n"),
    Ok(hash)
  );
  assert_eq!(
    Hash16::parse_text("00112233445566778899aAbBcCdDeEfF"),
    Ok(hash)
  );

  let mut buf = [0_u8; Hash16::PG_TEXT_LEN];
  assert_eq!(hash.write_pg_hex_buf(&mut buf), Hash16::PG_TEXT_LEN);
  assert_eq!(&buf, expected.as_bytes());
}

#[test]
fn hash32_parse_and_display_roundtrip() {
  let mut raw = [0_u8; 32];
  for (idx, slot) in raw.iter_mut().enumerate() {
    *slot = (idx as u8).wrapping_mul(17).wrapping_add(3);
  }
  let hash = Hash32::new(raw);
  let text = format!("{hash}");
  assert_eq!(text.len(), Hash32::PG_TEXT_LEN);
  assert!(text.starts_with("\\x"));
  assert_eq!(Hash32::parse_text(&text), Ok(hash));
  assert_eq!(
    Hash32::parse_text(&text[2..].to_ascii_uppercase()),
    Ok(hash)
  );

  let mut buf = [0_u8; Hash32::PG_TEXT_LEN];
  assert_eq!(hash.write_pg_hex_buf(&mut buf), Hash32::PG_TEXT_LEN);
  assert_eq!(buf.as_slice(), text.as_bytes());
}

#[test]
fn reject_invalid_inputs() {
  assert_eq!(Hash16::parse_text(""), Err(HashError::InvalidText));
  assert_eq!(Hash16::parse_text("\\x00"), Err(HashError::InvalidText));
  assert_eq!(
    Hash16::parse_text("\\x00112233445566778899aabbccddeef"),
    Err(HashError::InvalidText)
  );
  assert_eq!(
    Hash16::parse_text("\\x00112233445566778899aabbccddeeff00"),
    Err(HashError::InvalidText)
  );
  assert_eq!(
    Hash16::parse_text("\\x00112233445566778899aabbccddeezz"),
    Err(HashError::InvalidText)
  );
  assert_eq!(
    Hash32::from_slice(&[0_u8; 31]),
    Err(HashError::InvalidLength {
      expected: 32,
      actual: 31
    })
  );
}

#[test]
fn order_matches_byte_lexicographic() {
  let a = Hash16::new([0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);
  let b = Hash16::new([0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2]);
  let c = Hash16::new([1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]);
  assert!(a < b);
  assert!(b < c);
  assert_eq!(a.cmp(&b), a.as_bytes().cmp(b.as_bytes()));

  let mut x_raw = [0_u8; 32];
  x_raw[31] = 1;
  let mut y_raw = [0_u8; 32];
  y_raw[16] = 1;
  let mut z_raw = [0_u8; 32];
  z_raw[15] = 1;
  let x = Hash32::new(x_raw);
  let y = Hash32::new(y_raw);
  let z = Hash32::new(z_raw);
  assert!(x < y);
  assert!(y < z);
  assert_eq!(x.cmp(&y), x_raw.cmp(&y_raw));
  assert_eq!(y.cmp(&z), y_raw.cmp(&z_raw));
}

#[test]
fn alignment_and_size() {
  assert_eq!(size_of::<Hash16>(), 16);
  assert_eq!(align_of::<Hash16>(), 1);
  assert_eq!(size_of::<Hash32>(), 32);
  assert_eq!(align_of::<Hash32>(), 1);
}

#[test]
fn short_output_buffer_is_rejected_without_panic() {
  let h16 = Hash16::new([0x5a; 16]);
  let mut empty = [];
  assert_eq!(h16.write_pg_hex_buf(&mut empty), 0);
  assert_eq!(
    h16.try_write_pg_hex_buf(&mut empty),
    Err(HashError::InvalidLength {
      expected: Hash16::PG_TEXT_LEN,
      actual: 0,
    })
  );

  let mut short = [0xee_u8; Hash32::PG_TEXT_LEN - 1];
  let h32 = Hash32::new([0x11; 32]);
  assert_eq!(h32.write_pg_hex_buf(&mut short), 0);
  assert_eq!(
    h32.try_write_pg_hex_buf(&mut short),
    Err(HashError::InvalidLength {
      expected: Hash32::PG_TEXT_LEN,
      actual: Hash32::PG_TEXT_LEN - 1,
    })
  );
  assert!(short.iter().all(|&b| b == 0xee));

  let mut exact = [0_u8; Hash32::PG_TEXT_LEN + 4];
  assert_eq!(
    h32.try_write_pg_hex_buf(&mut exact),
    Ok(Hash32::PG_TEXT_LEN)
  );
  assert_eq!(&exact[..Hash32::PG_TEXT_LEN], format!("{h32}").as_bytes());
}
