//! Binary codec boundary, truncation, and out-of-bounds tests for the compact
//! stored `tsvector` format.

use fts_kernel::{TsError, TsVector};

/// Appends `value` as a canonical unsigned LEB128 varint.
fn push_varint(out: &mut Vec<u8>, mut value: u64) {
  while value > 0x7f {
    out.push(((value as u8) & 0x7f) | 0x80);
    value >>= 7;
  }
  out.push(value as u8);
}

#[test]
fn empty_vector_round_trips() -> Result<(), TsError> {
  let empty = TsVector::default();
  let encoded = empty.encode()?;
  assert_eq!(encoded, [0]);
  assert_eq!(TsVector::decode(&encoded)?, empty);
  Ok(())
}

#[test]
fn decode_rejects_empty_and_bad_varints() {
  assert_eq!(
    TsVector::decode(&[]),
    Err(TsError::Corrupt("empty tsvector"))
  );

  let truncated_varint = [0xFF_u8];
  let non_canonical_single = [0x80_u8, 0x00];
  let non_canonical_wide = [0x81_u8, 0x80, 0x00];
  let overflow_continuation = [0x80_u8; 10];
  let overflow_value = [
    0x80_u8, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x02,
  ];
  for raw in [
    &truncated_varint[..],
    &non_canonical_single[..],
    &non_canonical_wide[..],
    &overflow_continuation[..],
    &overflow_value[..],
  ] {
    assert!(
      matches!(TsVector::decode(raw), Err(TsError::Corrupt(_))),
      "varint payload {raw:02x?} unexpectedly decoded"
    );
  }
}

#[test]
fn decode_rejects_every_truncated_prefix() -> Result<(), TsError> {
  // Stripped lexemes cover every explicit weight without positions.
  let mut vec = TsVector::default();
  for &weight in b"ABCD" {
    let source = format!("'strip-{}':1", char::from(weight.to_ascii_lowercase()));
    vec = vec.concat(TsVector::parse(&source)?.strip().setweight(weight)?);
  }
  // Positioned lexemes cover mixed weights, the maximum position, CJK and
  // accented UTF-8 prefix sharing, and long shared prefixes and suffixes.
  let positioned = TsVector::parse(
    "'café':1 'cafés':2 'mix':3A,4B,5C,16383D 'abcdefghijklmnopqrstuvwxyz':4 \
     'abcdefghijklmnopqrstuvwxyz0':5 'longsuffix_0123456789':6 '中文':2 '中文字':3",
  )?;
  vec = vec.concat(positioned);
  let encoded = vec.encode()?;

  for len in 0..encoded.len() {
    assert!(
      matches!(TsVector::decode(&encoded[..len]), Err(TsError::Corrupt(_))),
      "prefix length {len} unexpectedly succeeded"
    );
  }
  assert_eq!(TsVector::decode(&encoded)?, vec);
  Ok(())
}

#[test]
fn decode_rejects_trailing_bytes_and_invalid_utf8() -> Result<(), TsError> {
  let vec = TsVector::parse("'cat':1A")?;
  let mut trailing = vec.encode()?;
  trailing.push(0x00);
  assert_eq!(
    TsVector::decode(&trailing),
    Err(TsError::Corrupt("trailing tsvector bytes"))
  );

  // One lexeme whose 2-byte suffix is invalid UTF-8 followed by weight D.
  let bad_utf8 = [1_u8, 0x02, 0xFF, 0xFE, 0, b'D'];
  assert_eq!(
    TsVector::decode(&bad_utf8),
    Err(TsError::Corrupt("tsvector text"))
  );

  // First lexeme is `中` ([0xE4, 0xB8, 0xAD]); the second shares its first two
  // bytes and appends [0xFF], so only the reconstructed text is invalid UTF-8.
  let split_utf8 = [2_u8, 0x03, 0xE4, 0xB8, 0xAD, 0, b'D', 0x21, 0xFF, 0, b'D'];
  assert_eq!(
    TsVector::decode(&split_utf8),
    Err(TsError::Corrupt("tsvector text"))
  );
  Ok(())
}

#[test]
fn decode_rejects_oversized_counts_without_overflow_or_oom() {
  // Huge lexeme count with no lexeme body.
  let huge_cnt = [0xFF_u8, 0xFF, 0xFF, 0xFF, 0x0F];
  assert_eq!(
    TsVector::decode(&huge_cnt),
    Err(TsError::Corrupt("tsvector lexeme length"))
  );

  // One lexeme whose escaped suffix length is far larger than the payload.
  let huge_suffix = [1_u8, 0x0F, 0xFF, 0xFF, 0xFF, 0xFF, 0x0F];
  assert_eq!(
    TsVector::decode(&huge_suffix),
    Err(TsError::Corrupt("tsvector lexeme body"))
  );

  // One lexeme claiming 16384 positions, one above POSITION_MAX.
  let huge_pos_cnt = [1_u8, 0x01, b'a', 0x80, 0x80, 0x01, 0x04];
  assert_eq!(
    TsVector::decode(&huge_pos_cnt),
    Err(TsError::Corrupt("tsvector positions"))
  );

  // One lexeme claiming 10 positions with only one byte remaining.
  let short_pos_body = [1_u8, 0x01, b'a', 10, 0x04];
  assert_eq!(
    TsVector::decode(&short_pos_body),
    Err(TsError::Corrupt("tsvector positions"))
  );
}

#[test]
fn decode_rejects_non_ascending_and_out_of_range() {
  // Descending lexemes: `b` then `a`.
  let descending = [2_u8, 0x01, b'b', 0, b'D', 0x01, b'a', 0, b'D'];
  assert_eq!(
    TsVector::decode(&descending),
    Err(TsError::Corrupt("unsorted tsvector lexeme"))
  );

  // Duplicate lexeme `a`: the second entry shares one prefix byte and adds none.
  let duplicate = [2_u8, 0x01, b'a', 0, b'D', 0x10, 0, b'D'];
  assert_eq!(
    TsVector::decode(&duplicate),
    Err(TsError::Corrupt("unsorted tsvector lexeme"))
  );

  // Shared prefix longer than the previous lexeme.
  let too_long_prefix = [2_u8, 0x01, b'a', 0, b'D', 0x21, b'b', 0, b'D'];
  assert_eq!(
    TsVector::decode(&too_long_prefix),
    Err(TsError::Corrupt("tsvector shared prefix"))
  );

  // Duplicate/non-ascending position: a zero delta.
  let zero_delta = [1_u8, 0x01, b'c', 1, 0];
  assert_eq!(
    TsVector::decode(&zero_delta),
    Err(TsError::Corrupt("tsvector position out of range"))
  );

  // Single position one above POSITION_MAX.
  let mut single_over = vec![1_u8, 0x01, b'c', 1];
  push_varint(&mut single_over, 16_384 << 2);
  assert_eq!(
    TsVector::decode(&single_over),
    Err(TsError::Corrupt("tsvector position out of range"))
  );

  // Two valid deltas whose cumulative position exceeds POSITION_MAX.
  let mut cumulative_over = vec![1_u8, 0x01, b'c', 2];
  push_varint(&mut cumulative_over, 16_383 << 2);
  push_varint(&mut cumulative_over, 1 << 2);
  assert_eq!(
    TsVector::decode(&cumulative_over),
    Err(TsError::Corrupt("tsvector position out of range"))
  );
}

#[test]
fn stripped_mixed_weights_utf8_and_max_position_round_trip() -> Result<(), TsError> {
  let mut vec = TsVector::default();
  for &weight in b"ABCD" {
    let source = format!("'strip-{}':1", char::from(weight.to_ascii_lowercase()));
    vec = vec.concat(TsVector::parse(&source)?.strip().setweight(weight)?);
  }
  let positioned = TsVector::parse(
    "'café':1 'cafés':2 'longprefix_abcdefghijklm':3 'longprefix_abcdefghijklmn':4 \
     'longsuffix_0123456789':5 'maxsingle':16383A 'maxpair':1B,16383C \
     'mix':1A,2B,3C,4D '中文':2 '中文字':3",
  )?;
  vec = vec.concat(positioned);

  for &weight in b"ABCD" {
    let text = format!("strip-{}", char::from(weight.to_ascii_lowercase()));
    let lexeme = vec
      .find(&text)
      .ok_or(TsError::Internal("missing stripped lexeme"))?;
    assert_eq!(lexeme.position_cnt(), 0);
    assert_eq!(lexeme.weight(), weight);
  }

  let encoded = vec.encode()?;
  let decoded = TsVector::decode(&encoded)?;
  assert_eq!(decoded, vec);

  assert_eq!(
    decoded.find("mix").map(|lexeme| lexeme.weight()),
    Some(b'A')
  );
  assert_eq!(decoded.position_li("mix").collect::<Vec<_>>(), [1, 2, 3, 4]);
  assert_eq!(
    decoded.position_li("maxsingle").collect::<Vec<_>>(),
    [16_383]
  );
  assert_eq!(
    decoded.position_li("maxpair").collect::<Vec<_>>(),
    [1, 16_383]
  );
  assert_eq!(
    decoded.find("cafés").map(|lexeme| lexeme.text()),
    Some("cafés")
  );
  assert_eq!(
    decoded.find("中文字").map(|lexeme| lexeme.text()),
    Some("中文字")
  );
  Ok(())
}

#[test]
fn typical_200_lexeme_vector_compresses_over_50_percent() -> Result<(), TsError> {
  let mut source = String::new();
  let mut position = 1_u16;
  for prefix in 0..20 {
    for suffix in 0..10 {
      if !source.is_empty() {
        source.push(' ');
      }
      source.push_str(&format!(
        "'p{prefix:02}s{suffix}':{position},{}",
        position + 1
      ));
      position += 2;
    }
  }
  let vector = TsVector::parse(&source)?;
  assert_eq!(vector.lexeme_li().len(), 200);
  assert_eq!(position, 401);

  let encoded = vector.encode()?;
  assert!(
    encoded.len() * 2 <= 3_205,
    "encoded length {} is not below half of 3205",
    encoded.len()
  );
  assert_eq!(TsVector::decode(&encoded)?, vector);
  Ok(())
}
