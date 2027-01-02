use anydb_alg_base::{
  byte_cursor::{
    ByteCursor, read_u16_be, read_u16_le, read_u32_be, read_u32_le, read_u64_be, read_u64_le,
  },
  checksum::ChecksumAlg,
  common_prefix::{common_prefix_len, common_prefix_len_scalar},
  crc32c::{Crc32IeeeHasher, Crc32cHasher, crc32_ieee, crc32c, crc32c_scalar},
  percent_codec::{
    PercentError, PercentMode, decode_bytes_slice, decode_str_slice, encode_uri_slice,
  },
  pg_text::{parse_fixed_offset, parse_pg_bool},
  varint::{
    Error as VarintErr, MAX_VARINT_LEN, decode_var_i64, decode_var_u32, decode_var_u64,
    decode_var_u64_rev, write_var_i64, write_var_u32, write_var_u64,
  },
};
#[cfg(feature = "alloc")]
use anydb_alg_base::{
  percent_codec::{decode_str, encode_uri},
  varint::{push_var_i64, push_var_u32, push_var_u64},
};

#[test]
fn byte_cursor_reads_le_be_and_bounds() {
  let raw = [0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0xAA];
  assert_eq!(read_u16_le(&raw, 0), Some(0x0201));
  assert_eq!(read_u16_be(&raw, 0), Some(0x0102));
  assert_eq!(read_u32_le(&raw, 1), Some(0x0504_0302));
  assert_eq!(read_u32_be(&raw, 1), Some(0x0203_0405));
  assert_eq!(read_u64_le(&raw, 1), Some(0xAA08_0706_0504_0302));
  assert_eq!(read_u64_be(&raw, 1), Some(0x0203_0405_0607_08AA));
  assert_eq!(read_u64_le(&raw, usize::MAX - 2), None);
  assert_eq!(read_u16_le(&raw, 8), None);

  let mut cur = ByteCursor::new(&raw);
  assert_eq!(cur.read_u16_le(), Some(0x0201));
  assert_eq!(cur.read_u32_be(), Some(0x0304_0506));
  assert_eq!(cur.read_bytes(2), Some(&[0x07, 0x08][..]));
  assert_eq!(cur.read_u8(), Some(0xAA));
  assert!(cur.is_empty());
  assert_eq!(cur.read_u8(), None);
}

#[test]
fn checksum_alg_tags_headers_and_names() {
  let cases = [
    (ChecksumAlg::Crc32, 1_u8, "crc32", "x-amz-checksum-crc32", 4),
    (
      ChecksumAlg::Crc32c,
      2_u8,
      "crc32c",
      "x-amz-checksum-crc32c",
      4,
    ),
    (ChecksumAlg::Sha1, 3_u8, "sha1", "x-amz-checksum-sha1", 20),
    (
      ChecksumAlg::Sha256,
      4_u8,
      "sha256",
      "x-amz-checksum-sha256",
      32,
    ),
  ];
  for (alg, tag, name, hdr, width) in cases {
    assert_eq!(alg.tag(), tag);
    assert_eq!(ChecksumAlg::from_tag(tag), Some(alg));
    assert_eq!(alg.as_str(), name);
    assert_eq!(alg.header_name(), hdr);
    assert_eq!(alg.digest_len(), width);
    assert_eq!(ChecksumAlg::parse(name), Some(alg));
    assert_eq!(ChecksumAlg::parse(&name.to_ascii_uppercase()), Some(alg));
    assert_eq!(ChecksumAlg::from_header_name(hdr), Some(alg));
  }
  assert_eq!(ChecksumAlg::from_tag(0), None);
  assert_eq!(ChecksumAlg::from_tag(5), None);
  assert_eq!(ChecksumAlg::parse("md5"), None);
}

#[test]
fn common_prefix_simd_matches_scalar_across_boundaries() {
  for len in [0_usize, 1, 15, 16, 17, 31, 32, 33, 64, 97] {
    let a: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
    assert_eq!(common_prefix_len(&a, &a), len);
    for diff in 0..len {
      let mut b = a.clone();
      b[diff] ^= 0xff;
      assert_eq!(common_prefix_len(&a, &b), diff);
      assert_eq!(common_prefix_len_scalar(&a, &b), diff);
    }
  }
}

#[test]
fn crc32c_and_ieee_match_standard_vectors() {
  assert_eq!(crc32c(b"123456789"), 0xe306_9283);
  assert_eq!(crc32c_scalar(b"123456789"), 0xe306_9283);
  assert_eq!(crc32_ieee(b"123456789"), 0xcbf4_3926);

  let mut h_c = Crc32cHasher::new();
  h_c.update(b"1234");
  h_c.update(b"56789");
  assert_eq!(h_c.finalize(), 0xe306_9283);

  let mut h_i = Crc32IeeeHasher::new();
  h_i.update(b"1234");
  h_i.update(b"56789");
  assert_eq!(h_i.finalize(), 0xcbf4_3926);
}

#[test]
fn percent_codec_slice_decodes_and_encodes() {
  let mut buf = [0_u8; 16];
  assert_eq!(
    decode_str_slice("x+y%3D1", &mut buf, PercentMode::PlusAsSpace),
    Ok("x y=1")
  );
  assert_eq!(
    decode_str_slice("%", &mut buf, PercentMode::Strict),
    Err(PercentError::TruncatedEscape)
  );
  assert_eq!(
    decode_str_slice("%2G", &mut buf, PercentMode::Strict),
    Err(PercentError::InvalidHex)
  );
  assert_eq!(
    decode_str_slice("%FF%FE", &mut buf, PercentMode::Strict),
    Err(PercentError::InvalidUtf8)
  );
  assert_eq!(
    decode_bytes_slice(b"%FF", &mut buf[..1], PercentMode::Strict),
    Ok(1)
  );
  assert_eq!(buf[0], 0xFF);
  let mut enc_buf = [0_u8; 8];
  assert_eq!(encode_uri_slice(b"a b", &mut enc_buf, true), Ok(5));
  assert_eq!(&enc_buf[..5], b"a%20b");
}

#[cfg(feature = "alloc")]
#[test]
fn percent_codec_strict_and_plus_modes_reject_malformed_and_invalid_utf8() {
  assert_eq!(
    decode_str("a+b%20c%2F", PercentMode::Strict),
    Ok(String::from("a+b c/"))
  );
  assert_eq!(
    decode_str("a+b%20c%2f", PercentMode::PlusAsSpace),
    Ok(String::from("a b c/"))
  );
  assert_eq!(
    decode_str("%", PercentMode::Strict),
    Err(PercentError::TruncatedEscape)
  );
  assert_eq!(
    decode_str("%2", PercentMode::Strict),
    Err(PercentError::TruncatedEscape)
  );
  assert_eq!(
    decode_str("%2G", PercentMode::Strict),
    Err(PercentError::InvalidHex)
  );
  assert_eq!(
    decode_str("%FF%FE", PercentMode::Strict),
    Err(PercentError::InvalidUtf8)
  );
  assert_eq!(encode_uri("/a b/c~1", false), "/a%20b/c~1");
  assert_eq!(encode_uri("/a b/c~1", true), "%2Fa%20b%2Fc~1");
}

#[test]
fn pg_text_parsers_handle_bool_and_offsets() {
  for t in ["t", "TRUE", " yes ", "y", "On", "1"] {
    assert_eq!(parse_pg_bool(t), Some(true));
  }
  for f in ["f", "FALSE", " no ", "n", "oFf", "0"] {
    assert_eq!(parse_pg_bool(f), Some(false));
  }
  assert_eq!(parse_pg_bool("maybe"), None);
  assert_eq!(parse_fixed_offset("+05:30"), Some(19_800));
  assert_eq!(parse_fixed_offset("-15:59:59"), Some(-57_599));
  assert_eq!(parse_fixed_offset("+16:00"), None);
}

#[test]
fn varint_roundtrips_and_rejects_non_canonical_or_overflow() {
  let mut buf = [0_u8; MAX_VARINT_LEN];
  let len_u32 = write_var_u32(300, &mut buf).unwrap();
  assert_eq!(decode_var_u32(&buf[..len_u32]), Ok((300, 2)));
  assert_eq!(decode_var_u32(&[0x80, 0x00]), Err(VarintErr::NonCanonical));
  assert_eq!(
    decode_var_u64(&[0x81, 0x80, 0x00]),
    Err(VarintErr::NonCanonical)
  );
  assert_eq!(decode_var_u32(&[0x80; 6]), Err(VarintErr::Overflow));

  let len_i64 = write_var_i64(-42_123, &mut buf).unwrap();
  assert_eq!(decode_var_i64(&buf[..len_i64]), Ok((-42_123, len_i64)));

  let len_u64 = write_var_u64(123_456_789, &mut buf).unwrap();
  buf[..len_u64].reverse();
  assert_eq!(
    decode_var_u64_rev(&buf[..len_u64]),
    Ok((123_456_789, len_u64))
  );
}

#[cfg(feature = "alloc")]
#[test]
fn varint_push_roundtrips() {
  let mut buf = Vec::new();
  push_var_u32(&mut buf, 300);
  assert_eq!(decode_var_u32(&buf), Ok((300, 2)));

  buf.clear();
  push_var_i64(&mut buf, -42_123);
  assert_eq!(decode_var_i64(&buf), Ok((-42_123, buf.len())));

  let mut rev_buf = Vec::new();
  push_var_u64(&mut rev_buf, 123_456_789);
  rev_buf.reverse();
  assert_eq!(
    decode_var_u64_rev(&rev_buf),
    Ok((123_456_789, rev_buf.len()))
  );
}
