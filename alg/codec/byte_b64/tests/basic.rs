use byte_b64::{
  B64_ORD, Error, append, append_folded, append_url, decode, decode_array, decode_ascii_ws,
  decode_fws, decode_fws_into, decode_fws_slice, decode_into, decode_skip, decode_slice,
  decode_url, decode_url_array, decode_url_into, decode_url_slice, decoded_len_upper, encode,
  encode_slice, encode_url, encode_url_slice, encoded_len, encoded_len_url, write, write_fmt,
  write_folded, write_to, write_url, write_url_fmt,
};

#[test]
fn rfc4648_standard_vectors() {
  let vectors: &[(&[u8], &str)] = &[
    (b"", ""),
    (b"f", "Zg=="),
    (b"fo", "Zm8="),
    (b"foo", "Zm9v"),
    (b"foob", "Zm9vYg=="),
    (b"fooba", "Zm9vYmE="),
    (b"foobar", "Zm9vYmFy"),
  ];
  for &(raw, expected) in vectors {
    assert_eq!(encode(raw), expected);
    assert_eq!(encoded_len(raw.len()), expected.len());
    assert_eq!(decode(expected.as_bytes()), Ok(raw.to_vec()));

    let mut s = String::from("p:");
    append(raw, &mut s);
    assert_eq!(&s[2..], expected);

    let mut v = vec![b'x'];
    write(raw, &mut v);
    assert_eq!(&v[1..], expected.as_bytes());

    let mut fmt_out = String::new();
    assert!(write_fmt(raw, &mut fmt_out).is_ok());
    assert_eq!(fmt_out, expected);

    let mut slice_buf = [0_u8; 16];
    assert_eq!(
      encode_slice(raw, &mut slice_buf),
      Some(expected.len()),
      "slice len for {expected}"
    );
    assert_eq!(&slice_buf[..expected.len()], expected.as_bytes());
  }

  assert_eq!(encode_slice(b"foobar", &mut [0_u8; 7]), None);
  let mut io_out = Vec::new();
  let big: Vec<u8> = (0..=255).cycle().take(700).collect();
  assert!(write_to(&big, &mut io_out).is_ok());
  assert_eq!(io_out, encode(&big).as_bytes());
  assert!(write_to(&big, &mut &mut [0_u8; 3][..]).is_err());
}

#[test]
fn url_safe_unpadded_and_etag_32() {
  let raw_32 = [0xfb_u8; 32];
  let url_b64 = encode_url(&raw_32);
  assert_eq!(url_b64.len(), 43);
  assert!(!url_b64.contains('='));
  assert!(url_b64.contains('-') || url_b64.contains('_'));
  assert_eq!(encoded_len_url(32), 43);
  assert_eq!(decode_url(url_b64.as_bytes()), Ok(raw_32.to_vec()));
  assert_eq!(decode_url_array::<32>(url_b64.as_bytes()), Ok(raw_32));

  let all_bytes: Vec<u8> = (0..=255).collect();
  let enc = encode_url(&all_bytes);
  assert!(!enc.contains(['+', '/', '=']));
  assert_eq!(decode_url(enc.as_bytes()), Ok(all_bytes.clone()));

  let mut fmt_out = String::new();
  assert!(write_url_fmt(&all_bytes, &mut fmt_out).is_ok());
  assert_eq!(fmt_out, enc);

  let mut s = String::new();
  append_url(b"Ma", &mut s);
  assert_eq!(s, "TWE");

  let mut v = Vec::new();
  write_url(b"M", &mut v);
  assert_eq!(v, b"TQ");

  let mut buf = [0_u8; 4];
  assert_eq!(encode_url_slice(b"Ma", &mut buf), Some(3));
  assert_eq!(&buf[..3], b"TWE");
  assert_eq!(encode_url_slice(b"Ma", &mut [0_u8; 2]), None);
}

#[test]
fn order_preserving_alphabet_is_strictly_ascending() {
  assert_eq!(B64_ORD.len(), 64);
  assert!(B64_ORD.windows(2).all(|pair| pair[0] < pair[1]));
  assert!(
    B64_ORD
      .iter()
      .all(|&ch| ch != b'/' && ch != b'\\' && ch != b'.' && ch != 0)
  );
}

#[test]
fn stack_array_and_slice_decoders() {
  let key = [0x5a_u8; 32];
  let std_enc = encode(&key);
  assert_eq!(decode_array::<32>(std_enc.as_bytes()), Ok(key));
  assert_eq!(
    decode_array::<31>(std_enc.as_bytes()),
    Err(Error::OutputLen)
  );
  assert_eq!(decode_array::<32>(b"TWFu"), Err(Error::OutputLen));

  let mut small = [0_u8; 2];
  assert_eq!(decode_slice(b"TWFu", &mut small), Err(Error::OutputLen));
  assert_eq!(decode_url_slice(b"TWE", &mut small), Ok(2));
  assert_eq!(&small, b"Ma");
  assert_eq!(
    decode_url_array::<32>(b"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"),
    Ok([0_u8; 32])
  );
  // 43 chars with non-zero bottom 2 bits on final char (`B` = 1) must be rejected.
  assert_eq!(
    decode_url_array::<32>(b"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAB"),
    Err(Error::NonZeroTrailingBits)
  );
}

#[test]
fn mime_and_dkim_folding() {
  let mut empty_str = String::from("k=");
  append_folded(b"", &mut empty_str, 76, 76, "\r\n");
  assert_eq!(empty_str, "k=");

  let mut empty_vec = Vec::new();
  write_folded(b"", &mut empty_vec, 76, 76, b"\r\n");
  assert!(empty_vec.is_empty());

  // 57 input bytes encode to exactly 76 Base64 characters (single MIME line, no CRLF).
  let exact_76 = [0x41_u8; 57];
  let mut mime_76 = Vec::new();
  write_folded(&exact_76, &mut mime_76, 76, 76, b"\r\n");
  assert_eq!(mime_76, encode(&exact_76).as_bytes());

  // 58 input bytes encode to 80 Base64 characters: 76 + "\r\n" + 4.
  let over_76 = [0x42_u8; 58];
  let mut mime_80 = Vec::new();
  write_folded(&over_76, &mut mime_80, 76, 76, b"\r\n");
  let plain = encode(&over_76);
  let expected_mime = format!("{}\r\n{}", &plain[..76], &plain[76..]);
  assert_eq!(mime_80, expected_mime.as_bytes());

  // DKIM style: first line 75 chars after `b=`, continuation lines 77 chars after `\r\n\t`.
  let sig = [0x7c_u8; 128];
  let mut dkim = String::from("b=");
  append_folded(&sig, &mut dkim, 75, 77, "\r\n\t");
  assert_eq!(decode_fws(&dkim.as_bytes()[2..]), Ok(sig.to_vec()));
  for line in dkim.split("\r\n") {
    assert!(line.len() <= 78);
  }
}

#[test]
fn fws_and_whitespace_decoding() {
  assert_eq!(decode_fws(b" T Q =\r\n\t= "), Ok(vec![0x4d]));
  assert_eq!(decode_fws(b"   \r\n\t "), Ok(Vec::new()));
  assert_eq!(decode_ascii_ws(b" T Q =\x0c=\r\n "), Ok(vec![0x4d]));
  assert_eq!(
    decode_fws(b" T Q =\x0c= "),
    Err(Error::InvalidByte),
    "form-feed is not RFC 5322 FWS"
  );
  assert_eq!(
    decode_skip(b"b2\r\ns=", |b| matches!(b, b'\r' | b'\n')),
    Ok(b"ok".to_vec())
  );
  assert_eq!(
    decode_skip(b"b2 s=", |b| matches!(b, b'\r' | b'\n')),
    Err(Error::InvalidByte)
  );

  let mut stack = [0_u8; 8];
  assert_eq!(decode_fws_slice(b" Zm\r\n\t9v ", &mut stack), Ok(3));
  assert_eq!(&stack[..3], b"foo");
  assert_eq!(
    decode_fws_slice(b" Zm\r\n\t9v ", &mut [0_u8; 2]),
    Err(Error::OutputLen)
  );
}

#[test]
fn rejects_malformed_padding_and_trailing_bits() {
  let bad_std: &[(&[u8], Error)] = &[
    (b"TQ", Error::InvalidLength),
    (b"TWE", Error::InvalidLength),
    (b"TQ=", Error::InvalidLength),
    (b"TWFu=", Error::InvalidLength),
    (b"TQ==AAAA", Error::InvalidByte),
    (b"TQ=A", Error::InvalidByte),
    (b"T===", Error::InvalidByte),
    (b"====", Error::InvalidByte),
    (b"=AAA", Error::InvalidByte),
    (b"YW=Jj", Error::InvalidLength),
    (b"TR==", Error::NonZeroTrailingBits),
    (b"YWJ=", Error::NonZeroTrailingBits),
    (b"AA-A", Error::InvalidByte),
  ];

  for &(input, expected) in bad_std {
    assert_eq!(decode(input), Err(expected), "strict std {input:?}");
    assert_eq!(decode_fws(input), Err(expected), "fws {input:?}");
    let mut buf = vec![1, 2, 3];
    assert_eq!(decode_into(input, &mut buf), Err(expected));
    assert!(buf.is_empty());
    let mut fws_buf = vec![1, 2, 3];
    assert_eq!(decode_fws_into(input, &mut fws_buf), Err(expected));
    assert!(fws_buf.is_empty());
  }

  let bad_url: &[(&[u8], Error)] = &[
    (b"A", Error::InvalidLength),
    (b"AAAA=", Error::InvalidLength),
    (b"TQ==", Error::InvalidByte),
    (b"AA+A", Error::InvalidByte),
    (b"AA/A", Error::InvalidByte),
    (b"TR", Error::NonZeroTrailingBits),
    (b"YWJ", Error::NonZeroTrailingBits),
  ];

  for &(input, expected) in bad_url {
    assert_eq!(decode_url(input), Err(expected), "url {input:?}");
    let mut buf = vec![9];
    assert_eq!(decode_url_into(input, &mut buf), Err(expected));
    assert!(buf.is_empty());
  }

  assert_eq!(decoded_len_upper(0), 0);
  assert_eq!(decoded_len_upper(2), 1);
  assert_eq!(decoded_len_upper(3), 2);
  assert_eq!(decoded_len_upper(4), 3);
}
