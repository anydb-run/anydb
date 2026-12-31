//! Unit tests for `x509_lite` DER/PEM/X.509 time, SAN, fingerprint, and host normalization.

use core::str::from_utf8;

use x509_lite::{
  DerCursor, PemDecodeError, PemDecodeOptions, SanEntry, TAG_BIT_STRING, TAG_BOOLEAN,
  TAG_EXTENSIONS, TAG_GENERALIZED_TIME, TAG_INTEGER, TAG_OCTET_STRING, TAG_OID, TAG_SEQUENCE,
  TAG_UTC_TIME, TAG_VERSION, cert_sha256, decode_pem_block, decode_pem_blocks, decode_pem_certs,
  der_len, extract_pem_leaf_sha256, extract_pem_validity_ms, extract_san_dns, is_valid_dns_host,
  norm_host, normalize_tls_host, parse_not_after_ms, parse_validity_ms, parse_validity_secs,
  parse_x509_time_ms, parse_x509_time_secs, visit_san, wildcard_host_for, wildcard_suffix,
};

fn der_tlv(tag: u8, val: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(1 + 5 + val.len());
  out.push(tag);
  let len = val.len();
  if len < 128 {
    out.push(len as u8);
  } else if len <= 0xff {
    out.push(0x81);
    out.push(len as u8);
  } else {
    out.push(0x82);
    out.extend_from_slice(&(len as u16).to_be_bytes());
  }
  out.extend_from_slice(val);
  out
}

fn der_seq(parts: &[Vec<u8>]) -> Vec<u8> {
  let mut body = Vec::new();
  for part in parts {
    body.extend_from_slice(part);
  }
  der_tlv(TAG_SEQUENCE, &body)
}

fn build_test_cert_der(
  include_version: bool,
  not_before: (u8, &[u8]),
  not_after: (u8, &[u8]),
  san_dns_li: &[&str],
  san_ip_li: &[&[u8]],
) -> Vec<u8> {
  let mut tbs_fields = Vec::new();
  if include_version {
    tbs_fields.push(der_tlv(TAG_VERSION, &der_tlv(TAG_INTEGER, &[2])));
  }
  tbs_fields.push(der_tlv(TAG_INTEGER, &[1])); // serialNumber
  tbs_fields.push(der_seq(&[der_tlv(TAG_OID, &[0x2a, 0x86, 0x48])])); // signature
  tbs_fields.push(der_seq(&[])); // issuer
  tbs_fields.push(der_seq(&[
    der_tlv(not_before.0, not_before.1),
    der_tlv(not_after.0, not_after.1),
  ])); // validity
  tbs_fields.push(der_seq(&[])); // subject
  tbs_fields.push(der_seq(&[])); // spki

  if !san_dns_li.is_empty() || !san_ip_li.is_empty() {
    let mut gns = Vec::new();
    for dns in san_dns_li {
      gns.push(der_tlv(0x82, dns.as_bytes()));
    }
    for ip in san_ip_li {
      gns.push(der_tlv(0x87, ip));
    }
    let san_val = der_seq(&gns);
    let san_ext = der_seq(&[
      der_tlv(TAG_OID, &[0x55, 0x1d, 0x11]),
      der_tlv(TAG_BOOLEAN, &[0xff]),
      der_tlv(TAG_OCTET_STRING, &san_val),
    ]);
    let ext_seq = der_seq(&[san_ext]);
    tbs_fields.push(der_tlv(TAG_EXTENSIONS, &ext_seq));
  }

  let tbs = der_seq(&tbs_fields);
  der_seq(&[tbs, der_seq(&[]), der_tlv(0x03, &[0x00, 0x01])])
}

fn wrap_pem(label: &str, der: &[u8], eol: &str) -> String {
  let b64 = byte_b64::encode(der);
  let mut out = format!("-----BEGIN {label}-----{eol}");
  for chunk in b64.as_bytes().chunks(64) {
    out.push_str(from_utf8(chunk).expect("ascii b64"));
    out.push_str(eol);
  }
  out.push_str(&format!("-----END {label}-----{eol}"));
  out
}

#[test]
fn rejects_illegal_calendar_dates_and_accepts_leap_feb_29() {
  // Illegal calendar dates must be rejected.
  assert_eq!(parse_x509_time_secs(TAG_UTC_TIME, b"240231000000Z"), None);
  assert_eq!(
    parse_x509_time_secs(TAG_GENERALIZED_TIME, b"20240231000000Z"),
    None
  );
  assert_eq!(parse_x509_time_secs(TAG_UTC_TIME, b"240230000000Z"), None);
  assert_eq!(parse_x509_time_secs(TAG_UTC_TIME, b"240431000000Z"), None);
  assert_eq!(
    parse_x509_time_secs(TAG_GENERALIZED_TIME, b"20240431000000Z"),
    None
  );
  assert_eq!(parse_x509_time_secs(TAG_UTC_TIME, b"230229000000Z"), None);
  assert_eq!(
    parse_x509_time_secs(TAG_GENERALIZED_TIME, b"21000229000000Z"),
    None
  );
  assert_eq!(
    parse_x509_time_secs(TAG_GENERALIZED_TIME, b"19000229000000Z"),
    None
  );
  assert_eq!(parse_x509_time_secs(TAG_UTC_TIME, b"240001000000Z"), None);
  assert_eq!(parse_x509_time_secs(TAG_UTC_TIME, b"241301000000Z"), None);
  assert_eq!(parse_x509_time_secs(TAG_UTC_TIME, b"240100000000Z"), None);
  assert_eq!(parse_x509_time_secs(TAG_UTC_TIME, b"240101240000Z"), None);
  assert_eq!(parse_x509_time_secs(TAG_UTC_TIME, b"240101006000Z"), None);
  assert_eq!(parse_x509_time_secs(TAG_UTC_TIME, b"240101000060Z"), None);
  assert_eq!(parse_x509_time_secs(TAG_UTC_TIME, b"240101000000+"), None);
  assert_eq!(parse_x509_time_secs(TAG_UTC_TIME, b"24010100000Z"), None);
  assert_eq!(parse_x509_time_secs(0x02, b"240101000000Z"), None);

  // Leap year Feb 29 (2024-02-29T12:34:56Z = 1709210096).
  assert_eq!(
    parse_x509_time_secs(TAG_UTC_TIME, b"240229123456Z"),
    Some(1_709_210_096)
  );
  assert_eq!(
    parse_x509_time_secs(TAG_GENERALIZED_TIME, b"20240229123456Z"),
    Some(1_709_210_096)
  );
  assert_eq!(
    parse_x509_time_ms(TAG_UTC_TIME, b"240229123456Z"),
    Some(1_709_210_096_000)
  );
  // Century leap year 2000-02-29T00:00:00Z = 951782400.
  assert_eq!(
    parse_x509_time_secs(TAG_GENERALIZED_TIME, b"20000229000000Z"),
    Some(951_782_400)
  );
  // Pre-1970 UTCTime (1969-12-31T23:59:59Z = -1) is valid in secs and rejected in unsigned ms.
  assert_eq!(
    parse_x509_time_secs(TAG_UTC_TIME, b"691231235959Z"),
    Some(-1)
  );
  assert_eq!(parse_x509_time_ms(TAG_UTC_TIME, b"691231235959Z"), None);
}

#[test]
fn der_reader_rejects_malformed_and_non_canonical_encodings() {
  // Indefinite length 0x80.
  assert_eq!(der_len(&[0x80, 0x01]), None);
  // Length > 4 bytes.
  assert_eq!(der_len(&[0x85, 1, 2, 3, 4, 5]), None);
  // Non-minimal long-form length (< 128 encoded as 0x81 0x05).
  assert_eq!(der_len(&[0x81, 0x05, 0, 0, 0, 0, 0]), None);
  // Leading zero byte in multi-byte length.
  assert_eq!(der_len(&[0x82, 0x00, 0x80]), None);
  // Valid 2-byte length 0x0100 = 256.
  assert_eq!(der_len(&[0x82, 0x01, 0x00, 0xaa]), Some((256, &[0xaa][..])));

  // Truncated TLV value.
  let mut cur = DerCursor::new(&[TAG_INTEGER, 0x04, 0x01, 0x02]);
  assert_eq!(cur.tlv(), None);

  // Cert with Feb 31 notAfter is rejected.
  let bad_date_cert = build_test_cert_der(
    true,
    (TAG_UTC_TIME, b"240101000000Z"),
    (TAG_UTC_TIME, b"240231000000Z"),
    &["mail.example.org"],
    &[],
  );
  assert_eq!(parse_validity_secs(&bad_date_cert), None);
  assert_eq!(parse_validity_ms(&bad_date_cert), None);

  // Cert with trailing garbage after outer SEQUENCE is rejected.
  let mut trailing = build_test_cert_der(
    true,
    (TAG_UTC_TIME, b"240101000000Z"),
    (TAG_UTC_TIME, b"250101000000Z"),
    &[],
    &[],
  );
  trailing.push(0x00);
  assert_eq!(parse_validity_ms(&trailing), None);
  assert_eq!(extract_san_dns(&trailing), None);
}

#[test]
fn extracts_validity_san_and_sha256_from_der_and_pem() {
  // Known NIST SHA-256 vectors.
  assert_eq!(
    cert_sha256(b""),
    [
      0xe3, 0xb0, 0xc4, 0x42, 0x98, 0xfc, 0x1c, 0x14, 0x9a, 0xfb, 0xf4, 0xc8, 0x99, 0x6f, 0xb9,
      0x24, 0x27, 0xae, 0x41, 0xe4, 0x64, 0x9b, 0x93, 0x4c, 0xa4, 0x95, 0x99, 0x1b, 0x78, 0x52,
      0xb8, 0x55,
    ]
  );
  assert_eq!(
    cert_sha256(b"abc"),
    [
      0xba, 0x78, 0x16, 0xbf, 0x8f, 0x01, 0xcf, 0xea, 0x41, 0x41, 0x40, 0xde, 0x5d, 0xae, 0x22,
      0x23, 0xb0, 0x03, 0x61, 0xa3, 0x96, 0x17, 0x7a, 0x9c, 0xb4, 0x10, 0xff, 0x61, 0xf2, 0x00,
      0x15, 0xad,
    ]
  );
  // Multi-block vector exercises the padding tail beyond one 64-byte block.
  assert_eq!(
    cert_sha256(b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq"),
    [
      0x24, 0x8d, 0x6a, 0x61, 0xd2, 0x06, 0x38, 0xb8, 0xe5, 0xc0, 0x26, 0x93, 0x0c, 0x3e, 0x60,
      0x39, 0xa3, 0x3c, 0xe4, 0x59, 0x64, 0xff, 0x21, 0x67, 0xf6, 0xec, 0xed, 0xd4, 0x19, 0xdb,
      0x06, 0xc1,
    ]
  );

  let leaf_der = build_test_cert_der(
    true,
    (TAG_UTC_TIME, b"240229000000Z"),
    (TAG_GENERALIZED_TIME, b"20550101000000Z"),
    &["mail.example.org", "*.example.org"],
    &[&[192, 0, 2, 10]],
  );
  let v1_der = build_test_cert_der(
    false,
    (TAG_UTC_TIME, b"240101000000Z"),
    (TAG_UTC_TIME, b"260101000000Z"),
    &[],
    &[],
  );

  assert_eq!(
    parse_validity_secs(&leaf_der),
    Some((1_709_164_800, 2_682_374_400))
  );
  assert_eq!(parse_not_after_ms(&leaf_der), Some(2_682_374_400_000));
  assert_eq!(
    parse_validity_secs(&v1_der),
    Some((1_704_067_200, 1_767_225_600))
  );

  assert_eq!(
    extract_san_dns(&leaf_der),
    Some(vec![
      String::from("mail.example.org"),
      String::from("*.example.org"),
    ])
  );
  let mut ips = Vec::new();
  visit_san(&leaf_der, |entry| {
    if let SanEntry::Ip(ip) = entry {
      ips.push(ip.to_vec());
    }
  })
  .expect("san parse ok");
  assert_eq!(ips, vec![vec![192, 0, 2, 10]]);
  assert_eq!(extract_san_dns(&v1_der), Some(Vec::new()));

  let pem_chain = format!(
    "{}{}",
    wrap_pem("CERTIFICATE", &leaf_der, "\r\n"),
    wrap_pem("CERTIFICATE", &v1_der, "\n")
  );
  assert_eq!(
    decode_pem_block(&pem_chain, "CERTIFICATE"),
    Some(leaf_der.clone())
  );
  assert_eq!(
    decode_pem_certs(&pem_chain),
    Some(vec![leaf_der.clone(), v1_der])
  );
  assert_eq!(
    extract_pem_validity_ms(&pem_chain),
    Some((1_709_164_800_000, 2_682_374_400_000))
  );
  assert_eq!(
    extract_pem_leaf_sha256(&pem_chain),
    Some(cert_sha256(&leaf_der))
  );

  // Reject missing, empty, or corrupted PEM.
  assert_eq!(decode_pem_block("not-a-pem", "CERTIFICATE"), None);
  assert_eq!(
    decode_pem_block(
      "-----BEGIN CERTIFICATE-----\n-----END CERTIFICATE-----\n",
      "CERTIFICATE"
    ),
    None
  );
  assert_eq!(
    decode_pem_block("-----BEGIN CERTIFICATE-----\nAA==\n", "CERTIFICATE"),
    None
  );
}

#[test]
fn normalizes_hosts_and_wildcards() {
  assert_eq!(
    normalize_tls_host("  Mail.Example.ORG. "),
    Some(String::from("mail.example.org"))
  );
  assert_eq!(
    normalize_tls_host("*.Example.ORG."),
    Some(String::from("*.example.org"))
  );
  assert_eq!(normalize_tls_host("*.org"), None);
  assert_eq!(normalize_tls_host("*.*.example.org"), None);
  assert_eq!(normalize_tls_host("-bad.example.org"), None);
  assert_eq!(normalize_tls_host("bad-.example.org"), None);
  assert_eq!(normalize_tls_host("example..org"), None);
  assert_eq!(normalize_tls_host("192.0.2.1"), None);

  assert_eq!(
    wildcard_host_for("mail.example.org"),
    Some(String::from("*.example.org"))
  );
  assert_eq!(wildcard_host_for("*.example.org"), None);
  assert_eq!(wildcard_host_for("example.org"), None);

  assert_eq!(wildcard_suffix("mail.example.org"), Some("example.org"));
  assert_eq!(wildcard_suffix("example.org"), None);
  assert_eq!(wildcard_suffix("*.example.org"), None);
  assert!(is_valid_dns_host(b"a-1.example.org"));
  assert!(!is_valid_dns_host(b"123"));
  assert_eq!(norm_host(None).as_ref(), "");
  assert_eq!(
    norm_host(Some("SMTP.Example.ORG.")).as_ref(),
    "smtp.example.org"
  );
}

#[test]
fn dns_host_validation_enforces_length_and_label_rules() {
  let max_label = "a".repeat(63);
  let max_host = format!(
    "{}.{}.{}.{}.com",
    "a".repeat(63),
    "b".repeat(63),
    "c".repeat(63),
    "d".repeat(57)
  );
  assert_eq!(max_host.len(), 253);
  assert!(is_valid_dns_host(max_label.as_bytes()));
  assert!(is_valid_dns_host(max_host.as_bytes()));
  assert!(!is_valid_dns_host(format!("{max_host}a").as_bytes()));
  assert!(!is_valid_dns_host(
    format!("{max_label}a.example.org").as_bytes()
  ));
  assert!(!is_valid_dns_host(b"127.0.0.1"));
  assert!(!is_valid_dns_host(b"-bad.example.org"));
  assert!(!is_valid_dns_host(b"bad-.example.org"));
  assert!(!is_valid_dns_host(b"a..example.org"));
  assert!(!is_valid_dns_host(b"example.org."));
  assert!(is_valid_dns_host(b"localhost"));
  assert!(is_valid_dns_host(b"123.example.org"));
}

#[test]
fn der_cursor_reads_tlv_with_header_and_bit_string_tag() {
  let der = [
    TAG_SEQUENCE,
    0x03,
    TAG_INTEGER,
    0x01,
    0x02,
    TAG_BIT_STRING,
    0x01,
    0x00,
  ];
  let mut cur = DerCursor::new(&der);
  assert_eq!(cur.tlv_with_header(), Some((TAG_SEQUENCE, &der[..5])));
  assert_eq!(cur.tlv_with_header(), Some((TAG_BIT_STRING, &der[5..])));
  assert!(cur.is_empty());

  let mut truncated = DerCursor::new(&[TAG_SEQUENCE, 0x05, 0x00]);
  assert_eq!(truncated.tlv_with_header(), None);
}

#[test]
fn strict_pem_blocks_respect_labels_and_nested_boundaries() {
  let der1 = [0x30, 0x03, 0x02, 0x01, 0x01];
  let der2 = [0x30, 0x03, 0x02, 0x01, 0x02];
  let chain = format!(
    "{}{}comment\n{}",
    wrap_pem("CERTIFICATE", &der1, "\n"),
    wrap_pem("CERTIFICATE", &der2, "\r\n"),
    wrap_pem("PRIVATE KEY", &der1, "\n"),
  );
  let opts = PemDecodeOptions {
    allowed_labels: &["CERTIFICATE", "PRIVATE KEY"],
    reject_nested: true,
  };
  assert_eq!(
    decode_pem_blocks(&chain, opts),
    Ok(vec![der1.to_vec(), der2.to_vec(), der1.to_vec()])
  );

  let disallowed = wrap_pem("RSA PRIVATE KEY", &der1, "\n");
  assert_eq!(
    decode_pem_blocks(
      &disallowed,
      PemDecodeOptions {
        allowed_labels: &["CERTIFICATE"],
        reject_nested: true,
      },
    ),
    Err(PemDecodeError::UnexpectedLabel("RSA PRIVATE KEY"))
  );

  let nested = format!(
    "-----BEGIN CERTIFICATE-----\n{}",
    wrap_pem("CERTIFICATE", &der1, "\n")
  );
  assert_eq!(
    decode_pem_blocks(&nested, opts),
    Err(PemDecodeError::NestedBegin)
  );
  assert_eq!(
    decode_pem_blocks(
      &nested,
      PemDecodeOptions {
        allowed_labels: &["CERTIFICATE"],
        reject_nested: false,
      },
    ),
    Ok(vec![der1.to_vec()])
  );

  assert_eq!(
    decode_pem_blocks(
      "-----END CERTIFICATE-----\n",
      PemDecodeOptions {
        allowed_labels: &["CERTIFICATE"],
        reject_nested: true,
      },
    ),
    Err(PemDecodeError::UnmatchedEnd)
  );
  assert_eq!(
    decode_pem_blocks(
      "-----BEGIN CERTIFICATE-----\nAAEC\n-----END PRIVATE KEY-----\n",
      opts,
    ),
    Err(PemDecodeError::MismatchedEnd("PRIVATE KEY"))
  );
  assert_eq!(
    decode_pem_blocks(
      "-----BEGIN CERTIFICATE-----\n!!!!\n-----END CERTIFICATE-----\n",
      opts,
    ),
    Err(PemDecodeError::InvalidBase64)
  );
  assert_eq!(
    decode_pem_blocks(
      "-----BEGIN CERTIFICATE-----\n-----END CERTIFICATE-----\n",
      opts,
    ),
    Err(PemDecodeError::EmptyPayload)
  );
  assert_eq!(
    decode_pem_blocks("-----BEGIN CERTIFICATE-----\nAAEC\n", opts),
    Err(PemDecodeError::Unterminated)
  );
}
