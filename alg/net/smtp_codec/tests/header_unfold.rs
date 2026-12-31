use smtp_codec::{
  TopHeaderIter, is_valid_rfc5322_header_name, reject_ctl_or_nul, validate_raw_mime,
  validate_rfc5322_header_name,
};

#[test]
fn reject_ctl_or_nul_blocks_header_injection() {
  assert!(reject_ctl_or_nul("subject", "hello world").is_ok());
  assert!(reject_ctl_or_nul("subject", "hello\r\nBcc: evil@example.com").is_err());
  assert!(reject_ctl_or_nul("subject", "hello\rworld").is_err());
  assert!(reject_ctl_or_nul("subject", "hello\nworld").is_err());
  assert!(reject_ctl_or_nul("subject", "hello\0world").is_err());
}

#[test]
fn validate_rfc5322_header_name_checks_ascii_graphic_without_colon() {
  assert!(is_valid_rfc5322_header_name("X-Worker-Note"));
  assert!(validate_rfc5322_header_name("X-Worker-Note").is_ok());
  assert!(!is_valid_rfc5322_header_name(""));
  assert!(!is_valid_rfc5322_header_name("Bad:Name"));
  assert!(!is_valid_rfc5322_header_name("Bad Name"));
  assert!(!is_valid_rfc5322_header_name("Bad\tName"));
  assert!(!is_valid_rfc5322_header_name("BadName\u{00e9}"));
  assert!(validate_rfc5322_header_name("Bad:Name").is_err());
}

#[test]
fn top_header_iter_unfolds_continuations_without_allocating() {
  let raw = b"From: a@example.com\r\n\
References: <m1@example.com>\r\n\
\t<m2@example.com>\r\n\
\x20<m3@example.com>\r\n\
Subject: hi\n\
\n\
body ignored\r\n";
  let iter = TopHeaderIter::new(raw);
  assert_eq!(iter.sep_offset(), raw.len() - "body ignored\r\n".len() - 1);
  assert_eq!(iter.body_offset(), raw.len() - "body ignored\r\n".len());
  let fields: Vec<_> = iter.collect();
  assert_eq!(fields.len(), 3);
  assert_eq!(fields[0].name, b"From");
  assert_eq!(fields[0].value, b" a@example.com");
  assert_eq!(fields[0].raw_with_eol, b"From: a@example.com\r\n");
  assert_eq!(fields[1].name, b"References");
  assert_eq!(
    fields[1].raw_with_eol,
    b"References: <m1@example.com>\r\n\t<m2@example.com>\r\n <m3@example.com>\r\n"
  );
  assert_eq!(
    fields[1].value,
    b" <m1@example.com>\r\n\t<m2@example.com>\r\n <m3@example.com>"
  );
  assert_eq!(fields[2].name, b"Subject");
  assert_eq!(fields[2].value, b" hi");
}

#[test]
fn top_header_iter_reports_absent_separator_and_skips_malformed_lines() {
  let raw = b"X-Ok: 1\r\nNoColonLine\r\nX-Trimmed : 2\r\n";
  let iter = TopHeaderIter::new(raw);
  assert_eq!(iter.sep_offset(), raw.len());
  assert_eq!(iter.body_offset(), raw.len());
  let fields: Vec<_> = iter.collect();
  assert_eq!(fields.len(), 2);
  assert_eq!(fields[0].name, b"X-Ok");
  assert_eq!(fields[1].name, b"X-Trimmed");
  assert_eq!(fields[1].value, b" 2");
}

#[test]
fn validate_raw_mime_accepts_crlf_headers_and_folded_lines() {
  let raw = b"From: a@example.com\r\n\
Subject: hello\r\n\
\tworld\r\n\
\r\n\
body\n";
  assert!(validate_raw_mime(raw).is_ok());
}

#[test]
fn validate_raw_mime_rejects_bad_line_endings_and_header_syntax() {
  assert!(validate_raw_mime(b"From: a@example.com\0\r\n\r\n").is_err());
  assert!(validate_raw_mime(b"From: a@example.com\r\r\n\r\n").is_err());
  assert!(validate_raw_mime(b"From: a@example.com\n\n").is_err());
  assert!(validate_raw_mime(b"NoColonLine\r\n\r\n").is_err());
  assert!(validate_raw_mime(b"Bad Name: value\r\n\r\n").is_err());
  assert!(validate_raw_mime(b"\xff: value\r\n\r\n").is_err());
  assert!(validate_raw_mime(b" folded first\r\nFrom: a@example.com\r\n\r\n").is_err());
  assert!(validate_raw_mime(b"\r\nbody only").is_err());
}
