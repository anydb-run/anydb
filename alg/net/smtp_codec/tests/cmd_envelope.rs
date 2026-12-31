use smtp_codec::{
  MAX_CMD_LINE_BYTE, MailParamErr, extract_size_param, has_rcpt_params, parse_cmd_line,
  parse_cmd_line_with_limit, parse_envelope_addr, parse_mail_params,
};

#[test]
fn cmd_line_crlf_injection_limits_and_verbs() {
  assert_eq!(
    parse_cmd_line("mail from:<a@example.test>\r\n"),
    Some((String::from("MAIL"), "from:<a@example.test>"))
  );
  assert_eq!(
    parse_cmd_line("STARTTLS\t\r\n"),
    Some((String::from("STARTTLS"), ""))
  );
  assert_eq!(parse_cmd_line("NOOP\r\n"), Some((String::from("NOOP"), "")));

  // Reject missing CRLF, bare LF, bare CR, empty lines, embedded CR/LF, and control chars.
  assert_eq!(parse_cmd_line("ehlo client.example"), None);
  assert_eq!(parse_cmd_line("\r\n"), None);
  assert_eq!(parse_cmd_line("   \r\n"), None);
  assert_eq!(parse_cmd_line(""), None);
  assert_eq!(parse_cmd_line("NOOP\n"), None);
  assert_eq!(parse_cmd_line("NOOP\r"), None);
  assert_eq!(parse_cmd_line("NOOP\rEHLO x\r\n"), None);
  assert_eq!(parse_cmd_line("NOOP\nEHLO x\r\n"), None);
  assert_eq!(parse_cmd_line("MAIL FROM:<a@b>\nRCPT TO:<c@d>\r\n"), None);
  assert_eq!(parse_cmd_line("NOOP \x00\r\n"), None);
  assert_eq!(parse_cmd_line("NOOP \x07\r\n"), None);
  assert_eq!(parse_cmd_line("NOOP \x7f\r\n"), None);

  // Reject non-alphabetic or leading-space verbs.
  assert_eq!(parse_cmd_line("123 arg\r\n"), None);
  assert_eq!(parse_cmd_line("EH!O arg\r\n"), None);
  assert_eq!(parse_cmd_line("AUTH_PLAIN\r\n"), None);
  assert_eq!(parse_cmd_line(" NOOP\r\n"), None);

  // Enforce RFC 5321 §4.5.3.1.4 512-byte limit by default and allow explicit custom limit.
  assert_eq!(MAX_CMD_LINE_BYTE, 512);
  let exact_512 = format!("EHLO {}\r\n", "a".repeat(512 - 7));
  assert_eq!(exact_512.len(), 512);
  assert!(parse_cmd_line(&exact_512).is_some());

  let over_512 = format!("EHLO {}\r\n", "a".repeat(512 - 6));
  assert_eq!(over_512.len(), 513);
  assert_eq!(parse_cmd_line(&over_512), None);
  assert!(parse_cmd_line_with_limit(&over_512, 1024).is_some());
}

#[test]
fn envelope_addr_quotes_postmaster_and_ip_literals() {
  assert_eq!(
    parse_envelope_addr("FROM:<>", "FROM", true),
    Some(String::new())
  );
  assert_eq!(parse_envelope_addr("FROM:<>", "FROM", false), None);
  assert_eq!(
    parse_envelope_addr("FROM:<alice@example.test> SIZE=2048", "FROM", true),
    Some(String::from("alice@example.test"))
  );
  assert_eq!(
    parse_envelope_addr("FROM:alice@example.test", "FROM", true),
    None
  );
  assert_eq!(parse_envelope_addr("TO:<a@b@c.test>", "TO", false), None);
  assert_eq!(
    parse_envelope_addr("FROM:<a@b.test>\r\n", "FROM", false),
    None
  );
  assert_eq!(
    parse_envelope_addr("FROM:\x00<a@b.test>", "FROM", false),
    None
  );

  // Quoted local-parts containing '>' and escaped quotes, rejecting empty ""@domain.
  assert_eq!(
    parse_envelope_addr("FROM:<\"a>b \\\"c\\\" d\"@example.test>", "FROM", false),
    Some(String::from("\"a>b \\\"c\\\" d\"@example.test"))
  );
  assert_eq!(
    parse_envelope_addr("FROM:<\"\"@example.test>", "FROM", false),
    None
  );
  assert_eq!(
    parse_envelope_addr("FROM:<\"unterminated@example.test>", "FROM", false),
    None
  );
  assert_eq!(
    parse_envelope_addr("FROM:<\"ctrl\x07\"@example.test>", "FROM", false),
    None
  );

  // Domainless postmaster is allowed only for RCPT TO.
  assert_eq!(
    parse_envelope_addr("TO:<Postmaster>", "TO", false),
    Some(String::from("Postmaster"))
  );
  assert_eq!(
    parse_envelope_addr("FROM:<Postmaster>", "FROM", false),
    None
  );

  // IPv4 and IPv6 domain literals.
  assert_eq!(
    parse_envelope_addr("FROM:<u@[192.0.2.1]>", "FROM", false),
    Some(String::from("u@[192.0.2.1]"))
  );
  assert_eq!(
    parse_envelope_addr("TO:<u@[IPv6:2001:db8::1]>", "TO", false),
    Some(String::from("u@[IPv6:2001:db8::1]"))
  );
  assert_eq!(
    parse_envelope_addr("TO:<u@[ipv6:::1]>", "TO", false),
    Some(String::from("u@[ipv6:::1]"))
  );
  assert_eq!(parse_envelope_addr("TO:<u@[999.0.0.1]>", "TO", false), None);
  assert_eq!(
    parse_envelope_addr("TO:<u@[IPv6:not-an-ip]>", "TO", false),
    None
  );

  // Length limits and UTF-8 boundary safety.
  assert_eq!(
    parse_envelope_addr(
      &format!("TO:<{}@example.test>", "a".repeat(65)),
      "TO",
      false
    ),
    None
  );
  assert_eq!(parse_envelope_addr("éFROM:<a@b.test>", "FROM", false), None);
}

#[test]
fn mail_params_size_body_duplicates_and_rcpt_params() {
  assert_eq!(parse_mail_params("FROM:<a@b.test>", 4096), Ok(None));
  assert_eq!(
    parse_mail_params("FROM:<a@b.test> SIZE=512 BODY=8BITMIME", 4096),
    Ok(Some(512))
  );
  assert_eq!(
    parse_mail_params("FROM:<a@b.test> body=7bit", 4096),
    Ok(None)
  );

  // Reject CRLF/control smuggling inside MAIL FROM parameters.
  assert_eq!(
    parse_mail_params("FROM:<a@b>\r\nSIZE=10", 4096),
    Err(MailParamErr::BadSyntax)
  );
  assert_eq!(
    parse_mail_params("FROM:<a@b>\tSIZE=10", 4096),
    Err(MailParamErr::BadSyntax)
  );
  assert_eq!(
    parse_mail_params("FROM:<a@b> SIZE=10\x00", 4096),
    Err(MailParamErr::BadSyntax)
  );

  // Duplicate SIZE or BODY parameters must be rejected.
  assert_eq!(
    parse_mail_params("FROM:<a@b.test> SIZE=10 SIZE=20", 4096),
    Err(MailParamErr::BadSyntax)
  );
  assert_eq!(
    parse_mail_params("FROM:<a@b.test> BODY=7BIT BODY=8BITMIME", 4096),
    Err(MailParamErr::BadSyntax)
  );
  assert_eq!(
    parse_mail_params("FROM:<a@b.test> SIZE=+10", 4096),
    Err(MailParamErr::BadSyntax)
  );
  assert_eq!(
    parse_mail_params("FROM:<a@b.test> SIZE=", 4096),
    Err(MailParamErr::BadSyntax)
  );
  assert_eq!(
    parse_mail_params("FROM:<a@b.test> BODY=BINARYMIME", 4096),
    Err(MailParamErr::BadSyntax)
  );
  assert_eq!(
    parse_mail_params("FROM:<a@b.test> SIZE=4097", 4096),
    Err(MailParamErr::MsgTooLarge)
  );
  assert_eq!(
    parse_mail_params("FROM:<a@b.test> SIZE=99999999999999999999999", 4096),
    Err(MailParamErr::MsgTooLarge)
  );
  assert_eq!(
    parse_mail_params("FROM:<a@b.test> REQUIRETLS", 4096),
    Err(MailParamErr::UnsupportedParam)
  );
  assert_eq!(
    parse_mail_params("FROM:<a@b.test> äbcdef=1", 4096),
    Err(MailParamErr::UnsupportedParam)
  );

  assert_eq!(extract_size_param("FROM:<a@b.test> SIZE=+10"), None);
  assert_eq!(extract_size_param("FROM:<a@b.test> SIZE=10 SIZE=20"), None);
  assert_eq!(
    extract_size_param("FROM:<a@b.test> SIZE=10 REQUIRETLS"),
    None
  );
  assert_eq!(extract_size_param("FROM:<a@b.test>\r\nSIZE=10"), None);
  assert_eq!(
    extract_size_param("FROM:<a@b.test> SIZE=512 BODY=8BITMIME"),
    Some(512)
  );

  assert!(!has_rcpt_params("TO:<a@b.test>"));
  assert!(!has_rcpt_params("TO:<a@b.test>   "));
  assert!(has_rcpt_params("TO:<a@b.test> NOTIFY=NEVER"));
  assert!(has_rcpt_params("TO:<a@b"));
  assert!(has_rcpt_params("TO:<a@b.test>\r\n"));
}
