use smtp_codec::{
  MailParamErr, ehlo_has_starttls, extract_size_param, format_reply_line, normalize_domain,
  parse_cmd_line, parse_ehlo_caps, parse_envelope_addr, parse_mail_params, parse_reply_code,
  sanitize_reply_msg, split_mailbox_norm,
};

fn main() {
  // Parse an SMTP command line and reject bare LF smuggling.
  let Some((verb, arg)) = parse_cmd_line("mail from:<\"a>b\"@Example.COM> SIZE=2048\r\n") else {
    return;
  };
  assert_eq!(verb, "MAIL");
  assert_eq!(parse_cmd_line("NOOP\n"), None);

  // Parse envelope reverse-path and validate ESMTP parameters.
  let sender = parse_envelope_addr(arg, "FROM", true);
  assert_eq!(sender.as_deref(), Some("\"a>b\"@Example.COM"));
  assert_eq!(extract_size_param(arg), Some(2048));
  assert_eq!(parse_mail_params(arg, 4096), Ok(Some(2048)));
  assert_eq!(parse_mail_params(arg, 1024), Err(MailParamErr::MsgTooLarge));

  // Normalize mailbox and domain names.
  assert_eq!(
    split_mailbox_norm(" <Bot@Worker.EXAMPLE.> "),
    Some((String::from("bot"), String::from("worker.example")))
  );
  assert_eq!(
    normalize_domain("MX.Example.TEST."),
    Some(String::from("mx.example.test"))
  );

  // Parse EHLO capabilities and sanitize reply text.
  let ehlo = "mx.example.test\nSTARTTLS\nSIZE 10485760\n8BITMIME";
  let caps = parse_ehlo_caps(ehlo);
  assert!(caps.starttls);
  assert!(ehlo_has_starttls(ehlo));
  assert_eq!(caps.size_limit, Some(10_485_760));
  assert!(caps.eight_bit_mime);

  assert_eq!(
    parse_reply_code("250-PIPELINING\r\n"),
    Some((250, true, "PIPELINING"))
  );
  assert_eq!(sanitize_reply_msg("ok\r\n250 forged"), "ok  250 forged");
  assert_eq!(format_reply_line(250, "OK"), b"250 OK\r\n");

  #[cfg(feature = "auth")]
  {
    let creds = smtp_codec::decode_auth_plain("AGFsaWNlQGV4YW1wbGUudGVzdABwQHNzAQ==");
    assert_eq!(
      creds,
      Some((String::from("alice@example.test"), b"p@ss\x01".to_vec()))
    );
  }

  println!("smtp_codec demo ok: verb={verb}");
}
