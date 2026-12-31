use smtp_codec::{
  EhloCaps, ehlo_has_starttls, format_reply_line, normalize_deliver_err_code, normalize_perm_code,
  normalize_temp_code, parse_ehlo_caps, parse_reply_code, sanitize_reply_msg,
};

#[test]
fn reply_parsing_sanitization_and_formatting() {
  assert_eq!(
    parse_reply_code("250-PIPELINING\r\n"),
    Some((250, true, "PIPELINING"))
  );
  assert_eq!(parse_reply_code("250 OK\r\n"), Some((250, false, "OK")));
  assert_eq!(parse_reply_code("221"), Some((221, false, "")));
  assert_eq!(parse_reply_code("25"), None);
  assert_eq!(parse_reply_code("25a OK"), None);
  assert_eq!(parse_reply_code("250Xbad"), None);

  // Reject bare CR/LF, double CRLF, embedded CR/LF injection, and control bytes.
  assert_eq!(parse_reply_code("250 OK\r250 injected\r\n"), None);
  assert_eq!(parse_reply_code("250 OK\n250 injected\r\n"), None);
  assert_eq!(parse_reply_code("250 OK\n"), None);
  assert_eq!(parse_reply_code("250 OK\r"), None);
  assert_eq!(parse_reply_code("250 OK\r\n\r\n"), None);
  assert_eq!(parse_reply_code("250 OK\x00\r\n"), None);
  assert_eq!(parse_reply_code("250 OK\x07\r\n"), None);

  assert_eq!(
    sanitize_reply_msg("ok\r\n250 injected\x00\x1b!"),
    "ok  250 injected!"
  );
  assert_eq!(
    format_reply_line(250, "2.0.0 OK\r\n250 forged"),
    b"250 2.0.0 OK  250 forged\r\n"
  );
  assert_eq!(format_reply_line(221, ""), b"221\r\n");
}

#[test]
fn ehlo_caps_and_code_normalization() {
  let body = "mx.example.test\nPIPELINING\nstarttls\nsize 26214400\n8bitmime";
  assert_eq!(
    parse_ehlo_caps(body),
    EhloCaps {
      starttls: true,
      size_limit: Some(26_214_400),
      eight_bit_mime: true,
    }
  );
  assert!(ehlo_has_starttls(body));

  let bare_size = "mx.example.test\nSIZE\nSTARTTLS";
  assert_eq!(
    parse_ehlo_caps(bare_size),
    EhloCaps {
      starttls: true,
      size_limit: Some(0),
      eight_bit_mime: false,
    }
  );

  let no_tls = "mx.example.test\nSIZE invalid\nPIPELINING";
  assert_eq!(parse_ehlo_caps(no_tls), EhloCaps::default());
  assert!(!ehlo_has_starttls(no_tls));

  assert_eq!(normalize_temp_code(421), 421);
  assert_eq!(normalize_temp_code(550), 450);
  assert_eq!(normalize_perm_code(554), 554);
  assert_eq!(normalize_perm_code(450), 550);
  assert_eq!(normalize_deliver_err_code(452), 452);
  assert_eq!(normalize_deliver_err_code(550), 550);
  assert_eq!(normalize_deliver_err_code(250), 451);
}
