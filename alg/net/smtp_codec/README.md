[![crates.io](https://img.shields.io/crates/v/smtp_codec.svg)](https://crates.io/crates/smtp_codec) [![docs.rs](https://img.shields.io/docsrs/smtp_codec)](https://docs.rs/smtp_codec) [![license](https://img.shields.io/badge/license-MulanPSL--2.0-blue.svg)](https://license.coscl.org.cn/MulanPSL2)

# smtp_codec

Pure no-IO, `no_std` + `alloc` RFC 5321 / RFC 4616 SMTP command, envelope, mailbox, domain, and reply codec.

- [Features](#features)
- [Usage Demo](#usage-demo)
- [Cargo Features](#cargo-features)

## Features

- Zero I/O, zero regex, `#![forbid(unsafe_code)]`, `#![no_std]` with `alloc` by default
- Strict CRLF command-line parsing (`parse_cmd_line`, `parse_cmd_line_with_limit`) enforcing RFC 5321 §4.5.3.1.4 512-byte default line limit, ASCII-alphabetic verbs, and blocking bare `\r`, bare `\n`, `\0`, and embedded line-break smuggling
- RFC 5321 envelope path parsing (`parse_envelope_addr`) supporting null reverse-path `<>`, non-empty quoted local-parts with escaped characters, domainless `postmaster`, and `[IPv4]` / `[IPv6:...]` address literals
- Strict ESMTP `MAIL FROM` parameter validation (`parse_mail_params`, `extract_size_param`, `has_rcpt_params`) rejecting control characters, duplicate `SIZE`/`BODY` tokens, overflow, and unsupported parameters
- Canonical mailbox and DNS domain normalization (`split_mailbox_norm`, `normalize_domain`, `is_valid_mailbox`, `is_valid_domain_or_literal`, `split_email_domain`) enforcing single trailing root dot stripping, case-preserving quoted local-parts, and canonicalized `[IPv4]` / `[IPv6:...]` literals
- Multi-line reply parsing rejecting embedded CR/LF/control smuggling, reply sanitization and formatting, status-code clamping, and `EHLO` capability extraction (`parse_reply_code`, `sanitize_reply_msg`, `format_reply_line`, `parse_ehlo_caps`, `ehlo_has_starttls`)
- Optional `auth` feature for bounded RFC 4616 `AUTH PLAIN` decoding (`decode_auth_plain`, `decode_b64_raw`, capped by `MAX_AUTH_B64_LEN`) with proxy authorization (`authzid != authcid`) rejected

## Usage Demo

```rust
use smtp_codec::{
  MailParamErr, ehlo_has_starttls, extract_size_param, format_reply_line, normalize_domain,
  parse_cmd_line, parse_ehlo_caps, parse_envelope_addr, parse_mail_params, parse_reply_code,
  sanitize_reply_msg, split_mailbox_norm,
};

fn main() {
  let Some((verb, arg)) = parse_cmd_line("mail from:<\"a>b\"@Example.COM> SIZE=2048\r\n") else {
    return;
  };
  assert_eq!(verb, "MAIL");
  assert_eq!(parse_cmd_line("NOOP\n"), None);

  let sender = parse_envelope_addr(arg, "FROM", true);
  assert_eq!(sender.as_deref(), Some("\"a>b\"@Example.COM"));
  assert_eq!(extract_size_param(arg), Some(2048));
  assert_eq!(parse_mail_params(arg, 4096), Ok(Some(2048)));
  assert_eq!(
    parse_mail_params(arg, 1024),
    Err(MailParamErr::MsgTooLarge)
  );

  assert_eq!(
    split_mailbox_norm(" <Bot@Worker.EXAMPLE.> "),
    Some((String::from("bot"), String::from("worker.example")))
  );
  assert_eq!(
    normalize_domain("MX.Example.TEST."),
    Some(String::from("mx.example.test"))
  );

  let ehlo = "mx.example.test\nSTARTTLS\nSIZE 10485760\n8BITMIME";
  let caps = parse_ehlo_caps(ehlo);
  assert!(caps.starttls && ehlo_has_starttls(ehlo));
  assert_eq!(caps.size_limit, Some(10_485_760));
  assert!(caps.eight_bit_mime);

  assert_eq!(parse_reply_code("250-PIPELINING\r\n"), Some((250, true, "PIPELINING")));
  assert_eq!(sanitize_reply_msg("ok\r\n250 forged"), "ok  250 forged");
  assert_eq!(format_reply_line(250, "OK"), b"250 OK\r\n");
}
```

## Cargo Features

- Default (`[]`): `#![no_std]` + `alloc` with zero external dependencies
- `auth`: enables `decode_auth_plain` and `decode_b64_raw` via `base64` (`alloc`-only by default)
- `std`: enables `std` support when required by downstream callers
