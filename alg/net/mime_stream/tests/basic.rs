use aok::{OK, Void};
use mime_stream::{
  DotStep, DotStuffer, DotUnstuffer, Error, MailBuilder, MimeParser, ParsedMail, ParserCfg,
  decode_rfc2047,
};

#[ctor::ctor(unsafe)]
fn _log_init() {
  log_init::init();
}

fn parse_chunked(raw: &[u8], cfg: ParserCfg, chunk_size: usize) -> mime_stream::Result<ParsedMail> {
  let mut parser = MimeParser::new(cfg);
  for chunk in raw.chunks(chunk_size) {
    parser.feed(chunk)?;
  }
  parser.finish()
}

#[test]
fn rfc2047_decode_adjacent_and_charset() -> Void {
  // Base64 UTF-8 + Q UTF-8 adjacent words fold separating whitespace.
  let s = decode_rfc2047("=?UTF-8?B?5L2g5aW9?= \r\n =?UTF-8?Q?=E4=B8=96=E7=95=8C?=");
  assert_eq!(s, "你好世界");

  // ISO-8859-1 Q encoding and underscore-to-space.
  let latin = decode_rfc2047("=?ISO-8859-1?Q?caf=E9_au_lait?=");
  assert_eq!(latin, "café au lait");

  // ASCII keeps valid range and replaces out-of-range bytes.
  let ascii = decode_rfc2047("=?US-ASCII?Q?ok_=FF?=");
  assert_eq!(ascii, "ok \u{FFFD}");

  // Whitespace between plain text and encoded word is preserved.
  let mixed = decode_rfc2047("Re: =?UTF-8?Q?hello_world?= !");
  assert_eq!(mixed, "Re: hello world !");

  // Malformed encoded word is kept verbatim without panicking.
  let bad = decode_rfc2047("=?UTF-8?X?nope?= =?UTF-8?Q?bad=ZZ?=");
  assert_eq!(bad, "=?UTF-8?X?nope?= =?UTF-8?Q?bad=ZZ?=");

  OK
}

#[test]
fn base64_body_decodes_across_chunks() -> Void {
  let raw = b"From: sender@example.com\r\n\
Subject: base64\r\n\
Content-Type: text/plain; charset=utf-8\r\n\
Content-Transfer-Encoding: base64\r\n\
\r\n\
aGVsbG8g\r\n\
d29ybGQ=\r\n";
  let cfg = ParserCfg::default();
  let whole = parse_chunked(raw, cfg, raw.len())?;
  assert_eq!(whole.snippet, "hello world");
  for size in [1usize, 2, 3, 5, 7] {
    let chunked = parse_chunked(raw, cfg, size)?;
    assert_eq!(
      chunked.snippet, whole.snippet,
      "mismatch at chunk size {size}"
    );
  }
  OK
}

#[test]
fn stream_consistency_and_nested_attachment_offset() -> Void {
  let att_a = b"ALPHA-PAYLOAD-0123456789";
  let att_b = b"BETA\r\nBINARY\r\n--not-a-boundary\r\nEND";

  let mut raw = Vec::new();
  raw.extend_from_slice(
    b"From: =?UTF-8?B?5byg5LiJ?= <sender@example.com>\r\n\
To: \"Doe, John\" <john@example.com>, jane@example.com\r\n\
Cc: ops@example.com\r\n\
Subject: =?UTF-8?B?6YKu5Lu2?= =?UTF-8?Q?_?= =?UTF-8?Q?test?=\r\n\
Date: Mon, 22 Dec 2026 06:00:00 +0000\r\n\
Message-ID: <m1@example.com>\r\n\
In-Reply-To: <m0@example.com>\r\n\
Auto-Submitted: auto-generated\r\n\
Received: from a by b; Mon, 22 Dec 2026 05:59:00 +0000\r\n\
Received: from b by c; Mon, 22 Dec 2026 06:00:00 +0000\r\n\
MIME-Version: 1.0\r\n\
Content-Type: multipart/mixed; boundary=\"outer\"\r\n\
\r\n\
preamble ignored\r\n\
--outer\r\n\
Content-Type: multipart/alternative; boundary=\"inner\"\r\n\
\r\n\
--inner\r\n\
Content-Type: text/plain; charset=utf-8\r\n\
Content-Transfer-Encoding: quoted-printable\r\n\
\r\n\
=E4=BD=A0=E5=A5=BD   \r\n  world=\r\n!\r\n\
--inner\r\n\
Content-Type: text/html; charset=utf-8\r\n\
\r\n\
<p>ignored html</p>\r\n\
--inner--\r\n\
--outer\r\n\
Content-Type: application/octet-stream; name=\"a.bin\"\r\n\
Content-Disposition: attachment; filename=\"a.bin\"\r\n\
\r\n",
  );
  raw.extend_from_slice(att_a);
  raw.extend_from_slice(
    b"\r\n\
--outer\r\n\
Content-Type: text/plain; charset=utf-8\r\n\
Content-Disposition: attachment; filename*=UTF-8''%E6%B5%8B%E8%AF%95.txt\r\n\
\r\n",
  );
  raw.extend_from_slice(att_b);
  raw.extend_from_slice(
    b"\r\n\
--outer\r\n\
Content-Type: image/png\r\n\
Content-Disposition: attachment; filename=\"empty.png\"\r\n\
\r\n\
\r\n\
--outer--\r\n\
epilogue ignored\r\n",
  );

  let cfg = ParserCfg::default();
  let whole = parse_chunked(&raw, cfg, raw.len())?;

  // Verify exact byte-by-byte and small-chunk equality with whole-buffer parse.
  for size in [1usize, 2, 3, 5, 7, 13, 31] {
    let chunked = parse_chunked(&raw, cfg, size)?;
    assert_eq!(chunked, whole, "mismatch at chunk size {size}");
  }

  assert_eq!(whole.from.as_deref(), Some("张三 <sender@example.com>"));
  assert_eq!(
    whole.to_li,
    vec!["\"Doe, John\" <john@example.com>", "jane@example.com"]
  );
  assert_eq!(whole.cc_li, vec!["ops@example.com"]);
  assert_eq!(whole.subject.as_deref(), Some("邮件 test"));
  assert_eq!(whole.message_id.as_deref(), Some("<m1@example.com>"));
  assert_eq!(whole.in_reply_to.as_deref(), Some("<m0@example.com>"));
  assert_eq!(whole.auto_submitted.as_deref(), Some("auto-generated"));
  assert_eq!(whole.received_cnt, 2);
  assert_eq!(whole.snippet, "你好 world!");

  assert_eq!(whole.attachment_li.len(), 3);

  let a0 = &whole.attachment_li[0];
  assert_eq!(a0.file_name.as_deref(), Some("a.bin"));
  assert_eq!(a0.content_type, "application/octet-stream");
  assert_eq!(a0.disposition.as_deref(), Some("attachment"));
  assert_eq!(
    &raw[a0.offset as usize..(a0.offset + a0.len) as usize],
    att_a
  );

  let a1 = &whole.attachment_li[1];
  assert_eq!(a1.file_name.as_deref(), Some("测试.txt"));
  assert_eq!(a1.content_type, "text/plain");
  assert_eq!(a1.disposition.as_deref(), Some("attachment"));
  assert_eq!(
    &raw[a1.offset as usize..(a1.offset + a1.len) as usize],
    att_b
  );

  let a2 = &whole.attachment_li[2];
  assert_eq!(a2.file_name.as_deref(), Some("empty.png"));
  assert_eq!(a2.len, 0);

  OK
}

#[test]
fn snippet_utf8_safe_truncation_across_chunks() -> Void {
  let body = "中".repeat(120); // 360 UTF-8 bytes
  let raw = MailBuilder::new()
    .subject("truncate")?
    .body_text(&body)
    .finish()?;

  let cfg = ParserCfg {
    max_snippet_byte: 256,
    ..ParserCfg::default()
  };
  let whole = parse_chunked(&raw, cfg, raw.len())?;
  assert!(whole.snippet.len() <= 256);
  // 256 / 3 = 85 complete 3-byte chars (255 bytes).
  assert_eq!(whole.snippet.len(), 255);
  assert_eq!(whole.snippet, "中".repeat(85));

  let byte_by_byte = parse_chunked(&raw, cfg, 1)?;
  assert_eq!(byte_by_byte.snippet, whole.snippet);
  OK
}

#[test]
fn limits_reject_oversized_header_and_deep_nesting() -> Void {
  let long_line = format!("Subject: {}\r\n\r\nbody", "a".repeat(200));
  let cfg_line = ParserCfg {
    max_header_line_byte: 64,
    ..ParserCfg::default()
  };
  assert_eq!(
    parse_chunked(long_line.as_bytes(), cfg_line, 7),
    Err(Error::HeaderLineTooLong { limit: 64 })
  );

  let many_header =
    b"From: a@example.com\r\nTo: b@example.com\r\nSubject: hello world\r\n\r\nhi".to_vec();
  let cfg_total = ParserCfg {
    max_header_total_byte: 40,
    ..ParserCfg::default()
  };
  assert_eq!(
    parse_chunked(&many_header, cfg_total, 5),
    Err(Error::HeaderTooLarge { limit: 40 })
  );

  let nested = b"Content-Type: multipart/mixed; boundary=\"b1\"\r\n\r\n\
--b1\r\n\
Content-Type: multipart/mixed; boundary=\"b2\"\r\n\r\n\
--b2\r\n\
Content-Type: multipart/mixed; boundary=\"b3\"\r\n\r\n\
--b3\r\n\
Content-Type: text/plain\r\n\r\ndeep\r\n\
--b3--\r\n--b2--\r\n--b1--\r\n";
  let cfg_depth = ParserCfg {
    max_nest_depth: 2,
    ..ParserCfg::default()
  };
  assert_eq!(
    parse_chunked(nested, cfg_depth, 11),
    Err(Error::MaxNestDepth { limit: 2 })
  );

  OK
}

#[test]
fn builder_rejects_crlf_injection() -> Void {
  assert_eq!(
    MailBuilder::new()
      .subject("ok\r\nBcc: evil@example.com")
      .err(),
    Some(Error::CrlfInjection)
  );
  assert_eq!(
    MailBuilder::new().from("a@example.com\nX-Evil: 1").err(),
    Some(Error::CrlfInjection)
  );
  assert_eq!(
    MailBuilder::new()
      .header("X-Test", "val\r\nInjected: 1")
      .err(),
    Some(Error::CrlfInjection)
  );
  assert_eq!(
    MailBuilder::new().header("X-Bad\r\nName", "val").err(),
    Some(Error::CrlfInjection)
  );

  let built = MailBuilder::new()
    .from("a@example.com")?
    .to("b@example.com")?
    .cc("c@example.com")?
    .reply_to("r@example.com")?
    .references("<r0@example.com>")?
    .header("X-Custom", "value")?
    .body_text("line1\nline2")
    .finish()?;
  let text = String::from_utf8(built)?;
  assert!(text.contains("Reply-To: r@example.com\r\n"));
  assert!(text.contains("References: <r0@example.com>\r\n"));
  assert!(text.contains("X-Custom: value\r\n"));
  assert!(text.ends_with("\r\n\r\nline1\r\nline2"));
  OK
}

#[test]
fn dot_stuffing_roundtrip_and_streaming() -> Void {
  let payload = b"first line\r\n.dot start\r\n..\r\n.\r\nlast line\r\n";

  // Stuff in 3-byte chunks.
  let mut stuffed = Vec::new();
  let mut stuffer = DotStuffer::new();
  for chunk in payload.chunks(3) {
    stuffer.push(chunk, &mut stuffed);
  }
  stuffer.finish(&mut stuffed);
  assert_eq!(
    stuffed,
    b"first line\r\n..dot start\r\n...\r\n..\r\nlast line\r\n.\r\n"
  );

  // Append trailing pipelined SMTP command to verify exact consumed count.
  let mut wire = stuffed.clone();
  wire.extend_from_slice(b"QUIT\r\n");

  let mut unstuffer = DotUnstuffer::new();
  let mut out = Vec::new();
  let mut total = 0usize;
  let mut done = false;
  for chunk in wire.chunks(2) {
    match unstuffer.push(chunk, &mut out)? {
      DotStep::NeedMore { consumed } => {
        total += consumed;
      }
      DotStep::Done { consumed } => {
        total += consumed;
        done = true;
        break;
      }
    }
  }
  assert!(done);
  assert_eq!(total, stuffed.len());
  assert_eq!(out, payload);

  // Empty payload round-trip.
  let mut empty_wire = Vec::new();
  let mut empty_stuffer = DotStuffer::new();
  empty_stuffer.finish(&mut empty_wire);
  assert_eq!(empty_wire, b".\r\n");
  let mut empty_out = Vec::new();
  let mut empty_unstuffer = DotUnstuffer::new();
  assert_eq!(
    empty_unstuffer.push(&empty_wire, &mut empty_out)?,
    DotStep::Done { consumed: 3 }
  );
  assert!(empty_out.is_empty());

  // Non-CRLF tail gets terminated with \r\n.\r\n.
  let mut tail_wire = Vec::new();
  let mut tail_stuffer = DotStuffer::new();
  tail_stuffer.push(b"abc", &mut tail_wire);
  tail_stuffer.finish(&mut tail_wire);
  assert_eq!(tail_wire, b"abc\r\n.\r\n");

  // Bare CR and bare LF are normalized to strict CRLF by DotStuffer and unstuff identically.
  let mut bare_wire = Vec::new();
  let mut bare_stuffer = DotStuffer::new();
  for chunk in b"a\nb\rc\r.dot\r".chunks(2) {
    bare_stuffer.push(chunk, &mut bare_wire);
  }
  bare_stuffer.finish(&mut bare_wire);
  assert_eq!(bare_wire, b"a\r\nb\r\nc\r\n..dot\r\n.\r\n");

  let mut bare_out = Vec::new();
  let mut bare_unstuffer = DotUnstuffer::new();
  assert_eq!(
    bare_unstuffer.push(&bare_wire, &mut bare_out)?,
    DotStep::Done {
      consumed: bare_wire.len()
    }
  );
  assert_eq!(bare_out, b"a\r\nb\r\nc\r\n.dot\r\n");

  OK
}

#[test]
fn dot_unstuffer_rejects_smtp_smuggling_sequences_across_chunk_boundaries() -> Void {
  // Each smuggled payload embeds a bogus early terminator before a real `\r\n.\r\n`.
  // The state machine must NOT stop early at the bogus sequence, must drain until
  // the real `\r\n.\r\n`, and must return `Error::InvalidDotStream`.
  let smuggle_cases: &[&[u8]] = &[
    b".\nMAIL FROM:<evil@a>\r\n.\r\nQUIT\r\n",
    b"hi\r.\r\nMAIL FROM:<evil@a>\r\n.\r\n",
    b"hi\n.\r\nMAIL FROM:<evil@a>\r\n.\r\n",
    b"hi\n.\nMAIL FROM:<evil@a>\r\n.\r\n",
    b"hi\r\n.\nMAIL FROM:<evil@a>\r\n.\r\n",
    b"bare\rcr inside body\r\n.\r\n",
    b"bare\nlf inside body\r\n.\r\n",
    b"\n.\r\n\r\n.\r\n",
    b"\r.\r\n\r\n.\r\n",
  ];

  for &wire in smuggle_cases {
    for step_size in [1usize, 2, 3, wire.len()] {
      let mut unstuffer = DotUnstuffer::new();
      let mut out = Vec::new();
      let mut err_seen = None;
      let mut total = 0usize;
      for chunk in wire.chunks(step_size) {
        match unstuffer.push(chunk, &mut out) {
          Ok(DotStep::NeedMore { consumed }) => {
            total += consumed;
          }
          Ok(DotStep::Done { .. }) => {
            panic!(
              "smuggle case accepted with Done (step={step_size}): {:?}",
              String::from_utf8_lossy(wire)
            );
          }
          Err(err) => {
            err_seen = Some(err);
            break;
          }
        }
      }
      assert_eq!(
        err_seen,
        Some(Error::InvalidDotStream),
        "expected InvalidDotStream for {:?} (step={step_size})",
        String::from_utf8_lossy(wire)
      );
      assert!(unstuffer.smuggle_detected());
      // Ensure we drained past the smuggled MAIL FROM payload up to the real terminator.
      if let Some(mail_pos) = wire.windows(9).position(|w| w == b"MAIL FROM") {
        assert!(
          total + step_size >= mail_pos,
          "must not stop before smuggled payload: total={total} mail_pos={mail_pos}"
        );
      }
    }
  }

  OK
}

#[test]
fn folded_references_header_expands_like_folded_in_reply_to() -> Void {
  let raw = b"From: a@example.com\r\n\
Message-ID: <m3@example.com>\r\n\
In-Reply-To: <m0@example.com>\r\n\
\t<m1@example.com>\r\n\
References: <root@example.com>\r\n\
\t<mid@example.com>\r\n\
\x20<leaf@example.com>\r\n\
\r\n\
body\r\n";

  let cfg = ParserCfg::default();
  let whole = parse_chunked(raw, cfg, raw.len())?;
  // Folded continuation lines collapse to one single-space separated chain, same as In-Reply-To.
  assert_eq!(
    whole.in_reply_to.as_deref(),
    Some("<m0@example.com> <m1@example.com>")
  );
  assert_eq!(
    whole.references.as_deref(),
    Some("<root@example.com> <mid@example.com> <leaf@example.com>")
  );

  // Streaming across every chunk boundary yields the identical expanded header value.
  for size in [1usize, 2, 3, 5, 11] {
    let chunked = parse_chunked(raw, cfg, size)?;
    assert_eq!(chunked, whole, "mismatch at chunk size {size}");
  }

  // Absent References stays None instead of collapsing into an empty string.
  let no_refs = parse_chunked(b"From: a@example.com\r\n\r\nbody", cfg, 3)?;
  assert_eq!(no_refs.references, None);
  OK
}

#[test]
fn ex2_06_references_mixed_wsp_folding_and_size_limits() -> Void {
  // Mixed space/tab folding and case-insensitive header matching match `In-Reply-To`.
  let mixed = b"references:  \t <r1@ex>\r\n \t \t <r2@ex>\r\n\t \r\n\t<r3@ex>\r\n\r\nbody";
  let parsed = parse_chunked(mixed, ParserCfg::default(), 4)?;
  assert_eq!(
    parsed.references.as_deref(),
    Some("<r1@ex> <r2@ex> <r3@ex>")
  );

  // Oversized single References line hits `max_header_line_byte`.
  let too_long_line = format!("References: <{}>\r\n\r\nbody", "x".repeat(90));
  let cfg_line = ParserCfg {
    max_header_line_byte: 48,
    ..ParserCfg::default()
  };
  assert_eq!(
    parse_chunked(too_long_line.as_bytes(), cfg_line, 5),
    Err(Error::HeaderLineTooLong { limit: 48 })
  );

  // Folded References across short lines still bounds total header bytes.
  let mut folded_over_total = Vec::new();
  folded_over_total.extend_from_slice(b"References: <r0@example.com>\r\n");
  for i in 1..=6 {
    folded_over_total.extend_from_slice(format!("\t<r{i}@example.com>\r\n").as_bytes());
  }
  folded_over_total.extend_from_slice(b"\r\nbody");
  let cfg_total = ParserCfg {
    max_header_line_byte: 64,
    max_header_total_byte: 96,
    ..ParserCfg::default()
  };
  assert_eq!(
    parse_chunked(&folded_over_total, cfg_total, 7),
    Err(Error::HeaderTooLarge { limit: 96 })
  );
  OK
}

#[test]
fn gv6_15_boundary_lws_capped_at_128_bytes_prevents_unbounded_buffering() -> Void {
  // 128 trailing spaces/tabs must still match the multipart boundary.
  let lws_128 = " \t".repeat(64);
  let valid = format!(
    "Content-Type: multipart/mixed; boundary=b\r\n\r\n--b{lws_128}\r\nContent-Type: text/plain\r\n\r\nhi\r\n--b--{lws_128}\r\n"
  );
  let ok_mail = parse_chunked(valid.as_bytes(), ParserCfg::default(), 17)?;
  assert_eq!(ok_mail.text_snippet.as_deref(), Some("hi"));

  // 129+ spaces (up to 1 MiB) after `--b` must NOT buffer the entire line as a candidate boundary;
  // it falls back to `InLine` body emission and never confuses the real closing `--b--`.
  let mut payload = Vec::from(
    b"Content-Type: multipart/mixed; boundary=b\r\n\r\n--b\r\nContent-Type: text/plain\r\n\r\n--b"
      .as_slice(),
  );
  payload.resize(payload.len() + 1024 * 1024, b' ');
  payload.extend_from_slice(b"\r\n--b--\r\n");

  for step in [4096_usize, payload.len()] {
    let cfg = ParserCfg {
      max_snippet_byte: 512,
      ..ParserCfg::default()
    };
    let parsed = parse_chunked(&payload, cfg, step)?;
    let snip = parsed.text_snippet.as_deref().unwrap_or("");
    assert!(snip.starts_with("--b"), "step={step} snip={snip:?}");
    assert!(snip.len() <= 512);
    assert!(parsed.attachments.is_empty());
  }
  OK
}
