//! PF2_03 RFC 5322, RFC 2047, MIME nesting, and dot-stuffing boundary tests.

use aok::{OK, Void};
use mime_stream::{
  DotStep, DotStuffer, DotUnstuffer, Error, MimeParser, ParsedMail, ParserCfg, decode_rfc2047,
};

#[ctor::ctor(unsafe)]
fn _log_init() {
  log_init::init();
}

fn parse_chunked(raw: &[u8], cfg: ParserCfg, chunk_size: usize) -> mime_stream::Result<ParsedMail> {
  let mut parser = MimeParser::new(cfg);
  for chunk in raw.chunks(chunk_size.max(1)) {
    parser.feed(chunk)?;
  }
  parser.finish()
}

#[test]
fn rfc5322_folded_headers_auto_submitted_and_missing_or_duplicate_fields() -> Void {
  let raw = b"From: Alice <alice@example.com>\r\n\
From: =?UTF-8?Q?Bob?= <bob@example.com>\r\n\
Subject: First line\r\n\
\tsecond line\r\n\
\x20subject tail\r\n\
Auto-Submitted: auto-notified;\r\n\
\towner=\"postmaster@example.com\"\r\n\
Received: from mta1.example.com\r\n\
\tby mx.example.com; Mon, 28 Dec 2026 00:00:00 +0000\r\n\
Received: from mta2.example.com\r\n\
\tby mx.example.com; Mon, 28 Dec 2026 00:01:00 +0000\r\n\
References: <r1@example.com>\r\n\
\t<r2@example.com>\r\n\
In-Reply-To: <r2@example.com>\r\n\
\r\n\
Body text.\r\n";

  let cfg = ParserCfg::default();
  let whole = parse_chunked(raw, cfg, raw.len())?;
  assert_eq!(whole.from.as_deref(), Some("Bob <bob@example.com>"));
  assert_eq!(
    whole.subject.as_deref(),
    Some("First line second line subject tail")
  );
  assert_eq!(
    whole.auto_submitted.as_deref(),
    Some("auto-notified; owner=\"postmaster@example.com\"")
  );
  assert_eq!(whole.received_cnt, 2);
  assert_eq!(
    whole.references.as_deref(),
    Some("<r1@example.com> <r2@example.com>")
  );
  assert_eq!(whole.in_reply_to.as_deref(), Some("<r2@example.com>"));

  for step in [1usize, 2, 3, 7, 13] {
    assert_eq!(parse_chunked(raw, cfg, step)?, whole);
  }

  // Empty stream and header-only stream without blank separator line.
  assert_eq!(parse_chunked(b"", cfg, 1)?, ParsedMail::default());
  let header_only = parse_chunked(b"Subject: Only header", cfg, 4)?;
  assert_eq!(header_only.from, None);
  assert_eq!(header_only.subject.as_deref(), Some("Only header"));
  assert_eq!(header_only.date, None);
  assert!(header_only.snippet.is_empty());

  // Leading whitespace on the very first header line is malformed.
  assert_eq!(
    parse_chunked(b" folded: orphan\r\n\r\nbody", cfg, 3),
    Err(Error::MalformedHeader("unexpected folded header line"))
  );

  // Bare LF line endings in permissive email mode still unfold cleanly.
  let bare_lf = b"Subject: line1\n\tline2\n\nhello\n";
  let lf_mail = parse_chunked(bare_lf, cfg, 2)?;
  assert_eq!(lf_mail.subject.as_deref(), Some("line1 line2"));
  assert_eq!(lf_mail.snippet, "hello");
  OK
}

#[test]
fn rfc2047_multi_word_language_tags_and_invalid_utf8_resilience() -> Void {
  // Mixed lowercase enc indicators, RFC 2231 language tags, and adjacent LWS folding.
  let mixed = "=?utf-8*en?b?SGVsbG8=?= \r\n\t =?iso-8859-1*fr?q?_caf=E9?= \t =?us-ascii?q?_ok?=";
  assert_eq!(decode_rfc2047(mixed), "Hello café ok");

  // Empty charset, non-ASCII charset, and embedded whitespace remain verbatim.
  let invalid = "=? ?Q?a?= =??Q?b?= =?utf\u{00E9}8?Q?c?= =?UTF-8?Q?a b?= =?UTF-8?Q?d";
  assert_eq!(decode_rfc2047(invalid), invalid);

  // Invalid UTF-8 byte sequence inside UTF-8 Q-encoding uses replacement char without panic.
  let bad_utf8 = decode_rfc2047("=?UTF-8?Q?=FF=FE?=");
  assert!(bad_utf8.contains('\u{FFFD}'));

  // Trailing single `=` and short `=?` sequences never panic.
  assert_eq!(decode_rfc2047("=?"), "=?");
  assert_eq!(decode_rfc2047("abc="), "abc=");
  OK
}

#[test]
fn nested_three_level_multipart_and_malformed_boundaries() -> Void {
  let inline_png = b"\x89PNG\r\n--mid_fake\r\nEND";
  let attach_bin = b"DATA\r\n--outer-fake\r\nTAIL";

  let mut raw = Vec::new();
  raw.extend_from_slice(
    b"From: sender@example.com\r\n\
MIME-Version: 1.0\r\n\
Content-Type: multipart/mixed; boundary=\"outer\"\r\n\
\r\n\
preamble --outer-not-real\r\n\
--outer\r\n\
Content-Type: multipart/related; boundary=\"mid\"\r\n\
\r\n\
--mid\r\n\
Content-Type: multipart/alternative; boundary=\"inner\"\r\n\
\r\n\
--inner\r\n\
Content-Type: text/plain; charset=utf-8\r\n\
\r\n\
nested plain text\r\n\
--inner\r\n\
Content-Type: text/html; charset=utf-8\r\n\
\r\n\
<p>html</p>\r\n\
--inner--\r\n\
--mid\r\n\
Content-Type: image/png; name=\"logo.png\"\r\n\
Content-Disposition: inline; filename=\"logo.png\"\r\n\
\r\n",
  );
  raw.extend_from_slice(inline_png);
  raw.extend_from_slice(
    b"\r\n\
--mid--\r\n\
--outer\r\n\
Content-Type: application/octet-stream; name=\"blob.bin\"\r\n\
Content-Disposition: attachment; filename=\"blob.bin\"\r\n\
\r\n",
  );
  raw.extend_from_slice(attach_bin);
  raw.extend_from_slice(b"\r\n--outer--\r\nepilogue ignored\r\n");

  // Exact nest depth limit == 3 succeeds; limit == 2 rejects.
  let cfg_ok = ParserCfg {
    max_nest_depth: 3,
    ..ParserCfg::default()
  };
  let whole = parse_chunked(&raw, cfg_ok, raw.len())?;
  assert_eq!(whole.snippet, "nested plain text");
  assert_eq!(whole.attachment_li.len(), 2);
  let a0 = &whole.attachment_li[0];
  let a1 = &whole.attachment_li[1];
  assert_eq!(a0.file_name.as_deref(), Some("logo.png"));
  assert_eq!(
    &raw[a0.offset as usize..(a0.offset + a0.len) as usize],
    inline_png
  );
  assert_eq!(a1.file_name.as_deref(), Some("blob.bin"));
  assert_eq!(
    &raw[a1.offset as usize..(a1.offset + a1.len) as usize],
    attach_bin
  );

  for chunk_size in [1usize, 2, 3, 7, 19] {
    assert_eq!(parse_chunked(&raw, cfg_ok, chunk_size)?, whole);
  }

  let cfg_shallow = ParserCfg {
    max_nest_depth: 2,
    ..ParserCfg::default()
  };
  assert_eq!(
    parse_chunked(&raw, cfg_shallow, 11),
    Err(Error::MaxNestDepth { limit: 2 })
  );

  // Missing and empty multipart boundaries fail explicitly.
  assert_eq!(
    parse_chunked(b"Content-Type: multipart/mixed\r\n\r\nbody", cfg_ok, 5),
    Err(Error::MalformedMime("missing multipart boundary"))
  );
  assert_eq!(
    parse_chunked(
      b"Content-Type: multipart/mixed; boundary=\"\"\r\n\r\nbody",
      cfg_ok,
      5
    ),
    Err(Error::MalformedMime("empty multipart boundary"))
  );

  // Unclosed multipart stream terminates gracefully without panicking.
  let unclosed = b"Content-Type: multipart/mixed; boundary=\"b\"\r\n\r\n\
--b\r\n\
Content-Type: text/plain\r\n\r\npartial";
  let parsed_unclosed = parse_chunked(unclosed, cfg_ok, 3)?;
  assert_eq!(parsed_unclosed.snippet, "partial");
  OK
}

#[test]
fn dot_stuffer_and_unstuffer_exact_crlf_dot_split_boundaries() -> Void {
  let payload = b".leading-first-line\r\n.second\r\n..double\r\n.\r\nend-no-crlf";
  for stuff_step in [1usize, 2, 3, 4, 5] {
    let mut wire = Vec::new();
    let mut stuffer = DotStuffer::new();
    for chunk in payload.chunks(stuff_step) {
      stuffer.push(chunk, &mut wire);
    }
    stuffer.finish(&mut wire);

    for unstuff_step in [1usize, 2, 3, 5] {
      let mut unstuffer = DotUnstuffer::new();
      let mut out = Vec::new();
      let mut done = false;
      let mut consumed_total = 0usize;
      for chunk in wire.chunks(unstuff_step) {
        match unstuffer.push(chunk, &mut out)? {
          DotStep::NeedMore { consumed } => consumed_total += consumed,
          DotStep::Done { consumed } => {
            consumed_total += consumed;
            done = true;
            break;
          }
        }
      }
      assert!(done);
      assert_eq!(consumed_total, wire.len());
      let mut expected = payload.to_vec();
      expected.extend_from_slice(b"\r\n");
      assert_eq!(out, expected);
    }
  }
  OK
}
