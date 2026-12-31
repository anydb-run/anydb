use smtp_codec::{
  ENVELOPE_BCC_HEADER, RAW_MIME_MARKER_HEADER, RawSenderDomain, collect_outbound_recipients,
  collect_raw_sender_domains, is_reserved_raw_mime_header, reject_reserved_raw_mime_headers,
};

#[test]
fn collect_raw_sender_domains_reads_from_sender_and_folded_values() {
  let raw = b"From: \"Mail\" <Bot@Example.COM>\r\n\
Sender: relay@Sub.Example.COM\r\n\
To: v@remote.test\r\n\
\r\n\
body";
  assert_eq!(
    collect_raw_sender_domains(raw),
    Ok(vec![
      RawSenderDomain {
        header: "from".to_owned(),
        domain: "example.com".to_owned(),
      },
      RawSenderDomain {
        header: "sender".to_owned(),
        domain: "sub.example.com".to_owned(),
      },
    ])
  );

  let folded = b"From: \"CEO\"\r\n <spoof@evil.example>\r\n\r\nbody";
  assert_eq!(
    collect_raw_sender_domains(folded),
    Ok(vec![RawSenderDomain {
      header: "from".to_owned(),
      domain: "evil.example".to_owned(),
    }])
  );

  let csv = b"From: a@one.example, b@two.example\r\n\r\nbody";
  assert_eq!(
    collect_raw_sender_domains(csv),
    Ok(vec![
      RawSenderDomain {
        header: "from".to_owned(),
        domain: "one.example".to_owned(),
      },
      RawSenderDomain {
        header: "from".to_owned(),
        domain: "two.example".to_owned(),
      },
    ])
  );

  assert!(collect_raw_sender_domains(b"To: v@remote.test\r\n\r\nbody").is_err());
  assert!(collect_raw_sender_domains(b"From: not-a-mailbox\r\n\r\nbody").is_err());
  assert!(collect_raw_sender_domains(b"From: \r\n\r\nbody").is_err());
}

#[test]
fn reserved_raw_mime_header_names_cover_envelope_loop_and_auth_headers() {
  for name in [
    "Bcc",
    "resent-from",
    "Resent-Sender",
    "Delivered-To",
    "DKIM-Signature",
    "X-AnyDB-Loop",
    ENVELOPE_BCC_HEADER,
    RAW_MIME_MARKER_HEADER,
    "ARC-Seal",
    "arc-message-signature",
  ] {
    assert!(
      is_reserved_raw_mime_header(name),
      "{name} must be reserved for outbound raw MIME"
    );
  }
  for name in [
    "From",
    "To",
    "Cc",
    "Subject",
    "MIME-Version",
    "Content-Type",
  ] {
    assert!(
      !is_reserved_raw_mime_header(name),
      "{name} must stay allowed in outbound raw MIME"
    );
  }
}

#[test]
fn reject_reserved_raw_mime_headers_blocks_bcc_and_resent_from() {
  let clean = b"From: bot@example.com\r\nTo: v@remote.test\r\nSubject: ok\r\n\r\nbody";
  assert_eq!(reject_reserved_raw_mime_headers(clean), Ok(()));

  let cases: [&[u8]; 4] = [
    b"From: bot@example.com\r\nBcc: hidden@remote.test\r\n\r\nbody",
    b"From: bot@example.com\r\nResent-From: ceo@evil.example\r\n\r\nbody",
    b"From: bot@example.com\r\nResent-Sender: relay@evil.example\r\n\r\nbody",
    b"From: bot@example.com\r\nArc-Seal: i=1; a=rsa-sha256\r\n\r\nbody",
  ];
  for case in cases {
    assert!(reject_reserved_raw_mime_headers(case).is_err());
  }

  assert!(reject_reserved_raw_mime_headers(b"\xff: value\r\n\r\nbody").is_err());
}

#[test]
fn collect_outbound_recipients_merges_to_cc_and_envelope_bcc() {
  let rcpt_li = collect_outbound_recipients(
    "\"Alice, A\" <ALICE@Example.TEST>, bob@example.test",
    [
      ("Cc", "BOB@example.test, carol@example.test"),
      (ENVELOPE_BCC_HEADER, "Carol@Example.TEST, dave@example.test"),
      ("X-Other", "ignored@example.test"),
    ],
  );
  assert_eq!(
    rcpt_li,
    Some(vec![
      "alice@example.test".to_owned(),
      "bob@example.test".to_owned(),
      "carol@example.test".to_owned(),
      "dave@example.test".to_owned(),
    ])
  );

  assert_eq!(
    collect_outbound_recipients("ok@example.test, not-a-mailbox", [("", ""); 0]),
    None
  );
  assert_eq!(
    collect_outbound_recipients("ok@example.test\r\n", [("", ""); 0]),
    None
  );
}
