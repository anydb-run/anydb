use aok::{OK, Void};
use dns_wire::{
  CLASS_IN, EDNS_UDP_MAX, Error, Header, Message, QType, Question, RCode, RData, ResourceRecord,
  decode_txt, encode_txt, normalize_name,
};

fn base_header(id: u16) -> Header {
  let mut header = Header {
    id,
    ..Header::default()
  };
  header.set_response(true);
  header.set_aa(true);
  header.set_rd(true);
  header.set_ra(true);
  header.set_rcode(RCode::NoError);
  header
}

#[test]
fn normalize_name_preserves_utf8_while_folding_ascii() -> Void {
  assert_eq!(normalize_name("BÜcher.Example.")?, "bÜcher.example");
  assert_eq!(normalize_name("例え.JP.")?, "例え.jp");
  assert_eq!(
    normalize_name("XN--BCHER-KVA.EXAMPLE.")?,
    "xn--bcher-kva.example"
  );
  OK
}

#[test]
fn encode_into_clears_partial_bytes_on_error() -> Void {
  let msg = Message {
    header: base_header(0x4141),
    question_li: vec![Question {
      name: "example.com".to_owned(),
      qtype: QType::Txt.code(),
      qclass: CLASS_IN,
    }],
    answer_li: vec![ResourceRecord {
      name: "bad..owner.example.com".to_owned(),
      rclass: CLASS_IN,
      ttl: 60,
      rdata: RData::Txt(b"v=spf1 -all".to_vec()),
    }],
    authority_li: Vec::new(),
    additional_li: Vec::new(),
  };

  let mut out = vec![0xaa; 32];
  assert_eq!(msg.encode_into(&mut out), Err(Error::EmptyLabel));
  assert!(out.is_empty(), "encode_into must not retain partial bytes");

  let mut limit_out = vec![0xbb; 32];
  assert_eq!(
    msg.encode_with_limit_into(128, &mut limit_out),
    Err(Error::EmptyLabel)
  );
  assert!(
    limit_out.is_empty(),
    "encode_with_limit_into must not retain partial bytes"
  );
  OK
}

#[test]
fn txt_multi_chunk_order_for_spf_dkim_dmarc() -> Void {
  // Explicit wire chunks for SPF/DMARC: must concatenate in exact wire order.
  let mut spf_wire = Vec::new();
  for chunk in [
    b"v=spf1 ".as_slice(),
    b"include:_spf.example.com ".as_slice(),
    b"".as_slice(),
    b"-all".as_slice(),
  ] {
    spf_wire.push(chunk.len() as u8);
    spf_wire.extend_from_slice(chunk);
  }
  assert_eq!(
    decode_txt(&spf_wire)?,
    b"v=spf1 include:_spf.example.com -all"
  );

  // Split multi-byte UTF-8 sequence across the 255-byte character-string boundary.
  let mut payload = vec![b'a'; 254];
  payload.extend_from_slice("ü".as_bytes());
  payload.extend_from_slice(b"; end");

  let mut encoded = Vec::new();
  encode_txt(&payload, &mut encoded)?;
  assert_eq!(encoded[0], 255);
  assert_eq!(encoded[256], (payload.len() - 255) as u8);
  assert_eq!(decode_txt(&encoded)?, payload);

  // Long DKIM key (>600 bytes, 3 chunks) survives full message wire round-trip in order.
  let mut dkim = b"v=DKIM1; k=rsa; p=".to_vec();
  for idx in 0..600u16 {
    dkim.push(b'A' + (idx % 26) as u8);
  }
  let msg = Message {
    header: base_header(0x5252),
    question_li: vec![Question {
      name: "s1._domainkey.example.com".to_owned(),
      qtype: QType::Txt.code(),
      qclass: CLASS_IN,
    }],
    answer_li: vec![ResourceRecord {
      name: "s1._domainkey.example.com".to_owned(),
      rclass: CLASS_IN,
      ttl: 300,
      rdata: RData::Txt(dkim.clone()),
    }],
    authority_li: Vec::new(),
    additional_li: Vec::new(),
  };
  let wire = msg.encode()?;
  let decoded = Message::decode(&wire)?;
  assert_eq!(decoded.answer_li[0].rdata, RData::Txt(dkim));
  OK
}

#[test]
fn encode_with_limit_rollback_invalidates_compression_entries() -> Void {
  let msg = Message {
    header: base_header(0x6363),
    question_li: vec![Question {
      name: "a.example.com".to_owned(),
      qtype: QType::Txt.code(),
      qclass: CLASS_IN,
    }],
    answer_li: vec![
      ResourceRecord {
        name: "a.example.com".to_owned(),
        rclass: CLASS_IN,
        ttl: 60,
        rdata: RData::Txt(b"first-ok".to_vec()),
      },
      ResourceRecord {
        name: "long-sub.b.example.com".to_owned(),
        rclass: CLASS_IN,
        ttl: 60,
        rdata: RData::Txt(vec![b'x'; 200]),
      },
    ],
    authority_li: Vec::new(),
    additional_li: vec![ResourceRecord::opt(EDNS_UDP_MAX, 0, Vec::new())],
  };

  let first_only = Message {
    answer_li: vec![msg.answer_li[0].clone()],
    additional_li: Vec::new(),
    ..msg.clone()
  }
  .encode()?;

  let truncated = msg.encode_with_limit(first_only.len())?;
  let decoded = Message::decode(&truncated)?;
  assert!(decoded.header.is_tc());
  assert_eq!(decoded.header.ancount, 1);
  assert_eq!(decoded.header.arcount, 0);
  assert_eq!(decoded.answer_li, vec![msg.answer_li[0].clone()]);
  OK
}
