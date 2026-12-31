use aok::{OK, Void};
use dns_wire::{
  CLASS_IN, EDNS_UDP_MAX, EdnsOpt, Error, HEADER_LEN, Header, MAX_PTR_JUMP, Message, QType,
  Question, RCode, RData, ResourceRecord, decode_tcp_frame_len, decode_txt, encode_name_wire,
  encode_tcp_frame, encode_txt, hinfo_rfc8482, normalize_name, reverse_owner_key,
};

#[ctor::ctor(unsafe)]
fn _log_init() {
  log_init::init();
}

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

fn build_header_raw(qdcount: u16, ancount: u16) -> Vec<u8> {
  let mut raw = vec![0u8; HEADER_LEN];
  let header = Header {
    id: 0x4242,
    qdcount,
    ancount,
    ..Header::default()
  };
  let mut buf = [0u8; HEADER_LEN];
  header.encode(&mut buf);
  raw.copy_from_slice(&buf);
  raw
}

#[test]
fn roundtrip_all_record_type() -> Void {
  let msg = Message {
    header: base_header(0x1234),
    question_li: vec![Question {
      name: "example.com".to_owned(),
      qtype: QType::Any.code(),
      qclass: CLASS_IN,
    }],
    answer_li: vec![
      ResourceRecord {
        name: "www.example.com".to_owned(),
        rclass: CLASS_IN,
        ttl: 60,
        rdata: RData::A([192, 0, 2, 1]),
      },
      ResourceRecord {
        name: "www.example.com".to_owned(),
        rclass: CLASS_IN,
        ttl: 60,
        rdata: RData::Aaaa([0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]),
      },
      ResourceRecord {
        name: "example.com".to_owned(),
        rclass: CLASS_IN,
        ttl: 3600,
        rdata: RData::Ns("ns1.example.com".to_owned()),
      },
      ResourceRecord {
        name: "alias.example.com".to_owned(),
        rclass: CLASS_IN,
        ttl: 300,
        rdata: RData::Cname("www.example.com".to_owned()),
      },
      ResourceRecord {
        name: "1.2.0.192.in-addr.arpa".to_owned(),
        rclass: CLASS_IN,
        ttl: 300,
        rdata: RData::Ptr("www.example.com".to_owned()),
      },
      ResourceRecord {
        name: "example.com".to_owned(),
        rclass: CLASS_IN,
        ttl: 600,
        rdata: RData::Mx {
          pref: 10,
          exchange: "mail.example.com".to_owned(),
        },
      },
      ResourceRecord {
        name: "example.com".to_owned(),
        rclass: CLASS_IN,
        ttl: 300,
        rdata: RData::Txt(b"v=spf1 -all".to_vec()),
      },
      ResourceRecord {
        name: "example.com".to_owned(),
        rclass: CLASS_IN,
        ttl: 86400,
        rdata: RData::Soa {
          mname: "ns1.example.com".to_owned(),
          rname: "admin.example.com".to_owned(),
          serial: 2026122201,
          refresh: 7200,
          retry: 3600,
          expire: 1209600,
          minimum: 300,
        },
      },
      ResourceRecord {
        name: "_submission._tcp.example.com".to_owned(),
        rclass: CLASS_IN,
        ttl: 300,
        rdata: RData::Srv {
          prio: 10,
          weight: 5,
          port: 587,
          target: "mail.example.com".to_owned(),
        },
      },
      ResourceRecord {
        name: "_25._tcp.mail.example.com".to_owned(),
        rclass: CLASS_IN,
        ttl: 3600,
        rdata: RData::Tlsa {
          usage: 3,
          selector: 1,
          matching_type: 1,
          data: vec![0xab; 32],
        },
      },
      ResourceRecord {
        name: "example.com".to_owned(),
        rclass: CLASS_IN,
        ttl: 3600,
        rdata: RData::Caa {
          flags: 0,
          tag: "issue".to_owned(),
          value: b"letsencrypt.org".to_vec(),
        },
      },
      ResourceRecord {
        name: "example.com".to_owned(),
        rclass: CLASS_IN,
        ttl: 3600,
        rdata: hinfo_rfc8482(),
      },
      ResourceRecord {
        name: "unknown.example.com".to_owned(),
        rclass: CLASS_IN,
        ttl: 120,
        rdata: RData::Raw {
          rtype: 65,
          data: vec![0, 1, 0],
        },
      },
    ],
    authority_li: Vec::new(),
    additional_li: vec![ResourceRecord::opt(
      EDNS_UDP_MAX,
      0x0000_8000,
      vec![EdnsOpt {
        code: 10,
        data: vec![0xde, 0xad, 0xbe, 0xef],
      }],
    )],
  };

  let wire = msg.encode()?;
  let decoded = Message::decode(&wire)?;

  assert_eq!(decoded.header.id, msg.header.id);
  assert_eq!(decoded.header.flags, msg.header.flags);
  assert_eq!(decoded.header.qdcount, 1);
  assert_eq!(decoded.header.ancount, msg.answer_li.len() as u16);
  assert_eq!(decoded.header.arcount, 1);
  assert_eq!(decoded.question_li, msg.question_li);
  assert_eq!(decoded.answer_li, msg.answer_li);
  assert_eq!(decoded.additional_li, msg.additional_li);

  // Verify SRV target is emitted uncompressed per RFC 2782.
  let srv_wire = b"\x00\x0a\x00\x05\x02\x4b\x04mail\x07example\x03com\x00";
  assert!(
    wire.windows(srv_wire.len()).any(|w| w == srv_wire),
    "SRV target must not use compression pointers"
  );
  OK
}

#[test]
fn dkim_txt_multi_segment_roundtrip() -> Void {
  let mut payload = b"v=DKIM1; k=rsa; p=".to_vec();
  payload.resize(400, b'M');

  let mut encoded = Vec::new();
  encode_txt(&payload, &mut encoded)?;
  assert_eq!(encoded[0], 255);
  assert_eq!(encoded[256], 145);
  assert_eq!(encoded.len(), 402);

  let decoded = decode_txt(&encoded)?;
  assert_eq!(decoded, payload);

  // Verify empty TXT encodes as a single 0-length character string.
  let mut empty = Vec::new();
  encode_txt(&[], &mut empty)?;
  assert_eq!(empty, [0]);
  assert_eq!(decode_txt(&empty)?, Vec::<u8>::new());

  // Full message round-trip with 400-byte TXT payload.
  let msg = Message {
    header: base_header(0x0009),
    question_li: vec![Question {
      name: "s1._domainkey.example.com".to_owned(),
      qtype: QType::Txt.code(),
      qclass: CLASS_IN,
    }],
    answer_li: vec![ResourceRecord {
      name: "s1._domainkey.example.com".to_owned(),
      rclass: CLASS_IN,
      ttl: 300,
      rdata: RData::Txt(payload.clone()),
    }],
    authority_li: Vec::new(),
    additional_li: Vec::new(),
  };
  let wire = msg.encode()?;
  let decoded_msg = Message::decode(&wire)?;
  assert_eq!(decoded_msg.answer_li[0].rdata, RData::Txt(payload));

  assert_eq!(decode_txt(&[]), Err(Error::InvalidTxt));
  assert_eq!(decode_txt(&[5, b'a', b'b']), Err(Error::Truncated));
  OK
}

#[test]
fn reject_malicious_ptr_and_invalid_name() -> Void {
  // Forward jump at offset 12 pointing to offset 20.
  let mut forward = build_header_raw(1, 0);
  forward.extend_from_slice(&[0xc0, 20, 0, 1, 0, 1, 0, 0]);
  assert_eq!(Message::decode(&forward), Err(Error::InvalidPtr));

  // Self-referencing pointer at offset 12 pointing to offset 12.
  let mut self_loop = build_header_raw(1, 0);
  self_loop.extend_from_slice(&[0xc0, 12, 0, 1, 0, 1]);
  assert_eq!(Message::decode(&self_loop), Err(Error::InvalidPtr));

  // Mutual cycle between offset 12 and offset 14 (caught by strictly backward invariant).
  let mut cycle = build_header_raw(1, 0);
  cycle.extend_from_slice(&[0xc0, 14, 0xc0, 12, 0, 1, 0, 1]);
  assert_eq!(Message::decode(&cycle), Err(Error::InvalidPtr));

  // Pointer chain exceeding MAX_PTR_JUMP (16) hops, all strictly backward.
  let mut deep = build_header_raw(1, (MAX_PTR_JUMP + 2) as u16);
  // Q1 at offset 12: root label (0x00).
  deep.extend_from_slice(&[0, 0, 1, 0, 1]);
  let mut last_ptr = 12u16;
  for _ in 0..=MAX_PTR_JUMP {
    let cur = deep.len() as u16;
    deep.extend_from_slice(&(((0xc0u16) << 8) | last_ptr).to_be_bytes());
    deep.extend_from_slice(&[0, 1, 0, 1, 0, 0, 0, 0, 0, 4, 1, 2, 3, 4]);
    last_ptr = cur;
  }
  // Final RR jumps MAX_PTR_JUMP + 1 times to reach offset 12.
  deep.extend_from_slice(&(((0xc0u16) << 8) | last_ptr).to_be_bytes());
  deep.extend_from_slice(&[0, 1, 0, 1, 0, 0, 0, 0, 0, 4, 1, 2, 3, 4]);
  assert_eq!(Message::decode(&deep), Err(Error::PtrJumpLimit));

  // Reserved label tag 0b01xxxxxx.
  let mut reserved = build_header_raw(1, 0);
  reserved.extend_from_slice(&[0x40, 0, 1, 0, 1]);
  assert_eq!(Message::decode(&reserved), Err(Error::InvalidName));

  // Label exceeding 63 bytes on normalize and encode.
  let long_label = format!("{}.com", "a".repeat(64));
  assert_eq!(normalize_name(&long_label), Err(Error::LabelTooLong));

  // Name exceeding 255 wire bytes (4 labels * 63 = 252 + 4 len bytes + 1 root = 257).
  let l = "a".repeat(63);
  let long_name = format!("{l}.{l}.{l}.{l}");
  assert_eq!(normalize_name(&long_name), Err(Error::NameTooLong));

  // Exactly 255 wire bytes is valid: 63 + 1 + 63 + 1 + 63 + 1 + 61 + 1 + 1 = 255.
  let max_name = format!("{l}.{l}.{l}.{}", "b".repeat(61));
  assert_eq!(normalize_name(&max_name)?.len(), 253);
  OK
}

#[test]
fn encode_with_limit_sets_tc_and_truncates_cleanly() -> Void {
  let answer_li: Vec<ResourceRecord> = (0u8..12)
    .map(|i| ResourceRecord {
      name: format!("host{i}.example.com"),
      rclass: CLASS_IN,
      ttl: 60,
      rdata: RData::A([10, 0, 0, i]),
    })
    .collect();
  let msg = Message {
    header: base_header(0x7777),
    question_li: vec![Question {
      name: "example.com".to_owned(),
      qtype: QType::A.code(),
      qclass: CLASS_IN,
    }],
    answer_li,
    authority_li: Vec::new(),
    additional_li: vec![ResourceRecord::opt(EDNS_UDP_MAX, 0, Vec::new())],
  };

  let full = msg.encode()?;
  assert!(full.len() > 100);

  let limit = 80;
  let truncated = msg.encode_with_limit(limit)?;
  assert!(truncated.len() <= limit);

  let decoded = Message::decode(&truncated)?;
  assert!(decoded.header.is_tc());
  assert_eq!(decoded.header.qdcount, 1);
  assert!(decoded.answer_li.len() < msg.answer_li.len());
  assert!(!decoded.answer_li.is_empty());
  assert_eq!(decoded.header.ancount as usize, decoded.answer_li.len());
  assert_eq!(decoded.header.arcount, 0);

  // Limit smaller than header fails.
  assert_eq!(
    msg.encode_with_limit(HEADER_LEN - 1),
    Err(Error::BufferTooSmall)
  );
  OK
}

#[test]
fn tcp_frame_boundaries() -> Void {
  let msg = Message {
    header: base_header(0x0102),
    question_li: vec![Question {
      name: "example.com".to_owned(),
      qtype: QType::A.code(),
      qclass: CLASS_IN,
    }],
    answer_li: Vec::new(),
    authority_li: Vec::new(),
    additional_li: Vec::new(),
  };
  let wire = msg.encode()?;
  let frame = encode_tcp_frame(&wire)?;
  assert_eq!(decode_tcp_frame_len(&frame)?, wire.len());
  assert_eq!(&frame[2..], wire.as_slice());

  assert_eq!(encode_tcp_frame(&[]), Err(Error::InvalidFrameLen));
  let too_big = vec![0u8; (u16::MAX as usize) + 1];
  assert_eq!(encode_tcp_frame(&too_big), Err(Error::InvalidFrameLen));
  assert_eq!(decode_tcp_frame_len(&[0]), Err(Error::Truncated));
  assert_eq!(decode_tcp_frame_len(&[0, 0]), Err(Error::InvalidFrameLen));
  OK
}

#[test]
fn reverse_owner_key_order_and_normalize() -> Void {
  assert_eq!(normalize_name(".")?, "");
  assert_eq!(normalize_name("")?, "");
  assert_eq!(normalize_name("Sub.Example.COM.")?, "sub.example.com");
  assert_eq!(normalize_name(".."), Err(Error::EmptyLabel));
  assert_eq!(normalize_name(".example.com"), Err(Error::EmptyLabel));
  assert_eq!(normalize_name("a..b"), Err(Error::EmptyLabel));

  assert_eq!(reverse_owner_key(".")?, b"");
  assert_eq!(reverse_owner_key("")?, b"");
  assert_eq!(reverse_owner_key("EXAMPLE.COM.")?, b"com\0example\0");
  assert_eq!(
    reverse_owner_key("WWW.Example.COM")?,
    b"com\0example\0www\0"
  );
  assert_eq!(reverse_owner_key("*.Example.COM")?, b"com\0example\0*\0");

  let k_zone = reverse_owner_key("example.com")?;
  let k_a = reverse_owner_key("a.example.com")?;
  let k_sub = reverse_owner_key("sub.a.example.com")?;
  let k_other = reverse_owner_key("example2.com")?;

  assert!(k_a.starts_with(&k_zone));
  assert!(k_sub.starts_with(&k_a));
  assert!(!k_other.starts_with(&k_zone));
  assert!(k_zone < k_a && k_a < k_sub && k_sub < k_other);
  OK
}

#[test]
fn encode_name_wire_normalizes_and_rejects_overlong_labels() -> Void {
  assert_eq!(
    encode_name_wire("Example.COM.")?,
    b"\x07example\x03com\x00".to_vec()
  );
  assert_eq!(encode_name_wire("")?, vec![0]);
  assert_eq!(encode_name_wire(".")?, vec![0]);
  assert_eq!(encode_name_wire("a..b"), Err(Error::EmptyLabel));
  assert_eq!(
    encode_name_wire(&format!("{}.com", "a".repeat(64))),
    Err(Error::LabelTooLong)
  );
  assert_eq!(encode_name_wire("bad\0.example"), Err(Error::InvalidName));
  let long_name = format!(
    "{}.{}.{}.{}",
    "a".repeat(63),
    "b".repeat(63),
    "c".repeat(63),
    "d".repeat(63)
  );
  assert_eq!(encode_name_wire(&long_name), Err(Error::NameTooLong));
  OK
}
