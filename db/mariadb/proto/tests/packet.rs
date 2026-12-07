use anydb_base::EngineKind;
use anydb_mariadb_proto::{
  BINLOG_MAGIC, DEFAULT_PORT, ENGINE, Error, HEADER_LEN, MAX_MESSAGE_LEN, MAX_PAYLOAD_LEN,
  PROTOCOL_VERSION, PacketAssembler, PacketHeader, PacketSplitter, validate_payload_len,
};

#[test]
fn header_round_trips_through_the_wire_byte() {
  let header = PacketHeader {
    payload_len: 0x00_01_02,
    sequence_id: 7,
  };
  let raw = header.encode();
  assert_eq!(raw, [0x02, 0x01, 0x00, 0x07]);
  assert_eq!(
    PacketHeader::decode(&raw).expect("a full header decodes"),
    header
  );
  assert_eq!(header.frame_len(), HEADER_LEN + 0x00_01_02);
}

#[test]
fn truncated_header_is_rejected() {
  assert!(matches!(
    PacketHeader::decode(&[0x01, 0x02, 0x03]),
    Err(Error::ShortHeader)
  ));
}

#[test]
fn payload_above_the_physical_limit_is_rejected() {
  assert!(validate_payload_len(MAX_PAYLOAD_LEN).is_ok());
  assert!(matches!(
    validate_payload_len(MAX_PAYLOAD_LEN + 1),
    Err(Error::PayloadTooLarge(len)) if len == MAX_PAYLOAD_LEN + 1
  ));
}

#[test]
fn protocol_constant_matches_the_mariadb_engine() {
  assert_eq!(ENGINE, EngineKind::MariaDb);
  assert_eq!(DEFAULT_PORT, 3306);
  assert_eq!(PROTOCOL_VERSION, 10);
  assert_eq!(BINLOG_MAGIC, [0xfe, 0x62, 0x69, 0x6e]);
}

#[test]
fn splitter_keeps_small_payload_in_one_frame() {
  let frame_li: Vec<_> = PacketSplitter::new(b"select 1", 4).collect();
  assert_eq!(frame_li.len(), 1);
  assert_eq!(frame_li[0].header.payload_len, 8);
  assert_eq!(frame_li[0].header.sequence_id, 4);
  assert_eq!(frame_li[0].payload, b"select 1");
  assert_eq!(MAX_MESSAGE_LEN, 0x4000_0000);
}

#[test]
fn splitter_emits_a_zero_frame_for_an_empty_payload() {
  let frame_li: Vec<_> = PacketSplitter::new(&[], 0).collect();
  assert_eq!(frame_li.len(), 1);
  assert_eq!(frame_li[0].header.payload_len, 0);
  assert!(frame_li[0].payload.is_empty());
}

#[test]
fn splitter_terminates_an_exact_multiple_with_a_zero_frame() {
  let payload = vec![0x5a_u8; MAX_PAYLOAD_LEN];
  let frame_li: Vec<_> = PacketSplitter::new(&payload, 7).collect();
  assert_eq!(frame_li.len(), 2);
  assert_eq!(frame_li[0].header.payload_len as usize, MAX_PAYLOAD_LEN);
  assert_eq!(frame_li[0].header.sequence_id, 7);
  assert_eq!(frame_li[1].header.payload_len, 0);
  assert_eq!(frame_li[1].header.sequence_id, 8);
}

#[test]
fn assembler_reassembles_a_payload_above_16_mib() {
  let len = MAX_PAYLOAD_LEN + 123;
  let payload: Vec<u8> = (0..len)
    .map(|index| (index.wrapping_mul(31) % 251) as u8)
    .collect();
  let mut wire = Vec::new();
  for frame in PacketSplitter::new(&payload, 3) {
    frame.encode_into(&mut wire);
  }
  assert_eq!(wire.len(), payload.len() + HEADER_LEN * 2);

  let mut assembler = PacketAssembler::new();
  let mut message = None;
  for chunk in wire.chunks(1 << 20) {
    assembler.feed(chunk).expect("chunk fits the backlog");
    if let Some(body) = assembler.take_message().expect("frames are valid") {
      message = Some(body.to_vec());
    }
  }
  assert_eq!(message.expect("message completes"), payload);
  assert_eq!(assembler.buffered_len(), 0);
}

#[test]
fn assembler_handles_the_exact_multiple_terminator() {
  let payload = vec![0xa5_u8; MAX_PAYLOAD_LEN];
  let mut wire = Vec::new();
  for frame in PacketSplitter::new(&payload, 0) {
    frame.encode_into(&mut wire);
  }
  let mut assembler = PacketAssembler::new();
  assembler.feed(&wire).expect("full wire fits");
  let body = assembler
    .take_message()
    .expect("frames are valid")
    .expect("message completes");
  assert_eq!(body.len(), MAX_PAYLOAD_LEN);
  assert!(body.iter().all(|&byte| byte == 0xa5));
}

#[test]
fn assembler_waits_for_a_partial_frame() {
  let mut wire = Vec::new();
  for frame in PacketSplitter::new(b"hello", 0) {
    frame.encode_into(&mut wire);
  }
  let mut assembler = PacketAssembler::new();
  assembler.feed(&wire[..2]).expect("prefix fits");
  assert!(assembler.take_message().expect("prefix is valid").is_none());
  assembler.feed(&wire[2..]).expect("suffix fits");
  assert_eq!(
    assembler.take_message().expect("frame is valid"),
    Some(&b"hello"[..])
  );
}

#[test]
fn splitter_and_assembler_wrap_the_sequence_id_across_three_frames() {
  let payload: Vec<u8> = (0..MAX_PAYLOAD_LEN * 2 + 10)
    .map(|index| (index.wrapping_mul(17) % 253) as u8)
    .collect();
  let frame_li: Vec<_> = PacketSplitter::new(&payload, 255).collect();
  assert_eq!(frame_li.len(), 3);
  assert_eq!(frame_li[0].header.sequence_id, 255);
  assert_eq!(frame_li[1].header.sequence_id, 0);
  assert_eq!(frame_li[2].header.sequence_id, 1);
  assert_eq!(frame_li[2].header.payload_len as usize, 10);

  let mut wire = Vec::new();
  for frame in PacketSplitter::new(&payload, 255) {
    frame.encode_into(&mut wire);
  }
  let mut assembler = PacketAssembler::new();
  assembler.feed(&wire).expect("wire fits");
  let body = assembler
    .take_message()
    .expect("frames are valid")
    .expect("message completes");
  assert_eq!(body, payload.as_slice());
  assert_eq!(assembler.buffered_len(), 0);
}

#[test]
fn assembler_rejects_a_broken_sequence_chain() {
  let payload = vec![1_u8; MAX_PAYLOAD_LEN];
  let mut wire = Vec::new();
  let mut frame_li: Vec<_> = PacketSplitter::new(&payload, 1).collect();
  frame_li[0].encode_into(&mut wire);
  frame_li[1].header.sequence_id = 3;
  frame_li[1].encode_into(&mut wire);

  let mut assembler = PacketAssembler::new();
  assembler.feed(&wire).expect("wire fits");
  assert!(matches!(
    assembler.take_message(),
    Err(Error::SequenceMismatch {
      expected: 2,
      got: 3
    })
  ));
}

#[test]
fn assembler_rejects_a_message_above_its_limit() {
  let payload = vec![2_u8; MAX_PAYLOAD_LEN];
  let mut wire = Vec::new();
  for frame in PacketSplitter::new(&payload, 0) {
    frame.encode_into(&mut wire);
  }
  let mut assembler = PacketAssembler::with_max_message_len(1024);
  assembler.feed(&wire).expect("backlog fits");
  assert!(matches!(
    assembler.take_message(),
    Err(Error::MessageTooLarge(_))
  ));
}

#[test]
fn assembler_returns_consecutive_message() {
  let mut wire = Vec::new();
  for (payload, sequence) in [(&b"one"[..], 0_u8), (&b"two"[..], 1_u8)] {
    for frame in PacketSplitter::new(payload, sequence) {
      frame.encode_into(&mut wire);
    }
  }
  let mut assembler = PacketAssembler::new();
  assembler.feed(&wire).expect("wire fits");
  assert_eq!(
    assembler.take_message().expect("first message is valid"),
    Some(&b"one"[..])
  );
  assert_eq!(
    assembler.take_message().expect("second message is valid"),
    Some(&b"two"[..])
  );
  assert!(assembler.take_message().expect("stream ends").is_none());
}

#[test]
fn assembler_rejects_a_single_frame_above_its_limit() {
  let mut wire = Vec::new();
  for frame in PacketSplitter::new(b"hello", 0) {
    frame.encode_into(&mut wire);
  }
  let mut assembler = PacketAssembler::with_max_message_len(4);
  assembler.feed(&wire).expect("backlog fits");
  assert!(matches!(
    assembler.take_message(),
    Err(Error::MessageTooLarge(5))
  ));
}
