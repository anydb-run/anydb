use anydb_frame::{Frame, FrameBody};

/// Frame magic, version, and fixed header length mirrored from the codec.
const MAGIC: [u8; 4] = *b"PFRA";
const VERSION: u8 = 1;
const HEADER_LEN: usize = 16;
/// Uncompressed body bound; the raw length field must not exceed it.
const RAW_MAX: u32 = 64 << 20;

fn payload(size: usize) -> Vec<u8> {
  (0..size).map(|index| (index % 251) as u8).collect()
}

fn craft(codec: u8, raw_len: u32, crc: u32, body: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(HEADER_LEN + body.len());
  out.extend_from_slice(&MAGIC);
  out.push(VERSION);
  out.push(codec);
  out.extend_from_slice(&[0, 0]);
  out.extend_from_slice(&raw_len.to_le_bytes());
  out.extend_from_slice(&crc.to_le_bytes());
  out.extend_from_slice(body);
  out
}

#[test]
fn short_payload_skip_framing() {
  let raw = payload(16);
  let packed = Frame::pack_adaptive(&raw).unwrap();
  assert_eq!(packed, raw);
  assert_eq!(Frame::unpack(&packed).unwrap().as_ref(), raw.as_slice());
}

#[test]
fn compressible_payload_uses_lz4() {
  let raw = vec![7u8; 256 * 1024];
  let packed = Frame::pack_adaptive(&raw).unwrap();
  assert!(packed.starts_with(&MAGIC));
  assert!(packed.len() < raw.len());
  match Frame::unpack(&packed).unwrap() {
    FrameBody::Owned(decoded) => assert_eq!(decoded, raw),
    FrameBody::Borrowed(_) => panic!("lz4 frame must be owned"),
  }
}

#[test]
fn pack_adaptive_into_reuses_scratch_without_zero_init() {
  let raw = vec![7u8; 256 * 1024];
  let mut out = Vec::new();
  let mut scratch = Vec::new();
  Frame::pack_adaptive_into(&raw, &mut out, &mut scratch).unwrap();
  let cap = scratch.capacity();
  let len = scratch.len();
  assert!(len >= raw.len());
  let packed = out.clone();

  Frame::pack_adaptive_into(&raw, &mut out, &mut scratch).unwrap();
  assert_eq!(scratch.capacity(), cap);
  assert_eq!(scratch.len(), len);
  assert_eq!(out, packed);
}

#[test]
fn incompressible_payload_stays_raw() {
  // A xorshift stream is genuinely incompressible, unlike a periodic input.
  let mut state = 0x1234_5678_9abc_def0u64;
  let raw: Vec<u8> = (0..4096)
    .map(|_| {
      state ^= state << 13;
      state ^= state >> 7;
      state ^= state << 17;
      state as u8
    })
    .collect();
  let packed = Frame::pack_adaptive(&raw).unwrap();
  assert_eq!(packed, raw);
}

#[test]
fn frame_magic_prefix_is_always_framed() {
  let mut raw = MAGIC.to_vec();
  raw.extend_from_slice(&[7, 8, 9]);
  let packed = Frame::pack_adaptive(&raw).unwrap();
  assert!(packed.starts_with(&MAGIC));
  assert_eq!(Frame::unpack(&packed).unwrap().as_ref(), raw.as_slice());
}

#[test]
fn frame_checksum_rejects_corruption() {
  let raw = vec![3u8; 4096];
  let mut packed = Frame::pack_adaptive(&raw).unwrap();
  let last = packed.len() - 1;
  packed[last] ^= 0xff;
  assert!(Frame::unpack(&packed).is_err());

  let mut raw_frame = b"PFRAraw".to_vec();
  raw_frame.extend_from_slice(&[1, 2, 3]);
  let mut packed = Frame::pack_adaptive(&raw_frame).unwrap();
  let last = packed.len() - 1;
  packed[last] ^= 0xff;
  assert!(Frame::unpack(&packed).is_err());
}

#[test]
fn lz4_checksum_rejects_corruption() {
  let raw = vec![9u8; 4096];
  let mut packed = Frame::pack_adaptive(&raw).unwrap();
  packed[12] ^= 0xff;
  assert!(Frame::unpack(&packed).is_err());
}

#[test]
fn frame_header_is_validated() {
  let body = [0u8; 4];
  let mut truncated = craft(0, body.len() as u32, 0, &body);
  truncated.truncate(HEADER_LEN - 1);
  assert!(Frame::unpack(&truncated).is_err());

  let mut wrong_version = craft(0, body.len() as u32, 0, &body);
  wrong_version[4] = VERSION + 1;
  assert!(Frame::unpack(&wrong_version).is_err());

  let mut reserved = craft(0, body.len() as u32, 0, &body);
  reserved[6] = 1;
  assert!(Frame::unpack(&reserved).is_err());

  assert!(Frame::unpack(&craft(9, body.len() as u32, 0, &body)).is_err());
  assert!(Frame::unpack(&craft(0, RAW_MAX + 1, 0, &body)).is_err());
}

#[test]
fn raw_frame_rejects_length_and_checksum_mismatch() {
  assert!(Frame::unpack(&craft(0, 2, 0, &[1, 2])).is_err());
  assert!(Frame::unpack(&craft(0, 3, 0, &[1, 2])).is_err());
}

#[test]
fn lz4_frame_rejects_implausible_length() {
  assert!(Frame::unpack(&craft(1, 1 << 20, 0, &[0, 1, 2, 3])).is_err());
}

#[test]
fn lz4_frame_rejects_corrupt_payload() {
  assert!(Frame::unpack(&craft(1, 8, 0, &[0xff; 4])).is_err());
}
