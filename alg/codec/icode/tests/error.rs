#[path = "common/rng.rs"]
mod rng;

use icode::{Decode, Encode, Error};
use rng::Rng;

#[derive(Encode, Decode, Debug, PartialEq)]
struct Leaf {
  a: Vec<u32>,
  s: Vec<String>,
}

#[derive(Encode, Decode, Debug, PartialEq)]
struct Rec {
  a: Vec<u32>,
  s: Vec<String>,
  f: Vec<f64>,
  o: Option<Box<Leaf>>,
}

fn sample() -> Rec {
  Rec {
    a: (0..100).collect(),
    s: (0..40).map(|i| format!("s{}", i % 7)).collect(),
    f: (0..30).map(|i| i as f64 * 0.25).collect(),
    o: Some(Box::new(Leaf {
      a: vec![1],
      s: vec![],
    })),
  }
}

#[test]
fn truncated_and_trailing() {
  let bytes = icode::encode(&sample());
  for cut in 0..bytes.len() {
    assert!(icode::decode::<Rec>(&bytes[..cut]).is_err(), "cut {cut}");
  }
  let v = icode::encode(&vec![1u16, 2, 3]);
  let mut more = v.clone();
  more.push(0);
  assert_eq!(icode::decode::<Vec<u16>>(&more), Err(Error::Trailing));
}

#[test]
fn invalid_values() {
  assert_eq!(icode::decode::<bool>(&[2, 0]), Err(Error::BitPattern));
  assert_eq!(
    icode::decode::<char>(&icode::encode(&0xD800u32)),
    Err(Error::BitPattern)
  );
  // Invalid UTF-8 in a raw string column: n = 1, mode RAW, len 1, byte 0xFF.
  assert_eq!(icode::decode::<String>(&[0, 1, 0xFF, 0]), Err(Error::Utf8));
  // Split inside a multi-byte UTF-8 char in RAW mode: n = 2, lengths [1, 1], bytes [0xC3, 0xA9].
  assert_eq!(
    icode::decode::<Vec<String>>(&[2, 0, 1, 1, 0xC3, 0xA9, 0]),
    Err(Error::Utf8)
  );
  // Truncated PFOR escape count or stream on f32 triggers an error, never a panic.
  let sparse: Vec<f32> = (0..128)
    .map(|i| if i == 64 { 1e30 } else { 1.0 + i as f32 * 0.01 })
    .collect();
  let enc = icode::encode(&sparse);
  for cut in 1..enc.len() {
    assert!(icode::decode::<Vec<f32>>(&enc[..cut]).is_err(), "cut {cut}");
  }
}

#[test]
fn garbage_never_panics() {
  let base = icode::encode(&sample());
  let mut r = Rng(42);
  for _ in 0..20000 {
    let mut b = base.clone();
    for _ in 0..1 + r.below(4) {
      let i = r.below(b.len() as u64) as usize;
      b[i] = r.next() as u8;
    }
    let _ = icode::decode::<Rec>(&b);
    let n = r.below(64) as usize;
    let junk: Vec<u8> = (0..n).map(|_| r.next() as u8).collect();
    let _ = icode::decode::<Rec>(&junk);
    let _ = icode::decode::<Vec<String>>(&junk);
  }
}

#[test]
fn trailing_meta_and_overflow_varint() {
  let leaf = (
    Leaf {
      a: vec![1, 2, 3],
      s: vec!["x".into()],
    },
    1u8,
  );
  let mut bytes = icode::encode(&leaf);
  // Non-sole-root `Leaf` has a trailing 1-byte varint meta length. Insert an extra unread meta byte (`0x7f`)
  // before the trailing length byte and increment that length by 1.
  let meta_len = *bytes.last().unwrap();
  assert!(meta_len < 0x7f);
  let last = bytes.len() - 1;
  bytes[last] = 0x7f;
  bytes.push(meta_len + 1);
  assert_eq!(icode::decode::<(Leaf, u8)>(&bytes), Err(Error::Trailing));

  // Reverse-read 9-byte truncated frame varint must return `Error::Eof`; 10-byte overflow returns `Error::Meta`.
  assert_eq!(icode::decode::<Leaf>(&[0x80; 9]), Err(Error::Eof));
  let mut overflow_frame = vec![0u8; 4];
  overflow_frame.push(0x02);
  overflow_frame.extend_from_slice(&[0x80; 9]);
  assert_eq!(icode::decode::<Leaf>(&overflow_frame), Err(Error::Meta));
}

#[derive(Decode, Debug, PartialEq)]
struct Tail(u8, #[icode(default)] u8);

#[test]
fn declared_field_boundary() {
  assert_eq!(icode::decode(&[7, 6, 1, 2]), Ok(Tail(7, 0)));
  let invalid: &[(&[u8], Error)] = &[
    (&[7, 2, 1, 2], Error::Eof), // Missing required field, despite available bytes.
    (&[7, 10, 1, 2], Error::Eof), // Declared defaultable field is truncated.
    (&[7, 8, 9, 10, 3, 2], Error::Trailing), // Payload left over after the last declared field.
    (&[7, 7, 1, 1, 0, 4], Error::Trailing), // Unused child node.
    (&[7, 8, 11, 2, 1, 0, 4], Error::Trailing), // Unused child with matching field count.
    (&[7, 7, 1, 2, 0, 4], Error::Meta), // Child metadata extends beyond parent.
    (&[7, 8, 11, 2, 1, 128, 4], Error::Trailing), // Unconsumed child meta when written == known.
    (&[6, 0, 2], Error::Meta),   // Non-canonical zero payload_len when flagged.
    (&[5, 0, 2], Error::Meta),   // Non-canonical zero child_meta_len when flagged.
    (&[7, 128, 128, 128, 128, 64, 5], Error::Meta), // More than u32::MAX fields.
    (&[7, 0x86, 0, 1, 3], Error::Meta), // Overlong header varint.
    (&[7, 6, 1, 0, 0x82], Error::Meta), // Overlong reverse trailer.
  ];
  for &(raw, err) in invalid {
    assert_eq!(icode::decode::<Tail>(raw), Err(err), "{raw:?}");
  }
}
