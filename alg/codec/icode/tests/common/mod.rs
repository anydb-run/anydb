use std::fmt::Debug;

use icode::{Buffer, DecodeOwned, Encode};

/// Round-trips through both the one-shot API and a reused `Buffer`.
pub fn roundtrip<T>(v: &T) -> Vec<u8>
where
  T: Encode + DecodeOwned + PartialEq + Debug,
{
  let bytes = icode::encode(v);
  let back: T = icode::decode(&bytes).expect("decode");
  assert_eq!(&back, v);
  let mut buf = Buffer::new();
  for _ in 0..2 {
    let b = buf.encode(v).to_vec();
    assert_eq!(b, bytes, "Buffer::encode must match encode");
    let back: T = buf.decode(&b).expect("buffer decode");
    assert_eq!(&back, v);
  }
  bytes
}
