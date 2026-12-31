//! Windows WTF-8 decoding of malformed continuation bytes.

#![cfg(all(feature = "std", windows))]

use hio_trait::wtf8_decode_at;

/// Decodes one byte list through the WTF-8 conversion under test.
fn decode(byte_li: &[u8]) -> Vec<u16> {
  let mut out = Vec::new();
  let mut i = 0;
  while i < byte_li.len() {
    let (head, tail) = wtf8_decode_at(byte_li, &mut i);
    out.push(head);
    if let Some(unit) = tail {
      out.push(unit);
    }
  }
  out
}

#[test]
fn stray_ascii_after_two_byte_lead_is_rejected() {
  // `0xC2` promises one continuation byte, but `0x41` ('A') lacks the
  // `0b10xxxxxx` prefix: the lead becomes U+FFFD and `0x41` resynchronizes
  // as plain ASCII instead of misdecoding into a silent U+0081.
  assert_eq!(decode(&[0xC2, 0x41]), [0xFFFD, 0x41]);
}

#[test]
fn stray_ascii_inside_three_byte_lead_is_rejected() {
  // The first `0x41` cannot continue a `0xE1` lead, so the lead is replaced
  // and both trailing bytes resynchronize as ASCII.
  assert_eq!(decode(&[0xE1, 0x41, 0x41]), [0xFFFD, 0x41, 0x41]);
}

#[test]
fn truncated_two_byte_lead_is_rejected() {
  // A lead with no byte behind it has no continuation to validate; the same
  // U+FFFD branch applies.
  assert_eq!(decode(&[0xC2]), [0xFFFD]);
}

#[test]
fn valid_two_byte_sequence_still_decodes() {
  // Control: `0xC3 0xA9` is `é` and must survive the prefix check untouched.
  assert_eq!(decode(&[0xC3, 0xA9]), [0xE9]);
}

#[test]
fn three_byte_lead_e1_decodes_the_full_range() {
  // `0xE1 0x80 0x80` is U+1000, not an overlong sequence: a check on the lead
  // byte alone must not reject the whole U+1000..U+17FF block.
  assert_eq!(decode(&[0xE1, 0x80, 0x80]), [0x1000]);
  assert_eq!(decode(&[0xE1, 0x82, 0xA0]), [0x10A0]);
  assert_eq!(decode(&[0xE1, 0x9F, 0xBF]), [0x17FF]);
}

#[test]
fn overlong_three_byte_sequence_is_rejected_bytewise() {
  // The only three-byte encoding of U+0000 is the overlong `0xE0 0x80 0x80`,
  // so each byte resynchronizes into its own replacement unit.
  assert_eq!(decode(&[0xE0, 0x80, 0x80]), [0xFFFD, 0xFFFD, 0xFFFD]);
}
