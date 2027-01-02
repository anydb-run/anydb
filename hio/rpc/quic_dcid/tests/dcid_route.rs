//! Regression tests for `DcidRoute::decode_exact` and `DcidRoute::decode_prefix` (`GV6_61`).

use hio_quic_dcid::{CORE_SLOT_CNT, DCID_LEN, DCID_TAG, DcidRoute, GEN_CNT, SUFFIX_OFF};

#[test]
fn decode_exact_accepts_full_dcid_and_rejects_mismatched_lengths() {
  let route = DcidRoute::new(1, 9);
  let prefix = route.encode_prefix();
  let mut exact = [0_u8; DCID_LEN];
  exact[..SUFFIX_OFF].copy_from_slice(&prefix);
  exact[SUFFIX_OFF..].copy_from_slice(&[0xaa, 0xbb, 0xcc, 0xdd, 0xee]);

  assert_eq!(DcidRoute::decode_exact(&exact), Some(route));

  // Shorter inputs (0B, 1B, 3B prefix, 7B) must be rejected by decode_exact.
  assert_eq!(DcidRoute::decode_exact(&[]), None);
  assert_eq!(DcidRoute::decode_exact(&[DCID_TAG]), None);
  assert_eq!(DcidRoute::decode_exact(&prefix), None);
  assert_eq!(DcidRoute::decode_exact(&exact[..DCID_LEN - 1]), None);

  // Longer inputs (9B, 16B) must be rejected by decode_exact even with a valid prefix.
  let mut longer_9 = [0_u8; DCID_LEN + 1];
  longer_9[..DCID_LEN].copy_from_slice(&exact);
  assert_eq!(DcidRoute::decode_exact(&longer_9), None);

  let mut longer_16 = [0_u8; 16];
  longer_16[..DCID_LEN].copy_from_slice(&exact);
  assert_eq!(DcidRoute::decode_exact(&longer_16), None);

  // Prefix decoder remains bounded to prefix routing on 3B+ and longer slices.
  assert_eq!(DcidRoute::decode_prefix(&prefix), Some(route));
  assert_eq!(DcidRoute::decode_prefix(&longer_16), Some(route));
}

#[test]
fn decode_exact_rejects_invalid_tag_and_out_of_range_slot() {
  let mut bad_tag = [0_u8; DCID_LEN];
  bad_tag[0] = DCID_TAG ^ 0x01;
  assert_eq!(DcidRoute::decode_exact(&bad_tag), None);

  let mut bad_gen = [0_u8; DCID_LEN];
  bad_gen[..SUFFIX_OFF].copy_from_slice(&[DCID_TAG, GEN_CNT, 0]);
  assert_eq!(DcidRoute::decode_exact(&bad_gen), None);

  let bad_core_id = u8::try_from(CORE_SLOT_CNT).unwrap_or(u8::MAX);
  let mut bad_core = [0_u8; DCID_LEN];
  bad_core[..SUFFIX_OFF].copy_from_slice(&[DCID_TAG, 0, bad_core_id]);
  assert_eq!(DcidRoute::decode_exact(&bad_core), None);
}
