//! Hash slot-mapping bounds check for filter descriptors.

use xor_filter::Desc;

fn splitmix64(state: &mut u64) -> u64 {
  *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
  let mut z = *state;
  z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
  z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
  z ^ (z >> 31)
}

#[test]
fn three_slots_stay_in_bounds() {
  let mut state = 1u64;
  for seg_len in [4u32, 8, 64, 512, 4096] {
    let seg_count_len = seg_len * 137;
    let desc = Desc::new(0, seg_len, seg_count_len).unwrap();
    let fp_len = desc.fingerprint_len() as u32;
    assert_eq!(fp_len, seg_count_len + 2 * seg_len);
    for _ in 0..10_000 {
      let hash = splitmix64(&mut state);
      let [a, b, c] = desc.probe::<u8>(hash).index_li;
      assert!(a < seg_count_len);
      assert!(b < fp_len);
      assert!(c < fp_len);
    }
  }
}
