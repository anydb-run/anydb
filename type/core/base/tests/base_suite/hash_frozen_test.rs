use anydb_base::{biject64, splitmix64, unbiject64};

#[test]
fn splitmix64_matches_frozen_vectors() {
  const VECTORS: &[(u64, u64)] = &[
    (0, 0xe220a8397b1dcdaf),
    (1, 0x910a2dec89025cc1),
    (2, 0x975835de1c9756ce),
    (42, 0xbdd732262feb6e95),
    (0x0003ffff, 0x4c4b7ce515d43fad),
    (0x00040000, 0xca9c0d0de2fa5bc0),
    (0x0123456789abcdef, 0x157a3807a48faa9d),
    (u64::MAX, 0xe4d971771b652c20),
  ];
  for (input, want) in VECTORS {
    assert_eq!(splitmix64(*input), *want);
  }
}

#[test]
fn biject64_inverts_over_boundaries() {
  for value in [
    0,
    1,
    u64::MAX,
    u64::MAX - 1,
    1 << 63,
    (1 << 63) - 1,
    0x0123456789abcdef,
    (1 << 18) - 1,
    1 << 18,
  ] {
    let key = biject64(value);
    assert_eq!(unbiject64(key), value, "round trip failed for {value:#x}");
  }
  assert_eq!(biject64(0), 0xe220a8397b1dcdaf);
  assert_eq!(biject64(u64::MAX), 0xe4d971771b652c20);
  assert_eq!(unbiject64(biject64(u64::MAX)), u64::MAX);
}

#[test]
fn biject64_is_injective_across_consecutive_inputs() {
  let mut prev = biject64(0);
  for value in 1..10_000_u64 {
    let key = biject64(value);
    assert_ne!(key, prev);
    assert_eq!(unbiject64(key), value);
    prev = key;
  }
}

#[test]
fn biject64_spreads_low_zero_tso_bits() {
  // Low-concurrency TSO allocation leaves the low 18 bits at zero; a persisted key must not
  // stay inside a narrow high-bit prefix range.
  let mut high_bits = 0_u64;
  let mut low_bits = 0_u64;
  for logical_ms in 1..=4096_u64 {
    let tso = logical_ms << 18;
    let key = biject64(tso);
    high_bits |= key >> 32;
    low_bits |= key & 0xFFFFFFFF;
  }
  assert_eq!(high_bits, 0xFFFFFFFF);
  assert_eq!(low_bits, 0xFFFFFFFF);
}
