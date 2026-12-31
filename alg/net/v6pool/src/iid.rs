/// High 40-bit mask for RFC 5453 reserved IID prefix checks.
const RFC5453_MASK: u64 = 0xFFFF_FFFF_FF00_0000;
/// Reserved IID block `0xFDFF_FFFF_FE00_0000..=0xFDFF_FFFF_FEFF_FFFF`.
const RFC5453_PREFIX: u64 = 0xFDFF_FFFF_FE00_0000;

/// RFC 2526 / RFC 5453 reserved subnet anycast IID range.
const SUBNET_ANYCAST_START: u64 = 0xFDFF_FFFF_FFFF_FF80;
const SUBNET_ANYCAST_END: u64 = 0xFDFF_FFFF_FFFF_FFFF;

/// IANA Ethernet modified EUI-64 block (`0200:5EFF:FE00:0000..=0200:5EFF:FEFF:FFFF`).
const IANA_EUI64_MASK: u64 = 0xFFFF_FFFF_FF00_0000;
const IANA_EUI64_PREFIX: u64 = 0x0200_5EFF_FE00_0000;

/// Mask checking whether the low 32 bits are all zero.
const LOW32_MASK: u64 = 0x0000_0000_FFFF_FFFF;

/// Returns `true` if `iid` must be avoided during address allocation.
///
/// Marks subnet-router anycast (`0`), default gateway (`1`), IIDs whose low
/// 32 bits are all zero, RFC 5453 `0xFDFFFFFF_FE000000..=0xFDFFFFFF_FEFFFFFF`,
/// RFC 2526 subnet anycast `0xFDFFFFFF_FFFFFF80..=0xFDFFFFFF_FFFFFFFF`, and
/// the IANA Ethernet EUI-64 block `0x02005EFF_FE000000..=0x02005EFF_FEFFFFFF`.
#[must_use]
#[inline]
pub const fn is_reserved_iid(iid: u64) -> bool {
  iid <= 1
    || (iid & LOW32_MASK) == 0
    || (iid & RFC5453_MASK) == RFC5453_PREFIX
    || (iid >= SUBNET_ANYCAST_START && iid <= SUBNET_ANYCAST_END)
    || (iid & IANA_EUI64_MASK) == IANA_EUI64_PREFIX
}

/// Deterministically derives a non-reserved IID from `domain_id` and `generation`.
#[must_use]
pub fn derive_iid(domain_id: u64, generation: u64) -> u64 {
  let mut buf = [0u8; 24];
  buf[..8].copy_from_slice(&domain_id.to_le_bytes());
  buf[8..16].copy_from_slice(&generation.to_le_bytes());
  let mut counter = 0u64;
  loop {
    buf[16..].copy_from_slice(&counter.to_le_bytes());
    let candidate = ihash::hash64(&buf);
    if !is_reserved_iid(candidate) {
      return candidate;
    }
    counter = counter.wrapping_add(1);
  }
}

/// Deterministically maps an arbitrary `seed` to a non-reserved IID.
#[must_use]
pub fn iid_from_seed(seed: u64) -> u64 {
  let mut step = seed;
  loop {
    let candidate = ihash::hash64(&step.to_le_bytes());
    if !is_reserved_iid(candidate) {
      return candidate;
    }
    step = step.wrapping_add(1);
  }
}
