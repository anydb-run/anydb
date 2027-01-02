//! Authoritative ADSF v2 two-level virtual-bucket sharding contract and single-source constants (`FD2_08`).

use anydb_spi_type::{ShardId, colocation_shard_slice};
use ihash::{HashSet, HashSetExt, hash32, seed};

use crate::error::{TopoErr, TopoResult};

/// Default physical virtual shard count for initial folded clusters.
pub const DEFAULT_VIRTUAL_SHARD_CNT: u32 = 64;
/// Default log2 virtual bucket count (`1 << 12 = 4096`) for ADSF v2.
pub const ADSF_V2_DEFAULT_BUCKET_BITS: u8 = 12;
/// Default logical virtual bucket count (`4096`) for ADSF v2.
pub const ADSF_V2_DEFAULT_BUCKETS: u32 = 1 << ADSF_V2_DEFAULT_BUCKET_BITS;
/// Maximum supported log2 virtual bucket count (`1 << 16 = 65536`).
pub const ADSF_V2_MAX_BUCKET_BITS: u8 = 16;

/// Legacy v1 MementoHash routing algorithm version.
pub const ROUTE_ALG_MEMENTO_V1: u16 = 1;
/// Two-level ADSF v2 virtual-bucket + direct lookup table routing algorithm version.
pub const ROUTE_ALG_ADSF_V2: u16 = 2;

/// Fixed 4-byte magic prefix for persisted cluster shard format headers.
pub const ADSF_MAGIC: [u8; 4] = *b"ADSF";
/// Format version identifier for ADSF v2.
pub const ADSF_V2_VER: u16 = 2;
/// Fixed byte length of [`AdsfV2Header`].
pub const ADSF_V2_HEADER_LEN: usize = 48;

/// Incompatible feature bit requiring two-level virtual-bucket -> physical-shard lookup.
pub const ADSF_INCOMPAT_TWO_LEVEL_BUCKET_MAP: u32 = 1 << 0;
/// Bitmask of all `incompat_flags` understood by this version of `anydb_cluster_topo`.
pub const ADSF_INCOMPAT_KNOWN_MASK: u32 = ADSF_INCOMPAT_TWO_LEVEL_BUCKET_MAP;

/// Supported key-to-virtual-bucket hash algorithm identifiers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum HashAlgId {
  /// Seeded 64-bit `ihash` (`XXH3`-grade deterministic hash).
  Ihash64 = 1,
}

impl HashAlgId {
  /// Decodes a wire hash algorithm tag, rejecting unknown or zero tags.
  #[inline]
  pub const fn from_raw(raw: u8) -> TopoResult<Self> {
    match raw {
      1 => Ok(Self::Ihash64),
      _ => Err(TopoErr::Codec("unsupported ADSF v2 hash_alg_id")),
    }
  }

  /// Returns the wire hash algorithm tag.
  #[inline]
  pub const fn raw(self) -> u8 {
    self as u8
  }
}

/// Deterministic seeded 64-bit hash helper exposed for `anydb_cluster_route`.
#[inline]
pub fn hash64_seeded(data: &[u8], hash_seed: u64) -> u64 {
  seed::hash64(data, hash_seed)
}

/// Self-describing 48-byte little-endian ADSF v2 sharding format header (`FD2_08`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AdsfV2Header {
  /// Routing algorithm version (`ROUTE_ALG_ADSF_V2` or `ROUTE_ALG_MEMENTO_V1`).
  pub route_alg_ver: u16,
  /// Power-of-two virtual bucket exponent (`1..=16`, default `12` -> `4096` buckets).
  pub bucket_bits: u8,
  /// Key hash algorithm identifier.
  pub hash_alg: HashAlgId,
  /// Active physical shard count (`1..=1 << bucket_bits`).
  pub shard_count: u32,
  /// Cluster-unique random 64-bit hash seed.
  pub hash_seed: u64,
  /// Forward-compatible feature bits (unknown bits ignored on read).
  pub compat_flags: u32,
  /// Incompatible feature bits (unknown bits fail closed on read).
  pub incompat_flags: u32,
  /// Monotonic split/format generation counter.
  pub generation: u64,
}

impl AdsfV2Header {
  /// Constructs a default ADSF v2 header with `4096` virtual buckets and `shard_count` folded shards.
  pub fn new_two_level(shard_count: u32, hash_seed: u64) -> TopoResult<Self> {
    let hdr = Self {
      route_alg_ver: ROUTE_ALG_ADSF_V2,
      bucket_bits: ADSF_V2_DEFAULT_BUCKET_BITS,
      hash_alg: HashAlgId::Ihash64,
      shard_count,
      hash_seed,
      compat_flags: 0,
      incompat_flags: ADSF_INCOMPAT_TWO_LEVEL_BUCKET_MAP,
      generation: 1,
    };
    hdr.validate()?;
    Ok(hdr)
  }

  /// Validates header invariants and feature flags.
  pub fn validate(&self) -> TopoResult<()> {
    if self.bucket_bits == 0 || self.bucket_bits > ADSF_V2_MAX_BUCKET_BITS {
      return Err(TopoErr::Codec("ADSF v2 bucket_bits out of range 1..=16"));
    }
    let max_buckets = 1_u32 << self.bucket_bits;
    if self.shard_count == 0 || self.shard_count > max_buckets {
      return Err(TopoErr::Codec(
        "ADSF v2 shard_count exceeds virtual buckets",
      ));
    }
    if (self.incompat_flags & !ADSF_INCOMPAT_KNOWN_MASK) != 0 {
      return Err(TopoErr::Codec("unsupported ADSF v2 incompat_flags"));
    }
    if self.route_alg_ver != ROUTE_ALG_ADSF_V2 && self.route_alg_ver != ROUTE_ALG_MEMENTO_V1 {
      return Err(TopoErr::Codec("unsupported ADSF v2 route_alg_ver"));
    }
    if (self.incompat_flags & ADSF_INCOMPAT_TWO_LEVEL_BUCKET_MAP) != 0
      && self.route_alg_ver != ROUTE_ALG_ADSF_V2
    {
      return Err(TopoErr::Codec(
        "ADSF v2 two-level bit requires ROUTE_ALG_ADSF_V2",
      ));
    }
    Ok(())
  }

  /// Encodes into the canonical 48-byte little-endian layout with integrity checksum.
  pub fn encode(&self) -> TopoResult<[u8; ADSF_V2_HEADER_LEN]> {
    self.validate()?;
    let mut out = [0_u8; ADSF_V2_HEADER_LEN];
    out[0..4].copy_from_slice(&ADSF_MAGIC);
    out[4..6].copy_from_slice(&ADSF_V2_VER.to_le_bytes());
    out[6..8].copy_from_slice(&self.route_alg_ver.to_le_bytes());
    out[8] = self.bucket_bits;
    out[9] = self.hash_alg.raw();
    // Bytes 10..12 remain zero (`reserved0`).
    out[12..16].copy_from_slice(&self.shard_count.to_le_bytes());
    out[16..24].copy_from_slice(&self.hash_seed.to_le_bytes());
    out[24..28].copy_from_slice(&self.compat_flags.to_le_bytes());
    out[28..32].copy_from_slice(&self.incompat_flags.to_le_bytes());
    out[32..40].copy_from_slice(&self.generation.to_le_bytes());
    // Bytes 40..44 remain zero (`reserved1`).
    let tag32 = hash32(&out[..44]);
    out[44..48].copy_from_slice(&tag32.to_le_bytes());
    Ok(out)
  }

  /// Strictly decodes and validates a 48-byte [`AdsfV2Header`].
  pub fn decode(raw: &[u8]) -> TopoResult<Self> {
    if raw.len() != ADSF_V2_HEADER_LEN {
      return Err(TopoErr::Codec("invalid ADSF v2 header length"));
    }
    if raw[0..4] != ADSF_MAGIC {
      return Err(TopoErr::Codec("invalid ADSF v2 magic"));
    }
    let ver = u16::from_le_bytes([raw[4], raw[5]]);
    if ver != ADSF_V2_VER {
      return Err(TopoErr::Codec("unsupported ADSF format version"));
    }
    if raw[10..12] != [0_u8; 2] || raw[40..44] != [0_u8; 4] {
      return Err(TopoErr::Codec("non-zero reserved bytes in ADSF v2 header"));
    }
    let want_tag = u32::from_le_bytes([raw[44], raw[45], raw[46], raw[47]]);
    let got_tag = hash32(&raw[..44]);
    if got_tag != want_tag {
      return Err(TopoErr::Codec("ADSF v2 header checksum mismatch"));
    }
    let hdr = Self {
      route_alg_ver: u16::from_le_bytes([raw[6], raw[7]]),
      bucket_bits: raw[8],
      hash_alg: HashAlgId::from_raw(raw[9])?,
      shard_count: u32::from_le_bytes([raw[12], raw[13], raw[14], raw[15]]),
      hash_seed: u64::from_le_bytes([
        raw[16], raw[17], raw[18], raw[19], raw[20], raw[21], raw[22], raw[23],
      ]),
      compat_flags: u32::from_le_bytes([raw[24], raw[25], raw[26], raw[27]]),
      incompat_flags: u32::from_le_bytes([raw[28], raw[29], raw[30], raw[31]]),
      generation: u64::from_le_bytes([
        raw[32], raw[33], raw[34], raw[35], raw[36], raw[37], raw[38], raw[39],
      ]),
    };
    hdr.validate()?;
    Ok(hdr)
  }
}

/// Compact two-level mapping from logical virtual buckets (`0..1 << bucket_bits`) to physical shards.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VirtualBucketMap {
  header: AdsfV2Header,
  bucket_to_shard: Box<[u16]>,
}

impl VirtualBucketMap {
  /// Builds an initial prefix-folded virtual-bucket map over `shard_count` physical shards.
  ///
  /// For power-of-two `shard_count`, buckets fold into equal contiguous ranges so doubling or
  /// splitting a shard splits only that shard's buckets without rehashing peers.
  pub fn folded(
    bucket_bits: u8,
    shard_count: u32,
    hash_alg: HashAlgId,
    hash_seed: u64,
  ) -> TopoResult<Self> {
    let header = AdsfV2Header {
      route_alg_ver: ROUTE_ALG_ADSF_V2,
      bucket_bits,
      hash_alg,
      shard_count,
      hash_seed,
      compat_flags: 0,
      incompat_flags: ADSF_INCOMPAT_TWO_LEVEL_BUCKET_MAP,
      generation: 1,
    };
    header.validate()?;
    let bucket_cnt = 1_usize << bucket_bits;
    let mut table = Vec::with_capacity(bucket_cnt);
    for b in 0..bucket_cnt {
      let sid = ((b * (shard_count as usize)) >> bucket_bits) as u16;
      table.push(sid);
    }
    Ok(Self {
      header,
      bucket_to_shard: table.into_boxed_slice(),
    })
  }

  /// Convenience constructor using default ADSF v2 settings (`4096` buckets, `Ihash64`).
  pub fn default_folded(shard_count: u32, hash_seed: u64) -> TopoResult<Self> {
    Self::folded(
      ADSF_V2_DEFAULT_BUCKET_BITS,
      shard_count,
      HashAlgId::Ihash64,
      hash_seed,
    )
  }

  /// Borrows the underlying ADSF v2 header metadata.
  #[inline]
  pub const fn header(&self) -> &AdsfV2Header {
    &self.header
  }

  /// Returns the total virtual bucket count (`1 << bucket_bits`).
  #[inline]
  pub const fn bucket_count(&self) -> u32 {
    1_u32 << self.header.bucket_bits
  }

  /// Returns the active physical shard count.
  #[inline]
  pub const fn shard_count(&self) -> u32 {
    self.header.shard_count
  }

  /// Computes the logical virtual bucket index for `key` via bitmasking (zero modulo/division).
  #[inline]
  pub fn virtual_bucket(&self, key: &[u8]) -> TopoResult<u32> {
    let route_slice = colocation_shard_slice(key).map_err(|_| TopoErr::Codec("invalid key"))?;
    let h = match self.header.hash_alg {
      HashAlgId::Ihash64 => seed::hash64(route_slice, self.header.hash_seed),
    };
    let mask = self.bucket_count() - 1;
    Ok((h as u32) & mask)
  }

  /// Looks up the physical shard assigned to `bucket` in O(1).
  #[inline]
  pub fn shard_for_bucket(&self, bucket: u32) -> TopoResult<ShardId> {
    let Some(&raw_sid) = self.bucket_to_shard.get(bucket as usize) else {
      return Err(TopoErr::Codec("virtual bucket out of range"));
    };
    Ok(ShardId(u64::from(raw_sid)))
  }

  /// Resolves `key` through the two-level `key -> virtual_bucket -> physical_shard` pipeline.
  #[inline]
  pub fn shard_for_key(&self, key: &[u8]) -> TopoResult<ShardId> {
    let bucket = self.virtual_bucket(key)?;
    self.shard_for_bucket(bucket)
  }

  /// Splits `from_shard` 1-to-2 onto `new_shard` without moving buckets belonging to any other shard.
  ///
  /// Returns the number of virtual buckets reassigned to `new_shard`.
  pub fn split_shard(&mut self, from_shard: ShardId, new_shard: ShardId) -> TopoResult<usize> {
    if from_shard == new_shard {
      return Err(TopoErr::InvalidOverride(
        "split target shard must differ from source shard",
      ));
    }
    let max_buckets = u64::from(self.bucket_count());
    if from_shard.0 >= max_buckets || new_shard.0 >= max_buckets {
      return Err(TopoErr::InvalidOverride("shard id exceeds bucket space"));
    }
    let from_u16 = from_shard.0 as u16;
    let new_u16 = new_shard.0 as u16;
    let mut from_buckets = Vec::new();
    for (idx, &sid) in self.bucket_to_shard.iter().enumerate() {
      if sid == new_u16 {
        return Err(TopoErr::InvalidOverride(
          "split destination shard already owns virtual buckets",
        ));
      }
      if sid == from_u16 {
        from_buckets.push(idx);
      }
    }
    if from_buckets.len() < 2 {
      return Err(TopoErr::InvalidOverride(
        "source shard needs at least 2 virtual buckets to split",
      ));
    }
    let move_cnt = from_buckets.len() / 2;
    let start = from_buckets.len() - move_cnt;
    for &bucket_idx in &from_buckets[start..] {
      self.bucket_to_shard[bucket_idx] = new_u16;
    }
    self.header.shard_count = self.header.shard_count.saturating_add(1);
    self.header.generation = self.header.generation.saturating_add(1);
    Ok(move_cnt)
  }

  /// Serializes the 48-byte [`AdsfV2Header`] followed by the packed little-endian `u16` bucket table.
  pub fn encode(&self) -> TopoResult<Vec<u8>> {
    let hdr_bytes = self.header.encode()?;
    let mut out = Vec::with_capacity(ADSF_V2_HEADER_LEN + self.bucket_to_shard.len() * 2);
    out.extend_from_slice(&hdr_bytes);
    for &sid in self.bucket_to_shard.iter() {
      out.extend_from_slice(&sid.to_le_bytes());
    }
    Ok(out)
  }

  /// Decodes and validates an ADSF v2 header plus two-level bucket mapping table.
  pub fn decode(raw: &[u8]) -> TopoResult<Self> {
    if raw.len() < ADSF_V2_HEADER_LEN {
      return Err(TopoErr::Codec("truncated ADSF v2 bucket map"));
    }
    let header = AdsfV2Header::decode(&raw[..ADSF_V2_HEADER_LEN])?;
    let bucket_cnt = 1_usize << header.bucket_bits;
    let expected_len = ADSF_V2_HEADER_LEN + bucket_cnt * 2;
    if raw.len() != expected_len {
      return Err(TopoErr::Codec("invalid ADSF v2 bucket map length"));
    }
    let mut table = Vec::with_capacity(bucket_cnt);
    let mut unique_shards = HashSet::with_capacity(header.shard_count as usize);
    for pair in raw[ADSF_V2_HEADER_LEN..].as_chunks::<2>().0 {
      let sid = u16::from_le_bytes(*pair);
      if u32::from(sid) >= (bucket_cnt as u32) {
        return Err(TopoErr::Codec("ADSF v2 bucket entry exceeds bucket space"));
      }
      unique_shards.insert(sid);
      table.push(sid);
    }
    if unique_shards.len() != header.shard_count as usize {
      return Err(TopoErr::Codec(
        "ADSF v2 active shard count mismatches header shard_count",
      ));
    }
    Ok(Self {
      header,
      bucket_to_shard: table.into_boxed_slice(),
    })
  }
}
