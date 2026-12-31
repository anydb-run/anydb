//! Regression tests for PF2_12: O(1) never-underestimating SST byte projection
//! across compression codecs, filter policies, flat/partitioned indexes, high-entropy
//! incompressible payloads, and multi-SST splitting boundaries.

use core::error::Error;

use anydb_kv_format::{
  BlockBuilder, CodecKind, EntryKind, FOOTER_LEN, FilterKeyDomain, FilterPolicy, MAX_BLOCK_SIZE,
  MIN_BLOCK_SIZE, SstFooter, SstStreamBuilder, SstTail,
};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

struct SplitMix64 {
  state: u64,
}

impl SplitMix64 {
  fn new(seed: u64) -> Self {
    Self { state: seed }
  }

  fn next_u64(&mut self) -> u64 {
    self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = self.state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
  }

  fn fill_bytes(&mut self, len: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(len);
    while out.len() < len {
      let chunk = self.next_u64().to_le_bytes();
      let take = (len - out.len()).min(8);
      out.extend_from_slice(&chunk[..take]);
    }
    out
  }
}

#[derive(Clone, Copy)]
struct SstCfg {
  block_size: usize,
  codec: CodecKind,
  policy: FilterPolicy,
  filter_chunk_keys: usize,
  small_sst_omit: bool,
  range_max_len: u8,
  key_domain: FilterKeyDomain,
  inline_threshold: usize,
  partition_bytes: usize,
}

impl SstCfg {
  fn build_stream(self) -> TestResult<SstStreamBuilder> {
    let mut b = SstStreamBuilder::new(self.block_size)
      .with_compression(self.codec)
      .with_filter_chunk_keys(self.filter_chunk_keys)
      .with_small_sst_omit_filter(self.small_sst_omit)
      .with_range_digest_max_len(self.range_max_len)
      .with_key_domain(self.key_domain)
      .with_index_partition_cfg(self.inline_threshold, self.partition_bytes);
    b = b.with_filter_policy(self.policy)?;
    Ok(b)
  }
}

fn tail_total_bytes(streamed_bytes: u64, tail: &SstTail) -> u64 {
  let last_len = tail.last_block.as_ref().map_or(0, Vec::len) as u64;
  let parts_len: u64 = tail.index_partitions.iter().map(|p| p.len() as u64).sum();
  let exact = streamed_bytes
    + last_len
    + parts_len
    + tail.filter_bytes.len() as u64
    + tail.index_bytes.len() as u64
    + FOOTER_LEN as u64;
  let footer_end = tail.footer.index_off + u64::from(tail.footer.index_len) + FOOTER_LEN as u64;
  assert_eq!(exact, footer_end);
  exact
}

fn finish_prefix_bytes(
  entries: &[(Vec<u8>, EntryKind, Vec<u8>)],
  cfg: SstCfg,
) -> TestResult<(u64, SstTail)> {
  let mut b = cfg.build_stream()?;
  let mut streamed = 0_u64;
  for (key, kind, val) in entries {
    if let Some(block) = b.push(key, *kind, val)? {
      streamed += block.len() as u64;
    }
  }
  let tail = b.finish()?;
  let total = tail_total_bytes(streamed, &tail);
  let decoded = SstFooter::decode(&tail.footer_bytes)?;
  assert_eq!(decoded, tail.footer);
  Ok((total, tail))
}

fn make_incompressible_entries(
  seed: u64,
  count: usize,
  max_key_tail: usize,
  max_val_len: usize,
  mvcc_trailer: bool,
) -> Vec<(Vec<u8>, EntryKind, Vec<u8>)> {
  let mut rng = SplitMix64::new(seed);
  let mut out = Vec::with_capacity(count);
  for i in 0..count {
    let tail_len = (rng.next_u64() as usize) % (max_key_tail + 1);
    let mut key = Vec::with_capacity(8 + tail_len + if mvcc_trailer { 13 } else { 0 });
    key.extend_from_slice(&(i as u64).to_be_bytes());
    key.extend_from_slice(&rng.fill_bytes(tail_len));
    if mvcc_trailer {
      key.extend_from_slice(&rng.fill_bytes(13));
    }
    let is_del = (rng.next_u64() & 7) == 0;
    if is_del {
      out.push((key, EntryKind::Delete, Vec::new()));
    } else {
      let vlen = (rng.next_u64() as usize) % (max_val_len + 1);
      out.push((key, EntryKind::Put, rng.fill_bytes(vlen)));
    }
  }
  out
}

#[test]
fn pf2_12_empty_builder_and_single_entry_bounds() -> TestResult {
  let mut rng = SplitMix64::new(0x5046_3231_3201);
  let cases = [
    (Vec::new(), EntryKind::Delete, Vec::new()),
    (b"k0".to_vec(), EntryKind::Put, Vec::new()),
    (rng.fill_bytes(128), EntryKind::Put, rng.fill_bytes(512)),
    (
      rng.fill_bytes(1024),
      EntryKind::Put,
      rng.fill_bytes(90 * 1024),
    ),
    (
      b"b".to_vec(),
      EntryKind::Put,
      rng.fill_bytes(BlockBuilder::MAX_SINGLE_ENTRY_VAL_LEN / 8),
    ),
  ];

  let codecs = [CodecKind::Raw, CodecKind::Lz4Fast, CodecKind::MzstdFrame];
  let policies = [
    FilterPolicy::Omit,
    FilterPolicy::FastLocalBloom { bits_per_key: 10 },
    FilterPolicy::Bf8 {
      fallback_bits_per_key: 10,
    },
    FilterPolicy::Ribbon { result_bits: 7 },
  ];

  for codec in codecs {
    for policy in policies {
      for small_omit in [false, true] {
        for range_max_len in [0_u8, 8_u8] {
          for key_domain in [FilterKeyDomain::FullKey, FilterKeyDomain::UserKeyPrefix] {
            let cfg = SstCfg {
              block_size: MIN_BLOCK_SIZE,
              codec,
              policy,
              filter_chunk_keys: 64,
              small_sst_omit: small_omit,
              range_max_len,
              key_domain,
              inline_threshold: 4 * 1024,
              partition_bytes: 512,
            };
            for (key, kind, val) in &cases {
              let mut empty = cfg.build_stream()?;
              let proj = empty.projected_sst_bytes(key.len(), *kind, val.len());
              let flushed = empty.push(key, *kind, val)?;
              let streamed = flushed.as_ref().map_or(0, Vec::len) as u64;
              let tail = empty.finish()?;
              let actual = tail_total_bytes(streamed, &tail);
              assert!(
                proj >= actual,
                "empty projection underestimated: proj={proj} actual={actual}"
              );
            }
          }
        }
      }
    }
  }
  Ok(())
}

#[test]
fn pf2_12_codecs_and_filters_never_underestimate_high_entropy() -> TestResult {
  let entries = make_incompressible_entries(0xA1B2_C3D4_E5F6_0001, 280, 48, 600, false);
  let codecs = [CodecKind::Raw, CodecKind::Lz4Fast, CodecKind::MzstdFrame];
  let policies = [
    FilterPolicy::Omit,
    FilterPolicy::FastLocalBloom { bits_per_key: 12 },
    FilterPolicy::Bf8 {
      fallback_bits_per_key: 10,
    },
    FilterPolicy::Ribbon { result_bits: 7 },
  ];

  for codec in codecs {
    for policy in policies {
      let cfg = SstCfg {
        block_size: MIN_BLOCK_SIZE,
        codec,
        policy,
        filter_chunk_keys: 64,
        small_sst_omit: true,
        range_max_len: 8,
        key_domain: FilterKeyDomain::FullKey,
        inline_threshold: 4 * 1024,
        partition_bytes: 512,
      };
      let mut stream = cfg.build_stream()?;
      for idx in 0..entries.len() {
        let (key, kind, val) = &entries[idx];
        let proj = stream.projected_sst_bytes(key.len(), *kind, val.len());
        let _ = stream.push(key, *kind, val)?;
        // Check dense prefixes covering small-SST omit threshold (128), filter chunk
        // cuts (64, 128, 192, 256), and every block-cut neighborhood.
        if idx < 20
          || (125..=132).contains(&idx)
          || idx.is_multiple_of(17)
          || idx + 1 == entries.len()
        {
          let (actual, _) = finish_prefix_bytes(&entries[..=idx], cfg)?;
          assert!(
            proj >= actual,
            "underestimated at idx={idx}, codec={codec:?}, policy={policy:?}: proj={proj} actual={actual}"
          );
        }
      }
    }
  }
  Ok(())
}

#[test]
fn pf2_12_flat_vs_partitioned_index_and_mvcc_domain() -> TestResult {
  let entries = make_incompressible_entries(0x9988_7766_5544_3322, 400, 40, 640, true);
  let index_modes = [(usize::MAX, 4096, false), (512, 256, true), (0, 256, true)];

  for (inline_threshold, partition_bytes, expect_partitioned) in index_modes {
    let cfg = SstCfg {
      block_size: MIN_BLOCK_SIZE,
      codec: CodecKind::Lz4Fast,
      policy: FilterPolicy::Bf8 {
        fallback_bits_per_key: 10,
      },
      filter_chunk_keys: 48,
      small_sst_omit: false,
      range_max_len: 8,
      key_domain: FilterKeyDomain::UserKeyPrefix,
      inline_threshold,
      partition_bytes,
    };

    let mut stream = cfg.build_stream()?;
    let mut saw_partitioned = false;
    let mut saw_flat = false;
    for idx in 0..entries.len() {
      let (key, kind, val) = &entries[idx];
      let proj = stream.projected_sst_bytes(key.len(), *kind, val.len());
      let _ = stream.push(key, *kind, val)?;
      if idx < 16 || idx.is_multiple_of(11) || idx + 1 == entries.len() {
        let (actual, tail) = finish_prefix_bytes(&entries[..=idx], cfg)?;
        if tail.index_partitions.is_empty() {
          saw_flat = true;
        } else {
          saw_partitioned = true;
        }
        assert!(
          proj >= actual,
          "index projection underestimated at idx={idx}: proj={proj} actual={actual}"
        );
      }
    }
    if expect_partitioned {
      assert!(saw_partitioned);
    } else {
      assert!(saw_flat);
      assert!(!saw_partitioned);
    }
  }
  Ok(())
}

#[test]
fn pf2_12_u16_elias_fano_transition_and_multi_sst_split() -> TestResult {
  // Verify BlockBuilder::projected_raw_len across the 64 KiB Elias-Fano boundary
  // even when prefix sharing keeps actual data_len <= u16::MAX while worst-case > u16::MAX.
  let mut bb = BlockBuilder::new();
  let mut shared_entries = Vec::new();
  for i in 0_u32..6400 {
    let mut k = vec![b'p'; 20];
    k.extend_from_slice(&i.to_be_bytes());
    let v = vec![b'v'; 4];
    shared_entries.push((k, EntryKind::Put, v));
  }
  for (k, kind, v) in &shared_entries {
    let proj_raw = bb
      .projected_raw_len(k.len(), *kind, v.len())
      .ok_or("projected_raw_len overflowed")?;
    bb.push(k, *kind, v)?;
    assert!(
      proj_raw >= bb.raw_len(),
      "block projected_raw_len underestimated: proj={proj_raw} actual={}",
      bb.raw_len()
    );
  }
  let finished_block = bb.finish()?;
  assert!(finished_block.len() > u16::MAX as usize);

  // Also test high-entropy blocks crossing 64 KiB inside SstStreamBuilder.
  let large_cfg = SstCfg {
    block_size: MAX_BLOCK_SIZE,
    codec: CodecKind::MzstdFrame,
    policy: FilterPolicy::Ribbon { result_bits: 7 },
    filter_chunk_keys: 128,
    small_sst_omit: false,
    range_max_len: 8,
    key_domain: FilterKeyDomain::FullKey,
    inline_threshold: 1024,
    partition_bytes: 256,
  };
  let large_entries = make_incompressible_entries(0xDEAD_BEEF_1234_5678, 36, 32, 4200, false);
  let mut large_stream = large_cfg.build_stream()?;
  for idx in 0..large_entries.len() {
    let (k, kind, v) = &large_entries[idx];
    let proj = large_stream.projected_sst_bytes(k.len(), *kind, v.len());
    let _ = large_stream.push(k, *kind, v)?;
    let (actual, _) = finish_prefix_bytes(&large_entries[..=idx], large_cfg)?;
    assert!(proj >= actual);
  }

  // Multi-SST splitting driven exclusively by `projected_sst_bytes` <= target_sst_bytes.
  let split_cfg = SstCfg {
    block_size: MIN_BLOCK_SIZE,
    codec: CodecKind::Lz4Fast,
    policy: FilterPolicy::Bf8 {
      fallback_bits_per_key: 10,
    },
    filter_chunk_keys: 64,
    small_sst_omit: false,
    range_max_len: 8,
    key_domain: FilterKeyDomain::FullKey,
    inline_threshold: 2048,
    partition_bytes: 256,
  };
  let target_sst_bytes = 24 * 1024_u64;
  let split_entries = make_incompressible_entries(0xCAFE_BABE_0000_0002, 220, 24, 512, false);

  let mut cur = split_cfg.build_stream()?;
  let mut cur_streamed = 0_u64;
  let mut cur_count = 0_usize;
  let mut sst_count = 0_usize;
  let mut total_entries_emitted = 0_u64;

  for (key, kind, val) in &split_entries {
    if cur_count > 0 && cur.projected_sst_bytes(key.len(), *kind, val.len()) > target_sst_bytes {
      let tail = cur.finish()?;
      let actual = tail_total_bytes(cur_streamed, &tail);
      assert!(actual <= target_sst_bytes);
      sst_count += 1;
      total_entries_emitted += tail.entry_cnt;
      cur = split_cfg.build_stream()?;
      cur_streamed = 0;
      cur_count = 0;
      // Empty-builder single-entry limit check before pushing into the fresh SST.
      let empty_proj = cur.projected_sst_bytes(key.len(), *kind, val.len());
      assert!(empty_proj <= target_sst_bytes);
    }
    let proj = cur.projected_sst_bytes(key.len(), *kind, val.len());
    if let Some(block) = cur.push(key, *kind, val)? {
      cur_streamed += block.len() as u64;
    }
    cur_count += 1;
    assert!(proj <= target_sst_bytes);
  }

  if cur_count > 0 {
    let tail = cur.finish()?;
    let actual = tail_total_bytes(cur_streamed, &tail);
    assert!(actual <= target_sst_bytes);
    sst_count += 1;
    total_entries_emitted += tail.entry_cnt;
  }
  assert!(sst_count >= 2);
  assert_eq!(total_entries_emitted, split_entries.len() as u64);
  Ok(())
}
