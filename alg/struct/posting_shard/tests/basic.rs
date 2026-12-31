use std::{
  error::Error,
  panic::{AssertUnwindSafe, catch_unwind},
};

use eliasfano::{EliasFano, EliasFanoRef};
use posting_shard::{
  CODEC_ELIAS_FANO, CODEC_ROARING, DEFAULT_MAX_EF_CARD, DEFAULT_MAX_UNIVERSE_CHUNKS,
  MAX_EF_EVAL_CARD, SHARD_VERSION, ShardErr, ShardedDocSet, decode_shard, encode_shard,
  intersect_shard,
};
use roaring::RoaringBitmap;

struct Rng(u64);

impl Rng {
  fn next_u64(&mut self) -> u64 {
    let mut x = self.0;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    self.0 = x;
    x
  }

  fn next_range(&mut self, upper: u64) -> u64 {
    self.next_u64() % upper
  }
}

const MAX_16BIT_OFFSET: u64 = ShardedDocSet::<16>::MAX_OFFSET;

#[test]
fn empty_and_single_element_round_trip() -> Result<(), ShardErr> {
  let empty = RoaringBitmap::new();
  let empty_raw = encode_shard(&empty, DEFAULT_MAX_EF_CARD)?;
  assert_eq!(empty_raw[0], SHARD_VERSION);
  assert_eq!(empty_raw[1], CODEC_ROARING);
  assert!(decode_shard(&empty_raw, MAX_16BIT_OFFSET)?.is_empty());

  let mut candidate = RoaringBitmap::new();
  candidate.insert_range(0..32);
  intersect_shard(&mut candidate, &empty_raw, MAX_16BIT_OFFSET)?;
  assert!(candidate.is_empty());

  for offset in [0_u32, 1, 42, MAX_16BIT_OFFSET as u32] {
    let mut single = RoaringBitmap::new();
    single.insert(offset);
    let raw = encode_shard(&single, DEFAULT_MAX_EF_CARD)?;
    assert_eq!(raw[0], SHARD_VERSION);
    let decoded = decode_shard(&raw, MAX_16BIT_OFFSET)?;
    assert_eq!(decoded, single);

    let mut hit = single.clone();
    hit.insert(offset.saturating_add(1).min(MAX_16BIT_OFFSET as u32));
    intersect_shard(&mut hit, &raw, MAX_16BIT_OFFSET)?;
    assert_eq!(hit, single);
  }
  Ok(())
}

#[test]
fn adaptive_codec_selection_and_wire_compatibility() -> Result<(), Box<dyn Error>> {
  // Widely spaced sparse offsets compress smaller with Elias-Fano.
  let mut sparse = RoaringBitmap::new();
  for i in 0..200_u32 {
    sparse.insert(i * 300 + 7);
  }
  let sparse_raw = encode_shard(&sparse, DEFAULT_MAX_EF_CARD)?;
  assert_eq!(sparse_raw[0], SHARD_VERSION);
  assert_eq!(sparse_raw[1], CODEC_ELIAS_FANO);
  let ef_view = EliasFanoRef::from_bytes(&sparse_raw[2..])?;
  let ef_items: Vec<u32> = ef_view.iter().map(|v| v as u32).collect();
  assert_eq!(ef_items, sparse.iter().collect::<Vec<_>>());
  assert_eq!(decode_shard(&sparse_raw, MAX_16BIT_OFFSET)?, sparse);

  // Forced Roaring via max_ef_card = 0 must decode identically.
  let forced_roaring = encode_shard(&sparse, 0)?;
  assert_eq!(forced_roaring[0], SHARD_VERSION);
  assert_eq!(forced_roaring[1], CODEC_ROARING);
  let mut cursor = &forced_roaring[2..];
  let direct_roaring = RoaringBitmap::deserialize_from(&mut cursor)?;
  assert!(cursor.is_empty());
  assert_eq!(direct_roaring, sparse);
  assert_eq!(decode_shard(&forced_roaring, MAX_16BIT_OFFSET)?, sparse);

  // Compact contiguous run (roaring_size <= 32) skips Elias-Fano even if max_ef_card = u64::MAX.
  let mut tiny_run = RoaringBitmap::new();
  tiny_run.insert_range(0..100);
  assert!(tiny_run.serialized_size() <= 32);
  let tiny_raw = encode_shard(&tiny_run, u64::MAX)?;
  assert_eq!(tiny_raw[1], CODEC_ROARING);
  assert_eq!(decode_shard(&tiny_raw, MAX_16BIT_OFFSET)?, tiny_run);

  // Cardinality above MAX_EF_EVAL_CARD is clamped even when max_ef_card = u64::MAX.
  let mut over_eval_cap = RoaringBitmap::new();
  for i in 0..(MAX_EF_EVAL_CARD as u32 + 1) {
    over_eval_cap.insert(i * 100);
  }
  let over_eval_raw = encode_shard(&over_eval_cap, u64::MAX)?;
  assert_eq!(over_eval_raw[1], CODEC_ROARING);
  assert_eq!(decode_shard(&over_eval_raw, u64::MAX)?, over_eval_cap);

  // Above DEFAULT_MAX_EF_CARD (2049 sparse elements) selects RoaringBitmap.
  let mut above_cap = RoaringBitmap::new();
  for i in 0..2_049_u32 {
    above_cap.insert(i * 31);
  }
  let above_raw = encode_shard(&above_cap, DEFAULT_MAX_EF_CARD)?;
  assert_eq!(above_raw[1], CODEC_ROARING);
  assert_eq!(decode_shard(&above_raw, MAX_16BIT_OFFSET)?, above_cap);

  // At exact boundary max_ef_card = 2048 with wide spacing, Elias-Fano wins.
  let mut at_cap = RoaringBitmap::new();
  for i in 0..2_048_u32 {
    at_cap.insert(i * 31);
  }
  let at_raw = encode_shard(&at_cap, DEFAULT_MAX_EF_CARD)?;
  assert_eq!(at_raw[1], CODEC_ELIAS_FANO);
  assert_eq!(decode_shard(&at_raw, MAX_16BIT_OFFSET)?, at_cap);
  Ok(())
}

#[test]
fn intersect_shard_covers_seek_ratio_and_two_pointer_branches() -> Result<(), ShardErr> {
  // Build a sparse shard with 400 elements so len / SEEK_RATIO (8) = 50.
  let mut shard_bm = RoaringBitmap::new();
  for i in 0..400_u32 {
    shard_bm.insert(100 + i * 160);
  }
  let shard_raw = encode_shard(&shard_bm, DEFAULT_MAX_EF_CARD)?;
  assert_eq!(shard_raw[1], CODEC_ELIAS_FANO);

  // 1) count <= len / SEEK_RATIO (12 <= 50): select-index next_geq + advance_to path.
  let mut seek_cand = RoaringBitmap::new();
  seek_cand.insert(0);
  seek_cand.insert(100);
  seek_cand.insert(101);
  seek_cand.insert(100 + 7 * 160);
  seek_cand.insert(100 + 7 * 160 + 5);
  seek_cand.insert(100 + 200 * 160);
  seek_cand.insert(100 + 399 * 160);
  seek_cand.insert(65_530);
  let want_seek = &seek_cand & &shard_bm;
  intersect_shard(&mut seek_cand, &shard_raw, MAX_16BIT_OFFSET)?;
  assert_eq!(seek_cand, want_seek);

  // Exact SEEK_RATIO boundary: count == 50 == len / 8.
  let mut eq_boundary = RoaringBitmap::new();
  for i in 0..50_u32 {
    eq_boundary.insert(100 + i * 320);
  }
  let want_eq = &eq_boundary & &shard_bm;
  intersect_shard(&mut eq_boundary, &shard_raw, MAX_16BIT_OFFSET)?;
  assert_eq!(eq_boundary, want_eq);

  // 2) len / SEEK_RATIO < count <= len (51..=400): two-pointer linear merge path.
  let mut merge_cand = RoaringBitmap::new();
  for i in 0..51_u32 {
    merge_cand.insert(100 + i * 240);
  }
  let want_merge = &merge_cand & &shard_bm;
  intersect_shard(&mut merge_cand, &shard_raw, MAX_16BIT_OFFSET)?;
  assert_eq!(merge_cand, want_merge);

  // Exact equal cardinality: count == len (400 == 400).
  let mut same_card = RoaringBitmap::new();
  for i in 0..400_u32 {
    same_card.insert(100 + i * 160 + (i % 2));
  }
  let want_same = &same_card & &shard_bm;
  intersect_shard(&mut same_card, &shard_raw, MAX_16BIT_OFFSET)?;
  assert_eq!(same_card, want_same);

  // 3) count > len: iterates Elias-Fano and probes candidate bitmap.
  let mut large_cand = RoaringBitmap::new();
  large_cand.insert_range(0..10_000);
  let want_large = &large_cand & &shard_bm;
  intersect_shard(&mut large_cand, &shard_raw, MAX_16BIT_OFFSET)?;
  assert_eq!(large_cand, want_large);

  // 4) Empty candidate stays empty on valid shard.
  let mut empty_cand = RoaringBitmap::new();
  intersect_shard(&mut empty_cand, &shard_raw, MAX_16BIT_OFFSET)?;
  assert!(empty_cand.is_empty());

  // 5) Dense CODEC_ROARING intersection path.
  let mut dense_bm = RoaringBitmap::new();
  dense_bm.insert_range(500..4_500);
  let dense_raw = encode_shard(&dense_bm, DEFAULT_MAX_EF_CARD)?;
  assert_eq!(dense_raw[1], CODEC_ROARING);
  let mut dense_cand = RoaringBitmap::new();
  dense_cand.insert_range(0..1_000);
  let want_dense = &dense_cand & &dense_bm;
  intersect_shard(&mut dense_cand, &dense_raw, MAX_16BIT_OFFSET)?;
  assert_eq!(dense_cand, want_dense);
  Ok(())
}

#[test]
fn randomized_intersection_parity() -> Result<(), ShardErr> {
  let mut rng = Rng(0xA11D_B5EE_2026_1225);
  for case in 0..48 {
    let mut shard = RoaringBitmap::new();
    let shard_len = match case % 4 {
      0 => 1,
      1 => 1 + rng.next_range(64),
      2 => 65 + rng.next_range(1_900),
      _ => 2_100 + rng.next_range(1_000),
    };
    for _ in 0..shard_len {
      shard.insert(rng.next_range(MAX_16BIT_OFFSET + 1) as u32);
    }
    let raw = encode_shard(&shard, DEFAULT_MAX_EF_CARD)?;
    assert_eq!(decode_shard(&raw, MAX_16BIT_OFFSET)?, shard);

    for cand_mode in 0..4 {
      let mut cand = RoaringBitmap::new();
      let cand_len = match cand_mode {
        0 => 0,
        1 => 1 + rng.next_range(16),
        2 => 20 + rng.next_range(500),
        _ => 1_000 + rng.next_range(3_000),
      };
      for _ in 0..cand_len {
        cand.insert(rng.next_range(MAX_16BIT_OFFSET + 1) as u32);
      }
      let expected = &cand & &shard;
      intersect_shard(&mut cand, &raw, MAX_16BIT_OFFSET)?;
      assert_eq!(cand, expected);
    }
  }
  Ok(())
}

#[test]
fn corrupt_unsupported_duplicate_and_out_of_range_rejected() -> Result<(), Box<dyn Error>> {
  // Empty and 1-byte buffers.
  assert!(matches!(
    decode_shard(&[], MAX_16BIT_OFFSET),
    Err(ShardErr::Corrupt(_))
  ));
  assert!(matches!(
    decode_shard(&[SHARD_VERSION], MAX_16BIT_OFFSET),
    Err(ShardErr::Corrupt(_))
  ));

  // Unsupported version.
  let mut sample = RoaringBitmap::new();
  sample.insert(5);
  let valid_roaring = encode_shard(&sample, 0)?;
  let mut bad_ver = valid_roaring.clone();
  bad_ver[0] = SHARD_VERSION + 1;
  assert!(matches!(
    decode_shard(&bad_ver, MAX_16BIT_OFFSET),
    Err(ShardErr::Corrupt(_))
  ));

  // Unsupported codec tags (e.g. reserved TF=1, BLOCK_MAX=2, unknown=99).
  for tag in [1_u8, 2, 99] {
    let mut bad_codec = valid_roaring.clone();
    bad_codec[1] = tag;
    assert_eq!(
      decode_shard(&bad_codec, MAX_16BIT_OFFSET),
      Err(ShardErr::UnsupportedCodec(tag))
    );
    let mut cand = RoaringBitmap::new();
    assert_eq!(
      intersect_shard(&mut cand, &bad_codec, MAX_16BIT_OFFSET),
      Err(ShardErr::UnsupportedCodec(tag))
    );
  }

  // Trailing bytes on Roaring payload.
  let mut roaring_trailing = valid_roaring.clone();
  roaring_trailing.push(0xAA);
  assert!(matches!(
    decode_shard(&roaring_trailing, MAX_16BIT_OFFSET),
    Err(ShardErr::Corrupt(_))
  ));
  let mut empty_cand = RoaringBitmap::new();
  assert!(matches!(
    intersect_shard(&mut empty_cand, &roaring_trailing, MAX_16BIT_OFFSET),
    Err(ShardErr::Corrupt(_))
  ));

  // Trailing bytes and corrupt payload on Elias-Fano shard.
  let mut sparse = RoaringBitmap::new();
  for i in 0..100_u32 {
    sparse.insert(i * 400);
  }
  let valid_ef = encode_shard(&sparse, DEFAULT_MAX_EF_CARD)?;
  assert_eq!(valid_ef[1], CODEC_ELIAS_FANO);
  let mut ef_trailing = valid_ef.clone();
  ef_trailing.push(0);
  assert!(matches!(
    decode_shard(&ef_trailing, MAX_16BIT_OFFSET),
    Err(ShardErr::Corrupt(_))
  ));

  let bad_ef = [SHARD_VERSION, CODEC_ELIAS_FANO, b'E', b'L', b'F', b'N', 99];
  assert!(matches!(
    decode_shard(&bad_ef, MAX_16BIT_OFFSET),
    Err(ShardErr::Corrupt(_))
  ));

  // Forged CODEC_ELIAS_FANO with duplicate offsets must be rejected by both
  // decode_shard and intersect_shard across all candidate branches.
  let mut dup_seq = vec![5_u64, 5];
  for i in 1..200_u64 {
    dup_seq.push(i * 200);
  }
  let dup_ef = EliasFano::from_sorted(&dup_seq)?;
  let mut dup_raw = vec![SHARD_VERSION, CODEC_ELIAS_FANO];
  dup_ef.encode_to(&mut dup_raw);
  assert!(matches!(
    decode_shard(&dup_raw, MAX_16BIT_OFFSET),
    Err(ShardErr::Corrupt(_))
  ));
  let mut dup_empty_cand = RoaringBitmap::new();
  assert!(matches!(
    intersect_shard(&mut dup_empty_cand, &dup_raw, MAX_16BIT_OFFSET),
    Err(ShardErr::Corrupt(_))
  ));
  let mut dup_seek_cand = RoaringBitmap::new();
  dup_seek_cand.insert(30_000);
  assert!(matches!(
    intersect_shard(&mut dup_seek_cand, &dup_raw, MAX_16BIT_OFFSET),
    Err(ShardErr::Corrupt(_))
  ));

  // Out-of-range offsets for both Roaring and Elias-Fano shards.
  let mut oob_bm = RoaringBitmap::new();
  for i in 0..100_u32 {
    oob_bm.insert(i * 600);
  }
  oob_bm.insert(MAX_16BIT_OFFSET as u32 + 1);

  let oob_roaring = encode_shard(&oob_bm, 0)?;
  assert_eq!(
    decode_shard(&oob_roaring, MAX_16BIT_OFFSET),
    Err(ShardErr::OffsetOutOfRange {
      offset: MAX_16BIT_OFFSET + 1,
      max_offset: MAX_16BIT_OFFSET,
    })
  );

  let oob_ef = encode_shard(&oob_bm, DEFAULT_MAX_EF_CARD)?;
  assert_eq!(oob_ef[1], CODEC_ELIAS_FANO);
  assert_eq!(
    decode_shard(&oob_ef, MAX_16BIT_OFFSET),
    Err(ShardErr::OffsetOutOfRange {
      offset: MAX_16BIT_OFFSET + 1,
      max_offset: MAX_16BIT_OFFSET,
    })
  );
  let mut cand = RoaringBitmap::new();
  assert_eq!(
    intersect_shard(&mut cand, &oob_ef, MAX_16BIT_OFFSET),
    Err(ShardErr::OffsetOutOfRange {
      offset: MAX_16BIT_OFFSET + 1,
      max_offset: MAX_16BIT_OFFSET,
    })
  );

  // An Elias-Fano value above u32::MAX must never silently truncate to u32.
  let ef_over_u32 = EliasFano::from_sorted(&[1, 1_u64 << 32])?;
  let mut raw_over_u32 = vec![SHARD_VERSION, CODEC_ELIAS_FANO];
  ef_over_u32.encode_to(&mut raw_over_u32);
  assert_eq!(
    decode_shard(&raw_over_u32, u64::MAX),
    Err(ShardErr::OffsetOutOfRange {
      offset: 1_u64 << 32,
      max_offset: u64::MAX,
    })
  );
  Ok(())
}

#[test]
fn sharded_doc_set_operations_invariants_and_universe_budget() -> Result<(), ShardErr> {
  let mut a = ShardedDocSet::<16>::default();
  assert!(a.is_empty());
  assert_eq!(a.len(), 0);
  assert_eq!(a.chunk_cnt(), 0);

  a.insert(0);
  a.insert(65_535);
  a.insert(65_536);
  a.insert(u64::MAX);
  assert!(!a.is_empty());
  assert_eq!(a.len(), 4);
  assert_eq!(a.chunk_cnt(), 3);
  assert!(a.contains(0));
  assert!(a.contains(65_535));
  assert!(a.contains(65_536));
  assert!(a.contains(u64::MAX));
  assert!(!a.contains(1));
  assert_eq!(
    a.iter().collect::<Vec<_>>(),
    vec![0, 65_535, 65_536, u64::MAX]
  );

  assert!(!a.remove(123));
  assert!(a.remove(65_536));
  assert_eq!(a.chunk_cnt(), 2);
  assert!(!a.contains_chunk(1));

  let mut b = ShardedDocSet::<16>::new();
  b.insert(65_535);
  b.insert(131_072);

  let mut union = a.clone();
  union.or_assign(&b);
  assert_eq!(
    union.iter().collect::<Vec<_>>(),
    vec![0, 65_535, 131_072, u64::MAX]
  );

  let mut inter = a.clone();
  inter.and_assign(&b);
  assert_eq!(inter.iter().collect::<Vec<_>>(), vec![65_535]);
  assert_eq!(inter.chunk_cnt(), 1);

  let mut diff = a.clone();
  diff.difference_assign(&b);
  assert_eq!(diff.iter().collect::<Vec<_>>(), vec![0, u64::MAX]);
  assert_eq!(diff.chunk_cnt(), 2);

  // Universe boundaries and immediate O(1) rejection of unbounded max_doc_id.
  let u0 = ShardedDocSet::<16>::universe(0)?;
  assert_eq!(u0.iter().collect::<Vec<_>>(), vec![0]);

  let u_edge = ShardedDocSet::<16>::universe(65_536)?;
  assert_eq!(u_edge.len(), 65_537);
  assert_eq!(u_edge.chunk_cnt(), 2);
  assert!(u_edge.contains(0));
  assert!(u_edge.contains(65_535));
  assert!(u_edge.contains(65_536));
  assert!(!u_edge.contains(65_537));

  assert_eq!(
    ShardedDocSet::<16>::universe(u64::MAX),
    Err(ShardErr::ShardLimitExceeded {
      chunk_cnt: 1_u64 << 48,
      max_chunks: DEFAULT_MAX_UNIVERSE_CHUNKS,
    })
  );
  assert_eq!(
    ShardedDocSet::<32>::universe(u64::MAX),
    Err(ShardErr::ShardLimitExceeded {
      chunk_cnt: 1_u64 << 32,
      max_chunks: DEFAULT_MAX_UNIVERSE_CHUNKS,
    })
  );
  assert_eq!(
    ShardedDocSet::<16>::universe_with_limit(65_536, 1),
    Err(ShardErr::ShardLimitExceeded {
      chunk_cnt: 2,
      max_chunks: 1,
    })
  );
  assert_eq!(
    ShardedDocSet::<16>::universe_with_limit(65_535, 1)?.len(),
    65_536
  );

  // Controlled chunk mutations enforce MAX_OFFSET and auto-prune empty shards.
  let mut chunk_bm = RoaringBitmap::new();
  chunk_bm.insert(10);
  union.union_chunk(2, chunk_bm)?;
  assert_eq!(union.chunk(2).map(RoaringBitmap::len), Some(2));
  assert_eq!(union.chunks().len(), union.chunk_cnt());

  let mut bad_chunk = RoaringBitmap::new();
  bad_chunk.insert(65_536);
  assert_eq!(
    union.union_chunk(3, bad_chunk),
    Err(ShardErr::OffsetOutOfRange {
      offset: 65_536,
      max_offset: MAX_16BIT_OFFSET,
    })
  );

  let oob_res = union.update_chunks(|chunk, bm| {
    if chunk == 2 {
      bm.insert(65_536);
    }
  });
  assert_eq!(
    oob_res,
    Err(ShardErr::OffsetOutOfRange {
      offset: 65_536,
      max_offset: MAX_16BIT_OFFSET,
    })
  );
  assert!(!union.contains(131_072 + 65_536));
  assert!(!union.contains(196_608));

  let mut clone_clear = union.clone();
  union.update_chunks(|_, bm| bm.clear())?;
  assert!(union.is_empty());
  assert_eq!(union.chunk_cnt(), 0);

  let existing_chunks: Vec<u64> = clone_clear.chunks().map(|(&c, _)| c).collect();
  for chunk in existing_chunks {
    clone_clear.update_chunk(chunk, |bm| bm.clear())?;
  }
  assert!(clone_clear.is_empty());
  assert_eq!(clone_clear.chunk_cnt(), 0);
  assert_eq!(union, clone_clear);

  // Small-set-driven and empty-set shortcuts for and_assign & difference_assign.
  let mut big = ShardedDocSet::<16>::new();
  for c in 0..4_096_u64 {
    big.insert((c << 16) | 7);
    big.insert((c << 16) | 9);
  }
  let mut small = ShardedDocSet::<16>::new();
  small.insert((500 << 16) | 7);
  small.insert((9_999 << 16) | 7);

  let mut big_diff = big.clone();
  big_diff.difference_assign(&ShardedDocSet::new());
  assert_eq!(big_diff.len(), big.len());
  big_diff.difference_assign(&small);
  assert_eq!(big_diff.len(), big.len() - 1);
  assert!(!big_diff.contains((500 << 16) | 7));
  assert!(big_diff.contains((500 << 16) | 9));

  let mut big_inter = big.clone();
  big_inter.and_assign(&small);
  assert_eq!(big_inter.iter().collect::<Vec<_>>(), vec![(500 << 16) | 7]);
  assert_eq!(big_inter.chunk_cnt(), 1);

  big.and_assign(&ShardedDocSet::new());
  assert!(big.is_empty());
  assert_eq!(big.chunk_cnt(), 0);

  // Custom CHUNK_BITS = 32 works without shift overflow.
  let mut wide = ShardedDocSet::<32>::new();
  let high_id = (1_u64 << 32) | u64::from(u32::MAX);
  wide.insert(0);
  wide.insert(high_id);
  assert_eq!(wide.iter().collect::<Vec<_>>(), vec![0, high_id]);
  Ok(())
}

#[test]
fn shard_ids_fit_the_document_width() -> Result<(), ShardErr> {
  fn check<const BITS: u32>() -> Result<(), ShardErr> {
    let mut set = ShardedDocSet::<BITS>::new();
    let last = u64::MAX >> BITS;
    let offset = ShardedDocSet::<BITS>::MAX_OFFSET as u32;
    set.insert(0);
    set.union_chunk(last, RoaringBitmap::from_iter([offset]))?;
    assert!(set.contains(u64::MAX));
    assert!(set.remove(u64::MAX));
    set.update_chunk(last, |bm| {
      bm.insert(offset);
    })?;
    let before = set.clone();
    for invalid in [last + 1, u64::MAX] {
      assert!(matches!(
        set.union_chunk(invalid, RoaringBitmap::from_iter([0])),
        Err(ShardErr::Corrupt(_))
      ));
      let mut called = false;
      assert!(matches!(
        set.update_chunk(invalid, |_| called = true),
        Err(ShardErr::Corrupt(_))
      ));
      assert!(!called);
      assert_eq!(set, before);
    }
    assert_eq!(set.iter().collect::<Vec<_>>(), [0, u64::MAX]);
    assert!(set.iter().all(|doc| set.contains(doc)));
    assert_eq!(set.len(), 2);
    assert_eq!(set.chunk_cnt(), 2);
    Ok(())
  }
  check::<1>()?;
  check::<16>()?;
  check::<32>()
}

#[test]
fn unwinding_chunk_callbacks_preserve_valid_offsets_and_prune_empty_shards() {
  for all in [false, true] {
    for clear in [false, true] {
      let mut set = ShardedDocSet::<16>::new();
      let mid = 1 << 16;
      let tail = 2 << 16;
      set.insert(0);
      set.insert(mid + 7);
      set.insert(tail);
      let mutate = |bm: &mut RoaringBitmap| {
        if clear {
          bm.clear();
        } else {
          bm.insert(1 << 16);
        }
        panic!("injected shard update failure");
      };
      let result = catch_unwind(AssertUnwindSafe(|| {
        if all {
          set.update_chunks(|chunk, bm| {
            if chunk == 1 {
              mutate(bm);
            }
          })
        } else {
          set.update_chunk(1, mutate)
        }
      }));
      assert!(result.is_err());
      let expected = if clear {
        vec![0, tail]
      } else {
        vec![0, mid + 7, tail]
      };
      assert_eq!(set.iter().collect::<Vec<_>>(), expected);
      assert_eq!(set.chunk_cnt(), expected.len());
      assert_eq!(set.len() as usize, expected.len());
      assert_eq!(set.contains_chunk(1), !clear);
      assert!(set.remove(tail));
      assert!(!set.contains(tail));
    }
  }
}

#[test]
fn elias_fano_payload_uses_shared_size_estimate() -> Result<(), Box<dyn Error>> {
  let mut sparse = RoaringBitmap::new();
  for i in 0..512_u32 {
    sparse.insert(i * 300 + 7);
  }
  let raw = encode_shard(&sparse, DEFAULT_MAX_EF_CARD)?;
  assert_eq!(raw[1], CODEC_ELIAS_FANO);
  let payload_len = raw.len() - 2;
  let max_val = sparse.iter().next_back().ok_or("sparse bitmap non-empty")? as u64;
  assert_eq!(
    payload_len,
    eliasfano::estimate_bytes(sparse.len() as usize, max_val)
  );
  assert!(eliasfano::estimate_bytes(sparse.len() as usize, 0) <= payload_len);
  Ok(())
}
