use core::fmt::Debug;
use std::collections::{BTreeMap, BTreeSet};

use icode::{
  Buffer, DEFAULT_LIMIT, Decode, Encode, Error, Result, decode, decode_with_budget, encode,
};

#[test]
fn reject_13_byte_nested_option_array_oom_frame() {
  // Outer len = 1 (1B) | Inner len = 1<<24 (0xFF + 8B u64 LE) | Option tag CONST 0 (2B) | meta = 0 (1B)
  let mut frame = Vec::with_capacity(13);
  frame.push(1);
  frame.push(u8::MAX);
  frame.extend_from_slice(&(1u64 << 24).to_le_bytes());
  frame.extend_from_slice(&[1, 0, 0]);
  assert_eq!(frame.len(), 13);

  assert_eq!(
    decode::<Vec<Vec<Option<[u128; 16]>>>>(&frame),
    Err(Error::Len)
  );
  let mut buf = Buffer::new();
  assert_eq!(
    buf.decode::<Vec<Vec<Option<[u128; 16]>>>>(&frame),
    Err(Error::Len)
  );
}

#[test]
fn reject_12_byte_empty_inner_vec_oom_frame() {
  // Outer len = 1<<24 (0xFF + 8B u64 LE) | Inner len CONST 0 (2B) | meta = 0 (1B)
  let mut frame = Vec::with_capacity(12);
  frame.push(u8::MAX);
  frame.extend_from_slice(&(1u64 << 24).to_le_bytes());
  frame.extend_from_slice(&[1, 0, 0]);
  assert_eq!(frame.len(), 12);

  assert_eq!(decode::<Vec<Vec<u8>>>(&frame), Err(Error::Len));
  let mut buf = Buffer::new();
  assert_eq!(buf.decode::<Vec<Vec<u8>>>(&frame), Err(Error::Len));
}

#[test]
fn short_prim_vec_no_16x_allocation_amplification() -> Result<()> {
  let data: Vec<Vec<u8>> = (0..100_000u32).map(|i| vec![(i & 0xff) as u8]).collect();
  let raw = encode(&data);
  let decoded: Vec<Vec<u8>> = decode(&raw)?;
  assert_eq!(decoded, data);

  let total_cap: usize = decoded.iter().map(Vec::capacity).sum();
  assert!(
    total_cap <= 125_000,
    "expected total Vec<u8> capacity <= 125_000 (1.25x), got {total_cap}"
  );
  Ok(())
}

#[test]
fn decode_budget_bounds_option_vec_string_and_array() -> Result<()> {
  // 1. Vec<Option<[u128; 2]>>
  let opt_data: Vec<Option<[u128; 2]>> = (0..512)
    .map(|i| {
      if i % 4 == 0 {
        Some([i as u128, 1])
      } else {
        None
      }
    })
    .collect();
  let opt_raw = encode(&opt_data);
  let opt_min_bytes =
    size_of::<Vec<Option<[u128; 2]>>>() + opt_data.len() * size_of::<Option<[u128; 2]>>();
  assert_eq!(
    decode_with_budget::<Vec<Option<[u128; 2]>>>(&opt_raw, DEFAULT_LIMIT, opt_min_bytes - 1),
    Err(Error::Len)
  );
  // Include ~5.1 KiB for BoolDec bit unpacking + IntDec<u128> planar scratch buffers.
  let decoded_opt: Vec<Option<[u128; 2]>> =
    decode_with_budget(&opt_raw, DEFAULT_LIMIT, opt_min_bytes + 8192)?;
  assert_eq!(decoded_opt, opt_data);

  // 2. Vec<Vec<u8>>
  let vec_data: Vec<Vec<u8>> = (0..256).map(|i| vec![(i & 0xff) as u8; 64]).collect();
  let vec_raw = encode(&vec_data);
  assert_eq!(
    decode_with_budget::<Vec<Vec<u8>>>(&vec_raw, DEFAULT_LIMIT, 1024),
    Err(Error::Len)
  );
  let decoded_vec: Vec<Vec<u8>> = decode_with_budget(&vec_raw, DEFAULT_LIMIT, 64 * 1024)?;
  assert_eq!(decoded_vec, vec_data);

  // 3. Vec<String> dictionary expansion (Single & Dict modes) vs borrowed Vec<&str>
  let single_str_data = vec!["x".repeat(256); 256];
  let single_str_raw = encode(&single_str_data);
  // Expanded String bytes alone are 256 * 256 = 65_536 bytes.
  assert_eq!(
    decode_with_budget::<Vec<String>>(&single_str_raw, DEFAULT_LIMIT, 64 * 1024),
    Err(Error::Len)
  );
  let mut buf = Buffer::new();
  let decoded_str: Vec<String> =
    buf.decode_with_budget(&single_str_raw, DEFAULT_LIMIT, 128 * 1024)?;
  assert_eq!(decoded_str, single_str_data);
  // Borrowed &str does not allocate heap bodies for the repeated string.
  let borrowed: Vec<&str> = decode_with_budget(&single_str_raw, DEFAULT_LIMIT, 16 * 1024)?;
  assert_eq!(borrowed.len(), 256);

  let dict_str_data: Vec<String> = (0..400)
    .map(|i| format!("dict-entry-{:02}-{}", i % 8, "z".repeat(120)))
    .collect();
  let dict_str_raw = encode(&dict_str_data);
  assert_eq!(
    decode_with_budget::<Vec<String>>(&dict_str_raw, DEFAULT_LIMIT, 32 * 1024),
    Err(Error::Len)
  );
  let decoded_dict: Vec<String> = decode_with_budget(&dict_str_raw, DEFAULT_LIMIT, 128 * 1024)?;
  assert_eq!(decoded_dict, dict_str_data);

  // 4. Large fixed-size array [T; N] (root and Vec<[T; N]>)
  let arr_data = vec![[7u128; 16]; 128];
  let arr_raw = encode(&arr_data);
  assert_eq!(
    decode_with_budget::<Vec<[u128; 16]>>(&arr_raw, DEFAULT_LIMIT, 16 * 1024),
    Err(Error::Len)
  );
  let decoded_arr: Vec<[u128; 16]> = decode_with_budget(&arr_raw, DEFAULT_LIMIT, 128 * 1024)?;
  assert_eq!(decoded_arr, arr_data);

  let root_arr = [9u128; 1024];
  let root_arr_raw = encode(&root_arr);
  assert_eq!(
    decode_with_budget::<[u128; 1024]>(&root_arr_raw, DEFAULT_LIMIT, size_of::<[u128; 1024]>() - 1),
    Err(Error::Len)
  );
  let decoded_root_arr: [u128; 1024] = decode_with_budget(
    &root_arr_raw,
    DEFAULT_LIMIT,
    size_of::<[u128; 1024]>() + 64 * 1024,
  )?;
  assert_eq!(decoded_root_arr, root_arr);

  // 5. Shared budget across sibling struct fields
  #[derive(Encode, Decode, Debug, PartialEq)]
  struct TwoVecs {
    a: Vec<u64>,
    b: Vec<u64>,
  }
  let pair = TwoVecs {
    a: vec![1; 500],
    b: vec![2; 500],
  };
  let pair_raw = encode(&pair);
  // Each field is 4000B, combined is > 8000B.
  assert_eq!(
    decode_with_budget::<TwoVecs>(&pair_raw, DEFAULT_LIMIT, 6000),
    Err(Error::Len)
  );
  assert_eq!(
    decode_with_budget::<TwoVecs>(&pair_raw, DEFAULT_LIMIT, 32 * 1024)?,
    pair
  );
  Ok(())
}

fn find_min_budget<T: for<'a> Decode<'a>>(raw: &[u8], upper: usize) -> usize {
  let mut lo = 0usize;
  let mut hi = upper;
  while lo < hi {
    let mid = lo + (hi - lo) / 2;
    if decode_with_budget::<T>(raw, DEFAULT_LIMIT, mid).is_ok() {
      hi = mid;
    } else {
      lo = mid + 1;
    }
  }
  lo
}

#[test]
fn tree_budget_accounts_for_btree_node_overhead() -> Result<()> {
  let set: BTreeSet<u32> = (0..50_000u32)
    .map(|i| i.wrapping_mul(80_000) ^ (i & 0xff))
    .collect();
  let set_raw = encode(&set);
  // Raw elements alone (4 B/key = 200 KiB) or 2x (400 KiB) would underestimate BTree leaves by > 2.5x.
  assert_eq!(
    decode_with_budget::<BTreeSet<u32>>(&set_raw, DEFAULT_LIMIT, set.len() * size_of::<u32>()),
    Err(Error::Len)
  );
  assert_eq!(
    decode_with_budget::<BTreeSet<u32>>(&set_raw, DEFAULT_LIMIT, set.len() * size_of::<u32>() * 2),
    Err(Error::Len)
  );
  let set_min = find_min_budget::<BTreeSet<u32>>(&set_raw, 2_000_000);
  let set_ratio = set_min as f64 / (set.len() as f64 * 10.7);
  assert!(
    (0.85..=1.5).contains(&set_ratio),
    "BTreeSet<u32> budget {set_min} ratio {set_ratio:.3} out of [0.85, 1.5]"
  );
  assert_eq!(
    decode_with_budget::<BTreeSet<u32>>(&set_raw, DEFAULT_LIMIT, set_min)?,
    set
  );

  let map: BTreeMap<u64, u64> = (0..20_000u64)
    .map(|i| {
      (
        i * 800_000_000_000_000 + (i & 0xff),
        i.wrapping_mul(0x9E37_79B9_7F4A_7C15),
      )
    })
    .collect();
  let map_raw = encode(&map);
  assert_eq!(
    decode_with_budget::<BTreeMap<u64, u64>>(
      &map_raw,
      DEFAULT_LIMIT,
      map.len() * size_of::<(u64, u64)>()
    ),
    Err(Error::Len)
  );
  assert_eq!(
    decode_with_budget::<BTreeMap<u64, u64>>(&map_raw, DEFAULT_LIMIT, map.len() * 24),
    Err(Error::Len)
  );
  let map_min = find_min_budget::<BTreeMap<u64, u64>>(&map_raw, 2_000_000);
  let map_ratio = map_min as f64 / (map.len() as f64 * 33.0);
  assert!(
    (0.85..=1.5).contains(&map_ratio),
    "BTreeMap<u64, u64> budget {map_min} ratio {map_ratio:.3} out of [0.85, 1.5]"
  );
  assert_eq!(
    decode_with_budget::<BTreeMap<u64, u64>>(&map_raw, DEFAULT_LIMIT, map_min)?,
    map
  );
  Ok(())
}

#[test]
fn million_one_byte_vec_and_string_respect_default_budget() -> Result<()> {
  let vec_raw = {
    let data = vec![vec![1u8]; 1_500_000];
    encode(&data)
  };
  assert_eq!(decode::<Vec<Vec<u8>>>(&vec_raw), Err(Error::Len));
  drop(vec_raw);

  // Single-entry DICT strings.
  let single_raw = {
    let data = vec!["a".to_owned(); 1_500_000];
    encode(&data)
  };
  assert_eq!(decode::<Vec<String>>(&single_raw), Err(Error::Len));
  assert_eq!(decode::<Vec<Box<str>>>(&single_raw), Err(Error::Len));
  // Borrowed `&str` only allocates outer pointer slices, well below 64 MiB.
  assert_eq!(decode::<Vec<&str>>(&single_raw)?.len(), 1_500_000);
  drop(single_raw);

  // Multi-entry DICT strings.
  let dict_raw = {
    let dict = ["a", "b", "c", "d"];
    let data: Vec<&str> = (0..1_500_000).map(|i| dict[i & 3]).collect();
    encode(&data)
  };
  assert_eq!(decode::<Vec<String>>(&dict_raw), Err(Error::Len));
  drop(dict_raw);

  // RAW mode (> 256 distinct short strings).
  let distinct: Vec<String> = (0..300u32)
    .filter_map(|i| char::from_u32(0x0100 + i).map(|c| c.to_string()))
    .collect();
  let raw_str_payload = {
    let data: Vec<&str> = (0..1_500_000)
      .map(|i| distinct[i % distinct.len()].as_str())
      .collect();
    encode(&data)
  };
  assert_eq!(decode::<Vec<String>>(&raw_str_payload), Err(Error::Len));
  drop(raw_str_payload);

  // Empty inner buffers perform zero heap allocation and remain below 64 MiB.
  let empty_vec_raw = {
    let data = vec![Vec::<u8>::new(); 1_500_000];
    encode(&data)
  };
  assert_eq!(decode::<Vec<Vec<u8>>>(&empty_vec_raw)?.len(), 1_500_000);
  drop(empty_vec_raw);

  let empty_str_raw = {
    let data = vec![String::new(); 1_500_000];
    encode(&data)
  };
  assert_eq!(decode::<Vec<String>>(&empty_str_raw)?.len(), 1_500_000);
  drop(empty_str_raw);

  // 1_000_000 1-byte items (~57 MiB with minimum heap block bounds) still fit in 64 MiB.
  let ok_vec_raw = {
    let data = vec![vec![7u8]; 1_000_000];
    encode(&data)
  };
  assert_eq!(decode::<Vec<Vec<u8>>>(&ok_vec_raw)?.len(), 1_000_000);
  Ok(())
}

#[test]
fn singleton_sets_cannot_share_leaf_budget() -> Result<()> {
  type Batch = Vec<BTreeSet<[u64; 8]>>;
  let batch = vec![BTreeSet::from([[0u64; 8]]); 6000];
  let raw = encode(&batch);
  let mut buf = Buffer::new();
  const LOW: usize = 2 * 1024 * 1024;
  const HIGH: usize = 8 * 1024 * 1024;
  assert_eq!(
    decode_with_budget::<Batch>(&raw, DEFAULT_LIMIT, LOW),
    Err(Error::Len)
  );
  assert_eq!(
    buf.decode_with_budget::<Batch>(&raw, DEFAULT_LIMIT, LOW),
    Err(Error::Len)
  );
  assert_eq!(
    decode_with_budget::<Batch>(&raw, DEFAULT_LIMIT, HIGH)?,
    batch
  );
  assert_eq!(
    buf.decode_with_budget::<Batch>(&raw, DEFAULT_LIMIT, HIGH)?,
    batch
  );
  assert_eq!(
    buf.decode_with_budget::<Batch>(&raw, DEFAULT_LIMIT, LOW),
    Err(Error::Len)
  );
  Ok(())
}

#[test]
fn map_budget_tracks_nonempty_roots_with_the_same_flattened_keys() -> Result<()> {
  type Batch = Vec<BTreeMap<u64, u64>>;
  // Equal row and key counts. The first batch has one escaped length and 299 empty maps.
  let mut dense: Batch = vec![BTreeMap::new(); 300];
  dense[0].extend((0..300).map(|k| (k, k)));
  let sparse: Batch = (0..300).map(|k| BTreeMap::from([(k, k)])).collect();
  let dense_raw = encode(&dense);
  let sparse_raw = encode(&sparse);
  let budget = find_min_budget::<Batch>(&dense_raw, 256 * 1024);
  assert_eq!(
    decode_with_budget::<Batch>(&dense_raw, DEFAULT_LIMIT, budget)?,
    dense
  );
  assert_eq!(
    decode_with_budget::<Batch>(&sparse_raw, DEFAULT_LIMIT, budget + 16 * 1024),
    Err(Error::Len)
  );
  assert_eq!(
    decode_with_budget::<Batch>(&sparse_raw, DEFAULT_LIMIT, 256 * 1024)?,
    sparse
  );
  Ok(())
}

#[test]
fn first_tree_split_charges_internal_root_for_every_map_and_set() -> Result<()> {
  const LOW: usize = 1024 * 1024;
  const HIGH: usize = 4 * LOW;
  fn check<T>(batch: &T, split: bool) -> Result<()>
  where
    T: Encode + for<'a> Decode<'a> + Eq + Debug,
  {
    let raw = encode(batch);
    let mut buf = Buffer::new();
    if split {
      assert_eq!(
        decode_with_budget::<T>(&raw, DEFAULT_LIMIT, LOW),
        Err(Error::Len)
      );
      assert_eq!(
        buf.decode_with_budget::<T>(&raw, DEFAULT_LIMIT, LOW),
        Err(Error::Len)
      );
    } else {
      assert_eq!(&decode_with_budget::<T>(&raw, DEFAULT_LIMIT, LOW)?, batch);
      assert_eq!(
        &buf.decode_with_budget::<T>(&raw, DEFAULT_LIMIT, LOW)?,
        batch
      );
    }
    assert_eq!(
      &buf.decode_with_budget::<T>(&raw, DEFAULT_LIMIT, HIGH)?,
      batch
    );
    assert_eq!(&decode_with_budget::<T>(&raw, DEFAULT_LIMIT, HIGH)?, batch);
    if split {
      assert_eq!(
        buf.decode_with_budget::<T>(&raw, DEFAULT_LIMIT, LOW),
        Err(Error::Len)
      );
    }
    Ok(())
  }
  for len in [11u8, 12] {
    let keys = (0..len).collect::<BTreeSet<_>>();
    let pairs = (0..len).map(|k| (k, k)).collect::<BTreeMap<_, _>>();
    check(&vec![keys; 6000], len == 12)?;
    check(&vec![pairs; 6000], len == 12)?;
  }
  Ok(())
}
