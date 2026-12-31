//! r8p2: ordinary vector indexes encode comparable keys in SQL order, share
//! one key for numerically equal values, and keep raw INCLUDE payloads.

use core::{cmp::Ordering, slice};
use std::error;

use anydb_base::{ColId, Datum, HandleKind, IndexId, KeyBound, OrgId, OwnedDatum, TimeoutBudget};
use anydb_index::{
  Error, Handle, IndexEntry, IndexSpec, Maintainer, Row, ScalarValue, key_datum, write_reorg_batch,
};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_spi_kv::{KeyRange, KvErr, KvStore, KvTxn};
use anydb_spi_rel::IndexState;
use anydb_tuple::{KeyDatum, VectorFloat32Ref, encode_key};
use hio::MockRuntime;
use ordkey::{encode_bytes, encode_f32_arr};

type TestResult = Result<(), Box<dyn error::Error>>;
type BoxResult<T> = Result<T, Box<dyn error::Error>>;

fn sql_cmp(left: &[f32], right: &[f32]) -> Ordering {
  for (a, b) in left.iter().zip(right) {
    let order = a.partial_cmp(b).unwrap_or(Ordering::Equal);
    if order != Ordering::Equal {
      return order;
    }
  }
  left.len().cmp(&right.len())
}

fn vector_row(value: Vec<f32>) -> Row {
  Row::new().with_field(ColId::new(1), OwnedDatum::Vector(value))
}

fn encode_datum(value: &[f32]) -> BoxResult<Vec<u8>> {
  let mut out = Vec::new();
  encode_key(
    &KeyDatum::Vector(VectorFloat32Ref::from_f32(value)?.into()),
    &mut out,
  )?;
  Ok(out)
}

#[test]
fn r8p2_index_vector_key_order_matches_sql_comparator() -> TestResult {
  let spec =
    IndexSpec::new(OrgId::new(1), 4096, IndexId::new(31), vec![ColId::new(1)]).with_unique(true);
  let handle = Handle::Int(1);
  let sample_li = vec![
    Vec::new(),
    vec![-1.0],
    vec![-0.0],
    vec![0.0],
    vec![1.0],
    vec![1.0, -0.0],
    vec![1.0, 0.0],
    vec![1.0, 2.0],
    vec![1.0, 2.0, 0.0],
    vec![2.0],
    vec![f32::MAX],
    vec![f32::MIN],
  ];
  let mut key_li = Vec::with_capacity(sample_li.len());
  for value in &sample_li {
    let entry = spec
      .entry(&vector_row(value.clone()), &handle)?
      .ok_or(Error::CorruptEntry("missing vector entry"))?;
    let decoded = spec.decode(&entry)?;
    let ScalarValue::Vector(decoded_value) = decoded
      .key_li
      .first()
      .ok_or(Error::CorruptEntry("missing vector key column"))?
    else {
      return Err(Error::CorruptEntry("vector key decoded as another type").into());
    };
    assert_eq!(
      decoded_value,
      &value
        .iter()
        .map(|element| if *element == 0.0 { 0.0 } else { *element })
        .collect::<Vec<_>>(),
      "decoded vector mismatch for {value:?}"
    );
    key_li.push(entry.key);
  }
  for (left_index, left) in sample_li.iter().enumerate() {
    for (right_index, right) in sample_li.iter().enumerate() {
      let expected = sql_cmp(left, right);
      assert_eq!(
        key_li[left_index].cmp(&key_li[right_index]),
        expected,
        "index key order mismatch for {left:?} vs {right:?}"
      );
      assert_eq!(
        key_li[left_index] == key_li[right_index],
        expected == Ordering::Equal,
        "index key equality mismatch for {left:?} vs {right:?}"
      );
    }
  }
  Ok(())
}

#[test]
fn r8p2_index_vector_key_zero_equality_and_unique_probe() -> TestResult {
  let spec =
    IndexSpec::new(OrgId::new(1), 4096, IndexId::new(32), vec![ColId::new(1)]).with_unique(true);
  let handle = Handle::Int(1);
  let positive = spec
    .entry(&vector_row(vec![0.0]), &handle)?
    .ok_or(Error::CorruptEntry("missing positive zero entry"))?;
  let negative = spec
    .entry(&vector_row(vec![-0.0]), &handle)?
    .ok_or(Error::CorruptEntry("missing negative zero entry"))?;
  assert_eq!(
    positive.key, negative.key,
    "zeros must share one unique key"
  );

  let probe_pos = spec
    .equality_prefix(&[Datum::Vector(&[0.0])])?
    .ok_or(Error::CorruptEntry("missing equality prefix"))?;
  let probe_neg = spec
    .equality_prefix(&[Datum::Vector(&[-0.0])])?
    .ok_or(Error::CorruptEntry("missing equality prefix"))?;
  assert_eq!(probe_pos, probe_neg);
  assert_eq!(probe_pos, positive.key);

  let raw_pos = encode_datum(&[0.0])?;
  let raw_neg = encode_datum(&[-0.0])?;
  assert_eq!(raw_pos, raw_neg);
  let mut datum_pos = Vec::new();
  encode_key(&key_datum(Datum::Vector(&[0.0]))?, &mut datum_pos)?;
  let mut datum_neg = Vec::new();
  encode_key(&key_datum(Datum::Vector(&[-0.0]))?, &mut datum_neg)?;
  assert_eq!(datum_pos, datum_neg);
  Ok(())
}

#[test]
fn r8p2_index_vector_composite_following_columns() -> TestResult {
  let spec = IndexSpec::new(
    OrgId::new(1),
    4096,
    IndexId::new(33),
    vec![ColId::new(1), ColId::new(2)],
  )
  .with_unique(true);
  let handle = Handle::Int(1);
  let row = |vector: Vec<f32>, tail: i64| {
    vector_row(vector).with_field(ColId::new(2), OwnedDatum::Int8(tail))
  };
  let entry = |vector: Vec<f32>, tail: i64| -> BoxResult<Vec<u8>> {
    Ok(
      spec
        .entry(&row(vector, tail), &handle)?
        .ok_or(Error::CorruptEntry("missing composite entry"))?
        .key,
    )
  };
  let first = entry(vec![1.0, -0.0], 10)?;
  let second = entry(vec![1.0, 0.0], 11)?;
  assert!(first < second, "trailing int column must break ties");

  let shorter_max = entry(vec![1.0], i64::MAX)?;
  let longer_min = entry(vec![1.0, 0.0], i64::MIN)?;
  assert!(
    shorter_max < longer_min,
    "vector prefix order must precede the following column"
  );
  Ok(())
}

#[test]
fn r8p2_index_vector_include_keeps_raw_sign_bits() -> TestResult {
  let spec = IndexSpec::new(OrgId::new(1), 4096, IndexId::new(34), vec![ColId::new(1)])
    .with_unique(false)
    .with_include(vec![ColId::new(2)])
    .with_handle_kind(HandleKind::CommonHandle);
  let base_row = Row::new()
    .with_field(ColId::new(1), OwnedDatum::Int8(7))
    .with_field(ColId::new(2), OwnedDatum::Vector(vec![-0.0, 1.0]));
  let handle = Handle::Common(vec![1, 2, 3, 4]);
  let entry = spec
    .entry(&base_row, &handle)?
    .ok_or(Error::CorruptEntry("missing include entry"))?;
  let decoded = spec.decode(&entry)?;
  let ScalarValue::Vector(raw) = decoded
    .include_li
    .first()
    .ok_or(Error::CorruptEntry("missing vector include"))?
  else {
    return Err(Error::CorruptEntry("vector include decoded as another type").into());
  };
  assert!(raw.len() == 2);
  assert!(raw[0] == 0.0 && raw[0].is_sign_negative(), "raw sign lost");
  assert_eq!(raw[1], 1.0);
  Ok(())
}

fn canonical_bits(value: &[f32]) -> Vec<u32> {
  value
    .iter()
    .map(|element| (if *element == 0.0 { 0.0 } else { *element }).to_bits())
    .collect()
}

fn decode_entry_vector(spec: &IndexSpec, entry: &IndexEntry) -> BoxResult<Vec<f32>> {
  let decoded = spec.decode(entry)?;
  let ScalarValue::Vector(vec) = decoded
    .key_li
    .into_iter()
    .next()
    .ok_or(Error::CorruptEntry("missing vector key column"))?
  else {
    return Err(Error::CorruptEntry("vector key decoded as another type").into());
  };
  Ok(vec)
}

#[test]
fn r8p2_index_vector_dims_1_128_1536_same_prefix_order_and_bits() -> TestResult {
  let tail_values = [
    -f32::MAX,
    -1.0,
    -f32::from_bits(1),
    -0.0,
    0.0,
    f32::from_bits(1),
    1.0,
    f32::MAX,
  ];
  let handle = Handle::Int(7);
  for dim in [1_usize, 128, 1536] {
    let spec =
      IndexSpec::new(OrgId::new(1), 4096, IndexId::new(35), vec![ColId::new(1)]).with_unique(true);
    let prefix_len = spec.prefix()?.len();
    let mut prefix = Vec::with_capacity(dim.saturating_sub(1));
    for idx in 0..dim.saturating_sub(1) {
      let val = match idx % 4 {
        0 => 0.0,
        1 => -f32::from_bits(1),
        2 => 1.5 + idx as f32,
        _ => -(0.25 + idx as f32),
      };
      prefix.push(val);
    }
    let mut same_prefix_li: Vec<Vec<f32>> = Vec::with_capacity(tail_values.len());
    for &tail in &tail_values {
      let mut vec = prefix.clone();
      vec.push(tail);
      same_prefix_li.push(vec);
    }

    // Also compare same-dimension vectors with distinct prefixes (zero-rich vs non-zero).
    let diff_prefix_li = [vec![-1.0_f32; dim], vec![0.0_f32; dim], vec![1.0_f32; dim]];

    let mut prev_keys: Option<Vec<Vec<u8>>> = None;
    for _round in 0..3 {
      let mut keys = Vec::with_capacity(same_prefix_li.len());
      for sample in &same_prefix_li {
        let entry = spec
          .entry(&vector_row(sample.clone()), &handle)?
          .ok_or(Error::CorruptEntry("missing high-dim vector entry"))?;
        // Single-section layout: prefix + 1B tag + framed ordkey (dim*4 + 2..).
        assert!(
          entry.key.len() >= prefix_len + 1 + dim * 4 + 2,
          "dim={dim} key len {} smaller than single-section minimum",
          entry.key.len()
        );
        let got = decode_entry_vector(&spec, &entry)?;
        let got_bits: Vec<u32> = got.iter().map(|v| v.to_bits()).collect();
        assert_eq!(
          got_bits,
          canonical_bits(sample),
          "bit mismatch at dim={dim}"
        );
        keys.push(entry.key);
      }
      if let Some(prev) = &prev_keys {
        assert_eq!(&keys, prev, "round mismatch at dim={dim}");
      }
      prev_keys = Some(keys.clone());

      for (i, left) in same_prefix_li.iter().enumerate() {
        for (j, right) in same_prefix_li.iter().enumerate() {
          assert_eq!(keys[i].cmp(&keys[j]), sql_cmp(left, right));
        }
      }

      let mut diff_keys = Vec::with_capacity(diff_prefix_li.len());
      for sample in &diff_prefix_li {
        let entry = spec
          .entry(&vector_row(sample.clone()), &handle)?
          .ok_or(Error::CorruptEntry("missing diff-prefix entry"))?;
        let got = decode_entry_vector(&spec, &entry)?;
        assert_eq!(
          got.iter().map(|v| v.to_bits()).collect::<Vec<_>>(),
          canonical_bits(sample)
        );
        diff_keys.push(entry.key);
      }
      assert!(diff_keys[0] < diff_keys[1]);
      assert!(diff_keys[1] < diff_keys[2]);
      if dim == 1536 {
        assert!(
          diff_keys[0].len() - prefix_len <= 6152,
          "1536-dim zero-free datum len {} exceeds 6152 B",
          diff_keys[0].len() - prefix_len
        );
      }
      // Zero-escaped ordkey makes all-0.0 keys longer than non-zero keys of identical dim.
      assert!(diff_keys[1].len() > diff_keys[2].len());
    }
  }
  Ok(())
}

#[test]
fn r8p2_index_vector_rejects_corrupted_second_segment_and_rollback_reopens() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    for round in 0..3_u64 {
      let cluster = MockKvCluster::new();
      let kv = cluster.scoped_by_name("anydb")?;
      let spec = IndexSpec::new(
        OrgId::new(1),
        4096 + round as i64,
        IndexId::new(40 + round),
        vec![ColId::new(1)],
      )
      .with_unique(true)
      .with_state(IndexState::WriteReorg);
      let maintainer = Maintainer::new(&spec);

      let mut expected_li = Vec::new();
      let mut mutation_li = Vec::new();
      // Keep persisted vector keys within KV `MAX_KEY_LEN` (4096 B) including ordkey escaping.
      for (idx, dim) in [1_usize, 128, 256].into_iter().enumerate() {
        let mut vec = vec![0.0_f32; dim];
        if dim > 1 {
          vec[1] = -f32::from_bits(1);
          vec[dim - 1] = 2.5 + idx as f32;
        }
        let entry = maintainer
          .backfill(&vector_row(vec.clone()), &Handle::Int(idx as i64 + 1))?
          .ok_or(Error::CorruptEntry("missing backfill entry"))?;
        expected_li.push((dim, canonical_bits(&vec), entry.clone()));
        mutation_li.push(entry);
      }
      write_reorg_batch(&kv, &mutation_li, &spec, TimeoutBudget::empty()).await?;

      // 1536-dim all-zero key still exceeds KV MAX_KEY_LEN due to zero-escaping; verify KV guard.
      let mut vec_1536 = vec![0.0_f32; 1536];
      vec_1536[1] = -f32::from_bits(1);
      vec_1536[1535] = 5.5;
      let large_entry = maintainer
        .backfill(&vector_row(vec_1536), &Handle::Int(4))?
        .ok_or(Error::CorruptEntry("missing 1536-dim backfill entry"))?;
      assert!(matches!(
        write_reorg_batch(
          &kv,
          slice::from_ref(&large_entry),
          &spec,
          TimeoutBudget::empty()
        )
        .await,
        Err(Error::Kv(KvErr::KeyTooLarge))
      ));

      // Corrupting, truncating, or injecting `-0.0`/`NaN`/unaligned bytes must be rejected.
      let prefix = spec.prefix()?;
      let check_corrupt = |valid_key: &[u8], valid_val: &[u8]| {
        let base_entry = IndexEntry {
          key: valid_key.to_vec(),
          value: valid_val.to_vec(),
        };
        let mut truncated = base_entry.clone();
        truncated.key.pop();
        assert!(matches!(spec.decode(&truncated), Err(Error::Tuple(_))));

        let mut bad_term = base_entry;
        let last = bad_term.key.len() - 1;
        bad_term.key[last] = 0x02;
        assert!(matches!(spec.decode(&bad_term), Err(Error::Tuple(_))));

        let mut neg_zero_key = prefix.clone();
        neg_zero_key.push(0x15);
        encode_bytes(&encode_f32_arr(-0.0), &mut neg_zero_key);
        let neg_zero = IndexEntry {
          key: neg_zero_key,
          value: valid_val.to_vec(),
        };
        assert!(matches!(spec.decode(&neg_zero), Err(Error::Tuple(_))));

        let mut nan_key = prefix.clone();
        nan_key.push(0x15);
        encode_bytes(&encode_f32_arr(f32::NAN), &mut nan_key);
        let nan_entry = IndexEntry {
          key: nan_key,
          value: valid_val.to_vec(),
        };
        assert!(matches!(spec.decode(&nan_entry), Err(Error::Tuple(_))));

        let mut unaligned_key = prefix.clone();
        unaligned_key.extend_from_slice(&[0x15, 0x80, 0x01, 0x02, 0x00, 0x00]);
        let unaligned = IndexEntry {
          key: unaligned_key,
          value: valid_val.to_vec(),
        };
        assert!(matches!(spec.decode(&unaligned), Err(Error::Tuple(_))));
      };
      for (_, _, valid) in &expected_li {
        check_corrupt(&valid.key, valid.value.as_deref().unwrap_or_default());
      }
      check_corrupt(
        &large_entry.key,
        large_entry.value.as_deref().unwrap_or_default(),
      );

      // Uncommitted mutation rolled back before reopen leaves committed rows intact.
      let stray = spec
        .entry(&vector_row(vec![9.0_f32; 128]), &Handle::Int(99))?
        .ok_or(Error::CorruptEntry("missing stray entry"))?;
      let mut txn = kv.begin(None).await?;
      txn.put(stray.key, stray.value)?;
      txn.rollback().await?;

      let reopen_spec = IndexSpec::new(
        OrgId::new(1),
        4096 + i64::try_from(round)?,
        IndexId::new(40 + round),
        vec![ColId::new(1)],
      )
      .with_unique(true);
      let reopened = cluster.scoped_by_name("anydb")?;
      let range = reopen_spec.range()?;
      let (begin, end) = match (&range.begin, &range.end) {
        (KeyBound::Included(begin), KeyBound::Excluded(end)) => (begin.clone(), end.clone()),
        _ => return Err(Error::CorruptEntry("unexpected index range").into()),
      };
      expected_li.sort_by(|a, b| a.2.key.cmp(&b.2.key));
      let pair_li = reopened
        .scan(&KeyRange::forward(begin, end, 16), None, None)
        .await?;
      assert_eq!(pair_li.len(), expected_li.len());
      for (pair, (_, want_bits, _)) in pair_li.iter().zip(&expected_li) {
        let entry = IndexEntry {
          key: pair.key.clone(),
          value: pair.val.clone(),
        };
        let got = decode_entry_vector(&reopen_spec, &entry)?;
        assert_eq!(
          &got.iter().map(|v| v.to_bits()).collect::<Vec<_>>(),
          want_bits
        );
      }
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
