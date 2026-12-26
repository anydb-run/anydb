//! Regression tests for `DF2_01` columnar `icode` usage payloads.

use anydb_admin_core::{
  Error, UsageDetail, UsageGapStatus, UsageManifest, UsageReading,
  codec::{
    decode_usage_detail_map, decode_usage_manifest, encode_usage_detail_map, encode_usage_manifest,
  },
};

fn sparse_reading(as_of_ms: u64, seq: u64) -> UsageReading {
  UsageReading {
    as_of_ms,
    read_row_cnt: seq * 10,
    write_row_cnt: seq,
    storage_byte: 4096 + seq * 64,
    read_byte: 0,
    write_byte: 0,
    data_byte: 4096 + seq * 64,
    meta_byte: 0,
    gap: UsageGapStatus::Confirmed,
  }
}

#[test]
fn df2_01_roundtrip_two_thousand_users_breaks_u16_envelope_cap() {
  const USER_CNT: usize = 2_000;
  let as_of_ms = 1_741_996_800_000_u64;
  let user_li: Vec<u64> = (1..=USER_CNT as u64).map(|id| id * 3).collect();
  let detail_li: Vec<(u64, UsageDetail)> = user_li
    .iter()
    .enumerate()
    .map(|(idx, &uid)| {
      (
        uid,
        UsageDetail {
          usage: sparse_reading(as_of_ms, idx as u64 + 1).with_gap(match idx % 3 {
            0 => UsageGapStatus::Confirmed,
            1 => UsageGapStatus::Missing,
            _ => UsageGapStatus::Unconfirmed,
          }),
        },
      )
    })
    .collect();
  let total_res = UsageReading::from_shares(detail_li.iter().map(|(_, d)| &d.usage));
  assert!(total_res.is_ok(), "from_shares must succeed");
  let Ok(total) = total_res else {
    return;
  };
  let manifest = UsageManifest {
    name: "massive_db".to_owned(),
    usage: Some(total),
    user_li,
    source: 1,
    revision: 7,
  };

  let raw_manifest_res = encode_usage_manifest(&manifest);
  assert!(
    raw_manifest_res.is_ok(),
    "encode_usage_manifest failed for 2000 users"
  );
  let Ok(raw_manifest) = raw_manifest_res else {
    return;
  };
  let decoded_manifest_res = decode_usage_manifest(&raw_manifest);
  assert!(
    decoded_manifest_res.is_ok(),
    "decode_usage_manifest failed for 2000 users"
  );
  let Ok(decoded_manifest) = decoded_manifest_res else {
    return;
  };
  assert_eq!(decoded_manifest, manifest);

  let raw_detail_res = encode_usage_detail_map(&detail_li);
  assert!(
    raw_detail_res.is_ok(),
    "encode_usage_detail_map failed for 2000 users"
  );
  let Ok(raw_detail) = raw_detail_res else {
    return;
  };
  let decoded_detail_res = decode_usage_detail_map(&raw_detail);
  assert!(
    decoded_detail_res.is_ok(),
    "decode_usage_detail_map failed for 2000 users"
  );
  let Ok(decoded_detail) = decoded_detail_res else {
    return;
  };
  assert_eq!(decoded_detail, detail_li);
}

#[test]
fn df2_01_sparse_hundred_users_shrinks_by_over_half() {
  const USER_CNT: usize = 100;
  // Legacy `EnvelopeWriter` fixed encoding cost: 4-byte header + 73 bytes per user entry.
  const LEGACY_DETAIL_BYTES: usize = 4 + 73 * USER_CNT;
  let as_of_ms = 1_741_996_800_000_u64;
  let detail_li: Vec<(u64, UsageDetail)> = (1..=USER_CNT as u64)
    .map(|uid| {
      (
        uid,
        UsageDetail {
          usage: sparse_reading(as_of_ms, uid),
        },
      )
    })
    .collect();
  let raw_res = encode_usage_detail_map(&detail_li);
  assert!(raw_res.is_ok(), "encode sparse detail failed");
  let Ok(raw) = raw_res else {
    return;
  };
  assert!(
    raw.len() * 2 <= LEGACY_DETAIL_BYTES,
    "expected >=50% shrinkage from {LEGACY_DETAIL_BYTES} bytes, got {} bytes",
    raw.len()
  );
}

#[test]
fn df2_01_rejects_unsorted_duplicate_zero_empty_and_legacy_envelope() {
  let as_of_ms = 1_741_996_800_000_u64;
  let sample = UsageDetail {
    usage: sparse_reading(as_of_ms, 1),
  };

  // Out-of-order user_id in detail map -> Error::Corrupt.
  let unsorted_res = encode_usage_detail_map(&[(20, sample), (10, sample)]);
  assert!(unsorted_res.is_ok(), "encode unsorted failed");
  let Ok(unsorted_raw) = unsorted_res else {
    return;
  };
  assert!(matches!(
    decode_usage_detail_map(&unsorted_raw),
    Err(Error::Corrupt)
  ));

  // Duplicate user_id in detail map -> Error::Corrupt.
  let dup_res = encode_usage_detail_map(&[(10, sample), (10, sample)]);
  assert!(dup_res.is_ok(), "encode dup failed");
  let Ok(dup_raw) = dup_res else {
    return;
  };
  assert!(matches!(
    decode_usage_detail_map(&dup_raw),
    Err(Error::Corrupt)
  ));

  // Zero user_id in detail map -> Error::Corrupt.
  let zero_res = encode_usage_detail_map(&[(0, sample)]);
  assert!(zero_res.is_ok(), "encode zero failed");
  let Ok(zero_raw) = zero_res else {
    return;
  };
  assert!(matches!(
    decode_usage_detail_map(&zero_raw),
    Err(Error::Corrupt)
  ));

  // Out-of-order and duplicate user_li in manifest -> Error::Corrupt.
  let bad_manifest = UsageManifest {
    name: "db".to_owned(),
    usage: Some(sample.usage),
    user_li: vec![5, 3],
    source: 1,
    revision: 1,
  };
  let bad_manifest_res = encode_usage_manifest(&bad_manifest);
  assert!(bad_manifest_res.is_ok(), "encode bad manifest failed");
  let Ok(bad_manifest_raw) = bad_manifest_res else {
    return;
  };
  assert!(matches!(
    decode_usage_manifest(&bad_manifest_raw),
    Err(Error::Corrupt)
  ));

  // Empty detail payload -> Error::Corrupt (silent fallback removed).
  assert!(matches!(decode_usage_detail_map(&[]), Err(Error::Corrupt)));
  assert!(matches!(decode_usage_manifest(&[]), Err(Error::Corrupt)));

  // Legacy EnvelopeWriter v1 header (`ver=1, flags=0, core_len=...`) -> Error::Corrupt.
  let legacy_envelope = [1_u8, 0, 0, 4, 0, 0, 0, 0];
  assert!(matches!(
    decode_usage_detail_map(&legacy_envelope),
    Err(Error::Corrupt)
  ));
  assert!(matches!(
    decode_usage_manifest(&legacy_envelope),
    Err(Error::Corrupt)
  ));
}
