//! Regression tests for GV4_25 user-key aligned subcompaction boundaries.

use core::error::Error;

use anydb_kv_compact_sched::{SstMeta, SubcompactCfg, split_subcompactions};
use anydb_kv_compact_spi::{CompactionRange, JobTierSpec};
use anydb_kv_format::FilterKeyDomain;
use anydb_spi_compact::SstId;
use anydb_spi_type::{TSO_LOGICAL_BIT, tso_to_hlc_u64};

const DOMAIN: FilterKeyDomain = FilterKeyDomain::UserKeyPrefix;
const TRAILER_LEN: usize = 13;

type TestResult = Result<(), Box<dyn Error>>;

fn mvcc_key(user: &[u8], ms: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(user.len() + TRAILER_LEN);
  out.extend_from_slice(user);
  let hlc = tso_to_hlc_u64(ms << TSO_LOGICAL_BIT);
  out.extend_from_slice(&(!hlc.physical_ms).to_be_bytes());
  out.extend_from_slice(&(!hlc.logical).to_be_bytes());
  out.push(0x01);
  out
}

fn user_start(user: &[u8]) -> Vec<u8> {
  let mut out = user.to_vec();
  out.resize(user.len() + TRAILER_LEN, 0);
  out
}

fn key_with_trailer(user: &[u8], trailer: &[u8; TRAILER_LEN]) -> Vec<u8> {
  let mut out = Vec::with_capacity(user.len() + TRAILER_LEN);
  out.extend_from_slice(user);
  out.extend_from_slice(trailer);
  out
}

fn mk_sst(id: u64, level: u8, min_key: Vec<u8>, max_key: Vec<u8>) -> SstMeta {
  SstMeta {
    id: SstId(id),
    level,
    size_byte: 50_000,
    entry_cnt: 100,
    tombstone_cnt: 0,
    min_key,
    max_key,
  }
}

#[test]
fn gv4_25_subcompaction_cuts_align_to_user_key_boundaries() -> TestResult {
  let a120 = mvcc_key(b"a", 120);
  let m120 = mvcc_key(b"m", 120);
  let m100 = mvcc_key(b"m", 100);
  let z100 = mvcc_key(b"z", 100);
  // Raw SST bounds would place the median cut at m@100, splitting m's version chain.
  let sst_li = vec![
    mk_sst(2, 0, a120.clone(), m120.clone()),
    mk_sst(1, 0, m100.clone(), z100.clone()),
  ];
  let tier = Some(JobTierSpec::for_level(1).with_key_domain(DOMAIN));
  let specs = split_subcompactions(
    &sst_li,
    1,
    SubcompactCfg {
      target_subjob_cnt: 2,
      min_subcompaction_bytes: 1,
      max_output_sst_bytes: 0,
    },
    tier,
  );
  assert!(specs.len() >= 2);
  for spec in &specs {
    spec.key_range.validate_subcompaction_boundary(DOMAIN)?;
    for bound in [
      spec.key_range.start_key.as_deref(),
      spec.key_range.end_key.as_deref(),
    ]
    .into_iter()
    .flatten()
    {
      assert!(bound.len() >= TRAILER_LEN);
      assert!(
        bound[bound.len() - TRAILER_LEN..].iter().all(|&b| b == 0),
        "subcompaction cut must be a canonical user key start"
      );
    }
  }
  for key in [&a120, &m120, &m100, &z100] {
    let hits = specs
      .iter()
      .filter(|spec| spec.key_range.contains_key_with_domain(key, DOMAIN))
      .count();
    assert_eq!(hits, 1, "each version must belong to exactly one partition");
  }
  let part_m120 = specs
    .iter()
    .position(|spec| spec.key_range.contains_key_with_domain(&m120, DOMAIN))
    .ok_or("missing partition for m@120")?;
  let part_m100 = specs
    .iter()
    .position(|spec| spec.key_range.contains_key_with_domain(&m100, DOMAIN))
    .ok_or("missing partition for m@100")?;
  assert_eq!(part_m120, part_m100, "m version chain must stay intact");
  assert!(
    specs.iter().all(
      |spec| spec.key_range.end_key.as_deref() != Some(m100.as_slice())
        && spec.key_range.start_key.as_deref() != Some(m100.as_slice())
    ),
    "raw interior key must not be used as a cut"
  );
  let z_start = user_start(b"z");
  assert!(
    specs.iter().any(|spec| {
      spec.key_range.start_key.as_deref() == Some(z_start.as_slice())
        || spec.key_range.end_key.as_deref() == Some(z_start.as_slice())
    }),
    "normalized cut should land on the next user key boundary"
  );
  Ok(())
}

#[test]
fn gv4_25_range_validation_rejects_user_key_splitting_bounds() -> TestResult {
  let split_range = CompactionRange {
    start_key: Some(mvcc_key(b"m", 120)),
    end_key: Some(mvcc_key(b"m", 100)),
  };
  assert!(
    split_range
      .validate_with_domain(FilterKeyDomain::FullKey)
      .is_ok()
  );
  assert!(split_range.validate_with_domain(DOMAIN).is_err());
  assert!(split_range.validate_subcompaction_boundary(DOMAIN).is_err());

  let aligned = CompactionRange {
    start_key: Some(user_start(b"a")),
    end_key: Some(user_start(b"z")),
  };
  assert!(aligned.validate_with_domain(DOMAIN).is_ok());
  assert!(aligned.validate_subcompaction_boundary(DOMAIN).is_ok());

  let interior_bound = CompactionRange {
    start_key: None,
    end_key: Some(mvcc_key(b"m", 100)),
  };
  assert!(
    interior_bound
      .validate_subcompaction_boundary(DOMAIN)
      .is_err()
  );
  Ok(())
}

#[test]
fn gv4_25_boundary_validation_rejects_noncanonical_and_short_keys() -> TestResult {
  let interior = mvcc_key(b"k", 100);
  let mut max_ts_trailer = [0xff_u8; TRAILER_LEN];
  max_ts_trailer[TRAILER_LEN - 1] = 0x01;
  let max_ts_data_key = key_with_trailer(b"k", &max_ts_trailer);
  let all_ff = key_with_trailer(b"k", &[0xff; TRAILER_LEN]);
  let short = b"a".to_vec();

  for bound in [&max_ts_data_key, &all_ff, &interior, &short] {
    let as_end = CompactionRange {
      start_key: None,
      end_key: Some(bound.clone()),
    };
    assert!(
      as_end.validate_subcompaction_boundary(DOMAIN).is_err(),
      "non-canonical end bound must be rejected"
    );
    let as_start = CompactionRange {
      start_key: Some(bound.clone()),
      end_key: None,
    };
    assert!(
      as_start.validate_subcompaction_boundary(DOMAIN).is_err(),
      "non-canonical start bound must be rejected"
    );
  }

  let short_start = CompactionRange {
    start_key: Some(short),
    end_key: Some(user_start(b"b")),
  };
  assert!(
    short_start.validate_subcompaction_boundary(DOMAIN).is_err(),
    "short user key bound must be rejected"
  );

  let full_key_range = CompactionRange {
    start_key: None,
    end_key: Some(interior),
  };
  assert!(
    full_key_range
      .validate_subcompaction_boundary(FilterKeyDomain::FullKey)
      .is_ok(),
    "FullKey domain does not enforce MVCC user-key boundaries"
  );

  let canonical = CompactionRange {
    start_key: Some(user_start(b"k")),
    end_key: Some(user_start(b"z")),
  };
  assert!(canonical.validate_subcompaction_boundary(DOMAIN).is_ok());
  Ok(())
}
