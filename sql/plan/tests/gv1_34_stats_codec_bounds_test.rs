//! Regressions for GV1_34 `SYS_STATS` checked encoding and decode bounds.

use core::num::NonZeroUsize;
use std::error::Error;

use anydb_base::ColId;
use anydb_plan::{
  Error as PlanError,
  opt::stat::numeric_frequencies,
  stats::{
    AnalyzeColumnResp, AnalyzeResp, Distribution, MAGIC, NdvSketch, TableSample,
    decode_analyze_resp, try_encode_sample,
  },
};
use anyframe::{ANYFRAME_HDR_LEN, FrameSpec, encode_frame};
use equi_depth::Histogram;
use sampled_ndv::Sketch;

type TestResult = Result<(), Box<dyn Error>>;

fn sample_column(
  col_id: i64,
  distribution: Distribution,
) -> Result<AnalyzeColumnResp, Box<dyn Error>> {
  let sketch = Sketch::restore(3, [4_u64, 8, 12])?;
  let ndv = sketch.ndv();
  let hist = Histogram::from_sorted(
    &[1.0, 2.0, 3.0, 4.0],
    NonZeroUsize::new(2).ok_or("bucket count must be non-zero")?,
  );
  Ok(AnalyzeColumnResp {
    column_id: col_id,
    row_cnt: 4,
    null_cnt: 0,
    ndv,
    histogram: Some(hist),
    sketch: Some(NdvSketch::Sample(sketch)),
    distribution,
    mcv_li: vec![(b"alpha".to_vec(), 2), (b"beta".to_vec(), 2)],
  })
}

#[test]
fn gv1_34_try_encode_sample_round_trips_numeric_and_ordered_distributions() -> TestResult {
  let (_, freq) = numeric_frequencies(&[1.0, 1.0, 2.0, 3.0]);
  let resp = AnalyzeResp {
    table_id: 2048,
    row_cnt: 4,
    column_li: vec![
      sample_column(1, Distribution::Numeric(freq))?,
      sample_column(
        2,
        Distribution::Ordered {
          counts: vec![(b"a".to_vec(), 2), (b"b".to_vec(), 2)],
          error: 1,
        },
      )?,
    ],
  };

  let checked = try_encode_sample(resp.table_id, resp.row_cnt, &resp.column_li)?;

  let decoded = decode_analyze_resp(&checked)?;
  assert_eq!(decoded, resp);

  let table = TableSample::decode(&checked)?;
  assert!(table.contains(ColId::new(1)));
  assert!(table.contains(ColId::new(2)));
  Ok(())
}

#[test]
fn gv1_34_decode_rejects_corrupt_lengths_and_row_count_invariants() -> TestResult {
  let mut cols = vec![sample_column(1, Distribution::None)?];
  let valid = try_encode_sample(77, 4, &cols)?;

  // Truncate at every interior byte offset to guarantee bounds checks catch all headers.
  for cut in 0..valid.len() {
    let err = decode_analyze_resp(&valid[..cut]).expect_err("truncated payload must fail");
    assert!(matches!(err, PlanError::InvalidPlan(_)));
  }

  // Trailing byte past the last column must be rejected.
  let mut trailing = valid.clone();
  trailing.push(0xAA);
  assert!(matches!(
    decode_analyze_resp(&trailing),
    Err(PlanError::InvalidPlan("trailing SYS_STATS bytes"))
  ));

  // Column row count exceeding the table row count must fail on decode.
  cols[0].row_cnt = 9;
  let bad_rows = try_encode_sample(77, 4, &cols)?;
  assert!(matches!(
    decode_analyze_resp(&bad_rows),
    Err(PlanError::InvalidPlan("invalid SYS_STATS row counts"))
  ));

  // Null count exceeding column row count must fail on decode.
  cols[0].row_cnt = 4;
  cols[0].null_cnt = 5;
  let bad_nulls = try_encode_sample(77, 4, &cols)?;
  assert!(matches!(
    decode_analyze_resp(&bad_nulls),
    Err(PlanError::InvalidPlan("invalid SYS_STATS row counts"))
  ));
  Ok(())
}

#[test]
fn gv1_34_icode_wire_is_deterministic_and_rejects_legacy_version() -> TestResult {
  let resp = AnalyzeResp {
    table_id: 9,
    row_cnt: 4,
    column_li: vec![sample_column(1, Distribution::None)?],
  };
  let first = try_encode_sample(resp.table_id, resp.row_cnt, &resp.column_li)?;
  let second = try_encode_sample(resp.table_id, resp.row_cnt, &resp.column_li)?;
  assert_eq!(first, second);
  assert_eq!(decode_analyze_resp(&first)?, resp);

  for version in 1_u16..=6 {
    let legacy = encode_frame(FrameSpec::raw(*MAGIC, version), &first[ANYFRAME_HDR_LEN..])?;
    assert!(matches!(
      decode_analyze_resp(&legacy),
      Err(PlanError::InvalidPlan("unsupported SYS_STATS format"))
    ));
  }

  let empty = try_encode_sample(9, 0, &[])?;
  assert_eq!(
    decode_analyze_resp(&empty)?,
    AnalyzeResp {
      table_id: 9,
      row_cnt: 0,
      column_li: Vec::new(),
    }
  );
  Ok(())
}
