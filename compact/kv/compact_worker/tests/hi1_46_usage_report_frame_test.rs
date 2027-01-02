//! HI1_46 regression tests: `.ausg` bottommost usage reports keep the legacy
//! `[magic:4][ver:u16 LE][body][crc32c:u32 LE]` wire format and reject corrupted CRCs.

use std::{error::Error as StdError, fmt::Debug, io::Error as IoError};

use anydb_kv_compact_worker::{
  SpaceKey, SpaceUsageDelta, USAGE_REPORT_MAGIC, USAGE_REPORT_VER, decode_bottommost_usage_report,
  encode_bottommost_usage_report,
};
use anydb_spi_compact::CompactErr;
use anydb_spi_type::JobId;
use crc32c_simd::crc32c;

fn wrap<T, E: Debug>(res: Result<T, E>, ctx: &str) -> Result<T, Box<dyn StdError>> {
  match res {
    Ok(v) => Ok(v),
    Err(err) => Err(Box::new(IoError::other(format!("{ctx}: {err:?}")))),
  }
}

#[test]
fn hi1_46_usage_report_keeps_legacy_wire_format() -> Result<(), Box<dyn StdError>> {
  let job_id = match JobId::new(77) {
    Some(id) => id,
    None => return Err(Box::new(IoError::other("job id 77 must be valid"))),
  };
  let deltas = [SpaceUsageDelta {
    space: SpaceKey {
      space_kind: 1,
      org_id: 10,
      space_id: 100,
    },
    data_byte: 4096,
    meta_byte: 512,
    obj_cnt: 7,
  }];
  let raw = wrap(
    encode_bottommost_usage_report(job_id, &deltas),
    "encode report",
  )?;
  let mut expected = Vec::new();
  expected.extend_from_slice(&USAGE_REPORT_MAGIC);
  expected.extend_from_slice(&USAGE_REPORT_VER.to_le_bytes());
  expected.extend_from_slice(&0_u16.to_le_bytes());
  expected.extend_from_slice(&job_id.get().to_le_bytes());
  expected.extend_from_slice(&1_u32.to_le_bytes());
  expected.push(1);
  expected.extend_from_slice(&10_u64.to_le_bytes());
  expected.extend_from_slice(&100_u64.to_le_bytes());
  expected.extend_from_slice(&4096_u64.to_le_bytes());
  expected.extend_from_slice(&512_u64.to_le_bytes());
  expected.extend_from_slice(&7_u64.to_le_bytes());
  let sum = crc32c(&expected);
  expected.extend_from_slice(&sum.to_le_bytes());
  assert_eq!(raw, expected);
  let decoded = wrap(decode_bottommost_usage_report(&raw), "decode report")?;
  assert_eq!(decoded, (job_id, deltas.to_vec()));

  let mut bad = raw.clone();
  let tail = bad.len() - 1;
  bad[tail] ^= 0xff;
  assert!(matches!(
    decode_bottommost_usage_report(&bad),
    Err(CompactErr::CorruptFormat)
  ));
  Ok(())
}
