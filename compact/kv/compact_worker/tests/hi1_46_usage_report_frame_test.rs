//! HI1_46 + FD2_31 regression tests: `.ausg` bottommost usage reports use `AnyFrame v1` +
//! strict `icode::decode_exact`, rejecting corrupt CRCs, unknown `incompat_flags`, and
//! truncated/trailing payloads.

use std::{error::Error as StdError, fmt::Debug, io::Error as IoError};

use anydb_kv_compact_spi::{ANYFRAME_HDR_LEN, INCOMPAT_CANONICAL_STRICT};
use anydb_kv_compact_worker::{
  SpaceKey, SpaceUsageDelta, USAGE_REPORT_MAGIC, USAGE_REPORT_VER, decode_bottommost_usage_report,
  encode_bottommost_usage_report,
};
use anydb_spi_compact::CompactErr;
use anydb_spi_type::JobId;
use crc32c_simd::crc32c;
use icode::Encode;

fn wrap<T, E: Debug>(res: Result<T, E>, ctx: &str) -> Result<T, Box<dyn StdError>> {
  match res {
    Ok(v) => Ok(v),
    Err(err) => Err(Box::new(IoError::other(format!("{ctx}: {err:?}")))),
  }
}

fn wrap_ausg_frame(ver: u16, incompat: u16, body: &[u8]) -> Vec<u8> {
  let mut hdr = [0_u8; ANYFRAME_HDR_LEN];
  hdr[0..4].copy_from_slice(&USAGE_REPORT_MAGIC);
  hdr[4..6].copy_from_slice(&ver.to_le_bytes());
  hdr[10..12].copy_from_slice(&incompat.to_le_bytes());
  hdr[12..16].copy_from_slice(&(body.len() as u32).to_le_bytes());
  hdr[16..20].copy_from_slice(&crc32c(body).to_le_bytes());
  let hdr_crc = crc32c(&hdr[..20]);
  hdr[20..24].copy_from_slice(&hdr_crc.to_le_bytes());
  let mut out = Vec::with_capacity(ANYFRAME_HDR_LEN + body.len());
  out.extend_from_slice(&hdr);
  out.extend_from_slice(body);
  out
}

#[test]
fn hi1_46_usage_report_uses_anyframe_v1_and_decode_exact() -> Result<(), Box<dyn StdError>> {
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
  assert_eq!(&raw[0..4], &USAGE_REPORT_MAGIC);
  assert_eq!(u16::from_le_bytes([raw[4], raw[5]]), USAGE_REPORT_VER);
  assert_eq!(
    u16::from_le_bytes([raw[10], raw[11]]),
    INCOMPAT_CANONICAL_STRICT
  );
  assert_eq!(
    u32::from_le_bytes(raw[12..16].try_into()?),
    u32::try_from(raw.len() - ANYFRAME_HDR_LEN)?
  );
  assert_eq!(
    u32::from_le_bytes(raw[16..20].try_into()?),
    crc32c(&raw[ANYFRAME_HDR_LEN..])
  );
  assert_eq!(
    u32::from_le_bytes(raw[20..24].try_into()?),
    crc32c(&raw[..20])
  );

  let decoded = wrap(decode_bottommost_usage_report(&raw), "decode report")?;
  assert_eq!(decoded, (job_id, deltas.to_vec()));

  // Corrupt payload CRC must fail.
  let mut bad = raw.clone();
  let tail = bad.len() - 1;
  bad[tail] ^= 0xff;
  assert!(matches!(
    decode_bottommost_usage_report(&bad),
    Err(CompactErr::CorruptFormat)
  ));

  // Unknown incompat_flags bit must fail even with valid header and payload CRCs.
  let bad_incompat = wrap_ausg_frame(
    USAGE_REPORT_VER,
    INCOMPAT_CANONICAL_STRICT | (1 << 12),
    &raw[ANYFRAME_HDR_LEN..],
  );
  assert!(matches!(
    decode_bottommost_usage_report(&bad_incompat),
    Err(CompactErr::CorruptFormat)
  ));

  // Truncated icode schema missing `delta_li` must fail decode_exact.
  #[derive(Encode)]
  struct TruncatedUsageWire {
    job_id: u64,
  }
  let trunc_body = icode::encode(&TruncatedUsageWire { job_id: 77 });
  let trunc_frame = wrap_ausg_frame(USAGE_REPORT_VER, INCOMPAT_CANONICAL_STRICT, &trunc_body);
  assert!(matches!(
    decode_bottommost_usage_report(&trunc_frame),
    Err(CompactErr::CorruptFormat)
  ));

  // Trailing bytes inside payload must fail decode_exact.
  let mut extra_body = raw[ANYFRAME_HDR_LEN..].to_vec();
  extra_body.extend_from_slice(&[0xAA, 0xBB]);
  let extra_frame = wrap_ausg_frame(USAGE_REPORT_VER, INCOMPAT_CANONICAL_STRICT, &extra_body);
  assert!(matches!(
    decode_bottommost_usage_report(&extra_frame),
    Err(CompactErr::CorruptFormat)
  ));
  Ok(())
}
