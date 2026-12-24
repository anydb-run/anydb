//! Shared batch emission, deadline check, and LSM error mapping helpers for `LsmKvStore`.

use std::collections::BTreeMap;

use anydb_kv_lsm::LsmErr;
use anydb_spi_kv::{KvBatch, KvBatchPushErr, KvErr, KvPair, KvResult, ScanStatus, ScanStop};
use anydb_spi_type::DeadlineMs;

pub(super) fn emit_pair_li(
  map: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
  reverse: bool,
  limit: usize,
) -> Vec<KvPair> {
  if limit == 0 {
    return Vec::new();
  }
  let mut out = Vec::new();
  if reverse {
    for (k, v) in map.into_iter().rev() {
      if let Some(val) = v {
        out.push(KvPair { key: k, val });
        if out.len() >= limit {
          break;
        }
      }
    }
  } else {
    for (k, v) in map {
      if let Some(val) = v {
        out.push(KvPair { key: k, val });
        if out.len() >= limit {
          break;
        }
      }
    }
  }
  out
}

pub(super) fn emit_into_batch(
  map: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
  reverse: bool,
  limit: usize,
  out: &mut KvBatch,
) -> KvResult<ScanStatus> {
  if limit == 0 {
    return Ok(ScanStatus::Exhausted);
  }
  if reverse {
    emit_opt_iter(map.into_iter().rev(), limit, out)
  } else {
    emit_opt_iter(map.into_iter(), limit, out)
  }
}

fn emit_opt_iter<I>(iter: I, limit: usize, out: &mut KvBatch) -> KvResult<ScanStatus>
where
  I: Iterator<Item = (Vec<u8>, Option<Vec<u8>>)>,
{
  let mut pushed = 0_usize;
  for (k, v) in iter {
    if let Some(val) = v {
      if pushed >= limit {
        return Ok(ScanStatus::More(ScanStop::Limit));
      }
      match out.try_push_pair(&k, &val) {
        Ok(()) => pushed += 1,
        Err(KvBatchPushErr::BatchFull) => return Ok(ScanStatus::More(ScanStop::BatchFull)),
        Err(KvBatchPushErr::RowTooLarge) => {
          if pushed == 0 {
            return Err(KvErr::RowTooLarge);
          }
          return Ok(ScanStatus::More(ScanStop::BatchFull));
        }
      }
    }
  }
  Ok(ScanStatus::Exhausted)
}

pub(super) fn check_deadline(deadline: Option<DeadlineMs>) -> KvResult<()> {
  if let Some(limit) = deadline {
    if limit.get() == 0 {
      return Err(KvErr::LockTimeout);
    }
    let now = hio_exec::try_now_ms()
      .map_err(|_| KvErr::Internal(Box::from("hio runtime monotonic clock unavailable")))?;
    if now >= limit.get() {
      return Err(KvErr::LockTimeout);
    }
  }
  Ok(())
}

pub(super) fn deadline_to_ns(deadline: Option<DeadlineMs>) -> KvResult<Option<u64>> {
  let Some(limit) = deadline else {
    return Ok(None);
  };
  if limit.get() == 0 {
    return Err(KvErr::LockTimeout);
  }
  let now_ns = hio_exec::try_now_ns()
    .map_err(|_| KvErr::Internal(Box::from("hio runtime monotonic clock unavailable")))?;
  let limit_ns = limit.get().saturating_mul(1_000_000);
  if now_ns >= limit_ns {
    return Err(KvErr::LockTimeout);
  }
  Ok(Some(limit_ns))
}

pub(super) fn map_lsm_err(err: LsmErr) -> KvErr {
  match err {
    LsmErr::Fenced { expected, actual } => KvErr::StaleEpoch {
      expected,
      actual,
    },
    other => KvErr::Internal(other.to_string().into()),
  }
}
