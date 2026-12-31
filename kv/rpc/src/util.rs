//! Shared monotonic deadline helper for `anydb_kv_rpc`.

use core::time::Duration;

use anydb_spi_type::DeadlineMs;

use crate::proto::KvRpcErr;

pub(crate) fn deadline_ms_from_remaining(rem: Duration) -> Result<DeadlineMs, KvRpcErr> {
  let now_ms = hio_exec::try_now_ms()
    .map_err(|_| KvRpcErr::Internal("hio runtime monotonic clock unavailable".into()))?;
  let delta_ms = u64::try_from(rem.as_millis()).unwrap_or(u64::MAX).max(1);
  Ok(DeadlineMs::new(now_ms.saturating_add(delta_ms)))
}
