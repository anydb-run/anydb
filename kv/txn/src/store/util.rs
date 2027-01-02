//! Shared deadline check, stack-isolation, and LSM error mapping helpers for `LsmKvStore`.

use anydb_spi_kv::{KvResult, try_check_deadline_ms, try_deadline_ms_to_ns};
use anydb_spi_type::DeadlineMs;

pub(super) fn check_deadline(deadline: Option<DeadlineMs>) -> KvResult<()> {
  try_check_deadline_ms(deadline, hio_exec::try_now_ns)
}

pub(super) fn deadline_to_ns(deadline: Option<DeadlineMs>) -> KvResult<Option<u64>> {
  try_deadline_ms_to_ns(deadline, hio_exec::try_now_ns)
}
