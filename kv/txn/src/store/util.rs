//! Shared deadline check, stack-isolation, and LSM error mapping helpers for `LsmKvStore`.

pub(super) use anydb_spi_kv::{
  check_deadline_ms as check_deadline, deadline_ms_to_ns as deadline_to_ns,
};
