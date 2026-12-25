//! Shared monotonic deadline and lock-free salt helpers for `anydb_kv_rpc`.

use core::time::Duration;
use std::{
  process, ptr,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_spi_type::{DeadlineMs, NodeId};

use crate::proto::KvRpcErr;

pub(crate) fn splitmix64(mut x: u64) -> u64 {
  x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
  x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
  x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
  x ^ (x >> 31)
}

pub(crate) fn new_instance_salt(seq: u64, self_node: NodeId) -> u64 {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0_u64, |dur| {
      u64::try_from(dur.as_nanos()).unwrap_or_else(|_| dur.as_secs().wrapping_mul(1_000_000_007))
    });
  let mono_ns = hio_exec::try_now_ns().unwrap_or(0);
  let stack_marker = 0_u8;
  let addr = ptr::from_ref(&stack_marker) as usize as u64;
  let pid = u64::from(process::id());
  let mixed = splitmix64(nanos ^ mono_ns.rotate_left(11) ^ seq.rotate_left(17))
    ^ splitmix64(addr ^ pid.rotate_left(33))
    ^ splitmix64(self_node.0);
  mixed.max(1)
}

pub(crate) fn deadline_ms_from_remaining(rem: Duration) -> Result<DeadlineMs, KvRpcErr> {
  let now_ms = hio_exec::try_now_ms()
    .map_err(|_| KvRpcErr::Internal("hio runtime monotonic clock unavailable".into()))?;
  let delta_ms = u64::try_from(rem.as_millis()).unwrap_or(u64::MAX).max(1);
  Ok(DeadlineMs::new(now_ms.saturating_add(delta_ms)))
}
