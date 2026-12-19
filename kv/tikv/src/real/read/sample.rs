//! Response latency and usage sampling helpers.

use anydb_base::AdaptiveWindow;
use anydb_kv_proto::kvrpcpb;

use crate::copr::CoprBatch;

/// Copies RTT and usage counters from one response.
pub(in super::super) fn sample_detail(
  out: &mut CoprBatch,
  detail: Option<&kvrpcpb::ExecDetailsV2>,
  request_source: Option<&str>,
) {
  let Some(detail) = detail else {
    return;
  };
  out.usage.accumulate(request_source, Some(detail));
  sample_rtt(out, Some(detail));
}

/// Copies only the RTT hint, leaving usage to a caller-managed accumulator.
pub(in super::super) fn sample_rtt(out: &mut CoprBatch, detail: Option<&kvrpcpb::ExecDetailsV2>) {
  out.rtt_us = out.rtt_us.max(response_rtt(detail));
}

/// Measured wall-clock round trip of one response, in microseconds.
pub(in super::super) fn response_rtt(detail: Option<&kvrpcpb::ExecDetailsV2>) -> u64 {
  detail
    .and_then(|detail| detail.time_detail_v2.as_ref())
    .map_or(0, |time| time.total_rpc_wall_time_ns / 1_000)
}

/// Applies one RTT sample from the response details.
///
/// Slow-node backoff is driven by `BatchCmdMux` health feedback alone, so the
/// coprocessor path never replays a cached slow score into the window. The
/// sample is the latency of the RPC that just completed, not the cumulative
/// maximum of the whole dispatch.
pub(in super::super) fn record_window(window: &AdaptiveWindow, rtt_us: u64) {
  window.record_feedback(None, 1, rtt_us);
}
