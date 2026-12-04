//! Per-request TiKV resource usage for approximate billing.
//!
//! The client folds `ExecDetailsV2` counters into one plain `Copy` value on the
//! owning core, so a session reads its usage without a lock or a cross-core
//! hop. Requests explicitly labelled `internal_*` (GC, CDC, statistics, DDL,
//! billing compaction and archive) never contribute to a tenant bill.

use anydb_kv_proto::kvrpcpb::ExecDetailsV2;

/// Resources one TiKV request consumed.
///
/// Counts are additive across requests; a caller that wants a per-statement
/// figure takes a snapshot before the statement and subtracts it afterwards.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RpcUsage {
  /// TiKV CPU time in nanoseconds.
  pub tikv_cpu_ns: u64,
  /// Versions processed by scans.
  pub processed_key_cnt: u64,
  /// Bytes of processed versions.
  pub processed_byte_cnt: u64,
  /// Bytes written by the request.
  pub write_byte_cnt: u64,
}

impl RpcUsage {
  /// Adds one request's counters.
  #[inline]
  pub fn add(&mut self, other: Self) {
    self.tikv_cpu_ns = self.tikv_cpu_ns.saturating_add(other.tikv_cpu_ns);
    self.processed_key_cnt = self
      .processed_key_cnt
      .saturating_add(other.processed_key_cnt);
    self.processed_byte_cnt = self
      .processed_byte_cnt
      .saturating_add(other.processed_byte_cnt);
    self.write_byte_cnt = self.write_byte_cnt.saturating_add(other.write_byte_cnt);
  }

  /// Whether every counter is zero.
  #[inline]
  pub const fn is_zero(self) -> bool {
    self.tikv_cpu_ns == 0
      && self.processed_key_cnt == 0
      && self.processed_byte_cnt == 0
      && self.write_byte_cnt == 0
  }

  /// Folds one response's execution details into these counters.
  ///
  /// `request_source` is the TiKV metrics label; a source beginning with
  /// `internal_` belongs to background work and is excluded from billing.
  pub fn accumulate(&mut self, request_source: Option<&str>, details: Option<&ExecDetailsV2>) {
    if is_internal(request_source) {
      return;
    }
    let Some(details) = details else {
      return;
    };
    if let Some(time) = details.time_detail_v2 {
      self.tikv_cpu_ns = self.tikv_cpu_ns.saturating_add(time.process_wall_time_ns);
    }
    if let Some(scan) = details.scan_detail_v2 {
      self.processed_key_cnt = self
        .processed_key_cnt
        .saturating_add(scan.processed_versions);
      self.processed_byte_cnt = self
        .processed_byte_cnt
        .saturating_add(scan.processed_versions_size);
    }
    if let Some(write) = details.write_detail {
      self.tikv_cpu_ns = self.tikv_cpu_ns.saturating_add(write.process_nanos);
    }
  }

  /// Records value bytes of a write request.
  #[inline]
  pub fn add_write_bytes(&mut self, byte_cnt: usize) {
    self.write_byte_cnt = self
      .write_byte_cnt
      .saturating_add(u64::try_from(byte_cnt).unwrap_or(u64::MAX));
  }

  /// Records write bytes only when the request belongs to a tenant bill.
  #[inline]
  pub fn add_billed_write_bytes(&mut self, request_source: Option<&str>, byte_cnt: usize) {
    if is_internal(request_source) {
      return;
    }
    self.add_write_bytes(byte_cnt);
  }
}

/// Whether a metrics label marks background work.
#[inline]
pub fn is_internal(request_source: Option<&str>) -> bool {
  request_source.is_some_and(|source| source.starts_with("internal_"))
}
