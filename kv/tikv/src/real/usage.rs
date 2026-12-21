//! Read/write usage accounting methods for the real TiKV client.

use anydb_kv_proto::kvrpcpb::{self, ExecDetailLite};

use super::TiKvClient;
use crate::usage::{RpcUsage, is_internal};

impl TiKvClient {
  /// Billing counters accumulated since the client was created.
  #[inline]
  pub fn usage(&self) -> RpcUsage {
    self.usage.get()
  }

  /// Billing counters since the previous call, resetting them.
  #[inline]
  pub fn take_usage(&self) -> RpcUsage {
    self.usage.take()
  }

  /// Billing read rows accumulated by this client since creation.
  #[inline]
  pub fn read_row_cnt(&self) -> u64 {
    self.usage.get().read_row_cnt
  }

  /// Billing read rows since the previous call, preserving other counters.
  #[inline]
  pub fn take_read_row_cnt(&self) -> u64 {
    let mut usage = self.usage.get();
    let rows = usage.read_row_cnt;
    if rows != 0 {
      usage.read_row_cnt = 0;
      self.usage.set(usage);
    }
    rows
  }

  /// Billing read rows and processed bytes since the previous call.
  ///
  /// Write bytes and processed key counts belong to their own consumers and
  /// stay untouched in the shared counter cell.
  #[inline]
  pub fn take_read_usage(&self) -> (u64, u64) {
    let mut usage = self.usage.get();
    let taken = usage.take_read_usage();
    if taken != (0, 0) {
      self.usage.set(usage);
    }
    taken
  }

  /// Adds read rows not represented by `ExecDetailsV2`, such as scan pair
  /// fallbacks or coprocessor cache hits, to this client's response accumulator.
  pub(crate) fn record_extra_read_rows(
    &self,
    request_source: Option<&str>,
    detail: Option<&kvrpcpb::ExecDetailsV2>,
    cache_keys_read: u64,
    fallback_rows: u64,
  ) {
    if is_internal(request_source) {
      return;
    }
    let has_scan_detail = detail.is_some_and(|detail| detail.scan_detail_v2.is_some());
    let rows = if has_scan_detail {
      cache_keys_read
    } else {
      fallback_rows.saturating_add(cache_keys_read)
    };
    if rows == 0 {
      return;
    }
    let mut usage = self.usage.get();
    usage.add_read_rows(rows);
    self.usage.set(usage);
  }

  /// Adds read rows from one lightweight point-read execution detail.
  pub(super) fn record_extra_read_rows_lite(
    &self,
    request_source: Option<&str>,
    detail: Option<&ExecDetailLite>,
    cache_keys_read: u64,
    fallback_rows: u64,
  ) {
    if is_internal(request_source) {
      return;
    }
    let has_scan_detail = detail.is_some_and(|detail| detail.has_scan_detail);
    let rows = if has_scan_detail {
      cache_keys_read
    } else {
      fallback_rows.saturating_add(cache_keys_read)
    };
    if rows == 0 {
      return;
    }
    let mut usage = self.usage.get();
    usage.add_read_rows(rows);
    self.usage.set(usage);
  }

  /// Folds one lightweight point-read execution detail into the counters.
  pub(super) fn record_usage_lite(
    &self,
    request_source: Option<&str>,
    detail: Option<&ExecDetailLite>,
  ) {
    let mut usage = self.usage.get();
    usage.accumulate_lite(request_source, detail);
    self.usage.set(usage);
  }

  /// Folds one response's execution details into the client counters.
  pub(super) fn record_usage(
    &self,
    request_source: Option<&str>,
    detail: Option<&kvrpcpb::ExecDetailsV2>,
  ) {
    let mut usage = self.usage.get();
    usage.accumulate(request_source, detail);
    self.usage.set(usage);
  }

  /// Folds response details and written payload bytes into the counters.
  pub(super) fn record_write(
    &self,
    request_source: Option<&str>,
    detail: Option<&kvrpcpb::ExecDetailsV2>,
  ) {
    self.record_usage(request_source, detail);
  }

  /// Records value bytes of one write request.
  ///
  /// Background work labelled `internal_*` never contributes to an org bill.
  pub(super) fn record_write_byte(&self, request_source: Option<&str>, byte_cnt: usize) {
    let mut usage = self.usage.get();
    usage.add_billed_write_byte(request_source, byte_cnt);
    self.usage.set(usage);
  }

  /// Merges a completed batch's usage into the client counters.
  pub(super) fn add_usage(&self, usage: RpcUsage) {
    if usage.is_zero() {
      return;
    }
    let mut current = self.usage.get();
    current.add(usage);
    self.usage.set(current);
  }
}
