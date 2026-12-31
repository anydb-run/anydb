//! `icode` wire messages for cross-request reader lease registration, renewal, release, and leased snapshot reads.

#[cfg(feature = "server")]
use hlc_clock::HlcTs;

use crate::proto::{KvTxnBatchGetItem, KvTxnBatchGetLock};

/// Coverage member identity carried on reader registration and lease messages.
#[derive(Debug, Clone, Copy, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvCoverageMember {
  /// Cluster node hosting this reader member.
  pub node_id: u64,
  /// Execution core identifier on `node_id`.
  pub core_id: u32,
  /// Logical keyspace served through the shard.
  pub keyspace_id: u32,
}

impl KvCoverageMember {
  /// Converts from `anydb_kv_shard::CoverageMember`.
  #[cfg(feature = "server")]
  #[must_use]
  pub const fn from_shard(member: anydb_kv_shard::CoverageMember) -> Self {
    Self {
      node_id: member.node_id.0,
      core_id: member.core_id,
      keyspace_id: member.keyspace_id,
    }
  }

  /// Converts into `anydb_kv_shard::CoverageMember`.
  #[cfg(feature = "server")]
  #[must_use]
  pub const fn into_shard(self) -> anydb_kv_shard::CoverageMember {
    anydb_kv_shard::CoverageMember {
      node_id: anydb_spi_type::NodeId(self.node_id),
      core_id: self.core_id,
      keyspace_id: self.keyspace_id,
    }
  }
}

/// Active bounded-TTL reader protection lease bound to one shard incarnation and token.
#[derive(Debug, Clone, Copy, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvReaderLease {
  /// Target shard identifier.
  pub shard_id: u64,
  /// Shard ownership epoch that admitted this reader.
  pub epoch: u64,
  /// Coverage version active when this reader registered (`0` if unset).
  pub coverage_ver: u64,
  /// Caller-assigned non-zero reader identity.
  pub reader_id: u64,
  /// Monotonic unique registration token within this epoch.
  pub token: u64,
  /// Coverage member owning this reader.
  pub member: KvCoverageMember,
  /// Protected snapshot physical ms.
  pub read_ms: u64,
  /// Protected snapshot logical counter.
  pub read_log: u32,
  /// Expiration timestamp in the shard manager's monotonic clock domain.
  pub expire_ms: u64,
}

impl KvReaderLease {
  /// Converts from `anydb_kv_shard::ReaderLease`.
  #[cfg(feature = "server")]
  #[must_use]
  pub const fn from_shard(lease: anydb_kv_shard::ReaderLease) -> Self {
    Self {
      shard_id: lease.shard.0,
      epoch: lease.epoch.0,
      coverage_ver: lease.coverage_ver,
      reader_id: lease.reader_id,
      token: lease.token,
      member: KvCoverageMember::from_shard(lease.member),
      read_ms: lease.read_ts.physical_ms,
      read_log: lease.read_ts.logical,
      expire_ms: lease.expire_ms,
    }
  }

  /// Converts into `anydb_kv_shard::ReaderLease`.
  #[cfg(feature = "server")]
  #[must_use]
  pub const fn into_shard(self) -> anydb_kv_shard::ReaderLease {
    anydb_kv_shard::ReaderLease {
      shard: anydb_spi_type::ShardId(self.shard_id),
      epoch: anydb_spi_type::Epoch(self.epoch),
      coverage_ver: self.coverage_ver,
      reader_id: self.reader_id,
      token: self.token,
      member: self.member.into_shard(),
      read_ts: HlcTs::new(self.read_ms, self.read_log),
      expire_ms: self.expire_ms,
    }
  }
}

/// Request message for `M_READER_REGISTER`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvReaderRegReq {
  /// Wire protocol version (`KV_WIRE_VERSION`).
  pub wire_ver: u16,
  /// Target shard identifier.
  pub shard_id: u64,
  /// Expected shard lease epoch (`None` when uncached).
  pub epoch: Option<u64>,
  /// Caller-assigned non-zero reader identity.
  pub reader_id: u64,
  /// Coverage member owning this reader.
  pub member: KvCoverageMember,
  /// Protected snapshot physical ms.
  pub read_ms: u64,
  /// Protected snapshot logical counter.
  pub read_log: u32,
  /// Lease duration in milliseconds (`> 0`).
  pub ttl_ms: u64,
}

/// Request message for `M_READER_RENEW`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvReaderRenewReq {
  /// Wire protocol version (`KV_WIRE_VERSION`).
  pub wire_ver: u16,
  /// Existing active reader lease to renew.
  pub lease: KvReaderLease,
  /// New lease duration in milliseconds (`> 0`).
  pub ttl_ms: u64,
}

/// Request message for `M_READER_RELEASE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvReaderReleaseReq {
  /// Wire protocol version (`KV_WIRE_VERSION`).
  pub wire_ver: u16,
  /// Active reader lease to release.
  pub lease: KvReaderLease,
}

/// Request message for `M_READER_REPORT_SAFE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvMemberSafeReportReq {
  /// Wire protocol version (`KV_WIRE_VERSION`).
  pub wire_ver: u16,
  /// Target shard identifier.
  pub shard_id: u64,
  /// Expected shard ownership epoch (`None` when uncached).
  pub epoch: Option<u64>,
  /// Reporting coverage member identity.
  pub member: KvCoverageMember,
  /// Coverage version under which the report was collected.
  pub coverage_ver: u64,
  /// Whether `oldest_active_ms`/`oldest_active_log` carry a live snapshot pin.
  pub has_oldest_active: bool,
  /// Oldest active snapshot physical ms when present.
  pub oldest_active_ms: u64,
  /// Oldest active snapshot logical counter when present.
  pub oldest_active_log: u32,
  /// Safe upper timestamp physical ms observed by the reporter.
  pub safe_upper_ms: u64,
  /// Safe upper timestamp logical counter observed by the reporter.
  pub safe_upper_log: u32,
  /// Validity window of this report in milliseconds (`> 0`).
  pub ttl_ms: u64,
}

/// Response message for `M_READER_REPORT_SAFE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvMemberSafeReportResp {
  /// Whether the report was accepted by the shard owner.
  pub accepted: bool,
  /// Authoritative active coverage version on the shard owner when known (`0` if unset).
  pub coverage_ver: u64,
}

impl KvMemberSafeReportReq {
  /// Converts from `anydb_kv_shard::MemberSafeReport`.
  #[cfg(feature = "server")]
  #[must_use]
  pub fn from_shard(
    shard: anydb_spi_type::ShardId,
    epoch: anydb_spi_type::Epoch,
    report: anydb_kv_shard::MemberSafeReport,
  ) -> Self {
    let (has_oldest_active, oldest_active_ms, oldest_active_log) = match report.oldest_active_ts {
      Some(ts) => (true, ts.physical_ms, ts.logical),
      None => (false, 0, 0),
    };
    Self {
      wire_ver: 0,
      shard_id: shard.0,
      epoch: Some(epoch.0),
      member: KvCoverageMember::from_shard(report.member),
      coverage_ver: report.coverage_ver,
      has_oldest_active,
      oldest_active_ms,
      oldest_active_log,
      safe_upper_ms: report.safe_upper_ts.physical_ms,
      safe_upper_log: report.safe_upper_ts.logical,
      ttl_ms: report.ttl_ms,
    }
  }

  /// Converts into `anydb_kv_shard::MemberSafeReport`; the owner stamps `observed_at_ms`.
  #[cfg(feature = "server")]
  #[must_use]
  pub const fn into_shard_report(
    self,
    owner_epoch: anydb_spi_type::Epoch,
  ) -> anydb_kv_shard::MemberSafeReport {
    let oldest_active_ts = if self.has_oldest_active {
      Some(HlcTs::new(self.oldest_active_ms, self.oldest_active_log))
    } else {
      None
    };
    anydb_kv_shard::MemberSafeReport {
      member: self.member.into_shard(),
      owner_epoch,
      coverage_ver: self.coverage_ver,
      oldest_active_ts,
      safe_upper_ts: HlcTs::new(self.safe_upper_ms, self.safe_upper_log),
      observed_at_ms: 0,
      ttl_ms: self.ttl_ms,
    }
  }
}

/// Request message for `M_TXN_GET_LEASED`.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvTxnGetLeasedReq {
  /// Wire protocol version (`KV_WIRE_VERSION`).
  pub wire_ver: u16,
  /// Registered reader lease protecting `read_ts`.
  pub lease: KvReaderLease,
  /// Key bytes.
  pub key: Vec<u8>,
}

/// Request message for `M_TXN_BATCH_GET_LEASED`.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvTxnBatchGetLeasedReq {
  /// Wire protocol version (`KV_WIRE_VERSION`).
  pub wire_ver: u16,
  /// Registered reader lease protecting `read_ts` and the target shard epoch.
  pub lease: KvReaderLease,
  /// Key bytes in request slot order.
  pub key_li: Vec<Vec<u8>>,
}

/// Response message for `M_TXN_BATCH_GET_LEASED`.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvTxnBatchGetLeasedResp {
  /// Unlocked key outcomes indexed by request slot.
  pub item_li: Vec<KvTxnBatchGetItem>,
  /// Blocked keys with lock metadata indexed by request slot.
  pub lock_li: Vec<KvTxnBatchGetLock>,
}

/// Request message for `M_TXN_SCAN_LEASED`.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvTxnScanLeasedReq {
  /// Wire protocol version (`KV_WIRE_VERSION`).
  pub wire_ver: u16,
  /// Registered reader lease protecting `read_ts`.
  pub lease: KvReaderLease,
  /// Inclusive lower bound.
  pub start: Vec<u8>,
  /// Exclusive upper bound (empty means unbounded).
  pub end: Vec<u8>,
  /// Scan descending when `true`.
  pub reverse: bool,
  /// Return visible keys with empty values so delete paths never materialize values.
  pub key_only: bool,
  /// Maximum logical rows returned.
  pub limit: u32,
}
