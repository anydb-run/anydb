//! Coordinator-level constructors for cross-request snapshot readers.

use std::collections::BTreeMap;

use hio_rpc::RpcConn;
use hio_trait::UdpDriver;
use hlc_clock::{HlcTs, WallClock};

use super::{LATEST, ReaderLeaseSnapshot, SnapshotReader};
use crate::{ClusterTxnCoord, KvLocalStore, KvRpcErr, proto_reader::KvCoverageMember};

impl<
  D: UdpDriver + 'static,
  S: KvLocalStore + 'static,
  W: WallClock + 'static,
  C: RpcConn + 'static,
> ClusterTxnCoord<D, S, W, C>
{
  /// Opens a cross-request historical reader pinned by bounded server-side reader leases.
  pub fn open_reader(
    &self,
    read_ts: HlcTs,
    ttl_ms: u64,
  ) -> Result<SnapshotReader<'_, D, S, W, C>, KvRpcErr> {
    self.open_reader_with_member(read_ts, ttl_ms, self.coverage_member)
  }

  /// Opens a cross-request historical reader with an explicit [`KvCoverageMember`] identity.
  pub fn open_reader_with_member(
    &self,
    read_ts: HlcTs,
    ttl_ms: u64,
    member: KvCoverageMember,
  ) -> Result<SnapshotReader<'_, D, S, W, C>, KvRpcErr> {
    if read_ts != LATEST && ttl_ms == 0 {
      return Err(KvRpcErr::Internal("reader ttl_ms must be > 0".into()));
    }
    Ok(SnapshotReader {
      coord: self,
      read_ts,
      ttl_ms,
      member,
      reader_id: self.alloc_reader_id(),
      lease_map: BTreeMap::new(),
      invalidated: false,
      last_renew_ms: self.now_ms.get(),
    })
  }

  /// Reopens a historical reader over `snapshot`, keeping its reader identity and active leases.
  ///
  /// An unbound snapshot from [`ReaderLeaseSnapshot::new`] receives a fresh identity and the
  /// coordinator's coverage member.
  pub fn open_reader_resumed(
    &self,
    snapshot: ReaderLeaseSnapshot,
  ) -> Result<SnapshotReader<'_, D, S, W, C>, KvRpcErr> {
    if snapshot.read_ts != LATEST && snapshot.ttl_ms == 0 {
      return Err(KvRpcErr::Internal("reader ttl_ms must be > 0".into()));
    }
    if snapshot.reader_id == 0 && !snapshot.active_map.is_empty() {
      return Err(KvRpcErr::Internal(
        "unbound reader snapshot cannot carry active leases".into(),
      ));
    }
    let now_ms = self.now_ms.get();
    let unbound = snapshot.reader_id == 0;
    let reader_id = if unbound {
      self.alloc_reader_id()
    } else {
      snapshot.reader_id
    };
    let member = if unbound {
      self.coverage_member
    } else {
      snapshot.member
    };
    let last_renew_ms = if snapshot.last_renew_ms == 0 && snapshot.active_map.is_empty() {
      now_ms
    } else {
      snapshot.last_renew_ms
    };
    Ok(SnapshotReader {
      coord: self,
      read_ts: snapshot.read_ts,
      ttl_ms: snapshot.ttl_ms,
      member,
      reader_id,
      lease_map: snapshot.active_map.into_iter().collect(),
      invalidated: snapshot.invalidated,
      last_renew_ms,
    })
  }
}
