//! Shared helpers for IF275 read ceiling recovery tests.

use core::error::Error;

use anydb_kv_shard::{CoverageMember, MemberSafeReport, ShardErr};
use anydb_mock_cluster::{MemConsensusCluster, MemConsensusDriver};
use anydb_spi_cluster::{ConsensusDriver, ConsensusEvent, DriverResult, ProposalTicket, Slot};
use anydb_spi_type::{Epoch, HlcTs, NodeId};

pub(super) struct AutoPumpDriver {
  pub(super) cluster: MemConsensusCluster,
  pub(super) inner: MemConsensusDriver,
}

impl ConsensusDriver for AutoPumpDriver {
  async fn propose(&mut self, payload: &[u8]) -> DriverResult<ProposalTicket> {
    let ticket = self.inner.propose(payload).await?;
    self.cluster.pump();
    Ok(ticket)
  }

  fn drain_events(&mut self) -> Vec<ConsensusEvent> {
    self.cluster.pump();
    self.inner.drain_events()
  }

  fn committed_slot(&self) -> Option<Slot> {
    self.inner.committed_slot()
  }

  async fn compact_through(&mut self, through: Slot, state_byte: &[u8]) -> DriverResult<()> {
    self.inner.compact_through(through, state_byte).await
  }

  fn fence(&mut self) {
    self.inner.fence();
  }

  fn is_fenced(&self) -> bool {
    self.inner.is_fenced()
  }
}

pub(super) fn read_protection_reason(err: ShardErr) -> Result<String, Box<dyn Error>> {
  match err {
    ShardErr::ReadProtection { reason, .. } => Ok(reason.into()),
    other => Err(format!("expected ReadProtection, got {other:?}").into()),
  }
}

pub(super) fn member(node: u64) -> CoverageMember {
  CoverageMember {
    node_id: NodeId(node),
    core_id: 0,
    keyspace_id: 1,
  }
}

pub(super) fn floor_report(
  m: CoverageMember,
  epoch: Epoch,
  ver: u64,
  safe_ms: u64,
  observed_at_ms: u64,
) -> MemberSafeReport {
  MemberSafeReport {
    member: m,
    owner_epoch: epoch,
    coverage_ver: ver,
    oldest_active_ts: None,
    safe_upper_ts: HlcTs::new(safe_ms, 0),
    observed_at_ms,
    ttl_ms: 500,
  }
}

pub(super) fn ceiling_of(data: &[u8]) -> Result<HlcTs, Box<dyn Error>> {
  assert_eq!(&data[..4], b"ARG3");
  assert_eq!(data.len(), 84);
  Ok(HlcTs::new(u64::from_be_bytes(data[32..40].try_into()?), 0))
}
