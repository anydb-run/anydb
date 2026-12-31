use anydb_cluster_consensus::lease_sm::{LeaseStateMachine, host::WitnessTopoSink};
use anydb_spi_cluster::{
  DriverResult as SpiDriverResult, DropReason, Slot as SpiSlot, ValueKey as SpiValueKey,
};

pub struct NoopTopoSink;

impl WitnessTopoSink for NoopTopoSink {
  fn on_snapshot(&self, _through: SpiSlot, _state_byte: Vec<u8>) -> SpiDriverResult<()> {
    Ok(())
  }
  fn on_config_changed(&self, _slot: SpiSlot) {}
  fn on_commit(
    &self,
    _slot: SpiSlot,
    _payload: &[u8],
    _leases: &LeaseStateMachine,
  ) -> SpiDriverResult<()> {
    Ok(())
  }
  fn on_state(&self, _committed_slot: Option<SpiSlot>, _fenced: bool) {}
  fn on_proposal_dropped(&self, _key: SpiValueKey, _reason: DropReason) {}
}
