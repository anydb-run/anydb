//! Shared in-memory replay state machine for cold-restart and SPI conformance tests.

use std::collections::BTreeMap;

use anydb_spi_cluster::ConsensusEvent;

#[derive(Default, PartialEq, Eq, Debug)]
pub struct TestStateMachine {
  pub snap: Option<(u64, Vec<u8>)>,
  pub applied: BTreeMap<u64, Vec<u8>>,
}

impl TestStateMachine {
  pub fn apply_events(&mut self, events: Vec<ConsensusEvent>) {
    for ev in events {
      match ev {
        ConsensusEvent::Snapshot {
          through,
          state_byte,
        } => {
          self.snap = Some((through.0, state_byte));
          self.applied.retain(|&s, _| s > through.0);
        }
        ConsensusEvent::Commit(entry) => {
          let prev = self.applied.insert(entry.slot.0, entry.payload);
          assert!(
            prev.is_none(),
            "duplicate commit applied at slot {}",
            entry.slot.0
          );
        }
        ConsensusEvent::ConfigChanged { .. }
        | ConsensusEvent::Skip { .. }
        | ConsensusEvent::ProposalDropped { .. } => {}
      }
    }
  }
}
