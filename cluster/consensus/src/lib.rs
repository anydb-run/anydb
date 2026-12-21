//! Sans-IO QuePaxa witness-group consensus engine.

mod error;
mod msg;
mod proposal;
mod proposer;
mod register;
mod replica;

pub use error::{ConsensusErr, ConsensusResult};
pub use msg::{Envelope, Msg};
pub use proposal::{FIRST_STEP, LEADER_PRIORITY, MAX_STEP, PriorityRng, Proposal, Slot, Step, ValueKey};
pub use proposer::{Progress, ProposerRole, Reply, SlotProposer};
pub use register::{Register, Summary};
pub use replica::{Action, ConsensusCfg, Input, MAX_WITNESS_MEMBER, Replica, Snapshot};
