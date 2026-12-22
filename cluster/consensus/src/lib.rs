//! Durable witness-group consensus driver wrapping `quepaxa_io`.

mod codec;
mod driver;
mod error;
mod store;

pub use codec::{decode_checkpoint, decode_wal_stream, encode_frame};
pub use driver::{CommittedEntry, StepOut, WitnessDriver};
pub use error::{DriverErr, DriverResult};
pub use quepaxa_io::{
  Action, ConsensusCfg, ConsensusErr, Envelope, Input, Msg, PersistId, PersistMode, PersistRecord,
  Proposal, Register, Replica, Slot, Snapshot, ValueKey,
};
pub use store::{CrashPoint, CrashableMemLog, DurableLog, FsDurableLog};
