#![forbid(unsafe_code)]
//! Durable witness-group consensus driver and `hio_rpc` network layer wrapping `quepaxa_io`.

mod codec;
mod dedup;
mod driver;
mod error;
mod net;
mod proto;
mod snap;
mod spi;
mod store;

pub use codec::{WireProposal, WireValueKey, decode_checkpoint, decode_wal_stream, encode_frame};
pub use driver::{CommittedEntry, StepOut, WitnessDriver};
pub use error::{DriverErr, DriverResult};
pub use net::{WitnessNetCfg, WitnessNetStats, WitnessNode};
pub use proto::{
  ERR_BAD_REQUEST, ERR_NO_SNAPSHOT, ERR_SNAPSHOT_BUDGET, ERR_WITNESS_INTERNAL, EnvelopeAck,
  EnvelopeMsg, M_ENVELOPE, M_SNAP_STREAM, SVC_WITNESS, SnapChunkMsg, SnapCreditMsg, SnapEndMsg,
  SnapStreamMeta, SnapStreamReq, WireMsg, WireSummary, envelope_from_wire, envelope_to_wire,
  slice_catchup_envelope,
};
pub use quepaxa_io::{
  Action, ConsensusCfg, ConsensusErr, DropReason, Envelope, Input, Msg, PersistId, PersistMode,
  PersistRecord, Proposal, Register, Replica, Slot, Snapshot, Summary, ValueKey,
};
pub use snap::SnapBudget;
pub use spi::SpiConsensusDriver;
pub use store::{CrashPoint, CrashableMemLog, DurableLog, FsDurableLog, HioFsDurableLog};
