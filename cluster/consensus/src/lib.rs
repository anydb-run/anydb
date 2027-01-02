#![forbid(unsafe_code)]
//! Durable witness-group consensus driver and `hio_rpc` network layer wrapping `quepaxa_io`.

mod codec;
mod dedup;
mod driver;
mod error;
pub mod lease_sm;
mod net;
mod proto;
mod snap;
mod snap_budget;
mod spi;
mod spool;
mod store;

pub use codec::{
  DecodedWalStream, FrameSpec, WAL_FRAME_HEADER_LEN, WalFrameHeader, WalIdentity, WireProposal,
  WireValueKey, decode_checkpoint_with, decode_wal_stream_with, encode_wal_frame,
  inspect_frame_identity,
};
pub use driver::{CommittedEntry, StepOut, WitnessDriver};
pub use error::{DriverErr, DriverResult};
pub use net::{
  PlainWitnessTransport, ProposeOutcome, WitnessNetCfg, WitnessNetStats, WitnessNode,
  WitnessStreamExtHandler, WitnessTransport,
};
pub use proto::{
  ERR_BAD_REQUEST, ERR_NO_SNAPSHOT, ERR_SNAPSHOT_BUDGET, ERR_WITNESS_INTERNAL, EnvelopeAck,
  EnvelopeMsg, M_ENVELOPE, M_SNAP_STREAM, SVC_WITNESS, SnapChunkMsg, SnapCreditMsg, SnapEndMsg,
  SnapStreamMeta, SnapStreamReq, WireMsg, WireSummary, envelope_from_wire, envelope_to_wire,
};
pub use snap_budget::{SnapAdmissionGuard, SnapBudget, SnapBudgetGuard};
pub use spi::SpiConsensusDriver;
pub use spool::{
  FsSnapSpoolFile, FsSnapSpoolReader, FsSnapSpoolStore, SnapSpoolReader, SnapSpoolStore,
};
#[cfg(feature = "test-hooks")]
pub use store::FsDurableLog;
pub use store::{
  DurableLog, FsSnapReader, FsSnapStore, HioFsDurableLog, SnapPayloadReader, SnapPayloadStore,
  verify_records_snapshots,
};
