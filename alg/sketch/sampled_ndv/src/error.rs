use thiserror::Error;

/// Invalid snapshot of an adaptive distinct counter.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Error)]
pub enum Error {
  #[error("sample mask must consist of contiguous low bits")]
  Mask,
  #[error("sample exceeds capacity")]
  Capacity,
  #[error("duplicate or unsampled hash")]
  Hash,
}
