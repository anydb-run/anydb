use thiserror::Error;

#[derive(Error, Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
  #[error("expected finite ordered bucket bounds with positive counts")]
  InvalidBucket,
  #[error("histogram mass exceeds u64")]
  Overflow,
}
