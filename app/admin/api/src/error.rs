use std::{io, result};

use thiserror::Error;

#[derive(Debug, Error)]
pub enum Error {
  #[error(transparent)]
  Io(#[from] io::Error),
  #[error(transparent)]
  Valkey(#[from] hivk::Error),
  #[error(transparent)]
  Json(#[from] sonic_rs::Error),
  #[error("a username and password are required")]
  Credential,
  #[error("unknown or invalid CPU group")]
  Group,
  #[error("CPU budget must be a positive number of milliseconds")]
  Budget,
  #[error("group not granted to this tenant")]
  NotGranted,
  #[error("invalid usage snapshot or database key")]
  Snapshot,
  #[error("different usage snapshots carry the same timestamp")]
  Conflict,
  #[error("cumulative CPU or storage duration decreased")]
  Regression,
}

pub type Result<T> = result::Result<T, Error>;
