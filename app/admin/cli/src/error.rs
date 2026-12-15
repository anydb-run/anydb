use std::{io, result};

use anydb_admin::error::Error as AdminError;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum Error {
  #[error("set {0} to a nonempty password")]
  Password(&'static str),
  #[error("missing command or argument")]
  Argument,
  #[error(transparent)]
  Api(#[from] AdminError),
  #[error(transparent)]
  Tls(#[from] rustls::Error),
  #[error(transparent)]
  Json(#[from] sonic_rs::Error),
  #[error(transparent)]
  Io(#[from] io::Error),
}

pub type Result<T> = result::Result<T, Error>;
