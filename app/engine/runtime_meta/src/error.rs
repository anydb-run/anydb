//! Lightweight runtime configuration and node-identity errors.

use core::{mem::size_of, result};

use anydb_base::AutoIdCfgErr;
use thiserror::Error;

/// Result alias of `anydb_runtime_meta`.
pub type Result<T> = result::Result<T, Error>;

/// Structured peer listener and endpoint configuration failure.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum PeerEndpointErr {
  /// `peer_listen_li` was declared as an empty list.
  #[error("node.nt peer_listen_li must not be empty")]
  PeerListenLiEmpty,
  /// `peer_listen_li` contains duplicate socket addresses.
  #[error("node.nt peer_listen_li duplicate addr")]
  PeerListenLiDuplicate,
  /// `advertise_endpoint_li` was declared as an empty list.
  #[error("node.nt advertise_endpoint_li must not be empty")]
  AdvertiseEndpointLiEmpty,
  /// An endpoint plane list was declared as empty.
  #[error("endpoint planes must not be empty")]
  EndpointPlanesEmpty,
  /// An endpoint plane label is not recognized.
  #[error("unknown endpoint plane `{0}`")]
  UnknownPlane(Box<str>),
  /// An endpoint `net_class` label is neither private nor public.
  #[error("unknown endpoint net_class `{0}`")]
  UnknownNetClass(Box<str>),
  /// A listener or endpoint is not a valid `host:port` socket address.
  #[error("invalid socket address `{0}`")]
  InvalidSocketAddr(Box<str>),
  /// An endpoint entry violates endpoint invariants.
  #[error("invalid endpoint `{addr}`: {detail}")]
  InvalidEndpoint {
    /// Declared endpoint address text.
    addr: Box<str>,
    /// Underlying endpoint invariant failure.
    detail: Box<str>,
  },
  /// The advertised endpoint set violates set invariants.
  #[error("node.nt advertise_endpoint_li is invalid: {0}")]
  InvalidEndpointSet(Box<str>),
}

/// Structured peer mTLS credential configuration failure.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum PeerMtlsErr {
  /// One configured mTLS credential path is blank.
  #[error("{scope} {field} must not be empty")]
  EmptyField {
    /// Configuration scope owning the field.
    scope: Box<str>,
    /// Credential field name.
    field: &'static str,
  },
  /// A partial mTLS credential triplet was configured.
  #[error(
    "{scope} peer mTLS configuration requires all three of peer_ca_cert, peer_cert, and peer_key"
  )]
  IncompleteTriplet {
    /// Configuration scope owning the triplet.
    scope: Box<str>,
  },
  /// All three mTLS credentials were omitted even though they are required.
  #[error("{scope} requires peer_ca_cert, peer_cert, and peer_key")]
  MissingTriplet {
    /// Configuration scope owning the triplet.
    scope: Box<str>,
  },
  /// Public advertised endpoints require the mTLS credential triplet.
  #[error(
    "node.nt with NetClass::Public endpoints requires tls.peer_ca_cert, tls.peer_cert, and tls.peer_key"
  )]
  PublicEndpointsRequireMtls,
}

/// Failure returned by configuration validation or node-id generation.
#[derive(Debug, Error)]
pub enum Error {
  /// Auto-increment cache configuration failure.
  #[error(transparent)]
  AutoId(Box<AutoIdCfgErr>),
  /// Structured peer listener or endpoint configuration failure.
  #[error(transparent)]
  PeerEndpoint(Box<PeerEndpointErr>),
  /// Structured peer mTLS configuration failure.
  #[error(transparent)]
  PeerMtls(Box<PeerMtlsErr>),
  /// Invalid configuration value.
  #[error("configuration: {0}")]
  Config(Box<String>),
  /// Runtime initialization failure.
  #[error("runtime: {0}")]
  Runtime(Box<String>),
}

impl From<AutoIdCfgErr> for Error {
  #[inline]
  fn from(err: AutoIdCfgErr) -> Self {
    Self::AutoId(Box::new(err))
  }
}

impl Error {
  /// Builds a structured peer endpoint configuration failure.
  #[must_use]
  pub fn peer_endpoint(err: PeerEndpointErr) -> Self {
    Self::PeerEndpoint(Box::new(err))
  }

  /// Builds a structured peer mTLS configuration failure.
  #[must_use]
  pub fn peer_mtls(err: PeerMtlsErr) -> Self {
    Self::PeerMtls(Box::new(err))
  }

  /// Builds an invalid-configuration failure.
  #[must_use]
  pub fn config(message: impl Into<String>) -> Self {
    Self::Config(Box::new(message.into()))
  }

  /// Builds a runtime-initialization failure.
  #[must_use]
  pub fn runtime(message: impl Into<String>) -> Self {
    Self::Runtime(Box::new(message.into()))
  }
}

const _: [(); 1] = [(); (size_of::<Error>() <= 2 * size_of::<usize>()) as usize];
