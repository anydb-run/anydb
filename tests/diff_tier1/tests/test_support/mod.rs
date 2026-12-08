//! Shared concrete error type for the differential integration tests.
//!
//! Each integration test file is a separate binary that compiles this module
//! locally, so the enum keeps one typed variant per workspace error instead of
//! erasing failures behind a dynamic error object.

use std::{
  error::Error,
  fmt::{self, Display, Formatter},
  io,
  num::ParseIntError,
  string::FromUtf8Error,
};

use anydb_pg_proto::{ProtoError, ScramError};

/// Failure raised by one differential integration test.
#[derive(Debug)]
pub enum TestError {
  /// Embedded engine failure.
  Engine(anydb::Error),
  /// Binder or planner failure.
  Plan(anydb_plan::Error),
  /// Executor failure.
  Exec(anydb_exec::Error),
  /// TiKV client failure.
  Kv(anydb_kv::KvError),
  /// Catalog failure.
  Catalog(anydb_catalog::Error),
  /// Tenant control-plane failure.
  Tenant(anydb_tenant::Error),
  /// Auto-id allocator failure.
  AutoId(anydb_autoid::AutoIdErr),
  /// PostgreSQL protocol failure.
  Proto(ProtoError),
  /// PostgreSQL SCRAM failure.
  Scram(ScramError),
  /// Shared network failure.
  Net(anydb_net::Error),
  /// PostgreSQL network failure.
  PgNet(anydb_pg_net::Error),
  /// Standard IO failure.
  Io(io::Error),
  /// Invalid UTF-8 text.
  Utf8(FromUtf8Error),
  /// Invalid integer text.
  ParseInt(ParseIntError),
  /// Differential helper failure.
  Suite(anydb_diff_tier1::TestError),
  /// Free-form test message.
  Message(String),
}

impl Display for TestError {
  fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
    match self {
      Self::Engine(err) => write!(f, "{err}"),
      Self::Plan(err) => write!(f, "{err}"),
      Self::Exec(err) => write!(f, "{err}"),
      Self::Kv(err) => write!(f, "{err}"),
      Self::Catalog(err) => write!(f, "{err}"),
      Self::Tenant(err) => write!(f, "{err}"),
      Self::AutoId(err) => write!(f, "{err}"),
      Self::Proto(err) => write!(f, "{err}"),
      Self::Scram(err) => write!(f, "{err}"),
      Self::Net(err) => write!(f, "{err}"),
      Self::PgNet(err) => write!(f, "{err}"),
      Self::Io(err) => write!(f, "{err}"),
      Self::Utf8(err) => write!(f, "{err}"),
      Self::ParseInt(err) => write!(f, "{err}"),
      Self::Suite(err) => write!(f, "{err}"),
      Self::Message(message) => f.write_str(message),
    }
  }
}

impl Error for TestError {}

impl From<anydb::Error> for TestError {
  fn from(err: anydb::Error) -> Self {
    Self::Engine(err)
  }
}

impl From<anydb_plan::Error> for TestError {
  fn from(err: anydb_plan::Error) -> Self {
    Self::Plan(err)
  }
}

impl From<anydb_exec::Error> for TestError {
  fn from(err: anydb_exec::Error) -> Self {
    Self::Exec(err)
  }
}

impl From<anydb_kv::KvError> for TestError {
  fn from(err: anydb_kv::KvError) -> Self {
    Self::Kv(err)
  }
}

impl From<anydb_catalog::Error> for TestError {
  fn from(err: anydb_catalog::Error) -> Self {
    Self::Catalog(err)
  }
}

impl From<anydb_tenant::Error> for TestError {
  fn from(err: anydb_tenant::Error) -> Self {
    Self::Tenant(err)
  }
}

impl From<anydb_autoid::AutoIdErr> for TestError {
  fn from(err: anydb_autoid::AutoIdErr) -> Self {
    Self::AutoId(err)
  }
}

impl From<ProtoError> for TestError {
  fn from(err: ProtoError) -> Self {
    Self::Proto(err)
  }
}

impl From<ScramError> for TestError {
  fn from(err: ScramError) -> Self {
    Self::Scram(err)
  }
}

impl From<anydb_net::Error> for TestError {
  fn from(err: anydb_net::Error) -> Self {
    Self::Net(err)
  }
}

impl From<anydb_pg_net::Error> for TestError {
  fn from(err: anydb_pg_net::Error) -> Self {
    Self::PgNet(err)
  }
}

impl From<io::Error> for TestError {
  fn from(err: io::Error) -> Self {
    Self::Io(err)
  }
}

impl From<FromUtf8Error> for TestError {
  fn from(err: FromUtf8Error) -> Self {
    Self::Utf8(err)
  }
}

impl From<ParseIntError> for TestError {
  fn from(err: ParseIntError) -> Self {
    Self::ParseInt(err)
  }
}

impl From<anydb_diff_tier1::TestError> for TestError {
  fn from(err: anydb_diff_tier1::TestError) -> Self {
    Self::Suite(err)
  }
}

impl From<String> for TestError {
  fn from(message: String) -> Self {
    Self::Message(message)
  }
}

impl From<&'static str> for TestError {
  fn from(message: &'static str) -> Self {
    Self::Message(message.to_owned())
  }
}
