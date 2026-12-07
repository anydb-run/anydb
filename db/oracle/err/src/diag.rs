//! Resolved Oracle diagnostics, catalogue binding and shared-error mapping.

use core::{error::Error as CoreError, fmt};

use anydb_base::Error as BaseError;
use anydb_sql_dialect::{DialectDiag, OracleDialect, SqlDialect};

use crate::{OraSpec, lookup_ora};

/// SQLSTATE reported when the numeric `ORA` code has no catalogue entry.
const SQLSTATE_GENERAL: &str = "HY000";

/// Fully resolved `ORA-xxxxx` diagnostic carried by a TNS error packet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OracleDiag {
  /// `ORA-xxxxx` code returned to the client.
  pub code: &'static str,
  /// Numeric `ORA` number.
  pub vendor_errno: u32,
  /// Five-character SQLSTATE.
  pub sqlstate: &'static str,
  /// Uppercase PL/SQL condition name, empty when Oracle defines none.
  pub condition: &'static str,
  /// Canonical English message.
  pub message: &'static str,
}

impl OracleDiag {
  /// Builds the diagnostic carried by one catalogue definition.
  #[must_use]
  pub const fn from_spec(spec: &'static OraSpec) -> Self {
    Self {
      code: spec.code,
      vendor_errno: spec.ora,
      sqlstate: spec.sqlstate,
      condition: spec.condition,
      message: spec.message,
    }
  }

  /// Enriches a dialect diagnostic with the catalogue SQLSTATE and condition.
  ///
  /// An `ORA` number the catalogue does not know keeps the dialect wording and
  /// falls back to the general `HY000` SQLSTATE.
  #[must_use]
  pub fn from_dialect(diag: DialectDiag) -> Self {
    let (sqlstate, condition) = lookup_ora(diag.vendor_errno)
      .map_or((SQLSTATE_GENERAL, ""), |spec| {
        (spec.sqlstate, spec.condition)
      });
    Self {
      code: diag.code,
      vendor_errno: diag.vendor_errno,
      sqlstate,
      condition,
      message: diag.message,
    }
  }

  /// Enriches an already rendered native diagnostic.
  #[must_use]
  pub fn from_native(code: &'static str, vendor_errno: u32, message: &'static str) -> Self {
    Self::from_dialect(DialectDiag {
      code,
      vendor_errno,
      message,
    })
  }
}

/// Converts a resolved diagnostic into the dialect carrier.
impl From<OracleDiag> for DialectDiag {
  fn from(diag: OracleDiag) -> Self {
    Self {
      code: diag.code,
      vendor_errno: diag.vendor_errno,
      message: diag.message,
    }
  }
}

/// One catalogue failure with an optional message override.
///
/// The PL/SQL runtime raises predefined conditions through [`OracleErr::new`]
/// and user application errors through [`OracleErr::with_text`], so the wire
/// code, SQLSTATE and condition always come from the same catalogue row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OracleErr {
  /// Catalogue definition this failure raises.
  pub spec: &'static OraSpec,
  /// Message override; empty selects the catalogue message.
  pub text: &'static str,
}

impl OracleErr {
  /// Binds one catalogue definition to its canonical message.
  #[must_use]
  pub const fn new(spec: &'static OraSpec) -> Self {
    Self { spec, text: "" }
  }

  /// Binds one catalogue definition to an explicit message.
  #[must_use]
  pub const fn with_text(spec: &'static OraSpec, text: &'static str) -> Self {
    Self { spec, text }
  }

  /// `ORA-xxxxx` code returned to the client.
  #[must_use]
  pub const fn code(&self) -> &'static str {
    self.spec.code
  }

  /// Numeric `ORA` number.
  #[must_use]
  pub const fn vendor_errno(&self) -> u32 {
    self.spec.ora
  }

  /// Five-character SQLSTATE.
  #[must_use]
  pub const fn sqlstate(&self) -> &'static str {
    self.spec.sqlstate
  }

  /// Uppercase PL/SQL condition name, empty when Oracle defines none.
  #[must_use]
  pub const fn condition(&self) -> &'static str {
    self.spec.condition
  }

  /// Explicit message, or the catalogue message when no override was given.
  #[must_use]
  pub const fn message(&self) -> &'static str {
    if self.text.is_empty() {
      self.spec.message
    } else {
      self.text
    }
  }

  /// Fully resolved diagnostic for this failure.
  #[must_use]
  pub const fn diag(&self) -> OracleDiag {
    OracleDiag {
      code: self.spec.code,
      vendor_errno: self.spec.ora,
      sqlstate: self.spec.sqlstate,
      condition: self.spec.condition,
      message: self.message(),
    }
  }
}

impl fmt::Display for OracleErr {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "{}: {}", self.code(), self.message())
  }
}

impl CoreError for OracleErr {}

/// Renders the canonical `ORA-xxxxx` spelling of one numeric code.
#[must_use]
pub fn format_ora_code(ora: u32) -> String {
  format!("ORA-{ora:05}")
}

/// Maps a shared engine failure onto the Oracle dialect diagnostic.
#[must_use]
pub fn map_base_error(err: &BaseError) -> OracleDiag {
  OracleDiag::from_dialect(OracleDialect::map_error(err))
}
