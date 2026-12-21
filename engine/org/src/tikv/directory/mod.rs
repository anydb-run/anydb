//! Shared database directory, rename and retirement state machine.
//!
//! The `(org, db_id)` resource record points to the existing install handoff
//! and is only visible to ordinary users once that handoff published its login.
//! Retiring a database freezes login on the control plane, persists a per
//! generation task, and resumes engine cleanup from the last committed batch.

mod billing;
mod listing;
mod rename;
mod retire;

pub use retire::DbRetirePage;

use anydb_base::{DatabaseId, OrgId};

/// Largest page granted by one directory listing request.
pub const DB_RESOURCE_PAGE_MAX: u32 = 256;

/// One database rename request carrying the expected generation and old name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DbRename<'a> {
  /// Org owning the database.
  pub org_id: OrgId,
  /// Stable database identifier.
  pub db_id: DatabaseId,
  /// Expected provision generation.
  pub generation: u64,
  /// Display name the caller expects to replace.
  pub old_name: &'a str,
  /// Requested new display name.
  pub new_name: &'a str,
}
