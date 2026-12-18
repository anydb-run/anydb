//! Database resource directory and retirement records.

use anydb_base::{DatabaseId, EngineKind, OrgId, RoleId, Tso, UserId};
use hipstr::LocalHipStr;

use crate::{codec, error::Result};

/// Locator record of one provisioned database indexed by `(org, db_id)`.
///
/// The record reuses the install handoff for physical identifiers and only
/// keeps the fields needed to locate, reclaim and display the resource.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DbResource {
  /// Org owning the resource.
  pub org_id: OrgId,
  /// Stable database identifier.
  pub db_id: DatabaseId,
  /// Request namespace that owns the display name.
  pub namespace: u64,
  /// Engine that owns the physical database.
  pub engine: EngineKind,
  /// Current display name.
  pub name: LocalHipStr<'static>,
  /// Provision generation matching the install handoff token.
  pub generation: u64,
  /// Retire timestamp; `None` means the resource is still active.
  pub retired_at: Option<Tso>,
}

impl DbResource {
  /// Whether the resource has started retiring.
  #[inline]
  pub const fn is_retired(&self) -> bool {
    self.retired_at.is_some()
  }

  /// Encodes the resource record.
  pub fn encode(&self) -> Result<Vec<u8>> {
    codec::encode_db_resource(self)
  }

  /// Decodes one resource record.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    codec::decode_db_resource(raw)
  }
}

/// Visibility state of one database resource entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DbResourceState {
  /// Install exists but the default login is not published yet.
  Unpublished,
  /// Published and currently authorized through its default login.
  Published,
  /// Published earlier but the default login is currently unavailable.
  Unavailable,
  /// Marked retired and awaiting or undergoing reclaim.
  Retired,
}

/// One database resource with its derived visibility state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DbResourceEntry {
  /// Persisted locator record.
  pub resource: DbResource,
  /// Derived state of the resource.
  pub state: DbResourceState,
}

/// One page of database resources ordered by database id.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct DbResourcePage {
  /// Resources of this page.
  pub entry_li: Vec<DbResourceEntry>,
  /// Cursor to pass as `after` for the next page.
  pub next_after: Option<DatabaseId>,
}

/// Cursor of one global billing resource page ordered by `(org, db_id)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct BillingCursor {
  /// Organization owning the next resource.
  pub org_id: OrgId,
  /// Database identifier of the next resource.
  pub db_id: DatabaseId,
}

/// One database resource joined with its immutable reservation and install
/// identity for trusted usage publication. Includes retiring resources.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BillingResource {
  /// Organization owning the resource.
  pub org_id: OrgId,
  /// Organization routing name.
  pub org_name: LocalHipStr<'static>,
  /// Stable database identifier.
  pub db_id: DatabaseId,
  /// Engine owning the physical database.
  pub engine: EngineKind,
  /// Current display name.
  pub name: LocalHipStr<'static>,
  /// Request namespace that owns the display name.
  pub namespace: u64,
  /// Trusted upstream source.
  pub source: u64,
  /// Upstream binding that resolved to the organization.
  pub binding: u64,
  /// Immutable provision ticket.
  pub ticket: u64,
  /// Provision generation matching the install handoff token.
  pub generation: u64,
  /// Stable user identifier of the database owner.
  pub user_id: UserId,
  /// Default login role identifier.
  pub role_id: RoleId,
  /// Whether retirement has started for this generation.
  pub retired: bool,
}

/// One page of `BillingResource` entries ordered by `(org, db_id)`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct BillingResourcePage {
  /// Resources of this page.
  pub entry_li: Vec<BillingResource>,
  /// Cursor for the next page.
  pub next_after: Option<BillingCursor>,
}

/// Listing visibility for the database directory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DbResourceVisibility {
  /// Every resource record including unpublished and retiring rows.
  All,
  /// Only resources published and currently authorized for ordinary users.
  Published,
}

/// Durable progress phase of one database retirement task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum DbRetirePhase {
  /// Disable login, terminate sessions and collect final usage.
  Prepare = 0,
  /// Reclaim business data in bounded batches.
  Cleanup = 1,
  /// Remove the directory rows and keep the ticket tombstone.
  Directory = 2,
}

impl DbRetirePhase {
  /// Raw discriminant stored in the task record.
  #[inline]
  pub const fn as_u8(self) -> u8 {
    self as u8
  }

  /// Decodes a raw discriminant.
  pub const fn from_u8(raw: u8) -> Option<Self> {
    match raw {
      0 => Some(Self::Prepare),
      1 => Some(Self::Cleanup),
      2 => Some(Self::Directory),
      _ => None,
    }
  }
}

/// One durable database retirement task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DbRetireTask {
  /// Org owning the retiring resource.
  pub org_id: OrgId,
  /// Engine owning the physical database.
  pub engine: EngineKind,
  /// Stable database identifier.
  pub db_id: DatabaseId,
  /// Provision generation of the retired resource.
  pub generation: u64,
  /// Last durable phase.
  pub phase: DbRetirePhase,
  /// Opaque resume cursor of the next cleanup batch.
  pub cursor: Vec<u8>,
}

impl DbRetireTask {
  /// Encodes the retirement task.
  pub fn encode(&self) -> Result<Vec<u8>> {
    codec::encode_db_retire(self)
  }

  /// Decodes one retirement task.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    codec::decode_db_retire(raw)
  }
}
