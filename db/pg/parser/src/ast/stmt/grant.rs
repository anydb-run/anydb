//! Grant and revoke targets, membership options and object privileges.

use crate::{
  ast::{NodeList, alter::DropBehavior},
  span::Span,
};

/// Column-scoped privilege entry parsed from `GRANT priv (col, ...)` / `REVOKE priv (col, ...)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColPrivilege {
  /// Raw privilege keyword text (e.g. `REFERENCES`, `SELECT`, `ALL`).
  pub privilege: String,
  /// Target column names in declaration order.
  pub col_li: Vec<String>,
}

/// `GRANT` or `REVOKE` statement.
#[derive(Debug, Clone)]
pub struct GrantStmt {
  /// Whether this is a `REVOKE`.
  pub revoke: bool,
  /// Granted table/object-level privileges or roles.
  pub privilege_li: NodeList,
  /// Column-scoped privileges with parenthesized column lists.
  pub col_privilege_li: Vec<ColPrivilege>,
  /// Structured privilege set built from `privilege_li`.
  pub privilege_set: PrivilegeSet,
  /// Optional object kind after `ON`.
  pub object: Option<GrantObject>,
  /// Schema-wide family of `ALL TABLES/SEQUENCES/FUNCTIONS/ROUTINES IN SCHEMA`.
  pub all_in_schema: Option<GrantFamily>,
  /// Object names; the schema names for `ALL ... IN SCHEMA`.
  pub object_li: NodeList,
  /// Grantees.
  pub role_li: NodeList,
  /// `WITH GRANT OPTION` or `GRANT OPTION FOR`.
  pub grant_option: bool,
  /// Role membership options, distinct from object privileges and grantee names.
  pub role_options: RoleOptions,
  /// `CASCADE` (`Some(true)`) or `RESTRICT` (`Some(false)`).
  pub behavior: Option<DropBehavior>,
  /// Source span.
  pub span: Span,
}

/// Explicit membership modifiers. Two bits per option distinguish omission from false.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RoleOptions(u8);

impl RoleOptions {
  pub(crate) const ADMIN: u8 = 0;
  pub(crate) const INHERIT: u8 = 2;
  pub(crate) const SET: u8 = 4;

  /// Whether the statement leaves all membership options unspecified.
  pub const fn is_empty(self) -> bool {
    self.0 == 0
  }

  const fn get(self, shift: u8) -> Option<bool> {
    match (self.0 >> shift) & 3 {
      1 => Some(false),
      2 => Some(true),
      _ => None,
    }
  }

  pub(crate) fn insert(&mut self, shift: u8, value: bool) -> bool {
    if self.get(shift).is_some() {
      return false;
    }
    self.0 |= (1 + u8::from(value)) << shift;
    true
  }

  /// Permission to grant membership to another role.
  pub const fn admin(self) -> Option<bool> {
    self.get(Self::ADMIN)
  }
  /// Inheritance of the granted role's privileges.
  pub const fn inherit(self) -> Option<bool> {
    self.get(Self::INHERIT)
  }
  /// Permission to switch to the granted role.
  pub const fn set_role(self) -> Option<bool> {
    self.get(Self::SET)
  }
}

/// Structured privilege set of one `GRANT`/`REVOKE`.
///
/// The bit per privilege mirrors the table ACL bitmap, so a consumer can map
/// the set onto its storage without re-reading privilege words.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct PrivilegeSet {
  /// One bit per [`Privilege`], positioned by `Privilege::BIT`.
  pub mask: u16,
}

impl PrivilegeSet {
  /// Records `kind` in the set.
  #[inline]
  pub const fn insert(&mut self, kind: Privilege) {
    self.mask |= kind.bit();
  }

  /// Whether `kind` is part of the set.
  #[inline]
  pub const fn contains(self, kind: Privilege) -> bool {
    self.mask & kind.bit() != 0
  }

  /// Whether no privilege was recorded.
  #[inline]
  pub const fn is_empty(self) -> bool {
    self.mask == 0
  }
}

/// Privilege named by a `GRANT`/`REVOKE` statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Privilege {
  /// `SELECT`.
  Select,
  /// `INSERT`.
  Insert,
  /// `UPDATE`.
  Update,
  /// `DELETE`.
  Delete,
  /// `TRUNCATE`.
  Truncate,
  /// `REFERENCES`.
  References,
  /// `TRIGGER`.
  Trigger,
  /// `EXECUTE`.
  Execute,
  /// `USAGE`.
  Usage,
  /// `CREATE`.
  Create,
  /// `CONNECT`.
  Connect,
  /// `TEMPORARY`/`TEMP`.
  Temporary,
  /// `ALL`/`ALL PRIVILEGES`.
  All,
}

impl Privilege {
  /// Bit position of the privilege inside [`PrivilegeSet::mask`].
  #[inline]
  pub const fn bit(self) -> u16 {
    match self {
      Self::Select => 1,
      Self::Insert => 1 << 1,
      Self::Update => 1 << 2,
      Self::Delete => 1 << 3,
      Self::Truncate => 1 << 4,
      Self::References => 1 << 5,
      Self::Trigger => 1 << 6,
      Self::Execute => 1 << 7,
      Self::Usage => 1 << 8,
      Self::Create => 1 << 9,
      Self::Connect => 1 << 10,
      Self::Temporary => 1 << 11,
      Self::All => 1 << 12,
    }
  }
}

/// Schema-wide object family of `GRANT ALL ... IN SCHEMA`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GrantFamily {
  /// `ALL TABLES IN SCHEMA`.
  Table,
  /// `ALL SEQUENCES IN SCHEMA`.
  Sequence,
  /// `ALL FUNCTIONS IN SCHEMA`.
  Function,
  /// `ALL ROUTINES IN SCHEMA`.
  Routine,
}

/// Object kind of a privilege statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GrantObject {
  /// `TABLE`.
  Table,
  /// `SCHEMA`.
  Schema,
  /// `DATABASE`.
  Database,
  /// `SEQUENCE`.
  Sequence,
  /// `FUNCTION`/`PROCEDURE`/`ROUTINE`.
  Function,
  /// `TYPE`.
  Type,
  /// `DOMAIN`.
  Domain,
  /// `LANGUAGE`.
  Language,
  /// Unmodelled kind.
  Generic,
}
