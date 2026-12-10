//! Valkey command categories resolved from the static protocol catalogue.

use core::str::from_utf8;

use anydb_valkey_proto::{AclCatFlags, COMMAND_SPEC_TABLE, command_spec};

/// Primary command category used by `+@<category>` and `-@<category>` clauses.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CommandCategory {
  /// Read-only data access.
  Read,
  /// Mutating data access.
  Write,
  /// Commands that may destroy data or reconfigure the server.
  Dangerous,
  /// Server administration and introspection.
  Admin,
  /// Connection and handshake commands.
  Connection,
  /// Key-space inspection and expiration.
  KeySpace,
  /// Multi/exec transactions.
  Transaction,
  /// Publish/subscribe.
  PubSub,
  /// Lua scripting and functions.
  Scripting,
  /// String commands.
  String,
  /// List commands.
  List,
  /// Set commands.
  Set,
  /// Sorted-set commands.
  SortedSet,
  /// Hash commands.
  Hash,
  /// Stream commands.
  Stream,
  /// Bitmap commands.
  Bitmap,
  /// HyperLogLog commands.
  HyperLogLog,
  /// Geospatial commands.
  Geo,
  /// Commands that may block the connection.
  Blocking,
  /// Constant-time commands.
  Fast,
  /// JSON path hash commands.
  PathHash,
  /// Commands whose cost grows with the dataset.
  Slow,
}

impl CommandCategory {
  /// Every category in canonical order.
  pub const ALL: [Self; 22] = [
    Self::Read,
    Self::Write,
    Self::Dangerous,
    Self::Admin,
    Self::Connection,
    Self::KeySpace,
    Self::Transaction,
    Self::PubSub,
    Self::Scripting,
    Self::String,
    Self::List,
    Self::Set,
    Self::SortedSet,
    Self::Hash,
    Self::Stream,
    Self::Bitmap,
    Self::HyperLogLog,
    Self::Geo,
    Self::Blocking,
    Self::Fast,
    Self::PathHash,
    Self::Slow,
  ];

  /// Category name without the leading `@`.
  #[inline]
  #[must_use]
  pub const fn name(self) -> &'static str {
    match self {
      Self::Read => "read",
      Self::Write => "write",
      Self::Dangerous => "dangerous",
      Self::Admin => "admin",
      Self::Connection => "connection",
      Self::KeySpace => "keyspace",
      Self::Transaction => "transaction",
      Self::PubSub => "pubsub",
      Self::Scripting => "scripting",
      Self::String => "string",
      Self::List => "list",
      Self::Set => "set",
      Self::SortedSet => "sortedset",
      Self::Hash => "hash",
      Self::Stream => "stream",
      Self::Bitmap => "bitmap",
      Self::HyperLogLog => "hyperloglog",
      Self::Geo => "geo",
      Self::Blocking => "blocking",
      Self::Fast => "fast",
      Self::PathHash => "pathhash",
      Self::Slow => "slow",
    }
  }

  /// Protocol ACL flag this category mirrors.
  #[inline]
  #[must_use]
  pub const fn acl_flag(self) -> AclCatFlags {
    match self {
      Self::Read => AclCatFlags::READ,
      Self::Write => AclCatFlags::WRITE,
      Self::Dangerous => AclCatFlags::DANGEROUS,
      Self::Admin => AclCatFlags::ADMIN,
      Self::Connection => AclCatFlags::CONNECTION,
      Self::KeySpace => AclCatFlags::KEYSPACE,
      Self::Transaction => AclCatFlags::TRANSACTION,
      Self::PubSub => AclCatFlags::PUBSUB,
      Self::Scripting => AclCatFlags::SCRIPTING,
      Self::String => AclCatFlags::STRING,
      Self::List => AclCatFlags::LIST,
      Self::Set => AclCatFlags::SET,
      Self::SortedSet => AclCatFlags::SORTEDSET,
      Self::Hash => AclCatFlags::HASH,
      Self::Stream => AclCatFlags::STREAM,
      Self::Bitmap => AclCatFlags::BITMAP,
      Self::HyperLogLog => AclCatFlags::HYPERLOGLOG,
      Self::Geo => AclCatFlags::GEO,
      Self::Blocking => AclCatFlags::BLOCKING,
      Self::Fast => AclCatFlags::FAST,
      Self::PathHash => AclCatFlags::PATHHASH,
      Self::Slow => AclCatFlags::SLOW,
    }
  }

  /// Resolves a category name case-insensitively.
  #[must_use]
  pub fn from_name(raw: &[u8]) -> Option<Self> {
    Self::ALL
      .into_iter()
      .find(|category| raw.eq_ignore_ascii_case(category.name().as_bytes()))
  }

  /// Top-level commands assigned to this category.
  #[must_use]
  pub fn command_li(self) -> Vec<&'static str> {
    let flag = self.acl_flag();
    COMMAND_SPEC_TABLE
      .iter()
      .filter(|spec| !spec.name.contains(&b'|') && spec.acl_cat.contains(flag))
      .filter_map(|spec| from_utf8(spec.name).ok())
      .collect()
  }
}

/// Allocation-free set of categories one command belongs to.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CategorySet(AclCatFlags);

impl CategorySet {
  /// Whether the command belongs to `category`.
  #[inline]
  #[must_use]
  pub const fn contains(self, category: CommandCategory) -> bool {
    self.0.contains(category.acl_flag())
  }

  /// Whether no category is set.
  #[inline]
  #[must_use]
  pub const fn is_empty(self) -> bool {
    self.0.is_empty()
  }
}

/// Categories one command belongs to.
///
/// A container command such as `ACL` has no top-level table row; its
/// categories come from the shared prefix of its subcommands.
#[must_use]
pub fn command_category_li(name: &[u8]) -> CategorySet {
  let acl_cat = command_spec(name)
    .map(|spec| spec.acl_cat)
    .or_else(|| container_acl_cat(name))
    .unwrap_or_default();
  CategorySet(acl_cat)
}

/// ACL categories shared by every subcommand of one container command.
fn container_acl_cat(name: &[u8]) -> Option<AclCatFlags> {
  COMMAND_SPEC_TABLE
    .iter()
    .find(|spec| {
      spec.name.len() > name.len() + 1
        && spec.name.get(name.len()) == Some(&b'|')
        && spec
          .name
          .get(..name.len())
          .is_some_and(|prefix| prefix.eq_ignore_ascii_case(name))
    })
    .map(|spec| spec.acl_cat)
}
