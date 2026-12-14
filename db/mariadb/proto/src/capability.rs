//! Client capability bits and server status bits of MySQL 4.1+ / MariaDB.

/// Capability bit set negotiated during the handshake.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, PartialOrd, Ord)]
pub struct ClientCapability(u32);

impl ClientCapability {
  /// Use the improved version of the old password scramble.
  pub const LONG_PASSWORD: Self = Self(0x0000_0001);
  /// Return found rows instead of changed rows for `UPDATE`.
  pub const FOUND_ROWS: Self = Self(0x0000_0002);
  /// Use the 4.1+ protocol.
  pub const PROTOCOL_41: Self = Self(0x0000_0200);
  /// Enable `LOAD DATA LOCAL INFILE`.
  pub const LOCAL_FILES: Self = Self(0x0000_0080);
  /// Ignore spaces before `(` in function names.
  pub const IGNORE_SPACE: Self = Self(0x0000_0100);
  /// Send the default database name to the server.
  pub const CONNECT_WITH_DB: Self = Self(0x0000_0008);
  /// Use the SSL transport.
  pub const SSL: Self = Self(0x0000_0800);
  /// Report affected row counts and status flags.
  pub const TRANSACTIONS: Self = Self(0x0000_2000);
  /// Use the 4.1+ secure password exchange.
  pub const SECURE_CONNECTION: Self = Self(0x0000_8000);
  /// Allow multiple statements in one `COM_QUERY`.
  pub const MULTI_STATEMENTS: Self = Self(0x0001_0000);
  /// Allow multiple result sets from one statement.
  pub const MULTI_RESULTS: Self = Self(0x0002_0000);
  /// Allow multiple result sets from one prepared statement.
  pub const PS_MULTI_RESULTS: Self = Self(0x0004_0000);
  /// Send the client connection attributes.
  pub const CONNECT_ATTRS: Self = Self(0x0010_0000);
  /// Send an authentication plugin name in the response.
  pub const PLUGIN_AUTH: Self = Self(0x0008_0000);
  /// Length-encode the authentication response.
  pub const PLUGIN_AUTH_LENENC_CLIENT_DATA: Self = Self(0x0020_0000);
  /// Replace the EOF packet with an OK packet carrying status flags.
  pub const DEPRECATE_EOF: Self = Self(0x0100_0000);
  /// Accept session state tracking data in OK packets.
  pub const SESSION_TRACK: Self = Self(0x0080_0000);

  /// Wraps raw wire bits.
  #[must_use]
  pub const fn from_raw(raw: u32) -> Self {
    Self(raw)
  }

  /// Raw wire bits.
  #[must_use]
  pub const fn raw(self) -> u32 {
    self.0
  }

  /// Whether every bit of `other` is present.
  #[must_use]
  pub const fn contains(self, other: Self) -> bool {
    self.0 & other.0 == other.0
  }

  /// Whether no capability bit is set.
  #[must_use]
  pub const fn is_empty(self) -> bool {
    self.0 == 0
  }

  /// Union of two capability sets.
  #[must_use]
  pub const fn union(self, other: Self) -> Self {
    Self(self.0 | other.0)
  }

  /// Intersection of two capability sets.
  #[must_use]
  pub const fn intersection(self, other: Self) -> Self {
    Self(self.0 & other.0)
  }

  /// Removes `other` from this set.
  #[must_use]
  pub const fn difference(self, other: Self) -> Self {
    Self(self.0 & !other.0)
  }
}

/// Use the improved version of the old password scramble.
pub const CLIENT_LONG_PASSWORD: u32 = ClientCapability::LONG_PASSWORD.raw();
/// Return found rows instead of changed rows for `UPDATE`.
pub const CLIENT_FOUND_ROWS: u32 = ClientCapability::FOUND_ROWS.raw();
/// Use the 4.1+ protocol.
pub const CLIENT_PROTOCOL_41: u32 = ClientCapability::PROTOCOL_41.raw();
/// Enable `LOAD DATA LOCAL INFILE`.
pub const CLIENT_LOCAL_FILES: u32 = ClientCapability::LOCAL_FILES.raw();
/// Send the default database name to the server.
pub const CLIENT_CONNECT_WITH_DB: u32 = ClientCapability::CONNECT_WITH_DB.raw();
/// Use the SSL transport.
pub const CLIENT_SSL: u32 = ClientCapability::SSL.raw();
/// Report affected row counts and status flags.
pub const CLIENT_TRANSACTIONS: u32 = ClientCapability::TRANSACTIONS.raw();
/// Use the 4.1+ secure password exchange.
pub const CLIENT_SECURE_CONNECTION: u32 = ClientCapability::SECURE_CONNECTION.raw();
/// Allow multiple statements in one `COM_QUERY`.
pub const CLIENT_MULTI_STATEMENTS: u32 = ClientCapability::MULTI_STATEMENTS.raw();
/// Allow multiple result sets from one statement.
pub const CLIENT_MULTI_RESULTS: u32 = ClientCapability::MULTI_RESULTS.raw();
/// Allow multiple result sets from one prepared statement.
pub const CLIENT_PS_MULTI_RESULTS: u32 = ClientCapability::PS_MULTI_RESULTS.raw();
/// Send the client connection attributes.
pub const CLIENT_CONNECT_ATTRS: u32 = ClientCapability::CONNECT_ATTRS.raw();
/// Send an authentication plugin name in the response.
pub const CLIENT_PLUGIN_AUTH: u32 = ClientCapability::PLUGIN_AUTH.raw();
/// Length-encode the authentication response.
pub const CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA: u32 =
  ClientCapability::PLUGIN_AUTH_LENENC_CLIENT_DATA.raw();
/// Replace the EOF packet with an OK packet carrying status flags.
pub const CLIENT_DEPRECATE_EOF: u32 = ClientCapability::DEPRECATE_EOF.raw();
/// Accept session state tracking data in OK packets.
pub const CLIENT_SESSION_TRACK: u32 = ClientCapability::SESSION_TRACK.raw();

/// Server is inside a transaction.
pub const SERVER_STATUS_IN_TRANS: u16 = 0x0001;
/// Server autocommit mode is enabled.
pub const SERVER_STATUS_AUTOCOMMIT: u16 = 0x0002;
/// More result sets follow this response.
pub const SERVER_STATUS_MORE_RESULTS_EXISTS: u16 = 0x0008;
/// The statement used no index.
pub const SERVER_STATUS_NO_INDEX_USED: u16 = 0x0020;
/// A cursor is open for the statement.
pub const SERVER_STATUS_CURSOR_EXISTS: u16 = 0x0040;
/// The last row of a cursor result set was sent.
pub const SERVER_STATUS_LAST_ROW_SENT: u16 = 0x0080;
/// The default database was dropped.
pub const SERVER_STATUS_DB_DROPPED: u16 = 0x0100;
/// The server does not interpret backslash escapes.
pub const SERVER_STATUS_NO_BACKSLASH_ESCAPE: u16 = 0x0200;
/// The result set metadata changed.
pub const SERVER_STATUS_METADATA_CHANGED: u16 = 0x0400;
/// The query execution time exceeded `long_query_time`.
pub const SERVER_STATUS_QUERY_WAS_SLOW: u16 = 0x0800;
/// The prepared statement has output parameters.
pub const SERVER_STATUS_PS_OUT_PARAMS: u16 = 0x1000;
/// The transaction is read only.
pub const SERVER_STATUS_IN_TRANS_READONLY: u16 = 0x2000;
/// Session state tracking data follows in the OK packet.
pub const SERVER_STATUS_SESSION_STATE_CHANGED: u16 = 0x4000;
