//! Initial handshake packets of MySQL 4.1+ / MariaDB 13.

use core::mem::size_of;

use zerocopy::{FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned, transmute};

use crate::{
  PROTOCOL_VERSION,
  buf::{Reader, read_lenenc_str, write_cstr, write_lenenc_str, write_u32_le},
  capability::{
    CLIENT_CONNECT_ATTRS, CLIENT_CONNECT_WITH_DB, CLIENT_DEPRECATE_EOF, CLIENT_MULTI_RESULTS,
    CLIENT_MULTI_STATEMENTS, CLIENT_PLUGIN_AUTH, CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA,
    CLIENT_PROTOCOL_41, CLIENT_PS_MULTI_RESULTS, CLIENT_SECURE_CONNECTION, CLIENT_SESSION_TRACK,
    CLIENT_SSL, CLIENT_TRANSACTIONS, SERVER_STATUS_AUTOCOMMIT,
  },
  error::{Error, Result},
};

/// Version string reported by the AnyDB MariaDB engine.
pub const SERVER_VERSION: &str = "13.2.1-MariaDB-AnyDB";

/// Bytes shared by `HandshakeResponse41` and `SSLRequest`.
pub const SSL_REQUEST_LEN: usize = 32;

/// Largest authentication scramble any supported plugin needs.
pub const MAX_SCRAMBLE_LEN: usize = 32;

/// Default collation id, `utf8mb4_general_ci`.
pub const DEFAULT_CHARACTER_SET: u8 = 0x2d;

/// Default maximum packet size a server advertises.
pub const DEFAULT_MAX_PACKET_SIZE: u32 = 0x0100_0000;

/// Bytes reserved between the handshake length byte and the plugin data.
const HANDSHAKE_RESERVED_LEN: usize = 6;

/// Bytes the first scramble part always occupies.
const SCRAMBLE_HEAD_LEN: usize = 8;

/// Minimum second scramble part size the protocol requires.
const SCRAMBLE_TAIL_MIN_LEN: usize = 13;

/// Fixed little-endian segment between the connection id and the plugin data.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct HandshakeFixedWire {
  scramble_head: [u8; SCRAMBLE_HEAD_LEN],
  filler: u8,
  capability_low: [u8; 2],
  character_set: u8,
  status: [u8; 2],
  capability_high: [u8; 2],
  auth_len: u8,
  reserved: [u8; HANDSHAKE_RESERVED_LEN],
  extended_capability: [u8; 4],
}

const _: () = assert!(
  size_of::<HandshakeFixedWire>()
    == SCRAMBLE_HEAD_LEN + 1 + 2 + 1 + 2 + 2 + 1 + HANDSHAKE_RESERVED_LEN + 4
);

/// Server initial handshake, protocol version 10.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HandshakeV10<'a> {
  /// Server version string, NUL terminated on the wire.
  pub server_version: &'a str,
  /// Connection id assigned by the server.
  pub connection_id: u32,
  /// First eight scramble bytes.
  pub scramble_head: &'a [u8],
  /// Remaining scramble bytes.
  pub scramble_tail: &'a [u8],
  /// Capability bits the server supports.
  pub capability: u32,
  /// Server default collation id.
  pub character_set: u8,
  /// Server status bits.
  pub status: u16,
  /// MariaDB extended capability bits.
  pub extended_capability: u32,
  /// Authentication plugin the server proposes.
  pub auth_plugin_name: &'a str,
}

impl<'a> HandshakeV10<'a> {
  /// Builds a handshake for `scramble`.
  #[must_use]
  pub fn new(
    server_version: &'a str,
    connection_id: u32,
    scramble: &'a [u8],
    auth_plugin_name: &'a str,
    capability: u32,
  ) -> Self {
    let split = scramble.len().min(SCRAMBLE_HEAD_LEN);
    Self {
      server_version,
      connection_id,
      scramble_head: &scramble[..split],
      scramble_tail: &scramble[split..],
      capability,
      character_set: DEFAULT_CHARACTER_SET,
      status: SERVER_STATUS_AUTOCOMMIT,
      extended_capability: 0,
      auth_plugin_name,
    }
  }

  /// Full scramble byte length.
  #[must_use]
  pub fn scramble_len(&self) -> usize {
    self.scramble_head.len() + self.scramble_tail.len()
  }

  /// Copies the scramble into `out` and returns its length.
  ///
  /// Bytes beyond [`MAX_SCRAMBLE_LEN`] are dropped, so the destination size is
  /// always honored even for a hand-built value.
  #[must_use]
  pub fn scramble_copy(&self, out: &mut [u8; MAX_SCRAMBLE_LEN]) -> usize {
    let head_len = self.scramble_head.len().min(MAX_SCRAMBLE_LEN);
    out[..head_len].copy_from_slice(&self.scramble_head[..head_len]);
    let tail_len = self.scramble_tail.len().min(MAX_SCRAMBLE_LEN - head_len);
    out[head_len..head_len + tail_len].copy_from_slice(&self.scramble_tail[..tail_len]);
    head_len + tail_len
  }

  /// Whether the scramble equals `other`.
  #[must_use]
  pub fn scramble_eq(&self, other: &[u8]) -> bool {
    self.scramble_len() == other.len()
      && self
        .scramble_head
        .iter()
        .chain(self.scramble_tail.iter())
        .zip(other.iter())
        .fold(0_u8, |acc, (left, right)| acc | (left ^ right))
        == 0
  }

  /// Whether the server advertises a capability bit.
  #[must_use]
  pub fn has_capability(&self, capability: u32) -> bool {
    self.capability & capability == capability
  }

  /// Encodes the packet body.
  ///
  /// # Errors
  ///
  /// Returns [`Error::BadValue`] for an invalid scramble length or a string
  /// containing a NUL byte.
  pub fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
    let scramble_len = self.scramble_len();
    if !(SCRAMBLE_HEAD_LEN..=MAX_SCRAMBLE_LEN).contains(&scramble_len)
      || self.scramble_head.len() > SCRAMBLE_HEAD_LEN
    {
      return Err(Error::BadValue("handshake scramble length"));
    }
    out.push(PROTOCOL_VERSION);
    write_cstr(out, self.server_version.as_bytes())?;
    write_u32_le(out, self.connection_id);

    let mut head = [0_u8; SCRAMBLE_HEAD_LEN];
    head[..self.scramble_head.len()].copy_from_slice(self.scramble_head);
    let fixed: [u8; size_of::<HandshakeFixedWire>()] = transmute!(HandshakeFixedWire {
      scramble_head: head,
      filler: 0,
      capability_low: (self.capability as u16).to_le_bytes(),
      character_set: self.character_set,
      status: self.status.to_le_bytes(),
      capability_high: ((self.capability >> 16) as u16).to_le_bytes(),
      auth_len: (scramble_len + 1) as u8,
      reserved: [0_u8; HANDSHAKE_RESERVED_LEN],
      extended_capability: self.extended_capability.to_le_bytes(),
    });
    out.extend_from_slice(&fixed);
    out.extend_from_slice(self.scramble_tail);
    for _ in self.scramble_tail.len()..SCRAMBLE_TAIL_MIN_LEN - 1 {
      out.push(0);
    }
    out.push(0);
    if self.capability & CLIENT_PLUGIN_AUTH != 0 {
      write_cstr(out, self.auth_plugin_name.as_bytes())?;
    }
    Ok(())
  }

  /// Decodes a packet body.
  ///
  /// # Errors
  ///
  /// Returns an error when the protocol version, lengths or strings are
  /// malformed.
  pub fn decode(buf: &'a [u8]) -> Result<Self> {
    let mut r = Reader::new(buf);
    let version = r.u8()?;
    if version != PROTOCOL_VERSION {
      return Err(Error::UnsupportedProtocol(version));
    }
    let server_version = r.cstr_str()?;
    let connection_id = r.u32_le()?;
    let fixed = HandshakeFixedWire::ref_from_bytes(r.take(size_of::<HandshakeFixedWire>())?)
      .map_err(|_| Error::BadValue("handshake fixed segment"))?;
    let scramble_head = &fixed.scramble_head[..];
    let lower = u32::from(u16::from_le_bytes(fixed.capability_low));
    let character_set = fixed.character_set;
    let status = u16::from_le_bytes(fixed.status);
    let upper = u32::from(u16::from_le_bytes(fixed.capability_high));
    let capability = lower | (upper << 16);
    let auth_len = usize::from(fixed.auth_len);
    let extended_capability = u32::from_le_bytes(fixed.extended_capability);
    let tail_len = if auth_len > SCRAMBLE_HEAD_LEN {
      (auth_len - SCRAMBLE_HEAD_LEN).max(SCRAMBLE_TAIL_MIN_LEN)
    } else {
      SCRAMBLE_TAIL_MIN_LEN
    };
    let mut scramble_tail = r.take(tail_len)?;
    if let Some((&0, rest)) = scramble_tail.split_last() {
      scramble_tail = rest;
    }
    if scramble_tail.len() > MAX_SCRAMBLE_LEN - SCRAMBLE_HEAD_LEN {
      return Err(Error::BadValue("handshake scramble length"));
    }
    let auth_plugin_name = if capability & CLIENT_PLUGIN_AUTH != 0 && r.remaining() > 0 {
      r.cstr_str()?
    } else {
      ""
    };
    r.finish()?;
    Ok(Self {
      server_version,
      connection_id,
      scramble_head,
      scramble_tail,
      capability,
      character_set,
      status,
      extended_capability,
      auth_plugin_name,
    })
  }
}

/// Client response to [`HandshakeV10`], protocol 4.1.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HandshakeResponse41<'a> {
  /// Capability bits the client selected.
  pub capability: u32,
  /// Maximum packet size the client accepts.
  pub max_packet_size: u32,
  /// Client collation id.
  pub character_set: u8,
  /// Login user name.
  pub username: &'a str,
  /// Authentication response bytes.
  pub auth_response: &'a [u8],
  /// Default database, present with `CLIENT_CONNECT_WITH_DB`.
  pub database: Option<&'a str>,
  /// Authentication plugin name, present with `CLIENT_PLUGIN_AUTH`.
  pub auth_plugin_name: Option<&'a str>,
  /// Raw connection attributes, present with `CLIENT_CONNECT_ATTRS`.
  pub connect_attr: Option<&'a [u8]>,
}

impl<'a> HandshakeResponse41<'a> {
  /// Builds a response with the mandatory fields.
  #[must_use]
  pub fn new(
    capability: u32,
    max_packet_size: u32,
    character_set: u8,
    username: &'a str,
    auth_response: &'a [u8],
  ) -> Self {
    Self {
      capability,
      max_packet_size,
      character_set,
      username,
      auth_response,
      database: None,
      auth_plugin_name: None,
      connect_attr: None,
    }
  }

  /// Whether the response selects a capability bit.
  #[must_use]
  pub fn has_capability(&self, capability: u32) -> bool {
    self.capability & capability == capability
  }

  /// Encodes the packet body.
  ///
  /// # Errors
  ///
  /// Returns an error for an embedded NUL, a missing database or plugin name
  /// required by the capability bits, or an oversized secure response.
  pub fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
    if !self.has_capability(CLIENT_PROTOCOL_41) {
      return Err(Error::MissingCapability("CLIENT_PROTOCOL_41"));
    }
    write_u32_le(out, self.capability);
    write_u32_le(out, self.max_packet_size);
    out.push(self.character_set);
    out.extend_from_slice(&[0_u8; 23]);

    write_cstr(out, self.username.as_bytes())?;
    if self.has_capability(CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA) {
      write_lenenc_str(out, self.auth_response);
    } else if self.has_capability(CLIENT_SECURE_CONNECTION) {
      let len = u8::try_from(self.auth_response.len())
        .map_err(|_| Error::BadValue("authentication response length"))?;
      out.push(len);
      out.extend_from_slice(self.auth_response);
    } else {
      write_cstr(out, self.auth_response)?;
    }

    if self.has_capability(CLIENT_CONNECT_WITH_DB) {
      let database = self
        .database
        .ok_or(Error::MissingCapability("database payload"))?;
      write_cstr(out, database.as_bytes())?;
    }
    if self.has_capability(CLIENT_PLUGIN_AUTH) {
      let plugin = self.auth_plugin_name.unwrap_or("");
      write_cstr(out, plugin.as_bytes())?;
    }
    if self.has_capability(CLIENT_CONNECT_ATTRS) {
      write_lenenc_str(out, self.connect_attr.unwrap_or(&[]));
    }
    Ok(())
  }

  /// Decodes a packet body.
  ///
  /// # Errors
  ///
  /// Returns an error when a capability, length or string is malformed.
  pub fn decode(buf: &'a [u8]) -> Result<Self> {
    let mut r = Reader::new(buf);
    let capability = r.u32_le()?;
    if capability & CLIENT_PROTOCOL_41 == 0 {
      return Err(Error::MissingCapability("CLIENT_PROTOCOL_41"));
    }
    let max_packet_size = r.u32_le()?;
    let character_set = r.u8()?;
    r.skip(23)?;

    let username = r.cstr_str()?;
    let auth_response = if capability & CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA != 0 {
      read_lenenc_str(&mut r)?.unwrap_or(&[])
    } else if capability & CLIENT_SECURE_CONNECTION != 0 {
      let len = usize::from(r.u8()?);
      r.take(len)?
    } else {
      r.cstr_raw()?
    };
    let database = if capability & CLIENT_CONNECT_WITH_DB != 0 {
      Some(r.cstr_str()?)
    } else {
      None
    };
    let auth_plugin_name = if capability & CLIENT_PLUGIN_AUTH != 0 {
      Some(r.cstr_str()?)
    } else {
      None
    };
    let connect_attr = if capability & CLIENT_CONNECT_ATTRS != 0 {
      Some(read_lenenc_str(&mut r)?.unwrap_or(&[]))
    } else {
      None
    };
    r.finish()?;
    Ok(Self {
      capability,
      max_packet_size,
      character_set,
      username,
      auth_response,
      database,
      auth_plugin_name,
      connect_attr,
    })
  }
}

/// Client request that upgrades the connection to TLS.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SslRequest {
  /// Capability bits the client selected.
  pub capability: u32,
  /// Maximum packet size the client accepts.
  pub max_packet_size: u32,
  /// Client collation id.
  pub character_set: u8,
}

impl SslRequest {
  /// Builds an SSL request with `CLIENT_SSL` set.
  #[must_use]
  pub fn new(max_packet_size: u32, character_set: u8) -> Self {
    Self {
      capability: CLIENT_SSL | CLIENT_PROTOCOL_41,
      max_packet_size,
      character_set,
    }
  }

  /// Encodes the fixed 32-byte body.
  ///
  /// # Errors
  ///
  /// Returns [`Error::MissingCapability`] when `CLIENT_SSL` is unset.
  pub fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
    if self.capability & CLIENT_SSL == 0 {
      return Err(Error::MissingCapability("CLIENT_SSL"));
    }
    write_u32_le(out, self.capability);
    write_u32_le(out, self.max_packet_size);
    out.push(self.character_set);
    out.extend_from_slice(&[0_u8; 23]);
    Ok(())
  }

  /// Decodes the fixed 32-byte body.
  ///
  /// # Errors
  ///
  /// Returns [`Error::MissingCapability`] when `CLIENT_SSL` is unset and
  /// [`Error::Eof`] for a short body.
  pub fn decode(buf: &[u8]) -> Result<Self> {
    let mut r = Reader::new(buf);
    let capability = r.u32_le()?;
    let max_packet_size = r.u32_le()?;
    let character_set = r.u8()?;
    r.skip(23)?;
    r.finish()?;
    if capability & CLIENT_SSL == 0 {
      return Err(Error::MissingCapability("CLIENT_SSL"));
    }
    Ok(Self {
      capability,
      max_packet_size,
      character_set,
    })
  }
}

/// Capability bits a MariaDB 13 server advertises by default.
pub const SERVER_CAPABILITY: u32 = CLIENT_PROTOCOL_41
  | CLIENT_SECURE_CONNECTION
  | CLIENT_PLUGIN_AUTH
  | CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA
  | CLIENT_CONNECT_WITH_DB
  | CLIENT_CONNECT_ATTRS
  | CLIENT_SESSION_TRACK
  | CLIENT_TRANSACTIONS
  | CLIENT_DEPRECATE_EOF
  | CLIENT_MULTI_STATEMENTS
  | CLIENT_MULTI_RESULTS
  | CLIENT_PS_MULTI_RESULTS;
