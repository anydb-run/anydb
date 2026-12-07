//! TNS connect descriptor grammar and handshake packet codec.
//!
//! The descriptor is the `(DESCRIPTION=(ADDRESS=...)(CONNECT_DATA=...))` text
//! an Oracle client sends inside a `CONNECT` packet. Parsing borrows every
//! value from the input, so the handshake allocates only the node tree needed
//! to map the grammar.

use core::str::from_utf8;

use crate::{
  Error, MAX_TNS_CONNECT_DATA, MAX_TNS_PACKET, Reader, Result, TNS_CHARSET_AL32UTF8,
  TNS_DEFAULT_SDU, TNS_DEFAULT_TDU, TNS_HEADER_LEN, TNS_VERSION_315, TNS_VERSION_COMPAT,
  TNS_VERSION_DESIRED, TnsHeader, TnsKind, Writer, split_packet_kind, write_packet,
};

/// Fixed handshake header length shared by `CONNECT` and `ACCEPT` packets.
pub const CONNECT_HEADER_LEN: usize = 50;
/// Offset of the connect descriptor from the start of the packet.
pub const CONNECT_DATA_OFFSET: u16 = 58;
/// Reserved bytes between the fixed fields and the connect descriptor.
const CONNECT_RESERVED_LEN: usize = 9;

/// Fixed `CONNECT` and `ACCEPT` packet header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConnectHeader {
  /// Protocol version.
  pub version: u16,
  /// Oldest compatible protocol version.
  pub version_compat: u16,
  /// Service option bits.
  pub service_option: u16,
  /// Native protocol characteristic bits.
  pub nt_proto_characteristic: u16,
  /// Line turnaround value.
  pub line_turnaround: u16,
  /// Value of one in hardware.
  pub value_of_1: u16,
  /// Maximum transmission data unit.
  pub max_tdu: u16,
  /// Maximum session data unit.
  pub max_sdu: u16,
  /// Native transmission data unit.
  pub nt_tdu: u16,
  /// Native session data unit.
  pub nt_sdu: u16,
  /// First connect flag word.
  pub connect_flag_0: u16,
  /// Second connect flag word.
  pub connect_flag_1: u16,
  /// Negotiated session data unit.
  pub sdu: u16,
  /// Negotiated transmission data unit.
  pub tdu: u16,
  /// Second native protocol characteristic word.
  pub nt_proto_characteristic_2: u16,
  /// Second line turnaround value.
  pub line_turnaround_2: u16,
  /// Length of the connect descriptor in bytes.
  pub connect_data_len: u16,
  /// Offset of the connect descriptor from the start of the packet.
  pub connect_data_offset: u16,
  /// Maximum connect descriptor the sender accepts.
  pub connect_data_max: u16,
  /// Third connect flag word.
  pub connect_flag_2: u16,
  /// Cross-facility byte.
  pub cross_facility: u8,
}

impl Default for ConnectHeader {
  fn default() -> Self {
    Self {
      version: TNS_VERSION_DESIRED,
      version_compat: TNS_VERSION_COMPAT,
      service_option: 0,
      nt_proto_characteristic: 0,
      line_turnaround: 0,
      value_of_1: 1,
      max_tdu: TNS_DEFAULT_TDU,
      max_sdu: TNS_DEFAULT_SDU,
      nt_tdu: TNS_DEFAULT_TDU,
      nt_sdu: TNS_DEFAULT_SDU,
      connect_flag_0: 0,
      connect_flag_1: 0,
      sdu: TNS_DEFAULT_SDU,
      tdu: TNS_DEFAULT_TDU,
      nt_proto_characteristic_2: 0,
      line_turnaround_2: 0,
      connect_data_len: 0,
      connect_data_offset: CONNECT_DATA_OFFSET,
      connect_data_max: 0,
      connect_flag_2: 0,
      cross_facility: 0,
    }
  }
}

impl ConnectHeader {
  /// Wire length of the fixed header.
  pub const WIRE_LEN: usize = CONNECT_HEADER_LEN;

  /// Encodes the header into the first [`Self::WIRE_LEN`] bytes of `out`.
  ///
  /// # Errors
  ///
  /// Returns [`Error::NeedBytes`] when `out` is too short.
  pub fn encode_into(&self, out: &mut [u8]) -> Result<()> {
    let mut writer = Writer::new(out);
    for value in [
      self.version,
      self.version_compat,
      self.service_option,
      self.nt_proto_characteristic,
      self.line_turnaround,
      self.value_of_1,
      self.max_tdu,
      self.max_sdu,
      self.nt_tdu,
      self.nt_sdu,
      self.connect_flag_0,
      self.connect_flag_1,
      self.sdu,
      self.tdu,
      self.nt_proto_characteristic_2,
      self.line_turnaround_2,
      self.connect_data_len,
      self.connect_data_offset,
      self.connect_data_max,
      self.connect_flag_2,
    ] {
      writer.put_u16(value)?;
    }
    writer.put_u8(self.cross_facility)?;
    writer.put_bytes(&[0_u8; CONNECT_RESERVED_LEN])?;
    Ok(())
  }

  /// Decodes the fixed header from `buf`.
  ///
  /// # Errors
  ///
  /// Returns [`Error::NeedBytes`] when `buf` is shorter than the header or
  /// [`Error::BadConnectOffset`] when the descriptor offset points inside it.
  pub fn decode(buf: &[u8]) -> Result<Self> {
    let mut reader = Reader::new(buf);
    let version = reader.get_u16()?;
    let version_compat = reader.get_u16()?;
    let service_option = reader.get_u16()?;
    let nt_proto_characteristic = reader.get_u16()?;
    let line_turnaround = reader.get_u16()?;
    let value_of_1 = reader.get_u16()?;
    let max_tdu = reader.get_u16()?;
    let max_sdu = reader.get_u16()?;
    let nt_tdu = reader.get_u16()?;
    let nt_sdu = reader.get_u16()?;
    let connect_flag_0 = reader.get_u16()?;
    let connect_flag_1 = reader.get_u16()?;
    let sdu = reader.get_u16()?;
    let tdu = reader.get_u16()?;
    let nt_proto_characteristic_2 = reader.get_u16()?;
    let line_turnaround_2 = reader.get_u16()?;
    let connect_data_len = reader.get_u16()?;
    let connect_data_offset = reader.get_u16()?;
    let connect_data_max = reader.get_u16()?;
    let connect_flag_2 = reader.get_u16()?;
    let cross_facility = reader.get_u8()?;
    reader.get_bytes(CONNECT_RESERVED_LEN)?;
    if usize::from(connect_data_offset) < TNS_HEADER_LEN + Self::WIRE_LEN {
      return Err(Error::BadConnectOffset(connect_data_offset));
    }
    Ok(Self {
      version,
      version_compat,
      service_option,
      nt_proto_characteristic,
      line_turnaround,
      value_of_1,
      max_tdu,
      max_sdu,
      nt_tdu,
      nt_sdu,
      connect_flag_0,
      connect_flag_1,
      sdu,
      tdu,
      nt_proto_characteristic_2,
      line_turnaround_2,
      connect_data_len,
      connect_data_offset,
      connect_data_max,
      connect_flag_2,
      cross_facility,
    })
  }

  /// Whether the negotiated version carries the 32-bit TTC length extension.
  #[inline]
  #[must_use]
  pub const fn has_long_ttc_len(&self) -> bool {
    self.version >= TNS_VERSION_315
  }
}

/// `CONNECT` packet carrying a client descriptor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConnectPacket<'a> {
  /// Fixed handshake header.
  pub header: ConnectHeader,
  /// Connect descriptor bytes.
  pub connect_data: &'a [u8],
}

impl<'a> ConnectPacket<'a> {
  /// Builds a connect packet around `connect_data`.
  ///
  /// # Errors
  ///
  /// Returns [`Error::ConnectDataTooLarge`] when the descriptor exceeds the
  /// pre-allocation ceiling.
  pub fn new(connect_data: &'a [u8]) -> Result<Self> {
    if connect_data.len() > MAX_TNS_CONNECT_DATA {
      return Err(Error::ConnectDataTooLarge(connect_data.len()));
    }
    let len = u16::try_from(connect_data.len())
      .map_err(|_| Error::ConnectDataTooLarge(connect_data.len()))?;
    let header = ConnectHeader {
      connect_data_len: len,
      connect_data_max: len,
      ..ConnectHeader::default()
    };
    Ok(Self {
      header,
      connect_data,
    })
  }

  /// Appends the packet to `out`.
  ///
  /// # Errors
  ///
  /// Returns the header or packet bound failure.
  pub fn encode_into(&self, out: &mut Vec<u8>) -> Result<()> {
    encode_handshake(TnsKind::Connect, &self.header, self.connect_data, out)
  }

  /// Decodes one complete `CONNECT` packet.
  ///
  /// # Errors
  ///
  /// Returns the packet, header or descriptor bound failure.
  pub fn decode(buf: &'a [u8]) -> Result<Self> {
    let (header, connect_data) = decode_handshake(buf, TnsKind::Connect)?;
    Ok(Self {
      header,
      connect_data,
    })
  }
}

/// `ACCEPT` packet returned during the handshake.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AcceptPacket<'a> {
  /// Fixed handshake header.
  pub header: ConnectHeader,
  /// Descriptor bytes echoed or extended by the server.
  pub connect_data: &'a [u8],
}

impl<'a> AcceptPacket<'a> {
  /// Builds an accept packet with default server parameters.
  ///
  /// # Errors
  ///
  /// Returns [`Error::ConnectDataTooLarge`] when the descriptor exceeds the
  /// pre-allocation ceiling.
  pub fn new(connect_data: &'a [u8]) -> Result<Self> {
    if connect_data.len() > MAX_TNS_CONNECT_DATA {
      return Err(Error::ConnectDataTooLarge(connect_data.len()));
    }
    let len = u16::try_from(connect_data.len())
      .map_err(|_| Error::ConnectDataTooLarge(connect_data.len()))?;
    let header = ConnectHeader {
      version: TNS_VERSION_DESIRED,
      service_option: TNS_CHARSET_AL32UTF8,
      connect_data_len: len,
      connect_data_max: len,
      ..ConnectHeader::default()
    };
    Ok(Self {
      header,
      connect_data,
    })
  }

  /// Appends the packet to `out`.
  ///
  /// # Errors
  ///
  /// Returns the header or packet bound failure.
  pub fn encode_into(&self, out: &mut Vec<u8>) -> Result<()> {
    encode_handshake(TnsKind::Accept, &self.header, self.connect_data, out)
  }

  /// Decodes one complete `ACCEPT` packet.
  ///
  /// # Errors
  ///
  /// Returns the packet, header or descriptor bound failure.
  pub fn decode(buf: &'a [u8]) -> Result<Self> {
    let (header, connect_data) = decode_handshake(buf, TnsKind::Accept)?;
    Ok(Self {
      header,
      connect_data,
    })
  }
}

fn encode_handshake(
  kind: TnsKind,
  header: &ConnectHeader,
  connect_data: &[u8],
  out: &mut Vec<u8>,
) -> Result<()> {
  if connect_data.len() > MAX_TNS_CONNECT_DATA {
    return Err(Error::ConnectDataTooLarge(connect_data.len()));
  }
  let packet_header = TnsHeader::for_payload(kind, CONNECT_HEADER_LEN + connect_data.len())?;
  let mut fixed = [0_u8; CONNECT_HEADER_LEN];
  header.encode_into(&mut fixed)?;
  let total = usize::from(packet_header.total_len);
  let start = out.len();
  out.resize(start + total, 0);
  let Some(slot) = out.get_mut(start..) else {
    return Err(Error::PacketTooLarge {
      len: total,
      max: MAX_TNS_PACKET,
    });
  };
  packet_header.encode(slot)?;
  let slot_len = slot.len();
  let fixed_slot = slot
    .get_mut(TNS_HEADER_LEN..TNS_HEADER_LEN + CONNECT_HEADER_LEN)
    .ok_or(Error::NeedBytes {
      need: CONNECT_HEADER_LEN,
      got: slot_len,
    })?;
  fixed_slot.copy_from_slice(&fixed);
  let data_slot = slot
    .get_mut(TNS_HEADER_LEN + CONNECT_HEADER_LEN..)
    .ok_or(Error::NeedBytes {
      need: connect_data.len(),
      got: slot_len,
    })?;
  data_slot.copy_from_slice(connect_data);
  Ok(())
}

fn decode_handshake(buf: &[u8], kind: TnsKind) -> Result<(ConnectHeader, &[u8])> {
  let (_, payload) = split_packet_kind(buf, kind)?;
  let fixed = payload.get(..CONNECT_HEADER_LEN).ok_or(Error::NeedBytes {
    need: CONNECT_HEADER_LEN,
    got: payload.len(),
  })?;
  let header = ConnectHeader::decode(fixed)?;
  let start = usize::from(header.connect_data_offset)
    .checked_sub(TNS_HEADER_LEN)
    .ok_or(Error::BadConnectOffset(header.connect_data_offset))?;
  let len = usize::from(header.connect_data_len);
  if len > MAX_TNS_CONNECT_DATA {
    return Err(Error::ConnectDataTooLarge(len));
  }
  let end = start
    .checked_add(len)
    .ok_or(Error::ConnectDataTooLarge(len))?;
  let connect_data = payload.get(start..end).ok_or(Error::TruncatedPacket {
    need: end + TNS_HEADER_LEN,
    got: buf.len(),
  })?;
  Ok((header, connect_data))
}

/// Appends a `REFUSE` packet carrying `reason` to `out`.
///
/// # Errors
///
/// Returns the packet bound failure.
pub fn encode_refuse(reason: &[u8], out: &mut Vec<u8>) -> Result<()> {
  write_packet(TnsKind::Refuse, reason, out)
}

/// Decodes the reason carried by a `REFUSE` packet.
///
/// # Errors
///
/// Returns the packet or kind failure.
pub fn decode_refuse(buf: &[u8]) -> Result<&[u8]> {
  let (_, body) = split_packet_kind(buf, TnsKind::Refuse)?;
  Ok(body)
}

/// Appends a `REDIRECT` packet carrying a descriptor to `out`.
///
/// # Errors
///
/// Returns the packet bound failure.
pub fn encode_redirect(descriptor: &[u8], out: &mut Vec<u8>) -> Result<()> {
  write_packet(TnsKind::Redirect, descriptor, out)
}

/// Decodes the descriptor carried by a `REDIRECT` packet.
///
/// # Errors
///
/// Returns the packet or kind failure.
pub fn decode_redirect(buf: &[u8]) -> Result<&[u8]> {
  let (_, body) = split_packet_kind(buf, TnsKind::Redirect)?;
  Ok(body)
}

/// One `ADDRESS` entry of a connect descriptor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Address<'a> {
  /// Transport protocol such as `TCP` or `TCPS`.
  pub protocol: Option<&'a str>,
  /// Listener host name.
  pub host: Option<&'a str>,
  /// Listener port.
  pub port: Option<u16>,
  /// Service name from a shared listener.
  pub service: Option<&'a str>,
}

impl<'a> Address<'a> {
  /// Whether this address requires TLS.
  #[inline]
  #[must_use]
  pub fn is_tls(&self) -> bool {
    matches!(self.protocol, Some(protocol) if protocol.eq_ignore_ascii_case("TCPS"))
  }

  fn from_node(node: &SexpNode<'a>) -> Result<Self> {
    let port = field(node, "PORT")
      .map(|raw| {
        raw
          .parse::<u16>()
          .map_err(|_| Error::BadDescriptor("invalid ADDRESS PORT"))
      })
      .transpose()?;
    Ok(Self {
      protocol: field(node, "PROTOCOL"),
      host: field(node, "HOST"),
      port,
      service: field(node, "SERVICE"),
    })
  }
}

/// Parsed `CONNECT_DATA` section.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConnectData<'a> {
  /// Raw `SERVICE_NAME` value.
  pub service_name: Option<&'a str>,
  /// Oracle system identifier.
  pub sid: Option<&'a str>,
  /// Server mode such as `DEDICATED` or `SHARED`.
  pub server: Option<&'a str>,
  /// Tenant prefix of `<tenant>/<pdb>`.
  pub tenant: Option<&'a str>,
  /// Pluggable database suffix of `<tenant>/<pdb>`.
  pub pdb: Option<&'a str>,
}

impl<'a> ConnectData<'a> {
  fn from_node(node: &SexpNode<'a>) -> Self {
    let service_name = field(node, "SERVICE_NAME");
    let (tenant, pdb) = match service_name {
      Some(name) => {
        let (tenant, pdb) = split_service_name(name);
        (Some(tenant), pdb)
      }
      None => (None, None),
    };
    Self {
      service_name,
      sid: field(node, "SID"),
      server: field(node, "SERVER"),
      tenant,
      pdb,
    }
  }
}

/// Parsed connect descriptor.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ConnectDescriptor<'a> {
  /// Root description value, empty when the root carries only children.
  pub name: Option<&'a str>,
  /// Every `ADDRESS` entry found in the descriptor.
  pub address_li: Vec<Address<'a>>,
  /// Parsed `CONNECT_DATA` section.
  pub connect_data: Option<ConnectData<'a>>,
}

impl<'a> ConnectDescriptor<'a> {
  /// Parses one connect descriptor.
  ///
  /// # Errors
  ///
  /// Returns [`Error::BadUtf8`] for non-UTF-8 input or
  /// [`Error::BadDescriptor`] for a grammar violation.
  pub fn parse(buf: &'a [u8]) -> Result<Self> {
    let text = from_utf8(buf).map_err(|_| Error::BadUtf8)?;
    let root = SexpParser::new(text.as_bytes()).parse()?;
    if !root.key.eq_ignore_ascii_case("DESCRIPTION")
      && !root.key.eq_ignore_ascii_case("DESCRIPTION_LIST")
    {
      return Err(Error::BadDescriptor("root is not DESCRIPTION"));
    }
    let mut address_li = Vec::new();
    collect_address(&root, &mut address_li)?;
    let connect_data = find_descendant(&root, "CONNECT_DATA").map(ConnectData::from_node);
    Ok(Self {
      name: root.value,
      address_li,
      connect_data,
    })
  }

  /// Tenant selected by `SERVICE_NAME=<tenant>/<pdb>`.
  #[inline]
  #[must_use]
  pub fn tenant(&self) -> Option<&'a str> {
    self.connect_data.and_then(|data| data.tenant)
  }

  /// Pluggable database selected by `SERVICE_NAME=<tenant>/<pdb>`.
  #[inline]
  #[must_use]
  pub fn pdb(&self) -> Option<&'a str> {
    self.connect_data.and_then(|data| data.pdb)
  }

  /// Oracle system identifier selected by `(SID=...)`.
  #[inline]
  #[must_use]
  pub fn sid(&self) -> Option<&'a str> {
    self.connect_data.and_then(|data| data.sid)
  }
}

/// Splits `<tenant>/<pdb>` into its tenant and optional database.
#[inline]
#[must_use]
pub fn split_service_name(name: &str) -> (&str, Option<&str>) {
  match name.split_once('/') {
    Some((tenant, pdb)) if !tenant.is_empty() && !pdb.is_empty() => (tenant, Some(pdb)),
    _ => (name, None),
  }
}

/// Login name split into its user and optional tenant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UserAtTenant<'a> {
  /// Oracle user.
  pub user: &'a str,
  /// Tenant suffix, absent for a deployment-default login.
  pub tenant: Option<&'a str>,
}

/// Parses `user@tenant` without allocating.
///
/// # Errors
///
/// Returns [`Error::BadLogin`] for an empty user or tenant component.
pub fn parse_user_at_tenant(raw: &str) -> Result<UserAtTenant<'_>> {
  let raw = raw.trim();
  if raw.is_empty() {
    return Err(Error::BadLogin("empty login name"));
  }
  match raw.rsplit_once('@') {
    Some((user, tenant)) => {
      if user.is_empty() {
        return Err(Error::BadLogin("empty user"));
      }
      if tenant.is_empty() {
        return Err(Error::BadLogin("empty tenant"));
      }
      Ok(UserAtTenant {
        user,
        tenant: Some(tenant),
      })
    }
    None => Ok(UserAtTenant {
      user: raw,
      tenant: None,
    }),
  }
}

/// One node of the s-expression descriptor grammar.
#[derive(Debug, Clone, PartialEq, Eq)]
struct SexpNode<'a> {
  key: &'a str,
  value: Option<&'a str>,
  child_li: Vec<SexpNode<'a>>,
}

struct SexpParser<'a> {
  buf: &'a [u8],
  pos: usize,
}

impl<'a> SexpParser<'a> {
  fn new(buf: &'a [u8]) -> Self {
    Self { buf, pos: 0 }
  }

  fn parse(mut self) -> Result<SexpNode<'a>> {
    let node = self.node()?;
    self.skip_space();
    if self.pos != self.buf.len() {
      return Err(Error::BadDescriptor("trailing bytes"));
    }
    Ok(node)
  }

  fn node(&mut self) -> Result<SexpNode<'a>> {
    self.skip_space();
    self.expect_open()?;
    let key = self.key_token()?;
    self.skip_space();
    let value = if self.peek() == Some(b'=') {
      self.pos += 1;
      self.skip_space();
      if self.peek() == Some(b'(') {
        None
      } else {
        Some(self.value_token()?)
      }
    } else {
      None
    };
    let mut child_li = Vec::new();
    loop {
      self.skip_space();
      match self.peek() {
        Some(b'(') => child_li.push(self.node()?),
        Some(b')') => {
          self.pos += 1;
          break;
        }
        Some(_) => return Err(Error::BadDescriptor("unexpected token")),
        None => return Err(Error::BadDescriptor("unbalanced parentheses")),
      }
    }
    Ok(SexpNode {
      key,
      value,
      child_li,
    })
  }

  fn expect_open(&mut self) -> Result<()> {
    if self.peek() == Some(b'(') {
      self.pos += 1;
      return Ok(());
    }
    Err(Error::BadDescriptor("expected '('"))
  }

  fn key_token(&mut self) -> Result<&'a str> {
    let start = self.pos;
    while let Some(byte) = self.peek() {
      if byte == b'=' || byte == b'(' || byte == b')' || byte.is_ascii_whitespace() {
        break;
      }
      self.pos += 1;
    }
    let raw = self
      .buf
      .get(start..self.pos)
      .ok_or(Error::BadDescriptor("truncated key"))?;
    let text = from_utf8(raw).map_err(|_| Error::BadUtf8)?;
    if text.is_empty() {
      return Err(Error::BadDescriptor("empty key"));
    }
    Ok(text)
  }

  fn value_token(&mut self) -> Result<&'a str> {
    let start = self.pos;
    while let Some(byte) = self.peek() {
      if byte == b'(' || byte == b')' {
        break;
      }
      self.pos += 1;
    }
    let raw = self
      .buf
      .get(start..self.pos)
      .ok_or(Error::BadDescriptor("truncated value"))?;
    let text = from_utf8(raw).map_err(|_| Error::BadUtf8)?;
    let text = text.trim();
    if text.is_empty() {
      return Err(Error::BadDescriptor("empty value"));
    }
    Ok(text)
  }

  fn skip_space(&mut self) {
    while let Some(byte) = self.peek() {
      if !byte.is_ascii_whitespace() {
        break;
      }
      self.pos += 1;
    }
  }

  fn peek(&self) -> Option<u8> {
    self.buf.get(self.pos).copied()
  }
}

fn field<'a>(node: &SexpNode<'a>, key: &str) -> Option<&'a str> {
  node
    .child_li
    .iter()
    .find(|child| child.key.eq_ignore_ascii_case(key))
    .and_then(|child| child.value)
}

fn find_descendant<'n, 'a>(node: &'n SexpNode<'a>, key: &str) -> Option<&'n SexpNode<'a>> {
  node
    .child_li
    .iter()
    .find(|child| child.key.eq_ignore_ascii_case(key))
    .or_else(|| {
      node
        .child_li
        .iter()
        .find_map(|child| find_descendant(child, key))
    })
}

fn collect_address<'a>(node: &SexpNode<'a>, out: &mut Vec<Address<'a>>) -> Result<()> {
  for child in &node.child_li {
    if child.key.eq_ignore_ascii_case("ADDRESS") {
      out.push(Address::from_node(child)?);
    } else {
      collect_address(child, out)?;
    }
  }
  Ok(())
}
