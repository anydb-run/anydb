//! Per-connection client metadata and `CLIENT` / `HELLO SETNAME` handlers.
//!
//! Covers the eight Valkey 9.2.2 commands in `VK3_38`:
//! `HELLO`, `CLIENT SETNAME`, `CLIENT GETNAME`, `CLIENT SETINFO`,
//! `CLIENT ID`, `CLIENT INFO`, `CLIENT HELP`, and `CLIENT CAPA`.
//!
//! All metadata lives strictly on the owning connection with bounded byte
//! limits and printable-ASCII validation. Nothing is shared across connections
//! or leaked across resource re-authentication.

use core::{cell::Cell, error::Error, fmt, result::Result as CoreResult};

use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::{CmdArg, RespVersion};
use itoa::Buffer;

/// Maximum byte length allowed for a connection name (`SETNAME`).
pub const MAX_CLIENT_NAME_LEN: usize = 256;

/// Maximum byte length allowed for `CLIENT SETINFO` attribute values.
pub const MAX_LIB_FIELD_LEN: usize = 256;

/// Bounded per-connection capability bitmask declared via `CLIENT CAPA`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(transparent)]
pub struct ClientCapa(u8);

impl ClientCapa {
  /// No capabilities declared.
  pub const NONE: Self = Self(0);
  /// Client understands `-REDIRECT` responses.
  pub const REDIRECT: Self = Self(1 << 0);

  /// Returns the raw capability bitmask.
  #[inline]
  #[must_use]
  pub const fn bits(self) -> u8 {
    self.0
  }

  /// Whether no capabilities are enabled.
  #[inline]
  #[must_use]
  pub const fn is_empty(self) -> bool {
    self.0 == 0
  }

  /// Whether all bits in `other` are enabled.
  #[inline]
  #[must_use]
  pub const fn contains(self, other: Self) -> bool {
    self.0 & other.0 == other.0
  }

  /// Combines two capability masks.
  #[inline]
  #[must_use]
  pub const fn union(self, other: Self) -> Self {
    Self(self.0 | other.0)
  }

  /// Whether the `redirect` capability is enabled.
  #[inline]
  #[must_use]
  pub const fn has_redirect(self) -> bool {
    self.contains(Self::REDIRECT)
  }

  /// Parses one supported capability token (ASCII case-insensitive).
  ///
  /// Unknown capabilities return `None` and are ignored, matching Valkey 8.0+ / 9.2.2.
  #[must_use]
  pub fn from_token(raw: &[u8]) -> Option<Self> {
    if raw.eq_ignore_ascii_case(b"redirect") {
      Some(Self::REDIRECT)
    } else {
      None
    }
  }
}

/// Errors produced by `CLIENT` subcommands and `HELLO SETNAME` validation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClientErr {
  /// Missing, extra, or unrecognized command syntax.
  Syntax,
  /// Connection name contains whitespace, control bytes, or non-ASCII bytes.
  InvalidName,
  /// Connection name exceeds [`MAX_CLIENT_NAME_LEN`].
  NameTooLong,
  /// `lib-name` contains whitespace, control bytes, or non-ASCII bytes.
  InvalidLibName,
  /// `lib-ver` contains whitespace, control bytes, or non-ASCII bytes.
  InvalidLibVer,
  /// `lib-name` or `lib-ver` exceeds [`MAX_LIB_FIELD_LEN`].
  LibFieldTooLong,
  /// Unrecognized option passed to `CLIENT SETINFO`.
  UnknownSetInfoOption,
  /// Client identifier is zero or exceeds `i64::MAX`.
  InvalidClientId,
}

impl ClientErr {
  /// Returns the static RESP error line body without leading `-` or trailing CRLF.
  #[must_use]
  pub const fn message(self) -> &'static str {
    match self {
      Self::Syntax => "ERR syntax error",
      Self::InvalidName => {
        "ERR Client names cannot contain spaces, newlines or special characters."
      }
      Self::NameTooLong => "ERR Client name exceeds maximum length.",
      Self::InvalidLibName => "ERR lib-name cannot contain spaces, newlines or special characters.",
      Self::InvalidLibVer => "ERR lib-ver cannot contain spaces, newlines or special characters.",
      Self::LibFieldTooLong => "ERR Client library attribute exceeds maximum length.",
      Self::UnknownSetInfoOption => "ERR Unrecognized option. Check CLIENT HELP.",
      Self::InvalidClientId => "ERR invalid client id",
    }
  }

  /// Returns [`Self::message`] as raw wire bytes for `put_error`.
  #[must_use]
  pub const fn wire_bytes(self) -> &'static [u8] {
    self.message().as_bytes()
  }
}

impl fmt::Display for ClientErr {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(self.message())
  }
}

impl Error for ClientErr {}

/// Supported `CLIENT` subcommands.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ClientCmd {
  Capa,
  GetName,
  Help,
  Id,
  Info,
  SetInfo,
  SetName,
}

impl ClientCmd {
  /// Matches a `CLIENT` subcommand token ASCII case-insensitively.
  #[must_use]
  pub fn from_sub(sub: &[u8]) -> Option<Self> {
    if sub.eq_ignore_ascii_case(b"CAPA") {
      Some(Self::Capa)
    } else if sub.eq_ignore_ascii_case(b"GETNAME") {
      Some(Self::GetName)
    } else if sub.eq_ignore_ascii_case(b"HELP") {
      Some(Self::Help)
    } else if sub.eq_ignore_ascii_case(b"ID") {
      Some(Self::Id)
    } else if sub.eq_ignore_ascii_case(b"INFO") {
      Some(Self::Info)
    } else if sub.eq_ignore_ascii_case(b"SETINFO") {
      Some(Self::SetInfo)
    } else if sub.eq_ignore_ascii_case(b"SETNAME") {
      Some(Self::SetName)
    } else {
      None
    }
  }
}

/// Allowlisted connection-local context exposed by `CLIENT INFO`.
///
/// Deliberately omits tenant/resource ids, credentials, prefixes, peer
/// addresses, upstream replica endpoints, and any other connection's state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ClientInfoCtx {
  /// Selected logical database index of the current session.
  pub db: u64,
  /// Active RESP protocol dialect negotiated by the current session.
  pub version: RespVersion,
  /// Whether the current session reads from a replicated resource.
  pub replica: bool,
}

/// Bounded per-connection metadata retained on the owning connection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClientMeta {
  id: u64,
  name: Option<Vec<u8>>,
  lib_name: Option<Vec<u8>>,
  lib_ver: Option<Vec<u8>>,
  capa: ClientCapa,
}

impl ClientMeta {
  /// Creates empty connection metadata bound to `id`.
  #[must_use]
  pub const fn new(id: u64) -> Self {
    Self {
      id,
      name: None,
      lib_name: None,
      lib_ver: None,
      capa: ClientCapa::NONE,
    }
  }

  /// Creates empty connection metadata with a freshly allocated positive id.
  #[must_use]
  pub fn with_new_id() -> Self {
    Self::new(next_client_id())
  }

  /// Clears mutable session metadata while keeping the connection id stable.
  ///
  /// Call this when a connection re-authenticates to a different resource or
  /// principal so attributes from the previous session never leak across scopes.
  pub fn reset_for_reauth(&mut self) {
    self.name = None;
    self.lib_name = None;
    self.lib_ver = None;
    self.capa = ClientCapa::NONE;
  }

  /// Returns the connection's identifier.
  #[inline]
  #[must_use]
  pub const fn id(&self) -> u64 {
    self.id
  }

  /// Returns the connection name, if set.
  #[inline]
  #[must_use]
  pub fn name(&self) -> Option<&[u8]> {
    self.name.as_deref()
  }

  /// Returns the client library name set via `CLIENT SETINFO`, if any.
  #[inline]
  #[must_use]
  pub fn lib_name(&self) -> Option<&[u8]> {
    self.lib_name.as_deref()
  }

  /// Returns the client library version set via `CLIENT SETINFO`, if any.
  #[inline]
  #[must_use]
  pub fn lib_ver(&self) -> Option<&[u8]> {
    self.lib_ver.as_deref()
  }

  /// Returns the declared capability bitmask.
  #[inline]
  #[must_use]
  pub const fn capa(&self) -> ClientCapa {
    self.capa
  }

  /// Validates and updates the connection name; leaves the prior value intact on error.
  pub fn set_name(&mut self, raw: &[u8]) -> CoreResult<(), ClientErr> {
    let validated = validate_name(raw)?;
    self.name = validated.map(|bytes| bytes.to_vec());
    Ok(())
  }

  /// Validates and updates `lib-name`; leaves the prior value intact on error.
  pub fn set_lib_name(&mut self, raw: &[u8]) -> CoreResult<(), ClientErr> {
    let validated = validate_lib_field(raw, ClientErr::InvalidLibName)?;
    self.lib_name = validated.map(|bytes| bytes.to_vec());
    Ok(())
  }

  /// Validates and updates `lib-ver`; leaves the prior value intact on error.
  pub fn set_lib_ver(&mut self, raw: &[u8]) -> CoreResult<(), ClientErr> {
    let validated = validate_lib_field(raw, ClientErr::InvalidLibVer)?;
    self.lib_ver = validated.map(|bytes| bytes.to_vec());
    Ok(())
  }

  /// Records a capability token if recognized; ignores unknown tokens.
  pub fn apply_capa(&mut self, raw: &[u8]) {
    if let Some(flag) = ClientCapa::from_token(raw) {
      self.capa = self.capa.union(flag);
    }
  }

  /// Formats the single-line `CLIENT INFO` reply using only allowlisted fields.
  #[must_use]
  pub fn format_info(&self, ctx: ClientInfoCtx) -> Vec<u8> {
    let mut out = Vec::with_capacity(96);
    let mut num = Buffer::new();
    push_field(&mut out, b"id", num.format(self.id).as_bytes(), false);
    push_field(&mut out, b"name", self.name().unwrap_or_default(), true);
    push_field(&mut out, b"db", num.format(ctx.db).as_bytes(), true);
    push_field(
      &mut out,
      b"lib-name",
      self.lib_name().unwrap_or_default(),
      true,
    );
    push_field(
      &mut out,
      b"lib-ver",
      self.lib_ver().unwrap_or_default(),
      true,
    );
    let resp = match ctx.version {
      RespVersion::Resp2 => b"2".as_slice(),
      RespVersion::Resp3 => b"3".as_slice(),
    };
    push_field(&mut out, b"resp", resp, true);
    let flags = if ctx.replica {
      b"S".as_slice()
    } else {
      b"N".as_slice()
    };
    push_field(&mut out, b"flags", flags, true);
    let capa = if self.capa.has_redirect() {
      b"redirect".as_slice()
    } else {
      b"".as_slice()
    };
    push_field(&mut out, b"capa", capa, true);
    out.push(b'\n');
    out
  }
}

/// Validated `HELLO ... SETNAME <name>` change awaiting atomic commit.
///
/// Constructing this value before authentication and protocol negotiation ensures
/// a rejected `SETNAME` never mutates the active session, and a failed `AUTH`
/// never commits a pending name.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PreparedHelloName<'a>(Option<Option<&'a [u8]>>);

impl<'a> PreparedHelloName<'a> {
  /// Returns a no-op update that leaves the connection name unchanged.
  #[inline]
  #[must_use]
  pub const fn unchanged() -> Self {
    Self(None)
  }

  /// Applies the validated name update to `meta`.
  pub fn apply_to(self, meta: &mut ClientMeta) {
    if let Some(next_name) = self.0 {
      meta.name = next_name.map(|bytes| bytes.to_vec());
    }
  }
}

const MAX_CLIENT_ID: u64 = i64::MAX as u64;

thread_local! {
  static NEXT_CLIENT_ID: Cell<u64> = const { Cell::new(1) };
}

/// Allocates a monotonically increasing positive client identifier in
/// `1..=i64::MAX` on the current worker thread without atomics.
pub fn next_client_id() -> u64 {
  NEXT_CLIENT_ID.with(|cell| {
    let current = cell.get();
    let id = if current == 0 || current > MAX_CLIENT_ID {
      1
    } else {
      current
    };
    let next = if id == MAX_CLIENT_ID { 1 } else { id + 1 };
    cell.set(next);
    id
  })
}

/// Validates a connection name shared by `HELLO SETNAME` and `CLIENT SETNAME`.
///
/// An empty byte slice returns `Ok(None)` to clear the stored name. Non-empty
/// names must not exceed [`MAX_CLIENT_NAME_LEN`] and may only contain printable
/// non-space ASCII bytes (`0x21..=0x7e`).
pub fn validate_name(raw: &[u8]) -> CoreResult<Option<&[u8]>, ClientErr> {
  validate_token(
    raw,
    MAX_CLIENT_NAME_LEN,
    ClientErr::NameTooLong,
    ClientErr::InvalidName,
  )
}

/// Pre-validates an optional `HELLO ... SETNAME <name>` argument before auth or version switch.
pub fn prepare_hello_name(setname: Option<&[u8]>) -> CoreResult<PreparedHelloName<'_>, ClientErr> {
  match setname {
    None => Ok(PreparedHelloName::unchanged()),
    Some(raw) => Ok(PreparedHelloName(Some(validate_name(raw)?))),
  }
}

/// Parsed `CLIENT` subcommand paired with its remaining argument slice.
pub type ParsedClientCmd<'a, 'b> = (ClientCmd, &'a [CmdArg<'b>]);

/// Parses a `CLIENT` command's argument list (excluding the `CLIENT` token).
pub fn parse_client_cmd<'a, 'b>(
  args: &'a [CmdArg<'b>],
) -> CoreResult<ParsedClientCmd<'a, 'b>, ClientErr> {
  let Some(sub) = args.first() else {
    return Err(ClientErr::Syntax);
  };
  let cmd = ClientCmd::from_sub(sub.as_bytes()).ok_or(ClientErr::Syntax)?;
  Ok((cmd, &args[1..]))
}

/// Parses and executes a `CLIENT` command (with `args` excluding `CLIENT`).
pub fn dispatch(
  meta: &mut ClientMeta,
  args: &[CmdArg<'_>],
  ctx: ClientInfoCtx,
) -> CoreResult<Reply, ClientErr> {
  let (cmd, sub_args) = parse_client_cmd(args)?;
  run(meta, cmd, sub_args, ctx)
}

/// Executes one parsed `CLIENT` subcommand (with `args` excluding `CLIENT` and the subcommand).
pub fn run(
  meta: &mut ClientMeta,
  cmd: ClientCmd,
  args: &[CmdArg<'_>],
  ctx: ClientInfoCtx,
) -> CoreResult<Reply, ClientErr> {
  match cmd {
    ClientCmd::Capa => client_capa(meta, args),
    ClientCmd::GetName => client_getname(meta, args),
    ClientCmd::Help => client_help(args),
    ClientCmd::Id => client_id(meta, args),
    ClientCmd::Info => client_info(meta, args, ctx),
    ClientCmd::SetInfo => client_setinfo(meta, args),
    ClientCmd::SetName => client_setname(meta, args),
  }
}

fn is_safe_token_byte(byte: u8) -> bool {
  (b'!'..=b'~').contains(&byte)
}

fn validate_token(
  raw: &[u8],
  max_len: usize,
  too_long: ClientErr,
  invalid: ClientErr,
) -> CoreResult<Option<&[u8]>, ClientErr> {
  if raw.is_empty() {
    return Ok(None);
  }
  if raw.len() > max_len {
    return Err(too_long);
  }
  if raw.iter().any(|&byte| !is_safe_token_byte(byte)) {
    return Err(invalid);
  }
  Ok(Some(raw))
}

fn validate_lib_field(raw: &[u8], invalid: ClientErr) -> CoreResult<Option<&[u8]>, ClientErr> {
  validate_token(raw, MAX_LIB_FIELD_LEN, ClientErr::LibFieldTooLong, invalid)
}

fn push_field(out: &mut Vec<u8>, key: &[u8], value: &[u8], leading_space: bool) {
  if leading_space {
    out.push(b' ');
  }
  out.extend_from_slice(key);
  out.push(b'=');
  out.extend_from_slice(value);
}

fn client_capa(meta: &mut ClientMeta, args: &[CmdArg<'_>]) -> CoreResult<Reply, ClientErr> {
  if args.is_empty() {
    return Err(ClientErr::Syntax);
  }
  for arg in args {
    meta.apply_capa(arg.as_bytes());
  }
  Ok(Reply::status(b"OK"))
}

fn client_getname(meta: &ClientMeta, args: &[CmdArg<'_>]) -> CoreResult<Reply, ClientErr> {
  if !args.is_empty() {
    return Err(ClientErr::Syntax);
  }
  Ok(match meta.name() {
    Some(name) => Reply::Bulk(name.to_vec()),
    None => Reply::Null,
  })
}

fn client_id(meta: &ClientMeta, args: &[CmdArg<'_>]) -> CoreResult<Reply, ClientErr> {
  if !args.is_empty() {
    return Err(ClientErr::Syntax);
  }
  let id = i64::try_from(meta.id()).map_err(|_| ClientErr::InvalidClientId)?;
  if id <= 0 {
    return Err(ClientErr::InvalidClientId);
  }
  Ok(Reply::Integer(id))
}

fn client_info(
  meta: &ClientMeta,
  args: &[CmdArg<'_>],
  ctx: ClientInfoCtx,
) -> CoreResult<Reply, ClientErr> {
  if !args.is_empty() {
    return Err(ClientErr::Syntax);
  }
  Ok(Reply::Bulk(meta.format_info(ctx)))
}

fn client_setinfo(meta: &mut ClientMeta, args: &[CmdArg<'_>]) -> CoreResult<Reply, ClientErr> {
  let [opt, value] = args else {
    return Err(ClientErr::Syntax);
  };
  let opt = opt.as_bytes();
  if opt.eq_ignore_ascii_case(b"LIB-NAME") {
    meta.set_lib_name(value.as_bytes())?;
    Ok(Reply::status(b"OK"))
  } else if opt.eq_ignore_ascii_case(b"LIB-VER") {
    meta.set_lib_ver(value.as_bytes())?;
    Ok(Reply::status(b"OK"))
  } else {
    Err(ClientErr::UnknownSetInfoOption)
  }
}

fn client_setname(meta: &mut ClientMeta, args: &[CmdArg<'_>]) -> CoreResult<Reply, ClientErr> {
  let [name] = args else {
    return Err(ClientErr::Syntax);
  };
  meta.set_name(name.as_bytes())?;
  Ok(Reply::status(b"OK"))
}

const HELP_LINES: &[&[u8]] = &[
  b"CLIENT <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
  b"CAPA <capability> [<capability> ...]",
  b"    Declare client capabilities. Supported: redirect.",
  b"GETNAME",
  b"    Return the name of the current connection.",
  b"HELP",
  b"    Prints this help.",
  b"ID",
  b"    Return the unique client ID of the current connection.",
  b"INFO",
  b"    Return information about the current connection.",
  b"SETINFO <LIB-NAME libname | LIB-VER libver>",
  b"    Set client library metadata attributes.",
  b"SETNAME <connection-name>",
  b"    Set the name of the current connection.",
];

fn client_help(args: &[CmdArg<'_>]) -> CoreResult<Reply, ClientErr> {
  if !args.is_empty() {
    return Err(ClientErr::Syntax);
  }
  Ok(Reply::Array(
    HELP_LINES
      .iter()
      .map(|line| Reply::Bulk(line.to_vec()))
      .collect(),
  ))
}
