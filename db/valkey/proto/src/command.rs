//! Zero-copy slicing of the core Valkey command frames.
//!
//! [`CmdArgLi`] normalizes a RESP command array or an inline line into one
//! argument list whose payload bytes stay in the receive buffer.
//! [`CmdArgLi::parse_core`] then recognizes the connection commands the
//! session dispatches before the per-database command table.

use crate::{
  RespVersion,
  error::{Error, Result},
  frame::RespFrame,
  inline::{CmdArg, parse_inline},
};

/// Argument list of one command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CmdArgLi<'a> {
  arg_li: Vec<CmdArg<'a>>,
}

impl<'a> CmdArgLi<'a> {
  /// Slices a RESP array of bulk or simple strings into command arguments.
  pub fn from_frame(frame: &RespFrame<'a>) -> Result<Self> {
    let RespFrame::Array(Some(item_li)) = frame else {
      return Err(Error::Command);
    };
    let mut arg_li = Vec::with_capacity(item_li.len());
    for item in item_li {
      match item {
        RespFrame::Bulk(Some(raw)) | RespFrame::Simple(raw) => {
          arg_li.push(CmdArg::Borrowed(raw));
        }
        _ => return Err(Error::Command),
      }
    }
    Ok(Self { arg_li })
  }

  /// Splits an inline line into command arguments.
  pub fn from_inline(line: &'a [u8]) -> Result<Self> {
    Ok(Self::from_arg_li(parse_inline(line)?))
  }

  /// Wraps an already decoded argument list.
  #[must_use]
  pub fn from_arg_li(arg_li: Vec<CmdArg<'a>>) -> Self {
    Self { arg_li }
  }

  /// Command name, or `None` for an empty request.
  #[inline]
  #[must_use]
  pub fn name(&self) -> Option<&[u8]> {
    self.arg_li.first().map(CmdArg::as_bytes)
  }

  /// Every argument including the command name.
  #[inline]
  #[must_use]
  pub fn arg_li(&self) -> &[CmdArg<'a>] {
    &self.arg_li
  }

  /// Arguments after the command name.
  #[inline]
  #[must_use]
  pub fn rest(&self) -> &[CmdArg<'a>] {
    self.arg_li.get(1..).unwrap_or(&[])
  }

  /// Number of arguments including the command name.
  #[inline]
  #[must_use]
  pub fn len(&self) -> usize {
    self.arg_li.len()
  }

  /// Whether no argument is present.
  #[inline]
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.arg_li.is_empty()
  }

  /// Recognizes one core connection command.
  ///
  /// The name comparison is ASCII case-insensitive like the Valkey command
  /// table. A known name with a malformed argument list fails; any other name
  /// yields [`CoreCmd::Other`] so the caller can consult its command table.
  pub fn parse_core(&self) -> Result<CoreCmd<'_>> {
    let Some(name) = self.arg_li.first() else {
      return Ok(CoreCmd::Other);
    };
    let rest = &self.arg_li[1..];
    let name = name.as_bytes();
    if name.eq_ignore_ascii_case(b"HELLO") {
      Ok(CoreCmd::Hello(parse_hello(rest)?))
    } else if name.eq_ignore_ascii_case(b"AUTH") {
      Ok(CoreCmd::Auth(parse_auth(rest)?))
    } else {
      Ok(CoreCmd::Other)
    }
  }
}

/// One recognized core command and its borrowed arguments.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CoreCmd<'a> {
  /// `HELLO 2|3 [AUTH user pass] [SETNAME name]`.
  Hello(HelloArg<'a>),
  /// `AUTH [user] password`.
  Auth(AuthArg<'a>),
  /// Any command outside the core connection set.
  Other,
}

/// One `AUTH user password` pair.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AuthPair<'a> {
  /// ACL user name.
  pub user: &'a [u8],
  /// Password credential.
  pub pass: &'a [u8],
}

/// Parsed `HELLO` arguments.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HelloArg<'a> {
  /// Requested dialect, or `None` when `HELLO` only reports the session.
  pub version: Option<RespVersion>,
  /// Inline `AUTH` credentials.
  pub auth: Option<AuthPair<'a>>,
  /// Requested client name.
  pub setname: Option<&'a [u8]>,
}

/// Parsed `AUTH` arguments.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AuthArg<'a> {
  /// ACL user name when the two-argument form was used.
  pub user: Option<&'a [u8]>,
  /// Password credential.
  pub pass: &'a [u8],
}

fn parse_hello<'a>(rest: &'a [CmdArg<'a>]) -> Result<HelloArg<'a>> {
  let (version, mut idx) = match rest.first() {
    Some(arg) => (Some(parse_hello_ver(arg.as_bytes())?), 1),
    None => (None, 0),
  };
  let mut auth = None;
  let mut setname = None;
  while let Some(arg) = rest.get(idx) {
    let option = arg.as_bytes();
    idx += 1;
    if option.eq_ignore_ascii_case(b"AUTH") {
      if auth.is_some() {
        return Err(Error::Command);
      }
      let Some(user) = rest.get(idx) else {
        return Err(Error::Arity);
      };
      let Some(pass) = rest.get(idx + 1) else {
        return Err(Error::Arity);
      };
      auth = Some(AuthPair {
        user: user.as_bytes(),
        pass: pass.as_bytes(),
      });
      idx += 2;
    } else if option.eq_ignore_ascii_case(b"SETNAME") {
      if setname.is_some() {
        return Err(Error::Command);
      }
      let Some(name) = rest.get(idx) else {
        return Err(Error::Arity);
      };
      setname = Some(name.as_bytes());
      idx += 1;
    } else {
      return Err(Error::Command);
    }
  }
  Ok(HelloArg {
    version,
    auth,
    setname,
  })
}

fn parse_auth<'a>(rest: &'a [CmdArg<'a>]) -> Result<AuthArg<'a>> {
  match rest {
    [pass] => Ok(AuthArg {
      user: None,
      pass: pass.as_bytes(),
    }),
    [user, pass] => Ok(AuthArg {
      user: Some(user.as_bytes()),
      pass: pass.as_bytes(),
    }),
    _ => Err(Error::Arity),
  }
}

/// Parses the `HELLO` protocol version.
///
/// A well-formed decimal — including a negative one or a value above `u32` —
/// is a version request the server cannot satisfy, so it maps to
/// [`Error::ProtoVersion`] and the caller answers `-NOPROTO`. Only text that
/// is not decimal digits at all is an [`Error::Integer`].
fn parse_hello_ver(raw: &[u8]) -> Result<RespVersion> {
  let (negative, digits) = match raw.split_first() {
    Some((b'-', rest)) => (true, rest),
    _ => (false, raw),
  };
  if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
    return Err(Error::Integer);
  }
  if negative {
    return Err(Error::ProtoVersion);
  }
  let mut value = 0_u32;
  for &byte in digits {
    value = value
      .checked_mul(10)
      .and_then(|acc| acc.checked_add(u32::from(byte - b'0')))
      .ok_or(Error::ProtoVersion)?;
  }
  RespVersion::from_hello_ver(value).ok_or(Error::ProtoVersion)
}
