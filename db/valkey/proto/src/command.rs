//! Zero-copy slicing of the core Valkey command frames.
//!
//! [`CmdArgLi`] normalizes a RESP command array or an inline line into one
//! argument list whose payload bytes stay in the receive buffer.
//! [`CmdArgLi::parse_core`] then recognizes the connection commands the
//! session dispatches before the per-database command table.

use core::{fmt, mem};

use crate::{
  RespVersion,
  error::{Error, Result},
  frame::{PREALLOC_CAP, RespFrame},
  inline::{CmdArg, parse_inline_into},
};

const INLINE_SLOTS: usize = 8;

/// Argument list of one command with inline small-arity slots and reusable
/// overflow capacity across [`Self::clear`] calls.
#[derive(Clone)]
pub struct CmdArgLi<'a> {
  inline: [CmdArg<'a>; INLINE_SLOTS],
  inline_len: usize,
  overflow: Vec<CmdArg<'a>>,
  in_overflow: bool,
}

impl fmt::Debug for CmdArgLi<'_> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("CmdArgLi")
      .field("arg_li", &self.arg_li())
      .finish()
  }
}

impl PartialEq for CmdArgLi<'_> {
  #[inline]
  fn eq(&self, other: &Self) -> bool {
    self.arg_li() == other.arg_li()
  }
}

impl Eq for CmdArgLi<'_> {}

impl Default for CmdArgLi<'_> {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl<'a> CmdArgLi<'a> {
  /// Creates an empty reusable argument buffer with zero heap allocations.
  #[inline]
  #[must_use]
  pub const fn new() -> Self {
    Self {
      inline: [const { CmdArg::Borrowed(b"") }; INLINE_SLOTS],
      inline_len: 0,
      overflow: Vec::new(),
      in_overflow: false,
    }
  }

  /// Creates an empty buffer preallocated for at least `cap` arguments.
  #[must_use]
  pub fn with_capacity(cap: usize) -> Self {
    if cap <= INLINE_SLOTS {
      Self::new()
    } else {
      Self {
        inline: [const { CmdArg::Borrowed(b"") }; INLINE_SLOTS],
        inline_len: 0,
        overflow: Vec::with_capacity(cap),
        in_overflow: true,
      }
    }
  }

  /// Number of argument slots available without reallocating.
  #[inline]
  #[must_use]
  pub fn capacity(&self) -> usize {
    INLINE_SLOTS.max(self.overflow.capacity())
  }

  /// Clears all arguments while retaining any allocated overflow capacity.
  #[inline]
  pub fn clear(&mut self) {
    if self.in_overflow {
      self.overflow.clear();
      self.in_overflow = false;
    } else {
      for slot in &mut self.inline[..self.inline_len] {
        *slot = CmdArg::Borrowed(b"");
      }
      self.inline_len = 0;
    }
  }

  /// Clears previous arguments and prepares slot storage for `expected` items.
  #[inline]
  pub fn prepare_slots(&mut self, expected: usize) {
    self.clear();
    if expected > INLINE_SLOTS {
      let cap = expected.min(PREALLOC_CAP);
      if self.overflow.capacity() < cap {
        self.overflow.reserve(cap);
      }
      self.in_overflow = true;
    }
  }

  /// Appends one argument, spilling into the reusable overflow vector only when
  /// more than [`INLINE_SLOTS`] arguments are present.
  #[inline]
  pub fn push(&mut self, arg: CmdArg<'a>) {
    if self.in_overflow {
      self.overflow.push(arg);
      return;
    }
    if self.inline_len < INLINE_SLOTS {
      self.inline[self.inline_len] = arg;
      self.inline_len += 1;
      return;
    }
    self.overflow.clear();
    self.overflow.reserve(INLINE_SLOTS + 1);
    for slot in &mut self.inline {
      self
        .overflow
        .push(mem::replace(slot, CmdArg::Borrowed(b"")));
    }
    self.inline_len = 0;
    self.in_overflow = true;
    self.overflow.push(arg);
  }

  /// Slices a RESP array of bulk or simple strings into command arguments.
  pub fn from_frame(frame: &RespFrame<'a>) -> Result<Self> {
    let RespFrame::Array(Some(item_li)) = frame else {
      return Err(Error::Command);
    };
    let mut out = Self::with_capacity(item_li.len());
    for item in item_li {
      match item {
        RespFrame::Bulk(Some(raw)) | RespFrame::Simple(raw) => {
          out.push(CmdArg::Borrowed(raw));
        }
        _ => return Err(Error::Command),
      }
    }
    Ok(out)
  }

  /// Splits an inline line into command arguments.
  pub fn from_inline(line: &'a [u8]) -> Result<Self> {
    let mut out = Self::new();
    parse_inline_into(line, &mut out)?;
    Ok(out)
  }

  /// Wraps an already decoded argument list.
  #[must_use]
  pub fn from_arg_li(arg_li: Vec<CmdArg<'a>>) -> Self {
    if arg_li.is_empty() {
      Self::new()
    } else {
      Self {
        inline: [const { CmdArg::Borrowed(b"") }; INLINE_SLOTS],
        inline_len: 0,
        overflow: arg_li,
        in_overflow: true,
      }
    }
  }

  /// Command name, or `None` for an empty request.
  #[inline]
  #[must_use]
  pub fn name(&self) -> Option<&[u8]> {
    self.arg_li().first().map(CmdArg::as_bytes)
  }

  /// Every argument including the command name.
  #[inline]
  #[must_use]
  pub fn arg_li(&self) -> &[CmdArg<'a>] {
    if self.in_overflow {
      &self.overflow
    } else {
      &self.inline[..self.inline_len]
    }
  }

  /// Arguments after the command name.
  #[inline]
  #[must_use]
  pub fn rest(&self) -> &[CmdArg<'a>] {
    self.arg_li().get(1..).unwrap_or(&[])
  }

  /// Number of arguments including the command name.
  #[inline]
  #[must_use]
  pub fn len(&self) -> usize {
    if self.in_overflow {
      self.overflow.len()
    } else {
      self.inline_len
    }
  }

  /// Whether no argument is present.
  #[inline]
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.len() == 0
  }

  /// Parses arguments of a `HELLO` command without re-checking the command name.
  #[inline]
  pub fn parse_hello_args(&self) -> Result<HelloArg<'_>> {
    parse_hello(self.rest())
  }

  /// Parses arguments of an `AUTH` command without re-checking the command name.
  #[inline]
  pub fn parse_auth_args(&self) -> Result<AuthArg<'_>> {
    parse_auth(self.rest())
  }

  /// Recognizes one core connection command.
  ///
  /// The name comparison is ASCII case-insensitive like the Valkey command
  /// table. A known name with a malformed argument list fails; any other name
  /// yields [`CoreCmd::Other`] so the caller can consult its command table.
  pub fn parse_core(&self) -> Result<CoreCmd<'_>> {
    let Some(name) = self.name() else {
      return Ok(CoreCmd::Other);
    };
    let rest = self.rest();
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
  if digits.is_empty()
    || (digits.len() > 1 && digits[0] == b'0')
    || !digits.iter().all(u8::is_ascii_digit)
  {
    return Err(Error::Integer);
  }
  if negative {
    if digits == b"0" {
      return Err(Error::Integer);
    }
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
