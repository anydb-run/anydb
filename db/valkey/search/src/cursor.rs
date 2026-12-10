//! Bounded persisted state of one `WITHCURSOR` stream.
//!
//! A cursor row stores the query, the original option/pipeline tail, the bound
//! parameters and the next result offset instead of the remaining hits. Every
//! read re-executes the bounded page request, so a cursor costs the same
//! whether it has one row or a million left to return.

use std::time::{SystemTime, UNIX_EPOCH};

use crate::{
  codec::{Reader, put_raw, put_str, put_u32, put_u64, read_str},
  error::{Error, Result},
  param::{ParamBag, ParamValue},
};

/// Cursor of one `FT.SEARCH` stream.
pub const CURSOR_SEARCH: u8 = 0;
/// Cursor of one `FT.AGGREGATE` stream.
pub const CURSOR_AGG: u8 = 1;
/// Default idle window of one cursor.
pub const DEFAULT_CURSOR_MAX_IDLE_MS: u64 = 300_000;
/// Default absolute lifetime of one cursor.
pub const DEFAULT_CURSOR_EXPIRES_MS: u64 = 600_000;

/// Stream a cursor row belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CursorKind {
  /// `FT.SEARCH ... WITHCURSOR`.
  Search,
  /// `FT.AGGREGATE ... WITHCURSOR`.
  Aggregate,
}

impl CursorKind {
  /// Persisted tag of this kind.
  #[must_use]
  pub const fn tag(self) -> u8 {
    match self {
      Self::Search => CURSOR_SEARCH,
      Self::Aggregate => CURSOR_AGG,
    }
  }

  /// Decodes one persisted tag.
  pub const fn from_tag(raw: u8) -> Option<Self> {
    match raw {
      CURSOR_SEARCH => Some(Self::Search),
      CURSOR_AGG => Some(Self::Aggregate),
      _ => None,
    }
  }
}

/// Compact state of one open cursor.
#[derive(Debug, Clone, PartialEq)]
pub struct CursorState {
  /// Stream kind.
  pub kind: CursorKind,
  /// Target index version; a recreated index invalidates older cursors.
  pub index_version: u64,
  /// Offset of the next page.
  pub offset: u64,
  /// Batch size requested when the cursor was opened.
  pub count: u64,
  /// Idle window applied to each read.
  pub max_idle_ms: u64,
  /// Absolute lifetime from creation.
  pub expires_ms: u64,
  /// Wall-clock deadline refreshed by every read.
  pub idle_deadline_ms: u64,
  /// Wall-clock expiry fixed at creation.
  pub expire_at_ms: u64,
  /// Raw query text.
  pub query: Box<str>,
  /// Original option or pipeline tail.
  pub arg_li: Vec<Box<str>>,
  /// Parameters bound by the command itself.
  pub param_bag: ParamBag,
}

/// Inputs used to open one cursor stream.
#[derive(Debug, Clone, PartialEq)]
pub struct CursorSeed<'a> {
  /// Stream kind.
  pub kind: CursorKind,
  /// Target index version.
  pub index_version: u64,
  /// Offset of the next page.
  pub offset: usize,
  /// Requested batch size.
  pub count: usize,
  /// Idle window applied to each read.
  pub max_idle_ms: u64,
  /// Raw query text.
  pub query: &'a str,
  /// Original option or pipeline tail.
  pub arg_li: &'a [&'a str],
  /// Parameters bound by the command itself.
  pub param_bag: ParamBag,
  /// Current wall-clock milliseconds.
  pub now_ms: u64,
}

impl CursorState {
  /// Opens one cursor from `seed`.
  #[must_use]
  pub fn open(seed: CursorSeed<'_>) -> Self {
    Self {
      kind: seed.kind,
      index_version: seed.index_version,
      offset: u64::try_from(seed.offset).unwrap_or(u64::MAX),
      count: u64::try_from(seed.count).unwrap_or(u64::MAX),
      max_idle_ms: seed.max_idle_ms,
      expires_ms: DEFAULT_CURSOR_EXPIRES_MS,
      idle_deadline_ms: seed.now_ms.saturating_add(seed.max_idle_ms),
      expire_at_ms: seed.now_ms.saturating_add(DEFAULT_CURSOR_EXPIRES_MS),
      query: Box::from(seed.query),
      arg_li: seed.arg_li.iter().map(|arg| Box::from(*arg)).collect(),
      param_bag: seed.param_bag,
    }
  }

  /// Whether the cursor passed its idle or absolute deadline.
  #[must_use]
  pub const fn expired(&self, now_ms: u64) -> bool {
    now_ms >= self.idle_deadline_ms || now_ms >= self.expire_at_ms
  }

  /// Advances the offset and refreshes the idle deadline.
  pub fn advance(&mut self, offset: usize, now_ms: u64) {
    self.offset = u64::try_from(offset).unwrap_or(u64::MAX);
    self.idle_deadline_ms = now_ms.saturating_add(self.max_idle_ms);
  }

  /// Encodes the state row.
  #[must_use]
  pub fn encode(&self) -> Vec<u8> {
    let mut out = Vec::with_capacity(96);
    out.push(self.kind.tag());
    for value in [
      self.index_version,
      self.offset,
      self.count,
      self.max_idle_ms,
      self.expires_ms,
      self.idle_deadline_ms,
      self.expire_at_ms,
    ] {
      put_u64(&mut out, value);
    }
    put_str(&mut out, &self.query);
    put_u32(
      &mut out,
      u32::try_from(self.arg_li.len()).unwrap_or(u32::MAX),
    );
    for arg in &self.arg_li {
      put_str(&mut out, arg);
    }
    put_u32(
      &mut out,
      u32::try_from(self.param_bag.iter().count()).unwrap_or(u32::MAX),
    );
    for (name, value) in self.param_bag.iter() {
      put_str(&mut out, name);
      match value {
        ParamValue::Blob(raw) => {
          out.push(0);
          put_raw(&mut out, raw);
        }
        ParamValue::Text(text) => {
          out.push(1);
          put_str(&mut out, text);
        }
      }
    }
    out
  }

  /// Decodes one state row.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    let mut reader = Reader::new(raw);
    let kind =
      CursorKind::from_tag(reader.u8()?).ok_or_else(|| Error::Corrupt(Box::from("cursor kind")))?;
    let index_version = reader.u64()?;
    let offset = reader.u64()?;
    let count = reader.u64()?;
    let max_idle_ms = reader.u64()?;
    let expires_ms = reader.u64()?;
    let idle_deadline_ms = reader.u64()?;
    let expire_at_ms = reader.u64()?;
    let query = read_str(&mut reader)?;
    let arg_cnt = reader.u32()?;
    let mut arg_li = Vec::with_capacity((arg_cnt as usize).min(reader.remaining()));
    for _ in 0..arg_cnt {
      arg_li.push(read_str(&mut reader)?);
    }
    let param_cnt = reader.u32()?;
    let mut param_bag = ParamBag::new();
    for _ in 0..param_cnt {
      let name = read_str(&mut reader)?;
      let value = match reader.u8()? {
        0 => ParamValue::Blob(reader.raw()?.to_vec()),
        1 => ParamValue::Text(read_str(&mut reader)?),
        _ => return Err(Error::Corrupt(Box::from("cursor parameter"))),
      };
      param_bag.insert_param(&name, value);
    }
    if !reader.is_empty() {
      return Err(Error::Corrupt(Box::from("cursor trailing bytes")));
    }
    Ok(Self {
      kind,
      index_version,
      offset,
      count,
      max_idle_ms,
      expires_ms,
      idle_deadline_ms,
      expire_at_ms,
      query,
      arg_li,
      param_bag,
    })
  }
}

/// Current wall-clock milliseconds used by cursor deadlines.
#[must_use]
pub fn now_ms() -> u64 {
  SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |elapsed| {
      u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
    })
}
