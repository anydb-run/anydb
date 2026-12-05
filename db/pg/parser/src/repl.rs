//! PostgreSQL walsender replication command parser.
//!
//! Replication commands are not SQL: they use a whitespace-separated text
//! protocol, so this module scans them directly instead of going through the
//! SQL lexer. It covers `IDENTIFY_SYSTEM`, `TIMELINE_HISTORY`,
//! `CREATE_REPLICATION_SLOT`, `DROP_REPLICATION_SLOT` and `START_REPLICATION`.

use hipstr::LocalHipStr;

use crate::{
  error::{Error, ErrorKind, Result},
  span::Span,
};

/// Replication stream kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplicationKind {
  /// `PHYSICAL`.
  Physical,
  /// `LOGICAL`.
  Logical,
}

/// One parenthesized replication command option such as `SNAPSHOT 'export'`.
#[derive(Debug, Clone)]
pub struct ReplicationOption<'a> {
  /// Option name as written in the command.
  pub name: &'a str,
  /// Optional option value.
  pub value: Option<LocalHipStr<'a>>,
  /// Source span.
  pub span: Span,
}

/// `CREATE_REPLICATION_SLOT` command.
#[derive(Debug, Clone)]
pub struct CreateReplicationSlot<'a> {
  /// Slot name.
  pub slot_name: &'a str,
  /// Whether `TEMPORARY` was present.
  pub temporary: bool,
  /// Physical or logical replication.
  pub kind: ReplicationKind,
  /// Logical decoding output plugin.
  pub plugin: Option<&'a str>,
  /// Option list.
  pub option_li: Vec<ReplicationOption<'a>>,
  /// Source span.
  pub span: Span,
}

/// `DROP_REPLICATION_SLOT` command.
#[derive(Debug, Clone)]
pub struct DropReplicationSlot<'a> {
  /// Slot name.
  pub slot_name: &'a str,
  /// Whether `WAIT` was present.
  pub wait: bool,
  /// Source span.
  pub span: Span,
}

/// `START_REPLICATION` command.
#[derive(Debug, Clone)]
pub struct StartReplication<'a> {
  /// Slot name when `SLOT` was present.
  pub slot_name: Option<&'a str>,
  /// Physical or logical replication, when stated.
  pub kind: Option<ReplicationKind>,
  /// Start LSN such as `0/16B6C50`.
  pub lsn: &'a str,
  /// Timeline requested with `TIMELINE <n>`.
  pub timeline: Option<u32>,
  /// Option list.
  pub option_li: Vec<ReplicationOption<'a>>,
  /// Source span.
  pub span: Span,
}

/// Parsed walsender replication command.
#[derive(Debug, Clone)]
pub enum ReplicationCmd<'a> {
  /// `IDENTIFY_SYSTEM`.
  IdentifySystem {
    /// Source span.
    span: Span,
  },
  /// `TIMELINE_HISTORY tli`.
  TimelineHistory {
    /// Requested timeline.
    tli: u32,
    /// Source span.
    span: Span,
  },
  /// `CREATE_REPLICATION_SLOT`.
  CreateSlot(CreateReplicationSlot<'a>),
  /// `DROP_REPLICATION_SLOT`.
  DropSlot(DropReplicationSlot<'a>),
  /// `START_REPLICATION`.
  StartReplication(StartReplication<'a>),
}

/// Parses one walsender replication command.
pub fn parse_replication_cmd(src: &str) -> Result<ReplicationCmd<'_>> {
  if src.len() > u32::MAX as usize {
    return Err(Error::too_large(src));
  }
  let mut cur = Cursor::new(src);
  let (head, span) = require_word(&mut cur, src)?;
  let cmd = if head.eq_ignore_ascii_case("IDENTIFY_SYSTEM") {
    ReplicationCmd::IdentifySystem { span }
  } else if head.eq_ignore_ascii_case("TIMELINE_HISTORY") {
    let (text, tli_span) = require_word(&mut cur, src)?;
    let tli = text
      .parse::<u32>()
      .map_err(|_| syntax_at(src, tli_span.start() as usize, text))?;
    ReplicationCmd::TimelineHistory { tli, span }
  } else if head.eq_ignore_ascii_case("CREATE_REPLICATION_SLOT") {
    ReplicationCmd::CreateSlot(parse_create_slot(&mut cur, src, span)?)
  } else if head.eq_ignore_ascii_case("DROP_REPLICATION_SLOT") {
    let (slot_name, _) = require_word(&mut cur, src)?;
    let wait = eat_word(&mut cur, "WAIT");
    ReplicationCmd::DropSlot(DropReplicationSlot {
      slot_name,
      wait,
      span,
    })
  } else if head.eq_ignore_ascii_case("START_REPLICATION") {
    ReplicationCmd::StartReplication(parse_start_replication(&mut cur, src, span)?)
  } else {
    return Err(syntax_at(src, span.start() as usize, head));
  };
  expect_end(&mut cur, src)?;
  Ok(cmd)
}

/// Parses the body of `CREATE_REPLICATION_SLOT`.
fn parse_create_slot<'a>(
  cur: &mut Cursor<'a>,
  src: &str,
  span: Span,
) -> Result<CreateReplicationSlot<'a>> {
  let (slot_name, _) = require_word(cur, src)?;
  let temporary = eat_word(cur, "TEMPORARY");
  let kind = parse_kind(cur).ok_or_else(|| syntax_here(cur, src))?;
  let plugin = if matches!(kind, ReplicationKind::Logical) {
    Some(require_word(cur, src)?.0)
  } else {
    None
  };
  let mut option_li = Vec::new();
  parse_legacy_flag_li(cur, &mut option_li);
  option_li.extend(parse_option_li(cur, src)?);
  Ok(CreateReplicationSlot {
    slot_name,
    temporary,
    kind,
    plugin,
    option_li,
    span,
  })
}

/// Parses the body of `START_REPLICATION`.
fn parse_start_replication<'a>(
  cur: &mut Cursor<'a>,
  src: &str,
  span: Span,
) -> Result<StartReplication<'a>> {
  let slot_name = if eat_word(cur, "SLOT") {
    Some(require_word(cur, src)?.0)
  } else {
    None
  };
  let kind = parse_kind(cur);
  let (lsn, lsn_span) = require_word(cur, src)?;
  validate_lsn(src, lsn, lsn_span)?;
  let timeline = if eat_word(cur, "TIMELINE") {
    let (text, text_span) = require_word(cur, src)?;
    Some(
      text
        .parse::<u32>()
        .map_err(|_| syntax_at(src, text_span.start() as usize, text))?,
    )
  } else {
    None
  };
  let option_li = parse_option_li(cur, src)?;
  Ok(StartReplication {
    slot_name,
    kind,
    lsn,
    timeline,
    option_li,
    span,
  })
}

/// Validates a `%X/%X` log sequence number with at most eight hex digits per half.
fn validate_lsn(src: &str, lsn: &str, span: Span) -> Result<()> {
  let invalid = || syntax_at(src, span.start() as usize, lsn);
  let Some((high, low)) = lsn.split_once('/') else {
    return Err(invalid());
  };
  let valid =
    |part: &str| (1..=8).contains(&part.len()) && part.bytes().all(|byte| byte.is_ascii_hexdigit());
  if valid(high) && valid(low) {
    Ok(())
  } else {
    Err(invalid())
  }
}

/// Parses the optional `PHYSICAL` or `LOGICAL` keyword.
fn parse_kind(cur: &mut Cursor<'_>) -> Option<ReplicationKind> {
  if eat_word(cur, "PHYSICAL") {
    Some(ReplicationKind::Physical)
  } else if eat_word(cur, "LOGICAL") {
    Some(ReplicationKind::Logical)
  } else {
    None
  }
}

/// Collects legacy bare snapshot flags that precede the option list.
fn parse_legacy_flag_li<'a>(cur: &mut Cursor<'a>, option_li: &mut Vec<ReplicationOption<'a>>) {
  loop {
    let Some(name) = cur.peek_word() else {
      return;
    };
    if !is_flag_option(name) {
      return;
    }
    let Some((name, span)) = cur.word() else {
      return;
    };
    option_li.push(ReplicationOption {
      name,
      value: None,
      span,
    });
  }
}

/// Parses the optional `( option [, ...] )` list.
fn parse_option_li<'a>(cur: &mut Cursor<'a>, src: &str) -> Result<Vec<ReplicationOption<'a>>> {
  let mut option_li = Vec::new();
  if !cur.eat_byte(b'(') {
    return Ok(option_li);
  }
  loop {
    if cur.eat_byte(b')') {
      return Ok(option_li);
    }
    let Some((name, span)) = cur.word() else {
      return Err(Error::unexpected_end(src));
    };
    let value = match cur.quoted()? {
      Some((value, _)) => Some(value),
      // Bare values are accepted for flag options too: PostgreSQL 15+
      // allows `(TWO_PHASE true)` and `(RESERVE_WAL off)`.
      None => cur.word().map(|(value, _)| LocalHipStr::borrowed(value)),
    };
    option_li.push(ReplicationOption { name, value, span });
    cur.skip_ws();
    match cur.byte() {
      Some(b',') => cur.pos += 1,
      Some(b')') => {
        cur.pos += 1;
        return Ok(option_li);
      }
      _ => return Err(syntax_here(cur, src)),
    }
  }
}

/// Whether an option is a bare flag rather than a `name value` pair.
fn is_flag_option(name: &str) -> bool {
  [
    "EXPORT_SNAPSHOT",
    "NOEXPORT_SNAPSHOT",
    "USE_SNAPSHOT",
    "TWO_PHASE",
    "TEMPORARY",
    "RESERVE_WAL",
  ]
  .iter()
  .any(|flag| name.eq_ignore_ascii_case(flag))
}

/// Consumes the word `text` when it is next, ignoring case.
fn eat_word(cur: &mut Cursor<'_>, text: &str) -> bool {
  let Some(word) = cur.peek_word() else {
    return false;
  };
  if !word.eq_ignore_ascii_case(text) {
    return false;
  }
  cur.word().is_some()
}

/// Reads a required word.
fn require_word<'a>(cur: &mut Cursor<'a>, src: &str) -> Result<(&'a str, Span)> {
  match cur.word() {
    Some(word) => Ok(word),
    None => Err(Error::unexpected_end(src)),
  }
}

/// Rejects trailing tokens.
fn expect_end(cur: &mut Cursor<'_>, src: &str) -> Result<()> {
  // Every replication command may end with one optional semicolon.
  cur.eat_byte(b';');
  if cur.at_end() {
    return Ok(());
  }
  let pos = cur.pos;
  let near = cur.rest().split_whitespace().next().unwrap_or("");
  Err(syntax_at(src, pos, near))
}

/// Builds a syntax diagnostic at the cursor.
fn syntax_here(cur: &mut Cursor<'_>, src: &str) -> Error {
  cur.skip_ws();
  let pos = cur.pos;
  let near = cur.peek_word().unwrap_or("");
  syntax_at(src, pos, near)
}

/// Builds a `syntax error at or near` diagnostic.
fn syntax_at(src: &str, pos: usize, near: &str) -> Error {
  let start = pos.min(src.len());
  let end = start.saturating_add(near.len()).min(src.len());
  Error::syntax(src, Span(start as u32, end as u32), near)
}

/// Whitespace-separated cursor over a replication command.
struct Cursor<'a> {
  src: &'a str,
  pos: usize,
}

impl<'a> Cursor<'a> {
  /// Creates a cursor at the start of `src`.
  const fn new(src: &'a str) -> Self {
    Self { src, pos: 0 }
  }

  /// Remaining text.
  fn rest(&self) -> &'a str {
    &self.src[self.pos..]
  }

  /// Byte at the cursor.
  fn byte(&self) -> Option<u8> {
    self.src.as_bytes().get(self.pos).copied()
  }

  /// Byte `offset` bytes ahead.
  fn byte_at(&self, offset: usize) -> Option<u8> {
    self.src.as_bytes().get(self.pos + offset).copied()
  }

  /// Skips ASCII whitespace.
  fn skip_ws(&mut self) {
    while self.byte().is_some_and(|b| b.is_ascii_whitespace()) {
      self.pos += 1;
    }
  }

  /// Whether only whitespace remains.
  fn at_end(&mut self) -> bool {
    self.skip_ws();
    self.pos >= self.src.len()
  }

  /// Consumes `want` after whitespace and reports whether it was present.
  fn eat_byte(&mut self, want: u8) -> bool {
    self.skip_ws();
    if self.byte() == Some(want) {
      self.pos += 1;
      true
    } else {
      false
    }
  }

  /// Reads the next bare word without consuming it.
  fn peek_word(&mut self) -> Option<&'a str> {
    let save = self.pos;
    let word = self.word().map(|(text, _)| text);
    self.pos = save;
    word
  }

  /// Reads the next bare word.
  fn word(&mut self) -> Option<(&'a str, Span)> {
    self.skip_ws();
    let start = self.pos;
    while let Some(b) = self.byte() {
      if b.is_ascii_whitespace() || matches!(b, b'(' | b')' | b',' | b'\'' | b';') {
        break;
      }
      self.pos += 1;
    }
    if self.pos == start {
      return None;
    }
    Some((
      &self.src[start..self.pos],
      Span(start as u32, self.pos as u32),
    ))
  }

  /// Reads a single-quoted value when one is next.
  fn quoted(&mut self) -> Result<Option<(LocalHipStr<'a>, Span)>> {
    self.skip_ws();
    if self.byte() != Some(b'\'') {
      return Ok(None);
    }
    let start = self.pos;
    self.pos += 1;
    let content = self.pos;
    let mut owned: Option<String> = None;
    let mut chunk = content;
    loop {
      match self.byte() {
        Some(b'\'') if self.byte_at(1) == Some(b'\'') => {
          let buf = owned.get_or_insert_with(String::new);
          buf.push_str(&self.src[chunk..self.pos]);
          buf.push('\'');
          self.pos += 2;
          chunk = self.pos;
        }
        Some(b'\'') => {
          let value = match owned {
            Some(mut buf) => {
              buf.push_str(&self.src[chunk..self.pos]);
              LocalHipStr::from(buf)
            }
            None => LocalHipStr::borrowed(&self.src[content..self.pos]),
          };
          self.pos += 1;
          return Ok(Some((value, Span(start as u32, self.pos as u32))));
        }
        Some(_) => self.pos += 1,
        None => {
          return Err(Error::new(
            self.src,
            start,
            ErrorKind::Unterminated,
            "unterminated quoted string".to_owned(),
          ));
        }
      }
    }
  }
}
