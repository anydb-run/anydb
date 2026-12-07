//! `DBMS_LOB` locator store and chunked operations.
//!
//! A temporary LOB is an opaque 64-bit locator held by a [`LobStore`]. `CLOB`
//! offsets and lengths count UTF-8 characters, `BLOB` offsets and lengths
//! count bytes, and Oracle's one-based offset rule is validated before every
//! access. The in-process [`MemoryLobStore`] is the default session seam; an
//! engine swaps in a persistent store without changing the package logic.

use core::cmp::Ordering;
use std::collections::BTreeMap;

use crate::{Error, Result};

/// Maximum bytes one locator may hold.
pub const MAX_LOB_BYTES: usize = 1 << 24;

/// Maximum bytes one read, write or append chunk may carry.
pub const MAX_CHUNK_BYTES: usize = 1 << 20;

/// Maximum live temporary locators per store.
pub const MAX_LOB_CNT: usize = 256;

/// Oracle out-of-range argument code.
pub const ORA_INVALID_ARGUMENT: u32 = 21_560;

/// Oracle invalid locator code.
pub const ORA_INVALID_LOB: u32 = 22_275;

/// Kind of one LOB locator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LobKind {
  /// Character LOB indexed by UTF-8 characters.
  Clob,
  /// Binary LOB indexed by bytes.
  Blob,
}

/// One stored LOB value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LobValue {
  /// Character or binary kind.
  pub kind: LobKind,
  /// UTF-8 bytes for a `CLOB`, raw bytes for a `BLOB`.
  pub data: Vec<u8>,
  /// Whether `FREETEMPORARY` may release this locator.
  pub temporary: bool,
}

impl LobValue {
  /// Builds one empty temporary value.
  #[must_use]
  pub fn new(kind: LobKind) -> Self {
    Self {
      kind,
      data: Vec::new(),
      temporary: true,
    }
  }

  /// Number of characters for a `CLOB`, bytes for a `BLOB`.
  #[must_use]
  pub fn length(&self) -> usize {
    match self.kind {
      LobKind::Clob => String::from_utf8_lossy(&self.data).chars().count(),
      LobKind::Blob => self.data.len(),
    }
  }

  /// Borrows the value as text, when it is a `CLOB`.
  #[must_use]
  pub fn as_text(&self) -> String {
    String::from_utf8_lossy(&self.data).into_owned()
  }

  /// Replaces the whole payload after checking the locator size bound.
  pub fn replace(&mut self, data: Vec<u8>) -> Result<()> {
    if data.len() > MAX_LOB_BYTES {
      return Err(Error::builtin(
        ORA_INVALID_ARGUMENT,
        "LOB payload exceeds the size limit",
      ));
    }
    self.data = data;
    Ok(())
  }
}

/// Session-scoped locator storage seam.
pub trait LobStore {
  /// Loads one locator.
  fn load(&mut self, id: u64) -> Result<Option<LobValue>>;

  /// Stores one locator.
  fn store(&mut self, id: u64, value: LobValue) -> Result<()>;

  /// Releases one locator, returning whether it existed.
  fn remove(&mut self, id: u64) -> Result<bool>;

  /// Allocates a fresh locator identifier.
  fn allocate(&mut self) -> Result<u64>;
}

/// Bounded in-process locator store used by a single session.
#[derive(Debug, Clone)]
pub struct MemoryLobStore {
  next_id: u64,
  value_li: BTreeMap<u64, LobValue>,
}

impl Default for MemoryLobStore {
  fn default() -> Self {
    Self::new()
  }
}

impl MemoryLobStore {
  /// Creates an empty store.
  #[must_use]
  pub fn new() -> Self {
    Self {
      next_id: 1,
      value_li: BTreeMap::new(),
    }
  }

  /// Number of live locators.
  #[must_use]
  pub fn len(&self) -> usize {
    self.value_li.len()
  }

  /// Whether no locator is live.
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.value_li.is_empty()
  }
}

impl LobStore for MemoryLobStore {
  fn load(&mut self, id: u64) -> Result<Option<LobValue>> {
    Ok(self.value_li.get(&id).cloned())
  }

  fn store(&mut self, id: u64, value: LobValue) -> Result<()> {
    if !self.value_li.contains_key(&id) && self.value_li.len() >= MAX_LOB_CNT {
      return Err(Error::builtin(ORA_INVALID_ARGUMENT, "too many live LOBs"));
    }
    self.value_li.insert(id, value);
    Ok(())
  }

  fn remove(&mut self, id: u64) -> Result<bool> {
    Ok(self.value_li.remove(&id).is_some())
  }

  fn allocate(&mut self) -> Result<u64> {
    let id = self.next_id;
    self.next_id = self.next_id.wrapping_add(1).max(1);
    Ok(id)
  }
}

/// One session's `DBMS_LOB` package state.
#[derive(Debug, Clone)]
pub struct DbmsLob<B: LobStore> {
  store: B,
}

impl<B: LobStore> DbmsLob<B> {
  /// Binds a session locator store.
  pub const fn new(store: B) -> Self {
    Self { store }
  }

  /// Borrows the underlying store.
  pub const fn store(&self) -> &B {
    &self.store
  }

  /// Mutably borrows the underlying store.
  pub fn store_mut(&mut self) -> &mut B {
    &mut self.store
  }

  /// Creates one temporary locator and returns its handle.
  pub fn create_temporary(&mut self, kind: LobKind) -> Result<i64> {
    let id = self.store.allocate()?;
    self.store.store(id, LobValue::new(kind))?;
    locator_of(id)
  }

  /// Releases one temporary locator.
  pub fn free_temporary(&mut self, id: u64) -> Result<()> {
    match self.store.load(id)? {
      Some(value) if value.temporary => {
        self.store.remove(id)?;
        Ok(())
      }
      Some(_) => Err(Error::builtin(ORA_INVALID_LOB, "LOB is not temporary")),
      None => Err(Error::builtin(ORA_INVALID_LOB, "invalid LOB locator")),
    }
  }

  /// Whether one locator refers to a live temporary value.
  pub fn is_temporary(&mut self, id: u64) -> Result<bool> {
    Ok(self.require(id)?.temporary)
  }

  /// Length in characters for a `CLOB` and bytes for a `BLOB`.
  pub fn get_length(&mut self, id: u64) -> Result<i64> {
    let value = self.require(id)?;
    i64::try_from(value.length()).map_err(|_| Error::builtin(ORA_INVALID_ARGUMENT, "LOB too long"))
  }

  /// One-based substring with a character or byte count.
  pub fn substr(&mut self, id: u64, amount: i64, offset: i64) -> Result<OwnedPart> {
    let value = self.require(id)?;
    let amount = checked_amount(amount)?;
    if amount > MAX_CHUNK_BYTES {
      return Err(Error::builtin(
        ORA_INVALID_ARGUMENT,
        "read chunk exceeds the size limit",
      ));
    }
    let offset = checked_offset(offset)?;
    match value.kind {
      LobKind::Blob => {
        let start = offset.saturating_sub(1).min(value.data.len());
        let end = start.saturating_add(amount).min(value.data.len());
        Ok(OwnedPart::Raw(
          value.data.get(start..end).unwrap_or(&[]).to_vec(),
        ))
      }
      LobKind::Clob => {
        let text = value.as_text();
        let part: String = text.chars().skip(offset - 1).take(amount).collect();
        Ok(OwnedPart::Text(part))
      }
    }
  }

  /// One-based position of `needle` inside the LOB, or `0` when absent.
  pub fn instr(&mut self, id: u64, needle: &OwnedPart, offset: i64, nth: i64) -> Result<i64> {
    let value = self.require(id)?;
    let offset = checked_offset(offset)?;
    let nth = usize::try_from(nth.max(1)).unwrap_or(1);
    match (value.kind, needle) {
      (LobKind::Clob, OwnedPart::Text(needle)) => {
        let text = value.as_text();
        let tail: String = text.chars().skip(offset - 1).collect();
        let position = nth_match(&tail, needle, nth);
        Ok(position.map_or(0, |pos| {
          let prefix: String = tail.chars().take(pos).collect();
          (offset + prefix.chars().count()) as i64
        }))
      }
      (LobKind::Blob, OwnedPart::Raw(needle)) => {
        let start = offset.saturating_sub(1).min(value.data.len());
        let position = nth_match_bytes(&value.data[start..], needle, nth);
        Ok(position.map_or(0, |pos| (start + pos + 1) as i64))
      }
      _ => Err(Error::builtin(
        ORA_INVALID_ARGUMENT,
        "LOB and pattern kinds differ",
      )),
    }
  }

  /// Appends a whole source LOB to a destination LOB.
  pub fn append(&mut self, dest: u64, src: u64) -> Result<()> {
    let source = self.require(src)?;
    let mut target = self.require(dest)?;
    if source.kind != target.kind {
      return Err(Error::builtin(
        ORA_INVALID_ARGUMENT,
        "LOB and source kinds differ",
      ));
    }
    let mut data = target.data.clone();
    data.extend_from_slice(&source.data);
    target.replace(data)?;
    self.store.store(dest, target)
  }

  /// Overwrites `amount` characters or bytes starting at one-based `offset`.
  pub fn write(&mut self, id: u64, amount: i64, offset: i64, part: &OwnedPart) -> Result<()> {
    let mut value = self.require(id)?;
    let amount = checked_amount(amount)?;
    let offset = checked_offset(offset)?;
    let chunk = part.as_raw(value.kind)?;
    if chunk.len() > MAX_CHUNK_BYTES {
      return Err(Error::builtin(
        ORA_INVALID_ARGUMENT,
        "WRITE chunk exceeds the size limit",
      ));
    }
    match value.kind {
      LobKind::Clob => {
        let text = String::from_utf8_lossy(&chunk);
        let chunk_li: Vec<char> = text.chars().take(amount).collect();
        let mut char_li: Vec<char> = value.as_text().chars().collect();
        let start = offset - 1;
        let end = start.saturating_add(chunk_li.len());
        if end > MAX_LOB_BYTES {
          return Err(Error::builtin(
            ORA_INVALID_ARGUMENT,
            "LOB payload exceeds the size limit",
          ));
        }
        if char_li.len() < end {
          char_li.resize(end, ' ');
        }
        for (index, ch) in chunk_li.into_iter().enumerate() {
          if let Some(slot) = char_li.get_mut(start.saturating_add(index)) {
            *slot = ch;
          }
        }
        let data = char_li.into_iter().collect::<String>().into_bytes();
        value.replace(data)?;
      }
      LobKind::Blob => {
        let take = chunk.len().min(amount);
        let mut data = value.data.clone();
        pad_to(
          &mut data,
          LobKind::Blob,
          offset.saturating_sub(1).saturating_add(take),
        )?;
        let start = offset - 1;
        let end = start.saturating_add(take);
        if end > data.len() {
          pad_to(&mut data, LobKind::Blob, end)?;
        }
        if let Some(slot) = data.get_mut(start..end) {
          slot.copy_from_slice(chunk.get(..take).unwrap_or(&chunk));
        }
        value.replace(data)?;
      }
    }
    self.store.store(id, value)
  }

  /// Appends one chunk to a LOB.
  pub fn write_append(&mut self, id: u64, amount: i64, part: &OwnedPart) -> Result<()> {
    let mut value = self.require(id)?;
    let amount = checked_amount(amount)?;
    let chunk = part.as_raw(value.kind)?;
    if chunk.len() > MAX_CHUNK_BYTES {
      return Err(Error::builtin(
        ORA_INVALID_ARGUMENT,
        "WRITEAPPEND chunk exceeds the size limit",
      ));
    }
    let take_byte = match value.kind {
      LobKind::Blob => chunk.len().min(amount),
      LobKind::Clob => {
        let text = String::from_utf8_lossy(&chunk);
        let prefix: String = text.chars().take(amount).collect();
        prefix.len()
      }
    };
    let mut data = value.data.clone();
    data.extend_from_slice(chunk.get(..take_byte).unwrap_or(&chunk));
    value.replace(data)?;
    self.store.store(id, value)
  }

  /// Reads up to `amount` characters or bytes from one-based `offset`.
  pub fn read(&mut self, id: u64, amount: i64, offset: i64) -> Result<OwnedPart> {
    self.substr(id, amount, offset)
  }

  /// Replaces a range with spaces (CLOB) or zero bytes (BLOB).
  pub fn erase(&mut self, id: u64, amount: i64, offset: i64) -> Result<()> {
    let part = fill_part(self.require(id)?.kind, amount)?;
    self.write(id, amount, offset, &part)
  }

  /// Truncates a LOB to `new_len` characters or bytes.
  pub fn trim(&mut self, id: u64, new_len: i64) -> Result<()> {
    let mut value = self.require(id)?;
    let new_len = checked_amount(new_len)?;
    let data = match value.kind {
      LobKind::Blob => {
        let end = new_len.min(value.data.len());
        value.data.get(..end).unwrap_or(&[]).to_vec()
      }
      LobKind::Clob => {
        let text = value.as_text();
        text.chars().take(new_len).collect::<String>().into_bytes()
      }
    };
    value.replace(data)?;
    self.store.store(id, value)
  }

  /// Compares two LOBs over `amount` characters or bytes.
  pub fn compare(
    &mut self,
    left: u64,
    right: u64,
    amount: i64,
    left_offset: i64,
    right_offset: i64,
  ) -> Result<i64> {
    let left_part = self.window_part(left, amount, left_offset)?;
    let right_part = self.window_part(right, amount, right_offset)?;
    Ok(match (left_part, right_part) {
      (OwnedPart::Text(left), OwnedPart::Text(right)) => {
        left.as_str().cmp(right.as_str()).ordinal()
      }
      (OwnedPart::Raw(left), OwnedPart::Raw(right)) => left.cmp(&right).ordinal(),
      _ => {
        return Err(Error::builtin(
          ORA_INVALID_ARGUMENT,
          "LOB and comparison kinds differ",
        ));
      }
    })
  }

  /// Cuts a comparison window, clamping the request to the remaining length.
  fn window_part(&mut self, id: u64, amount: i64, offset: i64) -> Result<OwnedPart> {
    let total = self.get_length(id)?;
    let offset = checked_offset(offset)?;
    let consumed = i64::try_from(offset.saturating_sub(1)).unwrap_or(i64::MAX);
    let remaining = total.saturating_sub(consumed).max(0);
    let take = amount.min(remaining).min(MAX_CHUNK_BYTES as i64);
    self.substr(
      id,
      take,
      i64::try_from(offset).map_err(|_| Error::builtin(ORA_INVALID_ARGUMENT, "offset overflow"))?,
    )
  }

  fn require(&mut self, id: u64) -> Result<LobValue> {
    self
      .store
      .load(id)?
      .ok_or_else(|| Error::builtin(ORA_INVALID_LOB, "invalid LOB locator"))
  }
}

/// One LOB fragment returned by `SUBSTR`, `READ` or `COLUMN_VALUE`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OwnedPart {
  /// `CLOB` fragment.
  Text(String),
  /// `BLOB` fragment.
  Raw(Vec<u8>),
}

impl OwnedPart {
  /// Encodes the fragment as its kind-specific bytes.
  pub fn as_raw(&self, kind: LobKind) -> Result<Vec<u8>> {
    match (kind, self) {
      (LobKind::Clob, Self::Text(value)) => Ok(value.as_bytes().to_vec()),
      (LobKind::Blob, Self::Raw(value)) => Ok(value.clone()),
      _ => Err(Error::builtin(
        ORA_INVALID_ARGUMENT,
        "LOB and fragment kinds differ",
      )),
    }
  }
}

fn locator_of(id: u64) -> Result<i64> {
  i64::try_from(id).map_err(|_| Error::builtin(ORA_INVALID_LOB, "LOB locator overflow"))
}

fn checked_amount(raw: i64) -> Result<usize> {
  usize::try_from(raw).map_err(|_| Error::builtin(ORA_INVALID_ARGUMENT, "amount is out of range"))
}

fn checked_offset(raw: i64) -> Result<usize> {
  if raw < 1 {
    return Err(Error::builtin(
      ORA_INVALID_ARGUMENT,
      "offset is out of range",
    ));
  }
  usize::try_from(raw).map_err(|_| Error::builtin(ORA_INVALID_ARGUMENT, "offset is out of range"))
}

fn fill_part(kind: LobKind, amount: i64) -> Result<OwnedPart> {
  let amount = checked_amount(amount)?;
  if amount > MAX_CHUNK_BYTES {
    return Err(Error::builtin(
      ORA_INVALID_ARGUMENT,
      "ERASE chunk exceeds the size limit",
    ));
  }
  match kind {
    LobKind::Clob => Ok(OwnedPart::Text(" ".repeat(amount))),
    LobKind::Blob => Ok(OwnedPart::Raw(vec![0; amount])),
  }
}

fn pad_to(data: &mut Vec<u8>, kind: LobKind, len: usize) -> Result<()> {
  if data.len() >= len {
    return Ok(());
  }
  if len > MAX_LOB_BYTES {
    return Err(Error::builtin(
      ORA_INVALID_ARGUMENT,
      "LOB payload exceeds the size limit",
    ));
  }
  let fill = match kind {
    LobKind::Clob => b' ',
    LobKind::Blob => 0,
  };
  data.resize(len, fill);
  Ok(())
}

fn nth_match(haystack: &str, needle: &str, nth: usize) -> Option<usize> {
  if needle.is_empty() {
    return None;
  }
  let mut found = 0;
  for (index, _) in haystack.match_indices(needle) {
    found += 1;
    if found == nth {
      return Some(haystack.get(..index)?.chars().count());
    }
  }
  None
}

fn nth_match_bytes(haystack: &[u8], needle: &[u8], nth: usize) -> Option<usize> {
  if needle.is_empty() || needle.len() > haystack.len() {
    return None;
  }
  let mut found = 0;
  for (index, window) in haystack.windows(needle.len()).enumerate() {
    if window == needle {
      found += 1;
      if found == nth {
        return Some(index);
      }
    }
  }
  None
}

/// `Ordering` to the `-1/0/1` integer Oracle returns.
trait OrderingOrdinal {
  fn ordinal(self) -> i64;
}

impl OrderingOrdinal for Ordering {
  fn ordinal(self) -> i64 {
    match self {
      Ordering::Less => -1,
      Ordering::Equal => 0,
      Ordering::Greater => 1,
    }
  }
}
