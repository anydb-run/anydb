//! Simple-query splitting and prepared-statement bookkeeping.
//!
//! A `SimpleQuery` may carry several statements. The splitter walks the
//! `anydb_pg_parser` lexer once, so semicolons inside quoted strings, dollar
//! quoted bodies, comments and escape strings never split a statement. Each
//! fragment keeps its byte offset so an engine diagnostic can report a position
//! relative to the original query text.

use core::{
  fmt::{self, Debug, Formatter},
  mem::{replace, size_of},
};

use anydb_base::{Oid, PgDiag};
use anydb_pg_parser::{Lexer, Tag, TokenKind};
use hipstr::LocalHipStr;
use ihash::HashMap;

use crate::session::text::{contains_set_config, is_set_local, sql_syncs_guc};

/// One top-level statement of a simple query.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Fragment<'a> {
  /// Statement text without surrounding whitespace.
  pub text: &'a str,
  /// Number of characters before the fragment in the original query.
  pub char_base: u32,
}

/// Incremental byte-to-character cursor for statement offsets.
#[derive(Default)]
struct CharCursor {
  /// Byte offset already converted.
  off: usize,
  /// Characters before `off`.
  cnt: u32,
}

/// Incremental splitter of one simple-query string.
///
/// The protocol layer drives this one fragment at a time so a long batch never
/// pays a full upfront lex before the first statement receives its execution
/// budget. The lexer state is preserved between calls, so each byte of the
/// query is scanned once in increasing order.
pub struct SimpleSplitter<'a> {
  sql: &'a str,
  lexer: Lexer<'a>,
  start: usize,
  has_token: bool,
  cursor: CharCursor,
  done: bool,
}

impl<'a> SimpleSplitter<'a> {
  /// Starts splitting `sql` at the first top-level statement.
  #[must_use]
  pub fn new(sql: &'a str) -> Self {
    Self {
      sql,
      lexer: Lexer::new(sql),
      start: 0,
      has_token: false,
      cursor: CharCursor::default(),
      done: false,
    }
  }

  /// Returns the next non-empty statement fragment.
  ///
  /// # Errors
  ///
  /// Returns the lexer diagnostic when a quote, dollar delimiter or comment is
  /// not terminated, so the client sees PostgreSQL's `42601` instead of a
  /// truncated batch.
  pub fn next_fragment(&mut self) -> Result<Option<Fragment<'a>>, Box<PgDiag>> {
    if self.done {
      return Ok(None);
    }
    loop {
      let token = self.lexer.next_token().map_err(|err| {
        Box::new(
          PgDiag::new(err.sqlstate(), err.message.clone()).with_position(err.char_pos.max(1)),
        )
      })?;
      match token.tag() {
        Tag::Semicolon => {
          let end = token.span.start() as usize;
          let frag = make_fragment(self.sql, self.start, end, self.has_token, &mut self.cursor);
          self.has_token = false;
          self.start = token.span.end() as usize;
          if frag.is_some() {
            return Ok(frag);
          }
        }
        Tag::Eof => {
          self.done = true;
          return Ok(make_fragment(
            self.sql,
            self.start,
            self.sql.len(),
            self.has_token,
            &mut self.cursor,
          ));
        }
        _ => self.has_token = true,
      }
    }
  }
}

/// Builds one trimmed fragment and advances the character cursor.
fn make_fragment<'a>(
  sql: &'a str,
  start: usize,
  end: usize,
  has_token: bool,
  cursor: &mut CharCursor,
) -> Option<Fragment<'a>> {
  if !has_token {
    return None;
  }
  let raw = &sql[start..end];
  let trimmed = raw.trim();
  if trimmed.is_empty() {
    return None;
  }
  let lead = raw.len() - raw.trim_start().len();
  let frag_start = start + lead;
  // Fragments are emitted in increasing byte order, so the character count is
  // advanced once per byte instead of rescanning the whole prefix.
  cursor.cnt = cursor
    .cnt
    .saturating_add(u32::try_from(sql[cursor.off..frag_start].chars().count()).unwrap_or(u32::MAX));
  cursor.off = frag_start;
  Some(Fragment {
    text: trimmed,
    char_base: cursor.cnt,
  })
}

/// One prepared statement remembered by the wire front end.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrepEntry {
  /// Original SQL text.
  pub sql: String,
  /// Parameter type OIDs supplied by `Parse`.
  pub param_oid_li: Vec<Oid>,
  /// Cached verdict: whether executing this statement can mutate session GUCs or timeouts.
  pub syncs_guc: bool,
  /// Cached verdict: whether this statement is `SET LOCAL`.
  pub is_set_local: bool,
}

impl PrepEntry {
  /// Builds a prepared statement entry with precomputed GUC and `SET LOCAL` flags.
  #[must_use]
  pub fn new(sql: String, param_oid_li: Vec<Oid>) -> Self {
    let syncs_guc = sql_syncs_guc(&sql) || contains_set_config(&sql);
    let is_set_local = syncs_guc && is_set_local(&sql);
    Self {
      sql,
      param_oid_li,
      syncs_guc,
      is_set_local,
    }
  }
}

const NONE_IDX: u32 = u32::MAX;
const PREP_SQL_SHRINK_CAP: usize = 4 * 1024;
const PREP_SQL_SHRINK_FLOOR: usize = 64;
const PREP_OID_SHRINK_CAP: usize = 64;
const PREP_OID_SHRINK_FLOOR: usize = 8;

#[derive(Debug, Clone)]
struct PrepSlotPayload {
  name: LocalHipStr<'static>,
  entry: PrepEntry,
  bytes: usize,
}

#[derive(Debug, Clone)]
struct PrepSlot {
  payload: Option<PrepSlotPayload>,
  prev: u32,
  next: u32,
}

/// Prepared statements of one session, keyed by the wire name with O(1) LRU eviction.
#[derive(Clone)]
pub struct PrepTable {
  slots: Vec<PrepSlot>,
  index: HashMap<LocalHipStr<'static>, u32>,
  head: u32,
  tail: u32,
  free_head: u32,
  len: usize,
  total_bytes: usize,
}

impl Default for PrepTable {
  #[inline]
  fn default() -> Self {
    Self {
      slots: Vec::new(),
      index: HashMap::default(),
      head: NONE_IDX,
      tail: NONE_IDX,
      free_head: NONE_IDX,
      len: 0,
      total_bytes: 0,
    }
  }
}

impl Debug for PrepTable {
  fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
    f.debug_map().entries(self.iter()).finish()
  }
}

impl PartialEq for PrepTable {
  fn eq(&self, other: &Self) -> bool {
    self.len == other.len
      && self
        .iter()
        .all(|(name, entry)| other.get(name.as_str()) == Some(entry))
  }
}

impl Eq for PrepTable {}

impl PrepTable {
  /// Estimates the retained slot and heap footprint in bytes for one prepared entry.
  #[must_use]
  #[inline]
  pub fn estimate_bytes(name_len: usize, sql_bytes: usize, oid_cnt: usize) -> usize {
    size_of::<PrepSlot>()
      .saturating_add(name_len)
      .saturating_add(sql_bytes)
      .saturating_add(oid_cnt.saturating_mul(size_of::<Oid>()))
  }

  /// Number of live prepared statements.
  #[must_use]
  #[inline]
  pub fn len(&self) -> usize {
    self.len
  }

  /// Whether the table contains no prepared statements.
  #[must_use]
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.len == 0
  }

  /// Estimated total retained bytes across all live prepared entries.
  #[must_use]
  #[inline]
  pub fn total_bytes(&self) -> usize {
    self.total_bytes
  }

  /// Whether a prepared statement with `name` exists.
  #[must_use]
  #[inline]
  pub fn contains_key(&self, name: &str) -> bool {
    self.index.contains_key(name)
  }

  /// Returns the estimated retained bytes for `name`, if present.
  #[must_use]
  #[inline]
  pub fn slot_bytes(&self, name: &str) -> Option<usize> {
    let &idx = self.index.get(name)?;
    self.slots[idx as usize].payload.as_ref().map(|p| p.bytes)
  }

  /// Borrows a prepared entry without updating LRU recency.
  #[must_use]
  #[inline]
  pub fn get(&self, name: &str) -> Option<&PrepEntry> {
    let &idx = self.index.get(name)?;
    self.slots[idx as usize].payload.as_ref().map(|p| &p.entry)
  }

  /// Marks `name` as most recently used without heap allocation.
  #[inline]
  pub fn touch(&mut self, name: &str) -> bool {
    let Some(&idx) = self.index.get(name) else {
      return false;
    };
    self.move_to_mru(idx);
    true
  }

  /// Borrows a prepared entry and marks it most recently used without heap allocation.
  #[inline]
  pub fn get_touch(&mut self, name: &str) -> Option<&PrepEntry> {
    let idx = *self.index.get(name)?;
    self.move_to_mru(idx);
    self.slots[idx as usize].payload.as_ref().map(|p| &p.entry)
  }

  /// Inserts or replaces a prepared entry, moving it to MRU.
  pub fn insert(&mut self, name: LocalHipStr<'static>, entry: PrepEntry) -> Option<PrepEntry> {
    let new_bytes = Self::estimate_bytes(
      name.len(),
      entry.sql.capacity(),
      entry.param_oid_li.capacity(),
    );
    if let Some(&idx) = self.index.get(name.as_str()) {
      self.move_to_mru(idx);
      let payload = self.slots[idx as usize].payload.as_mut()?;
      let old_bytes = payload.bytes;
      payload.bytes = new_bytes;
      self.total_bytes = self
        .total_bytes
        .saturating_sub(old_bytes)
        .saturating_add(new_bytes);
      return Some(replace(&mut payload.entry, entry));
    }
    let idx = self.alloc_slot(PrepSlotPayload {
      name: name.clone(),
      entry,
      bytes: new_bytes,
    });
    self.index.insert(name, idx);
    self.push_mru(idx);
    self.len += 1;
    self.total_bytes = self.total_bytes.saturating_add(new_bytes);
    None
  }

  /// Updates an existing statement in place without heap allocation in steady state,
  /// or inserts a new statement when absent.
  pub(crate) fn upsert(&mut self, stmt: &str, sql: &str, param_oid_li: &[Oid]) {
    let syncs_guc = sql_syncs_guc(sql) || contains_set_config(sql);
    let set_local = syncs_guc && is_set_local(sql);
    if let Some(&idx) = self.index.get(stmt) {
      self.move_to_mru(idx);
      if let Some(payload) = self.slots[idx as usize].payload.as_mut() {
        let old_bytes = payload.bytes;
        payload.entry.sql.clear();
        payload.entry.sql.push_str(sql);
        if payload.entry.sql.capacity() > PREP_SQL_SHRINK_CAP
          && sql.len().saturating_mul(4) <= payload.entry.sql.capacity()
        {
          payload
            .entry
            .sql
            .shrink_to(sql.len().max(PREP_SQL_SHRINK_FLOOR));
        }
        payload.entry.param_oid_li.clear();
        payload.entry.param_oid_li.extend_from_slice(param_oid_li);
        if payload.entry.param_oid_li.capacity() > PREP_OID_SHRINK_CAP
          && param_oid_li.len().saturating_mul(4) <= payload.entry.param_oid_li.capacity()
        {
          payload
            .entry
            .param_oid_li
            .shrink_to(param_oid_li.len().max(PREP_OID_SHRINK_FLOOR));
        }
        payload.entry.syncs_guc = syncs_guc;
        payload.entry.is_set_local = set_local;
        let new_bytes = Self::estimate_bytes(
          payload.name.len(),
          payload.entry.sql.capacity(),
          payload.entry.param_oid_li.capacity(),
        );
        payload.bytes = new_bytes;
        self.total_bytes = self
          .total_bytes
          .saturating_sub(old_bytes)
          .saturating_add(new_bytes);
      }
      return;
    }
    self.insert(
      LocalHipStr::from(stmt),
      PrepEntry {
        sql: sql.to_owned(),
        param_oid_li: param_oid_li.to_vec(),
        syncs_guc,
        is_set_local: set_local,
      },
    );
  }

  /// Removes a prepared statement by name.
  pub fn remove(&mut self, name: &str) -> Option<PrepEntry> {
    let idx = self.index.remove(name)?;
    self.free_slot(idx).map(|payload| payload.entry)
  }

  /// Evicts and returns the least recently used prepared statement.
  pub fn pop_lru(&mut self) -> Option<(LocalHipStr<'static>, PrepEntry)> {
    let idx = self.head;
    if idx == NONE_IDX {
      return None;
    }
    let payload = self.free_slot(idx)?;
    self.index.remove(payload.name.as_str());
    Some((payload.name, payload.entry))
  }

  /// Iterates over `(name, entry)` pairs from least to most recently used.
  #[inline]
  pub fn iter(&self) -> PrepIter<'_> {
    PrepIter {
      slots: &self.slots,
      cur: self.head,
      rem: self.len,
    }
  }

  /// Iterates over statement names from least to most recently used.
  #[inline]
  pub fn keys(&self) -> PrepKeys<'_> {
    PrepKeys { inner: self.iter() }
  }

  fn alloc_slot(&mut self, payload: PrepSlotPayload) -> u32 {
    if self.free_head != NONE_IDX {
      let idx = self.free_head;
      let slot = &mut self.slots[idx as usize];
      self.free_head = slot.next;
      slot.payload = Some(payload);
      slot.prev = NONE_IDX;
      slot.next = NONE_IDX;
      return idx;
    }
    let idx = u32::try_from(self.slots.len()).unwrap_or(u32::MAX - 1);
    self.slots.push(PrepSlot {
      payload: Some(payload),
      prev: NONE_IDX,
      next: NONE_IDX,
    });
    idx
  }

  fn free_slot(&mut self, idx: u32) -> Option<PrepSlotPayload> {
    self.unlink(idx);
    let slot = &mut self.slots[idx as usize];
    let payload = slot.payload.take()?;
    slot.prev = NONE_IDX;
    slot.next = self.free_head;
    self.free_head = idx;
    self.len -= 1;
    self.total_bytes = self.total_bytes.saturating_sub(payload.bytes);
    Some(payload)
  }

  #[inline]
  fn unlink(&mut self, idx: u32) {
    let prev = self.slots[idx as usize].prev;
    let next = self.slots[idx as usize].next;
    if prev != NONE_IDX {
      self.slots[prev as usize].next = next;
    } else {
      self.head = next;
    }
    if next != NONE_IDX {
      self.slots[next as usize].prev = prev;
    } else {
      self.tail = prev;
    }
    self.slots[idx as usize].prev = NONE_IDX;
    self.slots[idx as usize].next = NONE_IDX;
  }

  #[inline]
  fn push_mru(&mut self, idx: u32) {
    self.slots[idx as usize].prev = self.tail;
    self.slots[idx as usize].next = NONE_IDX;
    if self.tail != NONE_IDX {
      self.slots[self.tail as usize].next = idx;
    } else {
      self.head = idx;
    }
    self.tail = idx;
  }

  #[inline]
  fn move_to_mru(&mut self, idx: u32) {
    if self.tail == idx {
      return;
    }
    self.unlink(idx);
    self.push_mru(idx);
  }
}

/// Iterator over prepared statement entries in LRU-to-MRU order.
pub struct PrepIter<'a> {
  slots: &'a [PrepSlot],
  cur: u32,
  rem: usize,
}

impl<'a> Iterator for PrepIter<'a> {
  type Item = (&'a LocalHipStr<'static>, &'a PrepEntry);

  fn next(&mut self) -> Option<Self::Item> {
    while self.cur != NONE_IDX && self.rem > 0 {
      let slot = self.slots.get(self.cur as usize)?;
      self.cur = slot.next;
      if let Some(payload) = slot.payload.as_ref() {
        self.rem -= 1;
        return Some((&payload.name, &payload.entry));
      }
    }
    None
  }

  fn size_hint(&self) -> (usize, Option<usize>) {
    (self.rem, Some(self.rem))
  }
}

impl ExactSizeIterator for PrepIter<'_> {}

impl<'a> IntoIterator for &'a PrepTable {
  type Item = (&'a LocalHipStr<'static>, &'a PrepEntry);
  type IntoIter = PrepIter<'a>;

  #[inline]
  fn into_iter(self) -> Self::IntoIter {
    self.iter()
  }
}

/// Iterator over prepared statement names in LRU-to-MRU order.
pub struct PrepKeys<'a> {
  inner: PrepIter<'a>,
}

impl<'a> Iterator for PrepKeys<'a> {
  type Item = &'a LocalHipStr<'static>;

  #[inline]
  fn next(&mut self) -> Option<Self::Item> {
    self.inner.next().map(|(name, _)| name)
  }

  #[inline]
  fn size_hint(&self) -> (usize, Option<usize>) {
    self.inner.size_hint()
  }
}

impl ExactSizeIterator for PrepKeys<'_> {}

/// Shifts a diagnostic position so it points inside the full simple query.
#[must_use]
pub fn offset_diag(mut diag: PgDiag, char_base: u32) -> PgDiag {
  if let Some(position) = diag.position {
    diag.position = Some(position.saturating_add(char_base));
  }
  diag
}

/// Extracts the snapshot identifier of `SET TRANSACTION SNAPSHOT '<id>'`.
///
/// The engine executes the statement; the server recognizes it so the session
/// can associate the snapshot with the transaction boundary and reject a
/// statement outside a transaction block with PostgreSQL's `25001`.
#[must_use]
pub fn set_transaction_snapshot(sql: &str) -> Option<String> {
  let head = sql.trim_start();
  let bytes = head.as_bytes();
  if bytes.len() < 4 || !bytes[..3].eq_ignore_ascii_case(b"set") || !bytes[3].is_ascii_whitespace()
  {
    return None;
  }
  let mut lexer = Lexer::new(sql);
  for expected in ["set", "transaction", "snapshot"] {
    let token = lexer.next_token().ok()?;
    let matched = match &token.kind {
      TokenKind::Keyword { text, .. } => text.eq_ignore_ascii_case(expected),
      TokenKind::Ident { name, .. } => name.as_str().eq_ignore_ascii_case(expected),
      _ => return None,
    };
    if !matched {
      return None;
    }
  }
  let token = lexer.next_token().ok()?;
  match token.kind {
    TokenKind::String { value, .. } => Some(value.as_str().to_owned()),
    _ => None,
  }
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn prep_table_lru_touch_evict_and_slot_reuse() {
    let mut table = PrepTable::default();
    assert!(table.is_empty());
    assert_eq!(table.total_bytes(), 0);

    table.insert("s1".into(), PrepEntry::new("SELECT 1".to_owned(), vec![]));
    table.insert("s2".into(), PrepEntry::new("SELECT 2".to_owned(), vec![]));
    table.insert("s3".into(), PrepEntry::new("SELECT 3".to_owned(), vec![]));
    assert_eq!(table.len(), 3);

    // Touching s1 promotes it to MRU so s2 becomes the coldest entry.
    assert!(table.touch("s1"));
    assert!(!table.touch("missing"));
    assert_eq!(
      table.get_touch("s2").map(|entry| entry.sql.as_str()),
      Some("SELECT 2")
    );
    // Order is now s3 -> s1 -> s2.
    let order: Vec<&str> = table.keys().map(LocalHipStr::as_str).collect();
    assert_eq!(order, vec!["s3", "s1", "s2"]);

    let (evicted_name, evicted_entry) = table.pop_lru().expect("evict s3");
    assert_eq!(evicted_name.as_str(), "s3");
    assert_eq!(evicted_entry.sql, "SELECT 3");
    assert_eq!(table.len(), 2);

    // Inserting s4 reuses the freed slot instead of growing slots.len().
    table.insert("s4".into(), PrepEntry::new("SELECT 4".to_owned(), vec![]));
    assert_eq!(table.slots.len(), 3);

    // PartialEq ignores LRU order.
    let mut reordered = PrepTable::default();
    reordered.insert("s4".into(), PrepEntry::new("SELECT 4".to_owned(), vec![]));
    reordered.insert("s2".into(), PrepEntry::new("SELECT 2".to_owned(), vec![]));
    reordered.insert("s1".into(), PrepEntry::new("SELECT 1".to_owned(), vec![]));
    assert_eq!(table, reordered);

    assert!(table.remove("s1").is_some());
    assert!(table.remove("s1").is_none());
    assert_eq!(table.len(), 2);
  }

  #[test]
  fn prep_table_upsert_shrinks_oversized_sql_and_tracks_bytes() {
    let mut table = PrepTable::default();
    let big_sql = "SELECT ".to_owned() + &"a".repeat(16 * 1024);
    table.upsert("big", &big_sql, &[Oid::new(23); 128]);
    let big_bytes = table.total_bytes();
    assert!(big_bytes > 16 * 1024);

    // Shrinking to a tiny statement must shrink capacity and reduce total_bytes.
    table.upsert("big", "SELECT 1", &[Oid::new(23)]);
    let small_bytes = table.total_bytes();
    assert!(small_bytes < big_bytes / 2);
    assert!(
      table
        .get("big")
        .expect("entry")
        .sql
        .capacity()
        <= 128
    );

    assert!(table.pop_lru().is_some());
    assert!(table.is_empty());
    assert_eq!(table.total_bytes(), 0);
  }

  #[test]
  fn prep_table_byte_cap_evicts_coldest_entries() {
    use crate::session::text::{PREP_BYTE_CAP, PREP_CAP};

    let mut table = PrepTable::default();
    let chunk_sql = "SELECT '".to_owned() + &"x".repeat(512 * 1024) + "'";
    for idx in 0..8 {
      let stmt = format!("s{idx}");
      let need = PrepTable::estimate_bytes(stmt.len(), chunk_sql.len(), 0);
      while !table.is_empty()
        && (table.len() >= PREP_CAP || table.total_bytes().saturating_add(need) > PREP_BYTE_CAP)
      {
        table.pop_lru();
      }
      table.upsert(&stmt, &chunk_sql, &[]);
    }
    assert!(table.total_bytes() <= PREP_BYTE_CAP);
    assert!(table.len() < 8);
    assert!(!table.contains_key("s0"));
    assert!(table.contains_key("s7"));
  }
}
