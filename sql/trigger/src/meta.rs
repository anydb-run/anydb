//! Trigger descriptors, event bitmaps and the name-ordered dispatch table.
//!
//! Dialects fire triggers of one phase either in `tgname` byte order or in
//! firing order, as selected by [`TriggerOrder`]. [`TriggerSet`] keeps a single
//! name-sorted vector plus one index list per `(timing, level, event)` phase.
//! [`TriggerMask`] compresses those 24 phases into a `u32`: a relation with no
//! triggers is rejected by one bitwise AND.

use core::{cmp::Ordering, fmt};
use std::collections::BTreeSet;

use anydb_base::ColId;
use anydb_catalog::{
  Error as CatalogError,
  wire::{Reader, Writer},
};
use anydb_sql_dialect::{SqlDialect, TriggerOrder};
use hipstr::LocalHipStr;

use crate::error::EngineError;

/// Number of `(timing, level, event)` dispatch phases.
pub const PHASE_CNT: usize = 24;

/// When a trigger runs relative to its event.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum Timing {
  /// Before the operation.
  Before = 0,
  /// After the operation.
  After = 1,
  /// In place of the operation on a view.
  InsteadOf = 2,
}

impl Timing {
  /// Every timing in firing order.
  pub const ALL: [Self; 3] = [Self::Before, Self::After, Self::InsteadOf];

  /// `CREATE TRIGGER` spelling.
  pub const fn keyword(self) -> &'static str {
    match self {
      Self::Before => "BEFORE",
      Self::After => "AFTER",
      Self::InsteadOf => "INSTEAD OF",
    }
  }
}

impl fmt::Display for Timing {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(self.keyword())
  }
}

/// Granularity of a trigger.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum Level {
  /// Once per statement.
  Statement = 0,
  /// Once per affected row.
  Row = 1,
}

impl Level {
  /// `FOR EACH` spelling.
  pub const fn keyword(self) -> &'static str {
    match self {
      Self::Statement => "STATEMENT",
      Self::Row => "ROW",
    }
  }
}

/// One DML event a trigger can watch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum Event {
  /// `INSERT`.
  Insert = 0,
  /// `UPDATE`.
  Update = 1,
  /// `DELETE`.
  Delete = 2,
  /// `TRUNCATE`.
  Truncate = 3,
}

impl Event {
  /// Every event in trigger-bit order.
  pub const ALL: [Self; 4] = [Self::Insert, Self::Update, Self::Delete, Self::Truncate];

  /// `CREATE TRIGGER` spelling.
  pub const fn keyword(self) -> &'static str {
    match self {
      Self::Insert => "INSERT",
      Self::Update => "UPDATE",
      Self::Delete => "DELETE",
      Self::Truncate => "TRUNCATE",
    }
  }

  /// Position in the event bitmap.
  const fn index(self) -> u8 {
    self as u8
  }

  /// Bitmap bit of this event.
  const fn bit(self) -> u8 {
    1 << self.index()
  }
}

impl fmt::Display for Event {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(self.keyword())
  }
}

/// Bitmap of the events a trigger watches.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct EventSet(u8);

impl EventSet {
  /// No event.
  pub const EMPTY: Self = Self(0);
  /// `INSERT` only.
  pub const INSERT: Self = Self(Event::Insert.bit());
  /// `UPDATE` only.
  pub const UPDATE: Self = Self(Event::Update.bit());
  /// `DELETE` only.
  pub const DELETE: Self = Self(Event::Delete.bit());
  /// `TRUNCATE` only.
  pub const TRUNCATE: Self = Self(Event::Truncate.bit());

  /// A set holding one event.
  pub const fn single(event: Event) -> Self {
    Self(event.bit())
  }

  /// Union of two sets.
  pub const fn union(self, other: Self) -> Self {
    Self(self.0 | other.0)
  }

  /// Whether `event` is watched.
  pub const fn has(self, event: Event) -> bool {
    self.0 & event.bit() != 0
  }

  /// Whether no event is watched.
  pub const fn is_empty(self) -> bool {
    self.0 == 0
  }

  /// Number of watched events.
  pub const fn len(self) -> u32 {
    self.0.count_ones()
  }

  /// The only watched event, when exactly one is set.
  pub const fn single_event(self) -> Option<Event> {
    if self.len() != 1 {
      return None;
    }
    Some(match self.0 {
      x if x == Event::Insert.bit() => Event::Insert,
      x if x == Event::Update.bit() => Event::Update,
      x if x == Event::Delete.bit() => Event::Delete,
      _ => Event::Truncate,
    })
  }

  /// Iterates watched events in [`Event::ALL`] order.
  pub fn iter(self) -> impl Iterator<Item = Event> {
    Event::ALL.into_iter().filter(move |event| self.has(*event))
  }
}

impl FromIterator<Event> for EventSet {
  fn from_iter<T: IntoIterator<Item = Event>>(iter: T) -> Self {
    iter
      .into_iter()
      .fold(Self::EMPTY, |set, event| set.union(Self::single(event)))
  }
}

/// Catalog firing state of one trigger.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[repr(u8)]
pub enum Enable {
  /// Fires in origin and local mode.
  #[default]
  Origin = 0,
  /// Fires in replica mode.
  Replica = 1,
  /// Fires in every mode.
  Always = 2,
  /// Never fires.
  Disabled = 3,
}

impl Enable {
  /// Parses the catalog enable character.
  pub const fn from_char(raw: char) -> Option<Self> {
    match raw {
      'O' => Some(Self::Origin),
      'R' => Some(Self::Replica),
      'A' => Some(Self::Always),
      'D' => Some(Self::Disabled),
      _ => None,
    }
  }

  /// Catalog enable character.
  pub const fn as_char(self) -> char {
    match self {
      Self::Origin => 'O',
      Self::Replica => 'R',
      Self::Always => 'A',
      Self::Disabled => 'D',
    }
  }

  /// Whether the trigger fires under `session_replication_role`.
  pub const fn fires(self, role: ReplRole) -> bool {
    match self {
      Self::Disabled => false,
      Self::Always => true,
      Self::Origin => matches!(role, ReplRole::Origin | ReplRole::Local),
      Self::Replica => matches!(role, ReplRole::Replica),
    }
  }
}

/// Replication role filter applied to every trigger.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum ReplRole {
  /// Normal session writes.
  #[default]
  Origin,
  /// Writes applied by logical replication.
  Replica,
  /// Same firing rules as [`ReplRole::Origin`].
  Local,
}

impl ReplRole {
  /// Parses the role name, case-insensitively.
  pub fn parse(text: &str) -> Option<Self> {
    if text.eq_ignore_ascii_case("origin") {
      Some(Self::Origin)
    } else if text.eq_ignore_ascii_case("replica") {
      Some(Self::Replica)
    } else if text.eq_ignore_ascii_case("local") {
      Some(Self::Local)
    } else {
      None
    }
  }

  /// Canonical role name.
  pub const fn name(self) -> &'static str {
    match self {
      Self::Origin => "origin",
      Self::Replica => "replica",
      Self::Local => "local",
    }
  }
}

/// `REFERENCING OLD TABLE AS ... NEW TABLE AS ...` aliases.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TransitionName {
  /// Alias of the old-row relation.
  pub old: Option<LocalHipStr<'static>>,
  /// Alias of the new-row relation.
  pub new: Option<LocalHipStr<'static>>,
}

impl TransitionName {
  /// Whether any transition relation was requested.
  pub const fn has_any(&self) -> bool {
    self.old.is_some() || self.new.is_some()
  }

  /// Validates the clause against the trigger shape.
  fn validate(
    &self,
    timing: Timing,
    event_set: EventSet,
    has_col_li: bool,
  ) -> Result<(), EngineError> {
    if !self.has_any() {
      return Ok(());
    }
    if let (Some(old), Some(new)) = (&self.old, &self.new)
      && old == new
    {
      return Err(EngineError::TransitionAliasSame);
    }
    if self.old.as_ref().is_some_and(|name| name.is_empty())
      || self.new.as_ref().is_some_and(|name| name.is_empty())
    {
      return Err(EngineError::TransitionAliasEmpty);
    }
    if timing != Timing::After {
      return Err(EngineError::TransitionNotAfter);
    }
    if event_set.len() != 1 {
      return Err(EngineError::TransitionMultiEvent);
    }
    if event_set.has(Event::Truncate) {
      return Err(EngineError::TransitionTruncate);
    }
    if has_col_li {
      return Err(EngineError::TransitionColumnList);
    }
    if self.old.is_some() && event_set.has(Event::Insert) {
      return Err(EngineError::TransitionOldOnInsert);
    }
    if self.new.is_some() && event_set.has(Event::Delete) {
      return Err(EngineError::TransitionNewOnDelete);
    }
    Ok(())
  }
}

/// One catalog-side trigger definition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TriggerMeta {
  /// `tgname`.
  pub name: LocalHipStr<'static>,
  /// Firing timing.
  pub timing: Timing,
  /// Firing granularity.
  pub level: Level,
  /// Watched events.
  pub event_set: EventSet,
  /// `UPDATE OF` column list; empty watches every column.
  pub update_col_li: Vec<ColId>,
  /// `WHEN (...)` predicate source.
  pub when_expr: Option<LocalHipStr<'static>>,
  /// Trigger function, optionally schema-qualified.
  pub function: LocalHipStr<'static>,
  /// Function arguments in source notation.
  pub arg_li: Vec<LocalHipStr<'static>>,
  /// `ENABLE` state.
  pub enable: Enable,
  /// Transition table aliases.
  pub transition: TransitionName,
}

impl TriggerMeta {
  /// Builds a plain `ENABLE ORIGIN` trigger.
  pub fn new(
    name: &str,
    timing: Timing,
    level: Level,
    event_set: EventSet,
    function: &str,
  ) -> Self {
    Self {
      name: LocalHipStr::from(name),
      timing,
      level,
      event_set,
      update_col_li: Vec::new(),
      when_expr: None,
      function: LocalHipStr::from(function),
      arg_li: Vec::new(),
      enable: Enable::Origin,
      transition: TransitionName::default(),
    }
  }

  /// Whether this trigger watches any column of `changed_col_li` after an `UPDATE`.
  ///
  /// An empty column list means every column can fire it. Sorted inputs take an
  /// `O(n + m)` merge; unsorted inputs fall back to a linear membership test, so
  /// neither list has to arrive sorted.
  pub fn watches_col(&self, changed_col_li: &[ColId]) -> bool {
    if self.update_col_li.is_empty() {
      return true;
    }
    if !changed_col_li.is_sorted() || !self.update_col_li.is_sorted() {
      return changed_col_li
        .iter()
        .any(|col_id| self.update_col_li.contains(col_id));
    }
    let mut left = 0;
    let mut right = 0;
    while left < changed_col_li.len() && right < self.update_col_li.len() {
      match changed_col_li[left].cmp(&self.update_col_li[right]) {
        Ordering::Less => left += 1,
        Ordering::Greater => right += 1,
        Ordering::Equal => return true,
      }
    }
    false
  }

  /// Validates the descriptor before it enters a dispatch table.
  pub fn validate(&self) -> Result<(), EngineError> {
    if self.name.is_empty() {
      return Err(EngineError::EmptyTriggerName);
    }
    if self.event_set.is_empty() {
      return Err(EngineError::EmptyEventSet);
    }
    if self.level == Level::Statement && self.timing == Timing::InsteadOf {
      return Err(EngineError::InsteadOfStatement);
    }
    if self.level == Level::Row && self.event_set.has(Event::Truncate) {
      return Err(EngineError::RowTruncate);
    }
    if self.function.is_empty() {
      return Err(EngineError::EmptyFunctionName);
    }
    if self.timing == Timing::InsteadOf && self.when_expr.is_some() {
      return Err(EngineError::InsteadOfWhen);
    }
    if !self.update_col_li.is_empty() {
      if !self.event_set.has(Event::Update) {
        return Err(EngineError::UpdateOfNotUpdate);
      }
      if self.timing == Timing::InsteadOf {
        return Err(EngineError::UpdateOfInsteadOf);
      }
      let mut seen_col = BTreeSet::new();
      if let Some(&col_id) = self
        .update_col_li
        .iter()
        .find(|col_id| !seen_col.insert(**col_id))
      {
        return Err(EngineError::DuplicateColumn(col_id));
      }
    }
    self
      .transition
      .validate(self.timing, self.event_set, !self.update_col_li.is_empty())
  }
}

/// `(timing, level, event)` phase bitmap.
///
/// A statement computes the phase it needs and tests it against the cached
/// table mask with one `AND`. A table with no triggers stores `0`, so the same
/// test rejects it without touching any trigger descriptor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct TriggerMask(u32);

impl TriggerMask {
  /// No trigger in any phase.
  pub const EMPTY: Self = Self(0);

  /// Bit of one dispatch phase.
  pub const fn of(timing: Timing, level: Level, event: Event) -> Self {
    Self(1u32 << phase_index(timing, level, event))
  }

  /// Whether `phase` is present.
  pub const fn has(self, timing: Timing, level: Level, event: Event) -> bool {
    self.0 & Self::of(timing, level, event).0 != 0
  }

  /// Whether the two masks share a phase.
  pub const fn intersects(self, other: Self) -> bool {
    self.0 & other.0 != 0
  }

  /// Union of two masks.
  pub const fn union(self, other: Self) -> Self {
    Self(self.0 | other.0)
  }

  /// Whether no phase is present.
  pub const fn is_empty(self) -> bool {
    self.0 == 0
  }

  /// Raw bitmap, useful for a catalog-side cache.
  pub const fn raw(self) -> u32 {
    self.0
  }
}

/// Index of a dispatch phase.
const fn phase_index(timing: Timing, level: Level, event: Event) -> usize {
  (timing as usize * 2 + level as usize) * 4 + event as usize
}

/// One relation's triggers plus a CSR dispatch table.
///
/// `dispatch_li` holds `u16` trigger indices grouped by phase; `phase_off[i]`
/// is the start of phase `i` and `phase_off[i + 1]` its end. The whole set is
/// three allocations instead of 24 nested vectors.
#[derive(Debug, Clone)]
pub struct TriggerSet {
  trigger_li: Vec<TriggerMeta>,
  dispatch_li: Vec<u16>,
  phase_off: [u32; PHASE_CNT + 1],
  mask: TriggerMask,
}

impl TriggerSet {
  /// Sorts `trigger_li` by `tgname` and builds the dispatch lists.
  pub fn new(trigger_li: Vec<TriggerMeta>) -> Result<Self, EngineError> {
    Self::with_order(trigger_li, TriggerOrder::Name)
  }

  /// Builds the dispatch lists with the firing order of dialect `D`.
  pub fn for_dialect<D: SqlDialect>(trigger_li: Vec<TriggerMeta>) -> Result<Self, EngineError> {
    Self::with_order(trigger_li, D::TRIGGER_ORDER)
  }

  /// Builds the dispatch lists with an explicit firing order.
  pub fn with_order(
    mut trigger_li: Vec<TriggerMeta>,
    order: TriggerOrder,
  ) -> Result<Self, EngineError> {
    if trigger_li.len() > usize::from(u16::MAX) {
      return Err(EngineError::TriggerLimitExceeded);
    }
    for trigger in &mut trigger_li {
      trigger.update_col_li.sort_unstable_by_key(|col| col.get());
      trigger.validate()?;
    }
    // Creation order is not name-sorted, so a set catches every duplicate.
    let mut seen_name = BTreeSet::new();
    for trigger in &trigger_li {
      if !seen_name.insert(trigger.name.as_str()) {
        return Err(EngineError::DuplicateTrigger(trigger.name.clone()));
      }
    }
    if order == TriggerOrder::Name {
      trigger_li.sort_by(|left, right| left.name.as_str().cmp(right.name.as_str()));
    }
    let mut phase_off = [0u32; PHASE_CNT + 1];
    let mut mask = TriggerMask::EMPTY;
    for trigger in &trigger_li {
      if trigger.enable == Enable::Disabled {
        continue;
      }
      for event in trigger.event_set.iter() {
        phase_off[phase_index(trigger.timing, trigger.level, event) + 1] += 1;
        mask = mask.union(TriggerMask::of(trigger.timing, trigger.level, event));
      }
    }
    for index in 0..PHASE_CNT {
      phase_off[index + 1] += phase_off[index];
    }
    let total = usize::try_from(phase_off[PHASE_CNT]).unwrap_or(0);
    let mut dispatch_li = vec![0u16; total];
    let mut cursor = phase_off;
    for (idx, trigger) in trigger_li.iter().enumerate() {
      if trigger.enable == Enable::Disabled {
        continue;
      }
      let idx = u16::try_from(idx).map_err(|_| EngineError::TriggerLimitExceeded)?;
      for event in trigger.event_set.iter() {
        let phase = phase_index(trigger.timing, trigger.level, event);
        let slot = usize::try_from(cursor[phase]).unwrap_or(0);
        if let Some(entry) = dispatch_li.get_mut(slot) {
          *entry = idx;
        }
        cursor[phase] += 1;
      }
    }
    Ok(Self {
      trigger_li,
      dispatch_li,
      phase_off,
      mask,
    })
  }

  /// Triggers in catalog order.
  pub fn trigger_li(&self) -> &[TriggerMeta] {
    &self.trigger_li
  }

  /// Phase bitmap of the whole relation.
  pub const fn mask(&self) -> TriggerMask {
    self.mask
  }

  /// Whether the relation has no firing trigger.
  pub const fn is_empty(&self) -> bool {
    self.mask.is_empty()
  }

  /// Trigger indices of one phase in firing order.
  pub fn phase(&self, timing: Timing, level: Level, event: Event) -> &[u16] {
    let index = phase_index(timing, level, event);
    let start = usize::try_from(self.phase_off[index]).unwrap_or(0);
    let end = usize::try_from(self.phase_off[index + 1]).unwrap_or(start);
    self.dispatch_li.get(start..end).unwrap_or(&[])
  }

  /// Trigger at a dispatch index.
  ///
  /// Indices come from [`TriggerSet::phase`]; an out-of-range index yields
  /// `None` instead of panicking.
  pub fn trigger(&self, idx: u16) -> Option<&TriggerMeta> {
    self.trigger_li.get(usize::from(idx))
  }

  /// Transition relations the executor must capture for this event and role.
  pub fn capture_needed(&self, event: Event, role: ReplRole) -> (bool, bool) {
    let mut old = false;
    let mut new = false;
    for level in [Level::Row, Level::Statement] {
      for &idx in self.phase(Timing::After, level, event) {
        let Some(trigger) = self.trigger(idx) else {
          continue;
        };
        if !trigger.enable.fires(role) {
          continue;
        }
        old |= trigger.transition.old.is_some();
        new |= trigger.transition.new.is_some();
      }
    }
    (old, new)
  }

  /// Issue 37 policy: refuse transition capture on `ON CONFLICT DO UPDATE`.
  ///
  /// Disabled triggers and triggers inactive under `role` are skipped.
  pub fn check_on_conflict_update(&self, role: ReplRole) -> Result<(), EngineError> {
    for event in [Event::Insert, Event::Update] {
      for level in [Level::Row, Level::Statement] {
        for &idx in self.phase(Timing::After, level, event) {
          let Some(trigger) = self.trigger(idx) else {
            continue;
          };
          if trigger.enable.fires(role) && trigger.transition.has_any() {
            return Err(EngineError::TransitionOnConflict);
          }
        }
      }
    }
    Ok(())
  }
}

/// Magic header of the canonical [`TriggerMeta`] value layout.
pub const TRIGGER_META_MAGIC: &[u8; 4] = b"TGM1";

impl TriggerMeta {
  /// Encodes one trigger descriptor into its canonical catalog payload.
  ///
  /// The fixed-width head and every variable-length field share one layout, so
  /// the catalog row and the runtime dispatch set decode through the same code.
  ///
  /// # Errors
  ///
  /// Returns the catalog wire failure of a value above the length bound.
  pub fn encode(&self) -> anydb_catalog::Result<Vec<u8>> {
    let mut w = Writer::new(TRIGGER_META_MAGIC);
    w.text(self.name.as_str())?;
    w.u8(self.timing as u8);
    w.u8(self.level as u8);
    w.u8(self.event_set.bits());
    w.u8(match self.enable {
      Enable::Origin => 0,
      Enable::Replica => 1,
      Enable::Always => 2,
      Enable::Disabled => 3,
    });
    w.u32(u32::try_from(self.update_col_li.len()).map_err(|_| CatalogError::CorruptValue)?);
    for col_id in &self.update_col_li {
      w.u32(col_id.get());
    }
    write_opt_text(&mut w, self.when_expr.as_deref())?;
    w.text(self.function.as_str())?;
    w.u32(u32::try_from(self.arg_li.len()).map_err(|_| CatalogError::CorruptValue)?);
    for arg in &self.arg_li {
      w.text(arg.as_str())?;
    }
    write_opt_text(&mut w, self.transition.old.as_deref())?;
    write_opt_text(&mut w, self.transition.new.as_deref())?;
    Ok(w.buf)
  }

  /// Decodes one catalog payload written by [`Self::encode`].
  ///
  /// # Errors
  ///
  /// Returns [`CatalogError::CorruptValue`] for a bad header, an invalid enum
  /// tag, a truncated field or trailing bytes.
  pub fn decode(raw: &[u8]) -> anydb_catalog::Result<Self> {
    let Some(body) = raw.strip_prefix(TRIGGER_META_MAGIC.as_slice()) else {
      return Err(CatalogError::CorruptValue);
    };
    let mut r = Reader::new(body);
    let name = r.text()?;
    let timing = match r.u8()? {
      0 => Timing::Before,
      1 => Timing::After,
      2 => Timing::InsteadOf,
      _ => return Err(CatalogError::CorruptValue),
    };
    let level = match r.u8()? {
      0 => Level::Statement,
      1 => Level::Row,
      _ => return Err(CatalogError::CorruptValue),
    };
    let event_bits = r.u8()?;
    if event_bits & !0x0f != 0 {
      return Err(CatalogError::CorruptValue);
    }
    let event_set = Event::ALL
      .into_iter()
      .filter(|event| event_bits & (1 << (*event as u8)) != 0)
      .collect();
    let enable = match r.u8()? {
      0 => Enable::Origin,
      1 => Enable::Replica,
      2 => Enable::Always,
      3 => Enable::Disabled,
      _ => return Err(CatalogError::CorruptValue),
    };
    let col_cnt = usize::try_from(r.u32()?).map_err(|_| CatalogError::CorruptValue)?;
    let mut update_col_li = Vec::with_capacity(col_cnt.min(64));
    for _ in 0..col_cnt {
      update_col_li.push(ColId::new(r.u32()?));
    }
    let when_expr = read_opt_text(&mut r)?;
    let function = r.text()?;
    let arg_cnt = usize::try_from(r.u32()?).map_err(|_| CatalogError::CorruptValue)?;
    let mut arg_li = Vec::with_capacity(arg_cnt.min(64));
    for _ in 0..arg_cnt {
      arg_li.push(r.text()?);
    }
    let transition = TransitionName {
      old: read_opt_text(&mut r)?,
      new: read_opt_text(&mut r)?,
    };
    if !r.is_empty() {
      return Err(CatalogError::CorruptValue);
    }
    Ok(Self {
      name,
      timing,
      level,
      event_set,
      update_col_li,
      when_expr,
      function,
      arg_li,
      enable,
      transition,
    })
  }
}

impl EventSet {
  /// Raw event bitmap used by the catalog value layout.
  #[must_use]
  pub const fn bits(self) -> u8 {
    self.0
  }
}

/// Appends one optional string field.
fn write_opt_text(w: &mut Writer, value: Option<&str>) -> anydb_catalog::Result<()> {
  match value {
    Some(text) => {
      w.u8(1);
      w.text(text)?;
      Ok(())
    }
    None => {
      w.u8(0);
      Ok(())
    }
  }
}

/// Reads one optional string field.
fn read_opt_text(r: &mut Reader<'_>) -> anydb_catalog::Result<Option<LocalHipStr<'static>>> {
  match r.u8()? {
    0 => Ok(None),
    1 => Ok(Some(r.text()?)),
    _ => Err(CatalogError::CorruptValue),
  }
}
