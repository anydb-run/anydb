/// One finalized group value together with its aggregate state.
type GroupValueLi = Vec<(Vec<OwnedDatum>, GroupState)>;

/// Heap bytes retained by one datum beyond its inline slot.
fn datum_heap_byte(value: &OwnedDatum) -> usize {
  match value {
    OwnedDatum::Text(text) => text.len(),
    OwnedDatum::Bytea(raw) => raw.len(),
    OwnedDatum::Jsonb(doc) => doc.as_bytes().len(),
    OwnedDatum::Array(array) => array.as_bytes().len(),
    OwnedDatum::Vector(items) => items.len().saturating_mul(4),
    OwnedDatum::Numeric(SqlDecimal::Big(_)) => 64,
    _ => 0,
  }
}

impl GroupState {
  /// Bytes retained by every aggregate state and distinct set.
  fn byte(&self) -> usize {
    let state_byte: usize = self.state_li.iter().map(state_slot_byte).sum();
    let distinct_byte: usize = self
      .distinct_li
      .iter()
      .flatten()
      .map(DistinctSet::byte)
      .sum();
    state_byte.saturating_add(distinct_byte)
  }
}

/// Heap bytes retained by one aggregate state slot.
fn state_slot_byte(state: &AggState) -> usize {
  match state {
    AggState::Count(_) => size_of::<u64>(),
    AggState::Sum { dec, .. } | AggState::Avg { dec, .. } => size_of::<i128>()
      .saturating_add(size_of::<f64>() * 2)
      .saturating_add(dec.as_ref().map_or(0, SumDecimal::heap_byte))
      .saturating_add(16),
    AggState::Min(value) | AggState::Max(value) => {
      value.as_ref().map_or(size_of::<OwnedDatum>(), |value| {
        size_of::<OwnedDatum>().saturating_add(datum_heap_byte(value))
      })
    }
    AggState::BoolAnd { .. } | AggState::BoolOr { .. } => size_of::<u64>() * 2,
    AggState::BitAnd(_) | AggState::BitOr(_) | AggState::BitXor(_) => size_of::<i128>(),
    AggState::StringAgg { item_li } => item_li
      .iter()
      .map(|(text, keys, delim)| {
        text
          .len()
          .saturating_add(key_li_byte(keys))
          .saturating_add(delim.as_ref().map_or(0, String::len))
          .saturating_add(size_of::<OrderedText>())
      })
      .sum(),
    AggState::ArrayAgg { item_li } | AggState::JsonbAgg { item_li } => item_li
      .iter()
      .map(|(value, keys)| {
        datum_heap_byte(value)
          .saturating_add(key_li_byte(keys))
          .saturating_add(size_of::<OrderedDatum>())
      })
      .sum(),
    AggState::JsonbObjectAgg { pair_li } => pair_li
      .iter()
      .map(|((key, value), keys)| {
        key
          .len()
          .saturating_add(datum_heap_byte(value))
          .saturating_add(key_li_byte(keys))
          .saturating_add(size_of::<OrderedPair>())
      })
      .sum(),
    AggState::Var(_) => 64,
    AggState::Percentile { item_li, .. } => item_li
      .iter()
      .map(|value| size_of::<OwnedDatum>().saturating_add(datum_heap_byte(value)))
      .sum(),
  }
}

/// Heap bytes of one aggregate-local sort key.
fn key_li_byte(keys: &[OwnedDatum]) -> usize {
  keys
    .iter()
    .map(|key| size_of::<OwnedDatum>().saturating_add(datum_heap_byte(key)))
    .sum()
}

/// Bytes retained by one group table entry, including its key, state and map bucket.
fn group_byte(value: &[OwnedDatum], state: &GroupState) -> usize {
  let map_overhead = size_of::<SmallVec<[u8; 32]>>()
    .saturating_add(size_of::<usize>())
    .saturating_add(64);
  let slot_overhead = size_of::<(Vec<OwnedDatum>, GroupState)>()
    .saturating_add(state.state_li.len().saturating_mul(size_of::<AggState>()))
    .saturating_add(
      state
        .distinct_li
        .len()
        .saturating_mul(size_of::<Option<DistinctSet>>()),
    );
  key_li_byte(value)
    .saturating_add(state.byte())
    .saturating_add(map_overhead)
    .saturating_add(slot_overhead)
}

/// Hash group table with an incrementally maintained retained-byte estimate.
///
/// `byte` is updated when a group is created and by the state delta when an
/// existing group folds another row, so the work-memory check stays O(1) per
/// input row instead of rescanning every group.
struct GroupTable {
  map: HashMap<SmallVec<[u8; 32]>, usize>,
  group_li: GroupValueLi,
  byte: usize,
}

impl GroupTable {
  /// Creates an empty table.
  fn new() -> Self {
    Self {
      map: HashMap::default(),
      group_li: Vec::new(),
      byte: 0,
    }
  }

  /// Creates an empty table sized for `capacity` groups.
  fn with_capacity(capacity: usize) -> Self {
    Self {
      map: HashMap::default(),
      group_li: Vec::with_capacity(capacity),
      byte: 0,
    }
  }

  /// Accounted retained bytes of the table.
  const fn byte(&self) -> usize {
    self.byte
  }

  /// Appends one new group and accounts its retained bytes.
  fn push_group(&mut self, value: Vec<OwnedDatum>, state: GroupState) {
    self.byte = self.byte.saturating_add(group_byte(&value, &state));
    self.group_li.push((value, state));
  }
}
