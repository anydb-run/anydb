//! Shared online index state predicates, transitions and discriminant parsing.

use anydb_spi_rel::IndexState;

#[test]
fn index_state_predicates_match_all_five_states() {
  let cases = [
    (
      IndexState::Absent,
      0,
      false,
      false,
      false,
      false,
      Some(IndexState::DeleteOnly),
    ),
    (
      IndexState::DeleteOnly,
      1,
      false,
      false,
      true,
      false,
      Some(IndexState::WriteOnly),
    ),
    (
      IndexState::WriteOnly,
      2,
      false,
      true,
      true,
      true,
      Some(IndexState::WriteReorg),
    ),
    (
      IndexState::WriteReorg,
      3,
      false,
      true,
      true,
      true,
      Some(IndexState::Public),
    ),
    (IndexState::Public, 4, true, true, true, false, None),
  ];
  for (state, raw, public, write, delete, backfill, next) in cases {
    assert_eq!(state.as_u8(), raw);
    assert_eq!(IndexState::from_u8(raw), Some(state));
    assert_eq!(state.is_public(), public);
    assert_eq!(state.maintains_write(), write);
    assert_eq!(state.maintains_delete(), delete);
    assert_eq!(state.permits_backfill(), backfill);
    assert_eq!(state.next(), next);
  }
  assert_eq!(IndexState::default(), IndexState::Public);
  assert_eq!(IndexState::from_u8(5), None);
  assert_eq!(IndexState::from_u8(u8::MAX), None);
}

#[test]
fn index_state_advances_four_times_to_public() {
  let mut state = IndexState::Absent;
  let mut advances = 0;
  while let Some(next) = state.next() {
    state = next;
    advances += 1;
  }
  assert_eq!(state, IndexState::Public);
  assert_eq!(advances, 4);
}
