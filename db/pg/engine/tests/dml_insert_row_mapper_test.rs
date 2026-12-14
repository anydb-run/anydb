//! Precompiled position layout of the insert row mapper.

use anydb_base::ColId;
use anydb_pg_engine::insert_row_mapper_pos_li;

#[test]
fn mapper_precompiles_source_and_default_positions() {
  let (source_pos_li, default_pos_li) = insert_row_mapper_pos_li(
    &[ColId::new(1), ColId::new(2), ColId::new(3)],
    &[ColId::new(3), ColId::new(1)],
    &[ColId::new(2)],
  );
  assert_eq!(source_pos_li, vec![Some(1), None, Some(0)]);
  assert_eq!(default_pos_li, vec![None, Some(0), None]);
}

#[test]
fn mapper_keeps_last_duplicate_source_position() {
  let (source_pos_li, _default_pos_li) =
    insert_row_mapper_pos_li(&[ColId::new(1)], &[ColId::new(1), ColId::new(1)], &[]);
  assert_eq!(source_pos_li, vec![Some(1)]);
}
