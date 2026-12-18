// r7a2c: top-N heap compaction falls back to the in-place sorter below `work_mem`.

mod sort_fallback_test {
  use std::{collections::BinaryHeap, error::Error, rc::Rc, result::Result as StdResult};

  use anydb_base::{OwnedDatum, SqlType, TimeoutBudget};
  use anydb_sql_dialect::{NoSysView, PgDialect};

  use super::{DataChunk, ExecContext, RowHandle, SortKeySpec, TopItem, compact_top_heap};

  #[test]
  fn compact_top_heap_uses_in_place_fallback_below_work_mem() -> StdResult<(), Box<dyn Error>> {
    let chunk = DataChunk::from_owned_row_li(
      vec![SqlType::Int8],
      (0..10i64)
        .map(|value| vec![OwnedDatum::Int8(value)])
        .collect(),
    )?;
    let mut chunk_li = vec![chunk];
    let key_li: Rc<[SortKeySpec]> = Rc::from([SortKeySpec::asc(0)]);
    let selected = [5usize, 1, 8, 0, 3, 7, 2, 6];
    let mut top = BinaryHeap::new();
    for &row in &selected {
      top.push(TopItem {
        handle: RowHandle {
          chunk: 0,
          row: u32::try_from(row)?,
        },
        prefix: 0,
        key: vec![OwnedDatum::Int8(i64::try_from(row)?)],
        key_li: Rc::clone(&key_li),
        byte: 0,
      });
    }
    let ctx = ExecContext::<PgDialect, NoSysView>::new_in(TimeoutBudget::empty()).with_work_mem(1);
    compact_top_heap(&mut top, &mut chunk_li, &ctx)?;
    assert_eq!(chunk_li.len(), 1);
    let chunk = chunk_li.first().ok_or("compacted chunk missing")?;
    assert_eq!(chunk.row_len(), selected.len());
    let mut value_li = Vec::new();
    while let Some(item) = top.pop() {
      assert_eq!(item.handle.chunk, 0);
      let value = chunk
        .owned(item.handle.row as usize, 0)
        .ok_or("compacted row missing")?;
      assert_eq!(value, item.key.first().cloned().ok_or("sort key missing")?);
      match value {
        OwnedDatum::Int8(value) => value_li.push(value),
        other => return Err(format!("unexpected compacted value: {other:?}").into()),
      }
    }
    assert_eq!(value_li, vec![8, 7, 6, 5, 3, 2, 1, 0]);
    Ok(())
  }
}
