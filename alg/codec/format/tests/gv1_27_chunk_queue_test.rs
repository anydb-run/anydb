//! Regression tests for the GV1_27 bounded chunk coalescing queue.

use core::error::Error;

use anydb_kv_format::ChunkQueue;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

#[test]
fn coalesces_pieces_and_tracks_pending_and_total_bytes() -> TestResult {
  let mut queue = ChunkQueue::new(4);
  queue.push_piece(Vec::new());
  queue.push_piece(vec![1, 2, 3]);
  queue.push_piece(vec![4, 5]);
  assert_eq!(queue.pending_bytes(), 5);

  let first = queue.pop_chunk();
  assert_eq!(first.as_deref(), Some([1_u8, 2, 3, 4].as_slice()));
  assert_eq!(queue.pending_bytes(), 1);
  assert_eq!(queue.total_bytes(), 4);

  let second = queue.pop_chunk();
  assert_eq!(second.as_deref(), Some([5_u8].as_slice()));
  assert_eq!(queue.pending_bytes(), 0);
  assert_eq!(queue.total_bytes(), 5);
  assert!(queue.pop_chunk().is_none());
  Ok(())
}
