//! Regression tests for object host adapter path key validation (`HI1_42`).

use anydb_mock_obj::MemObjStore;
use anydb_spi_worker::{ObjHost, WorkerErr};
use anydb_worker_host::ObjHostAdapter;

#[hio::test]
async fn hi1_42_rejects_control_char_path_keys() {
  let adapter = ObjHostAdapter::new(MemObjStore::new());
  for key in ["a\rb", "a\nb", "dir/\r\nkey", "a\u{7f}b"] {
    assert!(
      matches!(adapter.head(key).await, Err(WorkerErr::EgressDenied(_))),
      "head must reject control-char key `{key:?}`"
    );
    assert!(
      matches!(
        adapter.put(key, b"x", Default::default()).await,
        Err(WorkerErr::EgressDenied(_))
      ),
      "put must reject control-char key `{key:?}`"
    );
  }
}
