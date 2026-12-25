use std::{cell::Cell, rc::Rc};

use anydb_spi_obj::{
  Checksum, ChecksumAlg, ListCursor, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult,
  ObjStore, PutCond, RangeSpec,
};
use anydb_spi_type::Epoch;
use anydb_spi_worker::{ObjHost, ObjListOpt};
use anydb_worker_host::ObjHostAdapter;

/// Synthetic store representing one million keys with a single bounded page.
struct MillionStore {
  calls: Rc<Cell<usize>>,
  last_limit: Rc<Cell<usize>>,
}

impl ObjStore for MillionStore {
  async fn put(&self, _key: &ObjKey, _data: &[u8], _cond: PutCond) -> ObjResult<ObjMeta> {
    panic!("write must not be used by list")
  }

  async fn get(&self, _key: &ObjKey) -> ObjResult<ObjData> {
    panic!("get must not be used by list")
  }

  async fn range_read(&self, _key: &ObjKey, _range: RangeSpec) -> ObjResult<Vec<u8>> {
    panic!("range_read must not be used by list")
  }

  async fn head(&self, _key: &ObjKey) -> ObjResult<ObjMeta> {
    panic!("head must not be used by list")
  }

  async fn delete(&self, _key: &ObjKey) -> ObjResult<bool> {
    panic!("delete must not be used by list")
  }

  async fn delete_if_version(&self, _key: &ObjKey, _expected_version: u64) -> ObjResult<bool> {
    panic!("delete_if_version must not be used by list")
  }

  async fn fence_epoch(&self, _scope: &str, _epoch: Epoch) -> ObjResult<Epoch> {
    panic!("fence must not be used by list")
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.calls.set(self.calls.get() + 1);
    self.last_limit.set(req.limit);
    let page_len = req.limit.min(10);
    let mut item_li = Vec::with_capacity(page_len);
    for index in 0..page_len {
      let key = ObjKey::parse(&format!("million/{index:07}")).expect("valid key");
      item_li.push(ObjMeta::new(
        key,
        1,
        index as u64,
        Checksum::new(ChecksumAlg::Crc32c, 0),
        Epoch(0),
        index as u64,
      ));
    }
    Ok(ListPage {
      item_li,
      next_cursor: Some(ListCursor::new("million/0000009".to_owned())),
      truncated: true,
    })
  }
}

#[hio::test]
async fn list_reads_only_requested_page_from_million_objects() {
  let calls = Rc::new(Cell::new(0));
  let last_limit = Rc::new(Cell::new(0));
  let store = MillionStore {
    calls: Rc::clone(&calls),
    last_limit: Rc::clone(&last_limit),
  };
  let adapter = ObjHostAdapter::new(store);
  let res = adapter
    .list(ObjListOpt {
      prefix: Some(Box::from("million/")),
      limit: 10,
      cursor: None,
      delimiter: None,
    })
    .await
    .expect("list succeeds");
  assert_eq!(res.object_li.len(), 10);
  assert!(res.truncated);
  assert!(res.cursor.as_deref().is_some_and(|c| !c.is_empty()));
  assert_eq!(calls.get(), 1);
  assert_eq!(last_limit.get(), 10);
}
