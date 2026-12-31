//! A competing pool can delete and sweep the published version before the writer sees a reply.

use std::{
  cell::Cell,
  future::ready,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{ClusterCfg, PoolCluster};
use anydb_spi_obj::{
  CodecKind, DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult,
  ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamPutInit,
};
use anydb_spi_type::Epoch;
use hio::Runtime;

use super::{Reply, make_4_plus_2_pool};

#[derive(Clone)]
struct LateReply {
  inner: MemObjStore,
  peer: PoolCluster<MemObjStore, MemObjStore>,
  key: ObjKey,
  reply: Reply,
  published: Rc<Cell<bool>>,
}

impl ObjStore for LateReply {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    let meta = self.inner.put(key, data, cond).await?;
    if key.as_str().starts_with("sys/pool/obj/") && !self.published.replace(true) {
      // Run the peer synchronously at the reply boundary. A retry receives a normal response.
      assert_eq!(
        self.peer.get_ec(&self.key).await.unwrap(),
        vec![0x52; 24 * 1024]
      );
      assert!(self.peer.delete_ec(&self.key).await.unwrap());
      let t0 = Instant::now();
      let _ = self.peer.run_gc_pass_at(t0, 64).await.unwrap();
      let sweep = self
        .peer
        .run_gc_pass_at(t0 + Duration::from_secs(86_400), 64)
        .await
        .unwrap();
      assert_eq!(sweep.deleted_shards, 6);
      assert!(matches!(
        self.peer.head(&self.key).await,
        Err(ObjErr::NotFound)
      ));
      return Err(self.reply.error());
    }
    Ok(meta)
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

#[test]
fn if223_late_conflict_never_republishes_a_swept_overwrite() {
  Runtime::new().unwrap().block_on(Box::pin(async {
    for reply in [Reply::Conflict, Reply::Exists] {
      let inner = MemObjStore::new();
      let drive_li: Vec<_> = (0..6).map(|_| MemObjStore::new()).collect();
      let config = || vec![make_4_plus_2_pool(&drive_li, 4096)];
      let peer = PoolCluster::open(inner.clone(), ClusterCfg::default(), config())
        .await
        .unwrap();
      let key = ObjKey::parse("if223/late-reply").unwrap();
      let cond = PutCond::overwrite().with_codec(CodecKind::Raw);
      peer
        .put_ec(&key, &vec![0x31; 24 * 1024], cond.clone())
        .await
        .unwrap();
      let published = Rc::new(Cell::new(false));
      let store = LateReply {
        inner,
        peer: peer.clone(),
        key: key.clone(),
        reply,
        published: published.clone(),
      };
      let writer = PoolCluster::open(store, ClusterCfg::default(), config())
        .await
        .unwrap();
      let mut piece = Some(vec![0x52; 24 * 1024]);
      let init = StreamPutInit::new(key.clone(), cond);
      let result = writer.put_stream(init, || ready(Ok(piece.take()))).await;
      assert!(published.get());
      assert!(
        matches!(peer.head(&key).await, Err(ObjErr::NotFound)),
        "{result:?}"
      );
      assert!(matches!(peer.get(&key).await, Err(ObjErr::NotFound)));
      assert_eq!(result.unwrap_err().to_string(), reply.error().to_string());
    }
  }));
}
