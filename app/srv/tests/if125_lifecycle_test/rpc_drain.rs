use core::{future::Future, time::Duration};
use std::{error, fs, rc::Rc, time::Instant};

use anydb_net::Shutdown;
use anydb_obj_disk::{DiskCfg, DiskObjStore};
use anydb_obj_server::{ObjRpcServer, PeerObjClient};
use anydb_spi_obj::{
  ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore, PutCond,
  RangeSpec, StreamGetReq, StreamPutInit,
};
use anydb_spi_type::Epoch;
use anydb_srv::error::Error;
use hio::{Either, Runtime, current_net_core, select, spawn_local};
use hio_exec::{sleep, timeout};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};
use hio_rpc::RpcClient;
use hio_sync::Notify;

use crate::common::{TestResult, unique_dir};

#[derive(Clone)]
struct DelayDiskObj {
  disk: Rc<DiskObjStore>,
  entered_get: Rc<Notify>,
  delay: Duration,
}

impl ObjStore for DelayDiskObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.disk.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.entered_get.notify_waiter_li();
    sleep(self.delay).await;
    self.disk.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.disk.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.disk.head(key).await
  }

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.disk.delete(key).await
  }

  async fn delete_if_version(&self, key: &ObjKey, expected_version: u64) -> ObjResult<bool> {
    self.disk.delete_if_version(key, expected_version).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.disk.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.disk.fence_epoch(scope, epoch).await
  }
}

impl ObjStreamStore for DelayDiskObj {
  async fn put_stream<F, Fut>(&self, init: StreamPutInit, mut next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    init.validate()?;
    let mut buf = Vec::new();
    while let Some(chunk) = next_chunk().await? {
      buf.extend_from_slice(&chunk);
    }
    self.disk.put(&init.key, &buf, init.cond).await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, mut on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    let bytes = match req.range {
      Some(range) => self.disk.range_read(&req.key, range).await?,
      None => self.disk.get(&req.key).await?.data,
    };
    let chunk_byte = req.chunk_byte.max(1);
    let mut total = 0_u64;
    for chunk in bytes.chunks(chunk_byte) {
      total = total.saturating_add(chunk.len() as u64);
      on_chunk(chunk.to_vec()).await?;
    }
    Ok(total)
  }
}

#[test]
fn rpc_server_begin_drain_completes_inflight_and_exits_quickly_with_idle_conn() -> TestResult {
  let dir = unique_dir("rpc_drain");
  let runtime = Runtime::new()?;
  runtime.block_on(async {
    let disk = Rc::new(DiskObjStore::open(DiskCfg::new(dir.clone())).await?);
    let entered_get = Rc::new(Notify::new());
    let delay_store = DelayDiskObj {
      disk: Rc::clone(&disk),
      entered_get: Rc::clone(&entered_get),
      delay: Duration::from_millis(80),
    };

    let srv_ep = PlainEndpoint::bind(
      current_net_core(),
      "127.0.0.1:0".parse()?,
      PlainCfg::new(DcidRoute {
        gen_id: 0,
        core_id: 0,
      }),
    )?;
    let addr = srv_ep.local_addr()?;
    let srv = ObjRpcServer::new(srv_ep, delay_store);
    let stop = Shutdown::new();
    let srv_stop = stop.clone();

    let srv_task = spawn_local(async move {
      let mut serve = core::pin::pin!(srv.serve());
      match select(srv_stop.wait(), &mut serve).await {
        Either::Left(()) => {
          srv.begin_drain();
          serve
            .await
            .map_err(|err| Error::Server(format!("obj rpc serve failed: {err}")))?;
          let metrics = srv.metrics();
          if metrics.inflight_streams > 0 || metrics.queued_streams > 0 {
            let _ = timeout(Duration::from_secs(5), async {
              loop {
                let cur = srv.metrics();
                if cur.inflight_streams == 0 && cur.queued_streams == 0 {
                  break;
                }
                sleep(Duration::from_millis(2)).await;
              }
            })
            .await;
            hio::yield_now().await;
          }
          Ok(())
        }
        Either::Right(Ok(())) => Ok(()),
        Either::Right(Err(err)) => Err(Error::Server(format!("obj rpc serve failed: {err}"))),
      }
    });

    // Open an idle QUIC client connection that stays open across stop (would hang 60s without begin_drain).
    let idle_ep = PlainEndpoint::bind(
      current_net_core(),
      "127.0.0.1:0".parse()?,
      PlainCfg::new(DcidRoute {
        gen_id: 0,
        core_id: 1,
      }),
    )?;
    let _idle_conn = idle_ep.connect(addr).await?;

    let rpc_ep = PlainEndpoint::bind(
      current_net_core(),
      "127.0.0.1:0".parse()?,
      PlainCfg::new(DcidRoute {
        gen_id: 0,
        core_id: 2,
      }),
    )?;
    let rpc_conn = rpc_ep.connect(addr).await?;
    let client: PeerObjClient<_, DiskObjStore> =
      PeerObjClient::remote(RpcClient::new(rpc_conn), Duration::from_secs(5));

    let key = ObjKey::parse("drain/test.bin")?;
    client
      .put(&key, b"drain-payload", PutCond::overwrite())
      .await?;

    let get_wait = entered_get.notified();
    let inflight_call = spawn_local(async move { client.get(&key).await });

    // Wait until the server handler has actually entered DelayDiskObj::get, then trigger stop.
    timeout(Duration::from_secs(2), get_wait)
      .await
      .map_err(|_| "timed out waiting for in-flight RPC entry")?;
    let drain_start = Instant::now();
    stop.trigger();

    let obj_data = timeout(Duration::from_secs(3), inflight_call)
      .await
      .map_err(|_| "in-flight RPC timed out during drain")?
      .map_err(|err| err.to_string())??;
    assert_eq!(obj_data.data.as_slice(), b"drain-payload");

    let srv_res = timeout(Duration::from_secs(3), srv_task)
      .await
      .map_err(|_| "RPC server hung after begin_drain() with idle connection open")?
      .map_err(|err| err.to_string())?;
    srv_res?;
    assert!(
      drain_start.elapsed() < Duration::from_secs(3),
      "drain took too long: {:?}",
      drain_start.elapsed()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  let _ = fs::remove_dir_all(&dir);
  Ok(())
}
