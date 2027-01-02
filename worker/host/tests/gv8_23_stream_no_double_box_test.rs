//! Regression tests for `GV8_23` (zero per-chunk Future boxing in `ObjHostAdapter::put_stream`)
//! and strict `WireR2Meta` decoding (`FD2_25` internal hardening).

use core::{
  future::{Future, poll_fn},
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::mem::replace;

use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{MAX_SMALL_OBJ_BYTE, ObjKey, ObjStore, PutCond};
use anydb_spi_worker::{
  ObjChunkSource, ObjGetExRes, ObjGetOpt, ObjHost, ObjPutExOpt, ObjPutOpt, WorkerErr, WorkerResult,
};
use anydb_worker_host::ObjHostAdapter;

struct ScriptedChunkSource {
  chunks: Vec<WorkerResult<Vec<u8>>>,
  idx: usize,
}

impl ObjChunkSource for ScriptedChunkSource {
  async fn next_chunk(&mut self) -> WorkerResult<Vec<u8>> {
    if self.idx >= self.chunks.len() {
      return Ok(Vec::new());
    }
    let item = replace(&mut self.chunks[self.idx], Ok(Vec::new()));
    self.idx += 1;
    item
  }
}

struct PendingOnceSource {
  yielded_pending: bool,
  payload: Option<Vec<u8>>,
}

impl ObjChunkSource for PendingOnceSource {
  async fn next_chunk(&mut self) -> WorkerResult<Vec<u8>> {
    poll_fn(|cx| {
      if !self.yielded_pending {
        self.yielded_pending = true;
        cx.waker().wake_by_ref();
        Poll::Pending
      } else {
        Poll::Ready(())
      }
    })
    .await;
    Ok(self.payload.take().unwrap_or_default())
  }
}

#[hio::test]
async fn gv8_23_put_stream_handles_multi_chunk_empty_and_mid_stream_error() {
  let mem = MemObjStore::new();
  let stream_adapter = ObjHostAdapter::scoped(mem.clone(), "tenant/3", false)
    .expect("scoped")
    .with_stream_store();
  let fallback_adapter = ObjHostAdapter::scoped(mem.clone(), "tenant/3", false).expect("scoped");

  // Multi-chunk upload across > MAX_SMALL_OBJ_BYTE via stack-slotted ObjStreamStore path.
  let chunk_len = 256 * 1024;
  let total_len = MAX_SMALL_OBJ_BYTE + 64 * 1024;
  let mut expected = Vec::with_capacity(total_len);
  let mut chunks = Vec::new();
  let mut off = 0_usize;
  while off < total_len {
    let take_len = (total_len - off).min(chunk_len);
    let piece = vec![((off / chunk_len) as u8).wrapping_add(1); take_len];
    expected.extend_from_slice(&piece);
    chunks.push(Ok(piece));
    off += take_len;
  }
  let mut src = ScriptedChunkSource { chunks, idx: 0 };
  let rich = stream_adapter
    .put_stream("multi.bin", ObjPutExOpt::default(), &mut src)
    .await
    .expect("put_stream")
    .expect("committed");
  assert_eq!(rich.meta.size_byte, total_len as u64);

  let mut read_back = Vec::with_capacity(total_len);
  let mut pos = 0_u64;
  let mut rem = total_len as u64;
  while rem > 0 {
    let take_len = usize::try_from(rem.min(chunk_len as u64)).expect("chunk len");
    let piece = stream_adapter
      .read_chunk("multi.bin", pos, take_len)
      .await
      .expect("read_chunk");
    pos += piece.len() as u64;
    rem -= piece.len() as u64;
    read_back.extend_from_slice(&piece);
  }
  assert_eq!(read_back, expected);

  // Empty upload commits 0-byte object cleanly on both stream and fallback paths.
  let mut empty_a = ScriptedChunkSource {
    chunks: Vec::new(),
    idx: 0,
  };
  let empty_meta = stream_adapter
    .put_stream("empty_a.bin", ObjPutExOpt::default(), &mut empty_a)
    .await
    .expect("empty stream")
    .expect("committed");
  assert_eq!(empty_meta.meta.size_byte, 0);

  let mut empty_b = ScriptedChunkSource {
    chunks: Vec::new(),
    idx: 0,
  };
  let fallback_meta = fallback_adapter
    .put_stream("empty_b.bin", ObjPutExOpt::default(), &mut empty_b)
    .await
    .expect("empty fallback")
    .expect("committed");
  assert_eq!(fallback_meta.meta.size_byte, 0);
  assert!(matches!(
    fallback_adapter
      .get_ex("empty_b.bin", ObjGetOpt::default())
      .await
      .expect("get_ex"),
    ObjGetExRes::Inline { data, .. } if data.is_empty()
  ));

  // Mid-stream chunk error aborts without publishing partial object.
  let mut fail_src = ScriptedChunkSource {
    chunks: vec![
      Ok(b"part-1".to_vec()),
      Err(WorkerErr::Io(Box::from("injected chunk error"))),
    ],
    idx: 0,
  };
  let err = stream_adapter
    .put_stream("aborted.bin", ObjPutExOpt::default(), &mut fail_src)
    .await
    .expect_err("mid-stream error must abort");
  assert!(matches!(err, WorkerErr::Obj(_)));
  assert!(
    stream_adapter
      .head("aborted.bin")
      .await
      .expect("head")
      .is_none()
  );
}

#[test]
fn gv8_23_put_stream_cancellation_mid_chunk_leaves_no_partial_object() {
  let mem = MemObjStore::new();
  let adapter = ObjHostAdapter::scoped(mem.clone(), "tenant/4", false)
    .expect("scoped")
    .with_stream_store();
  let mut src = PendingOnceSource {
    yielded_pending: false,
    payload: Some(b"never-committed".to_vec()),
  };
  {
    let mut fut = pin!(adapter.put_stream("cancel.bin", ObjPutExOpt::default(), &mut src));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
  }

  let head_fut = pin!(adapter.head("cancel.bin"));
  let mut cx = Context::from_waker(Waker::noop());
  assert!(matches!(head_fut.poll(&mut cx), Poll::Ready(Ok(None))));
}

#[hio::test]
async fn fd2_25_strict_wire_r2_meta_rejects_truncated_sidecar() {
  let mem = MemObjStore::new();
  let adapter = ObjHostAdapter::scoped(mem.clone(), "tenant/7", false).expect("scoped");
  adapter
    .put(
      "item.txt",
      b"payload",
      ObjPutExOpt::default().into_put_opt(),
    )
    .await
    .expect("put");

  let sidecar_key = ObjKey::parse("~r2meta/tenant/7/item.txt").expect("sidecar key");
  let mut truncated = Vec::from(b"R2M\x01".as_slice());
  truncated.extend_from_slice(&icode::encode(&(
    Some("text/plain"),
    Vec::<(&str, &str)>::new(),
  )));
  mem
    .put(&sidecar_key, &truncated, PutCond::overwrite())
    .await
    .expect("write truncated sidecar");

  let res = adapter.r2_meta("item.txt").await;
  assert!(matches!(res, Err(WorkerErr::Obj(_))));
}

trait IntoPutOptExt {
  fn into_put_opt(self) -> ObjPutOpt;
}

impl IntoPutOptExt for ObjPutExOpt {
  fn into_put_opt(self) -> ObjPutOpt {
    ObjPutOpt {
      cond: self.cond,
      content_type: self.http_meta.content_type,
      custom_meta: self.custom_meta,
    }
  }
}
