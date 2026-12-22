//! Conformance checks validating `anydb_net` adapters against `anydb_mock_net::conformance`.

use anydb_mock_net::conformance::{
  check_core_hook, check_frame_codec, check_tls_reload_watcher,
};
use anydb_net::{
  CoreHookAdapter, Error, FrameCodec, RawFrame, Result as NetResult, Shutdown, SpiFrameCodec,
  TlsAcceptorSlot, TlsReloadAdapter,
};
use anydb_spi_net::CoreHook as SpiCoreHook;
use hio_conn::{FRAME_HEAD_MAX, FrameHead, TlsSource};
use rcgen::{CertifiedKey, generate_simple_self_signed};

#[ctor::ctor(unsafe)]
fn init() {
  log_init::init();
}

/// Tag + big-endian length codec matching PostgreSQL wire framing.
struct TagLenCodec;

impl FrameCodec for TagLenCodec {
  const HEAD_LEN: usize = 5;

  fn parse(head: &[u8], max_frame: usize) -> NetResult<FrameHead> {
    let len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
    if len < 4 {
      return Err(Error::FrameLength { len, min: 4 });
    }
    let total = len.checked_add(1).ok_or(Error::FrameTooLarge {
      len: usize::MAX,
      limit: max_frame,
    })?;
    if total > max_frame {
      return Err(Error::FrameTooLarge {
        len: total,
        limit: max_frame,
      });
    }
    Ok(FrameHead {
      tag: head[0],
      total,
      body_at: 5,
    })
  }

  fn encode(tag: u8, body_len: usize, head: &mut [u8; FRAME_HEAD_MAX]) {
    head[0] = tag;
    let len = u32::try_from(body_len.saturating_add(4)).unwrap_or(u32::MAX);
    head[1..5].copy_from_slice(&len.to_be_bytes());
  }
}

struct CertKeyDer {
  cert: Vec<u8>,
  key: Vec<u8>,
}

fn gen_cert_der(host: &str) -> Result<CertKeyDer, Box<str>> {
  let CertifiedKey { cert, signing_key } =
    generate_simple_self_signed(vec![host.to_owned()]).map_err(|err| err.to_string())?;
  Ok(CertKeyDer {
    cert: cert.der().to_vec(),
    key: signing_key.serialize_der(),
  })
}

#[test]
fn frame_codec_adapter_passes_conformance() -> Result<(), Box<str>> {
  let mut codec = SpiFrameCodec::<TagLenCodec>::new(32);
  let frame_a = RawFrame {
    tag: b'Q',
    body: Box::from(&b"select 1"[..]),
  };
  let frame_b = RawFrame {
    tag: b'Z',
    body: Box::from(&b"I"[..]),
  };
  let oversized = RawFrame {
    tag: b'D',
    body: Box::from(&[0_u8; 40][..]),
  };
  check_frame_codec(&mut codec, &frame_a, &frame_b, Some(&oversized))
}

#[test]
fn core_hook_adapter_passes_conformance() -> Result<(), Box<str>> {
  let stop = Shutdown::new();
  let hook = CoreHookAdapter::with_shutdown(stop.clone());
  check_core_hook(&hook, 3)?;
  if hook.core_id() != Some(3) {
    return Err("core_id not recorded on on_core_enter".into());
  }
  if !stop.hit() {
    return Err("shutdown latch was not triggered on drain start".into());
  }
  if !hook.is_draining() {
    return Err("gate did not enter draining state".into());
  }
  if hook.active_cnt() != 0 {
    return Err("active connection count did not drop to 0".into());
  }
  if hook.on_conn_accept(3, 1).is_ok() {
    return Err("accept after drain must fail".into());
  }
  Ok(())
}

#[hio::test]
async fn tls_reload_adapter_passes_conformance() -> Result<(), Box<str>> {
  let mat_a = gen_cert_der("a.anydb.local")?;
  let mat_b = gen_cert_der("b.anydb.local")?;
  let alpn_li = vec![b"postgresql".to_vec(), b"h2".to_vec()];
  let slot = TlsAcceptorSlot::with_alpn(TlsSource::der(mat_a.cert.clone(), mat_a.key), alpn_li)
    .map_err(|err| err.to_string())?;
  let adapter = TlsReloadAdapter::with_initial(slot, mat_a.cert);
  let snap = check_tls_reload_watcher(&adapter, 1, || {
    let _ = adapter
      .install_der(mat_b.cert.clone(), mat_b.key)
      .map_err(|err| Box::<str>::from(err.to_string()))?;
    Ok(())
  })
  .await?;
  if snap.ver != 2 {
    return Err("expected rotated snapshot version 2".into());
  }
  if snap.cert_der.as_ref() != mat_b.cert.as_slice() {
    return Err("published snapshot cert_der did not match rotated cert".into());
  }
  if snap.alpn_li.len() != 2 || snap.alpn_li[0].as_ref() != "postgresql" {
    return Err("published snapshot alpn_li did not match slot ALPN list".into());
  }
  Ok(())
}
