//! Content coding is reachable through the assembled facade and works end to end.
//!
//! The client negotiates `Accept-Encoding`, the server compresses a body above
//! its threshold, and the response body arrives decompressed without the
//! application touching a codec. The direct codec assertions cover the
//! re-exported `hio::compress` types a downstream crate spells.

#![cfg(all(feature = "req", feature = "srv", feature = "compress-zstd", not(miri)))]

use std::{
  net::{Ipv4Addr, SocketAddr},
  rc::Rc,
};

use hio::{
  Runtime,
  compress::{
    BuiltinCodec, DEFAULT_PREF_LI, DecodeLimit, Encoding, OneShotEncoder, StreamDecoder,
    default_accept_encoding, negotiate_accept_encoding,
  },
  req::{AlpnPolicy, Client},
  signal::ShutdownFlag,
  srv::{CompressCfg, CompressLayer, Ctx, Router, Server, SrvCfg},
  tcp,
};

/// Compressible payload above the server threshold.
const BODY: &[u8] = b"hio compression facade payload ";

/// Number of payload repetitions, large enough to pass the 512-byte threshold.
const BODY_REP: usize = 256;

/// Body served by the compression route.
fn body() -> String {
  String::from_utf8(BODY.repeat(BODY_REP)).expect("payload is ASCII")
}

/// Serves the compression route until `flag` is set.
async fn serve(flag: ShutdownFlag) -> SocketAddr {
  let listener = tcp::listen((Ipv4Addr::LOCALHOST, 0)).expect("loopback listener");
  let addr = listener.local_addr().expect("bound address");
  let cfg = SrvCfg {
    compress: CompressCfg::new(),
    ..SrvCfg::new()
  };
  let srv = Server::with_listener(listener)
    .cfg(cfg)
    .with_shutdown_flag(flag);
  let app = Router::new().get("/big", |_ctx: Ctx<()>| async move { body() });
  hio::spawn_local(async move { srv.serve(app).await });
  addr
}

/// Negotiation through the facade matches the built-in advertisement.
#[test]
fn facade_exports_negotiation_and_codecs() {
  let advertised = default_accept_encoding();
  assert!(
    advertised.contains("zstd"),
    "default advertisement: {advertised}"
  );
  let chosen = negotiate_accept_encoding(&[advertised.as_bytes()], DEFAULT_PREF_LI)
    .expect("advertisement parses");
  assert_eq!(chosen, Encoding::Zstd, "the first preference wins");
}

/// One-shot encode and stream decode work through the re-exported traits.
#[test]
fn facade_round_trip_through_builtin_codec() {
  let payload = body();
  let codec = BuiltinCodec::for_encoding(Encoding::Zstd).expect("zstd is compiled in");
  let mut compressed = Vec::new();
  codec
    .one_shot()
    .expect("encoder")
    .compress_into(payload.as_bytes(), &mut compressed)
    .expect("compress");
  assert!(
    compressed.len() < payload.len(),
    "the payload compresses: {} -> {}",
    payload.len(),
    compressed.len()
  );
  let mut decoder = codec.decoder(DecodeLimit::new()).expect("decoder");
  let mut plain = Vec::new();
  decoder.push(&compressed, &mut plain).expect("decode");
  decoder.finish(&mut plain).expect("frame completes");
  assert_eq!(plain, payload.as_bytes());
}

/// H1 end to end: the facade client asks for and decodes the server body.
#[test]
fn h1_server_compresses_and_client_decompresses() -> hio::IoResult<()> {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let flag = ShutdownFlag::new();
    let addr = serve(flag.clone()).await;
    let client = Client::builder(Rc::clone(rt.driver()))
      .build()
      .expect("client");
    let resp = client
      .get(format!("http://{addr}/big"))
      .send()
      .await
      .expect("request");
    assert_eq!(
      resp.header("content-encoding"),
      Some("zstd"),
      "the server advertises the coding it chose"
    );
    let plain = resp.into_buf().await.expect("decoded body");
    assert_eq!(plain.as_slice(), body().as_bytes());
    flag.set();
    Ok(())
  })
}

/// The auto-decompress switch leaves the wire bytes untouched for a caller
/// that wants to decode with its own `hio::compress` chain.
#[test]
fn h1_client_can_keep_the_encoded_body() -> hio::IoResult<()> {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let flag = ShutdownFlag::new();
    let addr = serve(flag.clone()).await;
    let client = Client::builder(Rc::clone(rt.driver()))
      .with_auto_decompress(false)
      .build()
      .expect("client");
    let resp = client
      .get(format!("http://{addr}/big"))
      .header("accept-encoding", "zstd")
      .send()
      .await
      .expect("request");
    let encoding = resp.header("content-encoding").expect("coded response");
    let codec = Encoding::from_token(encoding.as_bytes())
      .and_then(BuiltinCodec::for_encoding)
      .expect("enabled coding");
    let wire = resp.into_buf().await.expect("encoded body");
    let mut decoder = codec.decoder(DecodeLimit::new()).expect("decoder");
    let mut plain = Vec::new();
    decoder.push(wire.as_slice(), &mut plain).expect("decode");
    decoder.finish(&mut plain).expect("frame completes");
    assert_eq!(plain, body().as_bytes());
    flag.set();
    Ok(())
  })
}

/// H2 prior knowledge: the multiplexed path negotiates and decodes the same
/// coding through the facade.
#[cfg(feature = "srv-h2")]
#[test]
fn h2_server_compresses_and_client_decompresses() -> hio::IoResult<()> {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let flag = ShutdownFlag::new();
    let addr = serve(flag.clone()).await;
    let client = Client::builder(Rc::clone(rt.driver()))
      .with_alpn(AlpnPolicy::H2PriorKnowledge)
      .build()
      .expect("h2 client");
    let resp = client
      .get(format!("http://{addr}/big"))
      .send()
      .await
      .expect("h2 request");
    assert_eq!(
      resp.header("content-encoding"),
      Some("zstd"),
      "the h2 server advertises the coding it chose"
    );
    let plain = resp.into_buf().await.expect("decoded body");
    assert_eq!(plain.as_slice(), body().as_bytes());
    flag.set();
    Ok(())
  })
}

// Keep the default constructor available without a custom codec stack.
const _: fn() -> CompressLayer = CompressLayer::new;

/// A custom `CodecChain` built from facade types mounts on the facade layer.
#[cfg(feature = "compress-zstd")]
#[test]
fn facade_mounts_custom_codec_chain() {
  use hio::compress::{CodecChain, NoCodec, ZstdCfg, ZstdCodec};

  let stack = CodecChain::new(ZstdCodec::new(ZstdCfg::new()), NoCodec);
  let _layer = CompressLayer::with_stack(CompressCfg::new(), Encoding::Zstd, stack);
}
