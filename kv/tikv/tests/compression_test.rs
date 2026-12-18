//! Compression configuration reaches every TiKV/PD/CDC client path.

use std::{error, rc::Rc};

use anydb_base::KeyspaceId;
use anydb_grpc::{GrpcChannel, GrpcCompression, GrpcCompressionCfg, H2Cfg};
use anydb_kv::{GrpcCdcSource, KeyspaceCodec, PdClient, TiKvClient, TiKvTransport};
use hio::MockRuntime;
use hio_mock::MockSock;

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

/// Mock socket adapter implementing the owning stream traits.
#[path = "../../../dev/kv_mock/tests/support/mock_io.rs"]
mod mock_io;
use mock_io::MockIo;

/// Opens one channel over an in-memory socket pair.
///
/// The returned peer keeps the other end alive for the whole test.
fn channel(rt: &MockRuntime, cfg: H2Cfg) -> TestResult<(GrpcChannel, MockSock)> {
  let (client, peer) = rt.driver().tcp_pair()?;
  let io = MockIo {
    drv: Rc::clone(rt.driver()),
    sock: Rc::new(client),
  };
  let channel = GrpcChannel::from_split("test", io.clone(), io, cfg)?;
  Ok((channel, peer))
}

#[test]
fn compression_cfg_reaches_tikv_pd_and_cdc() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = H2Cfg {
      compression: GrpcCompressionCfg {
        outbound: GrpcCompression::gzip(2, 2048),
        accept_encoding: false,
        max_decode_byte_cnt: 4096,
      },
      ..H2Cfg::default()
    };

    let (tikv_channel, _tikv_peer) = channel(&rt, cfg)?;
    assert_eq!(tikv_channel.cfg(), cfg);
    let codec = KeyspaceCodec::new(KeyspaceId::new(7)?, "ks");
    let tikv_channel = Rc::new(tikv_channel);
    let transport_pd = Rc::new(PdClient::with_shared_channel(
      Rc::clone(&tikv_channel),
      9,
      String::new(),
    ));
    let transport = TiKvTransport::from_pd(transport_pd, tikv_channel, None);
    let tikv = TiKvClient::from_transport(transport, codec);
    assert_eq!(tikv.h2_cfg(), cfg);

    let (pd_channel, _pd_peer) = channel(&rt, cfg)?;
    let pd = PdClient::with_channel(pd_channel, 9, String::from("127.0.0.1:2379"));
    assert_eq!(pd.h2_cfg(), cfg);

    let (cdc_channel, _cdc_peer) = channel(&rt, cfg)?;
    let cdc = GrpcCdcSource::new(Rc::new(cdc_channel), 9);
    assert_eq!(cdc.h2_cfg(), cfg);

    // The default stays uncompressed so existing callers are unaffected.
    assert_eq!(H2Cfg::default().compression.outbound, GrpcCompression::None);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
