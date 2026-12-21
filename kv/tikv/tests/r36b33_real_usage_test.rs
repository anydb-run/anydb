//! TiKV client read-usage consumption tests migrated from the inline module.

use std::{error, rc::Rc};

use anydb_base::KeyspaceId;
use anydb_grpc::{GrpcChannel, H2Cfg};
use anydb_kv::{KeyspaceCodec, PdClient, RpcUsage, TiKvClient, TiKvTransport};
use hio::MockRuntime;

#[path = "../../../dev/kv_mock/tests/support/mock_io.rs"]
mod mock_io;
use mock_io::MockIo;

fn test_client(rt: &MockRuntime) -> Result<TiKvClient, Box<dyn error::Error>> {
  let (client_sock, _peer) = rt.driver().tcp_pair()?;
  let io = MockIo {
    drv: Rc::clone(rt.driver()),
    sock: Rc::new(client_sock),
  };
  let channel = GrpcChannel::from_split("usage", io.clone(), io, H2Cfg::default())?;
  let channel = Rc::new(channel);
  let pd = Rc::new(PdClient::with_shared_channel(
    Rc::clone(&channel),
    9,
    String::new(),
  ));
  let transport = TiKvTransport::from_pd(pd, channel, None);
  let keyspace = KeyspaceCodec::new(KeyspaceId::new(1)?, "usage");
  Ok(TiKvClient::from_transport(transport, keyspace))
}

#[test]
fn take_read_usage_preserves_write_and_key_counters() -> Result<(), Box<dyn error::Error>> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let client = test_client(&rt)?;
    client.set_usage_for_test(RpcUsage {
      read_row_cnt: 11,
      processed_key_cnt: 13,
      processed_byte_cnt: 512,
      write_byte_cnt: 64,
    });
    assert_eq!(client.take_read_usage(), (11, 512));
    assert_eq!(
      client.usage(),
      RpcUsage {
        read_row_cnt: 0,
        processed_key_cnt: 13,
        processed_byte_cnt: 0,
        write_byte_cnt: 64,
      }
    );
    assert_eq!(
      client.take_usage(),
      RpcUsage {
        read_row_cnt: 0,
        processed_key_cnt: 13,
        processed_byte_cnt: 0,
        write_byte_cnt: 64,
      }
    );
    assert!(client.usage().is_zero());
    assert_eq!(client.take_read_usage(), (0, 0));
    Ok::<(), Box<dyn error::Error>>(())
  })
}
