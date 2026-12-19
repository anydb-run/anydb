//! Instance-level coprocessor cache configuration isolation on `TiKvTransport`.

#[path = "../../../dev/kv_mock/tests/support/mock_pair.rs"]
mod mock;
pub mod support;

use std::error;

use anydb_base::KeyspaceId;
use anydb_grpc::{GrpcChannel, H2Cfg};
use anydb_kv::{CoprCacheCfg, KeyspaceCodec, TiKvClient, TiKvTransport};
use hio::MockRuntime;
use mock::mock_pair;
use support::shared_test_transport;

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

fn codec(raw: u32, name: &str) -> TestResult<KeyspaceCodec> {
  Ok(KeyspaceCodec::new(KeyspaceId::new(raw)?, name))
}

fn mock_transport(rt: &MockRuntime, cluster_id: u64) -> TestResult<TiKvTransport> {
  let (client_io, _server_io) = mock_pair(rt)?;
  let channel = GrpcChannel::from_split("mock", client_io.clone(), client_io, H2Cfg::default())?;
  Ok(shared_test_transport(channel, cluster_id))
}

#[test]
fn transport_copr_cache_cfg_is_isolated_per_instance() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    // Default transport inherits `CoprCacheCfg::DEFAULT`.
    let default_transport = mock_transport(&rt, 3)?;
    assert_eq!(default_transport.copr_cache_cfg(), CoprCacheCfg::DEFAULT);
    let default_client = default_transport.client_for(codec(3, "default_ks")?);
    assert!(default_client.has_copr_cache());
    assert_eq!(
      default_client.copr_cache_cfg(),
      Some(CoprCacheCfg::DEFAULT)
    );

    let cfg_b = CoprCacheCfg {
      capacity_byte: 4096,
      max_result_byte: 1024,
      max_range_cnt: 4,
      min_process_ms: 2,
    };
    let cfg_b_rebuild = CoprCacheCfg {
      capacity_byte: 16384,
      max_result_byte: 4096,
      max_range_cnt: 8,
      min_process_ms: 1,
    };

    // Configure A (disabled) before B (enabled), then build clients lazily.
    let transport_a = mock_transport(&rt, 1)?.with_copr_cache_cfg(CoprCacheCfg::DISABLED);
    let transport_b = mock_transport(&rt, 2)?.with_copr_cache_cfg(cfg_b);

    let client_a = transport_a.client_for(codec(1, "ks_a")?);
    let client_b = transport_b.client_for(codec(2, "ks_b")?);
    assert!(!client_a.has_copr_cache());
    assert_eq!(client_a.copr_cache_cfg(), None);
    assert!(client_b.has_copr_cache());
    assert_eq!(client_b.copr_cache_cfg(), Some(cfg_b));

    // Rebuilding via `from_transport` reads each transport's own config.
    let client_a_late = TiKvClient::from_transport(transport_a.clone(), codec(1, "ks_a")?);
    let client_b_late = TiKvClient::from_transport(transport_b.clone(), codec(2, "ks_b")?);
    assert!(!client_a_late.has_copr_cache());
    assert_eq!(client_b_late.copr_cache_cfg(), Some(cfg_b));

    // Updating B to an invalid config or a new capacity never alters A.
    let invalid = CoprCacheCfg {
      capacity_byte: 1024,
      max_result_byte: 2048,
      max_range_cnt: 0,
      min_process_ms: 0,
    };
    let transport_b_bad = transport_b.clone().with_copr_cache_cfg(invalid);
    assert!(
      !transport_b_bad
        .client_for(codec(2, "ks_b")?)
        .has_copr_cache()
    );
    assert_eq!(transport_a.copr_cache_cfg(), CoprCacheCfg::DISABLED);
    assert!(
      !transport_a
        .client_for(codec(1, "ks_a")?)
        .has_copr_cache()
    );

    // Rebuilding B with a new valid capacity isolates A and prior client B.
    let transport_b_rebuilt = transport_b_bad.with_copr_cache_cfg(cfg_b_rebuild);
    let client_b_rebuilt = transport_b_rebuilt.client_for(codec(2, "ks_b")?);
    assert_eq!(client_b_rebuilt.copr_cache_cfg(), Some(cfg_b_rebuild));
    assert_eq!(client_b.copr_cache_cfg(), Some(cfg_b));
    assert_eq!(transport_a.copr_cache_cfg(), CoprCacheCfg::DISABLED);
    assert!(
      !transport_a
        .client_for(codec(1, "ks_a")?)
        .has_copr_cache()
    );

    Ok(())
  }))
}
