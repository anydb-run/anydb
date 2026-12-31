//! GV4_13 regression tests: persisted drive online state survives cluster reopen.

use core::error::Error as StdError;

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{
  ClusterCfg, DriveOnlineChange, DriveSpec, ErasureSetCfg, POOL_ALG_EC_SIMD, PoolCfg, PoolCluster,
  PoolErr,
};
use anydb_spi_obj::{CodecKind, ObjErr, ObjKey, ObjStore, PutCond};
use anydb_spi_type::{PoolId, SetId};
use crc32c_simd::crc32c;
use ec_stripe::EcProfile;
use icode::Encode;

type TestResult<T = ()> = Result<T, Box<dyn StdError>>;

fn make_pool(pool_id: u32, prefix: &str, profile: EcProfile) -> PoolCfg<MemObjStore> {
  let drive_li = (0..profile.total_cnt())
    .map(|i| DriveSpec::new(format!("{prefix}-d{i}"), MemObjStore::new()))
    .collect();
  PoolCfg::new(
    PoolId(pool_id),
    profile,
    1,
    vec![ErasureSetCfg {
      set_id: SetId(0),
      drive_li,
    }],
  )
}

#[derive(Encode)]
struct BadLocator<'a> {
  vol_uuid: [u8; 16],
  node_id: &'a str,
  local_path: &'a str,
  remote_addr: &'a str,
}

#[derive(Encode)]
struct BadSet<'a> {
  set_id: u32,
  endpoints: &'a [Box<str>],
  online_li: &'a [bool],
  locators: Vec<BadLocator<'a>>,
}

#[derive(Encode)]
struct BadPool<'a> {
  pool_id: u32,
  data_cnt: u8,
  parity_cnt: u8,
  stripe_byte: u32,
  weight: u32,
  state: u8,
  tier: &'a str,
  sets: Vec<BadSet<'a>>,
}

#[derive(Encode)]
struct BadTopo<'a> {
  cluster_gen: u64,
  max_ec_width: u16,
  pools: Vec<BadPool<'a>>,
}

#[hio::test]
async fn gv4_13_drive_online_state_survives_reopen() -> TestResult {
  let meta = MemObjStore::new();
  let profile = EcProfile::new(2, 1, 256)?;
  let pool = make_pool(1, "gv4", profile);
  let cluster = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![pool.clone()]).await?;
  assert_eq!(cluster.generation(), 1);
  assert_eq!(cluster.drive_online("gv4-d0"), Some(true));
  assert_eq!(
    cluster
      .set_drive_online_persisted("gv4-unknown", false)
      .await?,
    None
  );
  assert_eq!(cluster.generation(), 1);

  assert_eq!(
    cluster.set_drive_online_persisted("gv4-d0", false).await?,
    Some(DriveOnlineChange {
      toggled: true,
      generation: 2
    })
  );
  assert_eq!(cluster.generation(), 2);
  assert_eq!(cluster.drive_online("gv4-d0"), Some(false));
  assert_eq!(cluster.drive_online("gv4-d1"), Some(true));

  let reopened = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![pool.clone()]).await?;
  assert_eq!(reopened.generation(), 2);
  assert_eq!(reopened.drive_online("gv4-d0"), Some(false));
  assert_eq!(reopened.drive_online("gv4-d1"), Some(true));

  assert_eq!(
    reopened.set_drive_online_persisted("gv4-d0", false).await?,
    Some(DriveOnlineChange {
      toggled: false,
      generation: 2
    })
  );
  assert_eq!(reopened.generation(), 2);

  assert_eq!(
    reopened.set_drive_online_persisted("gv4-d0", true).await?,
    Some(DriveOnlineChange {
      toggled: true,
      generation: 3
    })
  );
  let final_cluster = PoolCluster::open(meta, ClusterCfg::default(), vec![pool]).await?;
  assert_eq!(final_cluster.generation(), 3);
  assert_eq!(final_cluster.drive_online("gv4-d0"), Some(true));
  assert_eq!(final_cluster.drive_online("gv4-d2"), Some(true));
  Ok(())
}

#[hio::test]
async fn gv4_13_corrupt_online_li_length_is_rejected() -> TestResult {
  let meta = MemObjStore::new();
  let endpoint_li: Vec<Box<str>> = (0..3).map(|idx| format!("gv4-d{idx}").into()).collect();
  let online_li = [true, false];
  let wire = BadTopo {
    cluster_gen: 1,
    max_ec_width: 8,
    pools: vec![BadPool {
      pool_id: 1,
      data_cnt: 2,
      parity_cnt: 1,
      stripe_byte: 256,
      weight: 1,
      state: 1,
      tier: "",
      sets: vec![BadSet {
        set_id: 0,
        endpoints: &endpoint_li,
        online_li: &online_li,
        locators: endpoint_li
          .iter()
          .map(|_| BadLocator {
            vol_uuid: [0; 16],
            node_id: "",
            local_path: "",
            remote_addr: "",
          })
          .collect(),
      }],
    }],
  };
  let mut raw = Vec::from(*b"PTOP");
  raw.extend_from_slice(&4_u16.to_le_bytes());
  raw.push(POOL_ALG_EC_SIMD);
  raw.extend_from_slice(&0_u32.to_le_bytes());
  raw.extend_from_slice(&icode::encode(&wire));
  let crc = crc32c(&raw);
  raw.extend_from_slice(&crc.to_le_bytes());
  let head_key = ObjKey::parse("sys/pool/topo/head")?;
  meta
    .put(
      &head_key,
      &raw,
      PutCond::if_absent().with_codec(CodecKind::Raw),
    )
    .await?;

  let profile = EcProfile::new(2, 1, 256)?;
  let pool = make_pool(1, "gv4", profile);
  let err = PoolCluster::open(meta, ClusterCfg::default(), vec![pool])
    .await
    .err()
    .ok_or("corrupt online_li length must be rejected on open")?;
  assert!(
    matches!(
      err,
      PoolErr::Obj(ObjErr::Corrupt {
        expected: 3,
        actual: 2
      })
    ),
    "expected Corrupt(expected=3, actual=2), got {err:?}"
  );
  Ok(())
}
