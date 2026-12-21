//! r10k4: follower routing must only select routable voter replicas.

use anydb_kv::{ReadMode, RegionMeta};
use anydb_kv_proto::metapb::{Peer, PeerRole, RegionEpoch};

fn peer(id: u64, store_id: u64, role: PeerRole, is_witness: bool) -> Peer {
  Peer {
    id,
    store_id,
    role: role as i32,
    is_witness,
  }
}

fn region_with_mixed_peers() -> RegionMeta {
  let leader = peer(1, 1, PeerRole::Voter, false);
  RegionMeta {
    id: 7,
    start_key: Vec::new(),
    end_key: Vec::new(),
    epoch: RegionEpoch {
      conf_ver: 1,
      version: 1,
    },
    leader: Some(leader),
    peer_li: vec![
      leader,
      peer(2, 2, PeerRole::Learner, false),
      peer(3, 3, PeerRole::Voter, true),
      peer(4, 0, PeerRole::Voter, false),
      peer(5, 5, PeerRole::Voter, false),
      peer(6, 6, PeerRole::Voter, false),
    ],
    term: 0,
    store_id: 1,
    bucket: None,
    context_cache: Default::default(),
  }

}

#[test]
fn follower_read_skips_learner_witness_and_unassigned_store() {
  let meta = region_with_mixed_peers();
  for mode in [ReadMode::Follower, ReadMode::StaleRead] {
    let store_li: Vec<u64> = (0..16)
      .filter_map(|cursor| meta.select_peer(mode, cursor))
      .map(|peer| peer.store_id)
      .collect();
    assert_eq!(store_li.len(), 16);
    assert!(store_li.iter().all(|store_id| matches!(store_id, 5 | 6)));
  }
}

#[test]
fn follower_read_falls_back_to_leader_when_no_voter_follower_exists() {
  let leader = peer(1, 1, PeerRole::Voter, false);
  let meta = RegionMeta {
    id: 8,
    start_key: Vec::new(),
    end_key: Vec::new(),
    epoch: RegionEpoch {
      conf_ver: 1,
      version: 1,
    },
    leader: Some(leader),
    peer_li: vec![
      leader,
      peer(2, 2, PeerRole::Learner, false),
      peer(3, 3, PeerRole::Voter, true),
      peer(4, 0, PeerRole::Voter, false),
    ],
    term: 0,
    store_id: 1,
    bucket: None,
    context_cache: Default::default(),
  };
  let selected = meta
    .select_peer(ReadMode::Follower, 0)
    .expect("leader fallback");
  assert_eq!(selected.id, 1);
  assert_eq!(selected.store_id, 1);
}
