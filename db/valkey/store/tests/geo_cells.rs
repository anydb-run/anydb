use core::{
  cell::Cell,
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_base::{DatabaseId, TenantId};
use anydb_kv::{MockCluster, MockTiKvClient};
use anydb_valkey_store::{
  GeoAddCfg, GeoFrom, GeoItem, GeoSearchCfg, GeoShape, GeoUnit, ValkeyKeyspace, ValkeyStore,
};

thread_local! {
  static NOW_MS: Cell<u64> = const { Cell::new(1_700_000_000_000) };
}

fn now_ms() -> u64 {
  NOW_MS.with(Cell::get)
}

fn block_on<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(value) = fut.as_mut().poll(&mut cx) {
      return value;
    }
  }
}

fn tenant() -> TenantId {
  TenantId::new(1)
}

fn db() -> DatabaseId {
  DatabaseId::new(2)
}

struct Fixture {
  store: ValkeyStore<MockTiKvClient>,
  cluster: MockCluster,
}

fn fixture() -> Fixture {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster.clone(), codec);
  let store = ValkeyStore::new(client, keyspace, tenant(), db())
    .unwrap()
    .with_clock(now_ms);
  Fixture { store, cluster }
}

impl Fixture {
  fn scan_call_cnt(&self) -> u64 {
    self.cluster.scan_call_cnt()
  }
}

/// Grid point of one test member.
fn point(idx: usize) -> (f64, f64, Vec<u8>) {
  let lon = -10.0 + (idx % 100) as f64 * 0.2;
  let lat = -10.0 + ((idx / 100) % 50) as f64 * 0.4;
  (lon, lat, format!("m{idx:05}").into_bytes())
}

fn grid_li() -> Vec<GeoItem> {
  (0..5_000)
    .map(|idx| {
      let (lon, lat, member) = point(idx);
      GeoItem { lon, lat, member }
    })
    .collect()
}

/// Mean-radius haversine distance in meters.
fn distance_m(lon1: f64, lat1: f64, lon2: f64, lat2: f64) -> f64 {
  const R: f64 = 6_372_797.560_856;
  let lat1r = lat1.to_radians();
  let lat2r = lat2.to_radians();
  let u = ((lat2r - lat1r) / 2.0).sin();
  let v = ((lon1.to_radians() - lon2.to_radians()) / 2.0).sin();
  let a = (u * u + lat1r.cos() * lat2r.cos() * v * v).clamp(0.0, 1.0);
  2.0 * R * a.sqrt().clamp(0.0, 1.0).asin()
}

fn search_cfg(shape: GeoShape, count: Option<(usize, bool)>) -> GeoSearchCfg {
  GeoSearchCfg {
    from: GeoFrom::LonLat { lon: 0.0, lat: 0.0 },
    shape,
    unit: GeoUnit::Meter,
    sort: None,
    count,
    with_coord: false,
    with_dist: false,
    with_hash: false,
  }
}

#[test]
fn nine_cell_search_matches_brute_force_without_full_scan() {
  let f = fixture();
  block_on(f.store.geoadd(b"geo", &grid_li(), GeoAddCfg::default())).unwrap();
  let cfg = search_cfg(GeoShape::Radius { radius: 18_000.0 }, None);
  let before = f.scan_call_cnt();
  let mut member_li: Vec<Vec<u8>> = block_on(f.store.geosearch(b"geo", &cfg))
    .unwrap()
    .into_iter()
    .map(|result| result.member)
    .collect();
  let delta = f.scan_call_cnt().saturating_sub(before);
  assert!(delta <= 18, "radius search issued {delta} scans");
  let mut expected: Vec<Vec<u8>> = (0..5_000)
    .filter_map(|idx| {
      let (lon, lat, member) = point(idx);
      (distance_m(0.0, 0.0, lon, lat) <= 18_000.0).then_some(member)
    })
    .collect();
  member_li.sort();
  expected.sort();
  assert_eq!(member_li, expected);
  assert!(!member_li.is_empty());
}

#[test]
fn count_any_stops_inside_the_first_cells() {
  let f = fixture();
  block_on(f.store.geoadd(b"geo", &grid_li(), GeoAddCfg::default())).unwrap();
  let cfg = search_cfg(GeoShape::Radius { radius: 60_000.0 }, Some((3, true)));
  let before = f.scan_call_cnt();
  let result_li = block_on(f.store.geosearch(b"geo", &cfg)).unwrap();
  let delta = f.scan_call_cnt().saturating_sub(before);
  assert_eq!(result_li.len(), 3);
  assert!(delta <= 6, "count-any search issued {delta} scans");
  for result in result_li {
    let (lon, lat, _) = (0..5_000)
      .map(point)
      .find(|(_, _, candidate)| *candidate == result.member)
      .unwrap();
    assert!(distance_m(0.0, 0.0, lon, lat) <= 60_000.0);
  }
}

#[test]
fn box_search_and_member_origin_cover_the_nine_cells() {
  let f = fixture();
  block_on(f.store.geoadd(b"geo", &grid_li(), GeoAddCfg::default())).unwrap();
  let cfg = GeoSearchCfg {
    from: GeoFrom::Member(b"m02250".to_vec()),
    shape: GeoShape::Box {
      width: 30_000.0,
      height: 30_000.0,
    },
    unit: GeoUnit::Meter,
    sort: None,
    count: None,
    with_coord: false,
    with_dist: false,
    with_hash: false,
  };
  let mut member_li: Vec<Vec<u8>> = block_on(f.store.geosearch(b"geo", &cfg))
    .unwrap()
    .into_iter()
    .map(|result| result.member)
    .collect();
  member_li.sort();
  let (center_lon, center_lat, _) = point(2_250);
  let mut expected: Vec<Vec<u8>> = (0..5_000)
    .filter_map(|idx| {
      let (lon, lat, member) = point(idx);
      (distance_m(center_lon, lat, lon, lat) <= 15_000.0
        && distance_m(center_lon, center_lat, center_lon, lat) <= 15_000.0)
        .then_some(member)
    })
    .collect();
  expected.sort();
  assert_eq!(member_li, expected);
  assert!(member_li.contains(&b"m02250".to_vec()));
}

#[test]
fn geosearch_store_persists_exactly_the_matches() {
  let f = fixture();
  block_on(f.store.geoadd(b"geo", &grid_li(), GeoAddCfg::default())).unwrap();
  let cfg = search_cfg(GeoShape::Radius { radius: 18_000.0 }, None);
  let matched = block_on(f.store.geosearch(b"geo", &cfg)).unwrap().len();
  let cnt = block_on(f.store.geosearch_store(b"dst", b"geo", &cfg, false)).unwrap();
  assert_eq!(usize::try_from(cnt).unwrap(), matched);
  assert_eq!(block_on(f.store.zcard(b"dst")).unwrap(), cnt);
}
