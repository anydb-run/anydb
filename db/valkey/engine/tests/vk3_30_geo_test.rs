use std::error::Error;

use anydb_base::{DatabaseId, OrgId, UserId};
use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::KvStore;
use anydb_valkey_engine::{Access, Meter, Session};
use anydb_valkey_lua::ScriptStore;
use anydb_valkey_proto::RespVersion;
use hio::MockRuntime;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn Error>>;

fn default_session() -> Session {
  Session {
    org: OrgId::new(1),
    resource: DatabaseId::new(1),
    user: UserId::new(1),
    generation: 1,
    db: 0,
    access: Access {
      prefix: b"p:".to_vec(),
      read: true,
      write: true,
      script: true,
      replica: false,
    },
    scripts: ScriptStore::new(),
    version: RespVersion::Resp2,
  }
}

async fn run<K: KvStore>(
  store: &K,
  s: &mut Session,
  args: &[&str],
) -> Result<String, Box<dyn Error>> {
  let mut req = format!("*{}\r\n", args.len());
  for arg in args {
    req.push_str(&format!("${}\r\n{}\r\n", arg.len(), arg));
  }
  let (tx, _rx) = anydb_usage::channel_pair(1);
  let meter = Meter::new(tx.sink());
  let mut out = LocalBufMut::new();
  let abort = AbortSource::new();
  assert_eq!(
    s.pipeline(store, &meter, req.as_bytes(), &mut out, &abort.token())
      .await?,
    req.len()
  );
  Ok(String::from_utf8(out.as_slice().to_vec())?)
}

fn parse_bulk(reply: &str) -> Result<String, Box<dyn Error>> {
  let body = reply
    .strip_prefix('$')
    .ok_or("expected bulk string reply")?;
  let (_, rest) = body.split_once("\r\n").ok_or("missing CRLF")?;
  let text = rest.strip_suffix("\r\n").ok_or("missing trailing CRLF")?;
  Ok(text.to_owned())
}

#[test]
fn geoadd_zscore_geohash_geopos_geodist() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let store = MemKvStore::new();
    let mut s = default_session();

    assert_eq!(
      run(
        &store,
        &mut s,
        &[
          "GEOADD",
          "p:places",
          "13.361389",
          "38.115556",
          "Palermo",
          "15.087269",
          "37.502669",
          "Catania",
        ]
      )
      .await?,
      ":2\r\n"
    );

    // Geo entries share sorted-set storage and remain readable via ZSCORE.
    let score = parse_bulk(&run(&store, &mut s, &["ZSCORE", "p:places", "Palermo"]).await?)?;
    assert_eq!(score.parse::<u64>()?, 3_479_099_956_230_698);

    // NX / XX / CH behavior with repeated pairs.
    assert_eq!(
      run(
        &store,
        &mut s,
        &[
          "GEOADD", "p:places", "NX", "1", "2", "Palermo", "1", "2", "New"
        ]
      )
      .await?,
      ":1\r\n"
    );
    assert_eq!(
      run(
        &store,
        &mut s,
        &[
          "GEOADD", "p:places", "XX", "CH", "2", "3", "New", "4", "5", "Absent"
        ]
      )
      .await?,
      ":1\r\n"
    );

    // Wikipedia vector from Valkey geo.tcl.
    run(
      &store,
      &mut s,
      &["GEOADD", "p:wiki", "-5.6", "42.6", "test"],
    )
    .await?;
    assert_eq!(
      run(&store, &mut s, &["GEOHASH", "p:wiki", "test", "missing"]).await?,
      "*2\r\n$11\r\nezs42e44yx0\r\n$-1\r\n"
    );

    // GEOPOS returns decoded coordinates and null for missing members.
    let pos = run(&store, &mut s, &["GEOPOS", "p:wiki", "test", "missing"]).await?;
    assert!(pos.starts_with("*2\r\n*2\r\n$"));
    assert!(pos.ends_with("\r\n$-1\r\n"));

    // GEODIST units and missing members.
    let m = parse_bulk(
      &run(
        &store,
        &mut s,
        &["GEODIST", "p:places", "Palermo", "Catania"],
      )
      .await?,
    )?;
    let km = parse_bulk(
      &run(
        &store,
        &mut s,
        &["GEODIST", "p:places", "Palermo", "Catania", "km"],
      )
      .await?,
    )?;
    let mv: f64 = m.parse()?;
    let kmv: f64 = km.parse()?;
    assert!(mv > 166_274.0 && mv < 166_275.0);
    assert!(kmv > 166.2 && kmv < 166.3);
    assert_eq!(
      run(
        &store,
        &mut s,
        &["GEODIST", "p:places", "Palermo", "Palermo"]
      )
      .await?,
      "$6\r\n0.0000\r\n"
    );
    assert_eq!(
      run(&store, &mut s, &["GEODIST", "p:places", "Palermo", "none"]).await?,
      "$-1\r\n"
    );

    // Out-of-range coordinates are rejected.
    let bad_lon = run(&store, &mut s, &["GEOADD", "p:bad", "181", "0", "x"]).await?;
    assert!(bad_lon.starts_with("-ERR invalid longitude,latitude pair"));
    let bad_lat = run(&store, &mut s, &["GEOADD", "p:bad", "0", "86", "x"]).await?;
    assert!(bad_lat.starts_with("-ERR invalid longitude,latitude pair"));
    Ok(())
  })
}

#[test]
fn geosearch_radius_box_polygon_and_store() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let store = MemKvStore::new();
    let mut s = default_session();

    run(
      &store,
      &mut s,
      &[
        "GEOADD",
        "p:nyc",
        "-73.97334",
        "40.76480",
        "central park",
        "-73.95641",
        "40.74809",
        "4545",
        "-73.98967",
        "40.73596",
        "union square",
      ],
    )
    .await?;

    let by_radius = run(
      &store,
      &mut s,
      &[
        "GEOSEARCH",
        "p:nyc",
        "FROMLONLAT",
        "-73.9798091",
        "40.7598464",
        "BYRADIUS",
        "3",
        "km",
        "ASC",
        "WITHDIST",
      ],
    )
    .await?;
    assert!(by_radius.contains("central park"));
    assert!(by_radius.contains("4545"));
    assert!(by_radius.contains("union square"));

    // BYBOX with COUNT and DESC.
    let by_box = run(
      &store,
      &mut s,
      &[
        "GEOSEARCH",
        "p:nyc",
        "FROMLONLAT",
        "-73.9798091",
        "40.7598464",
        "BYBOX",
        "6",
        "6",
        "km",
        "COUNT",
        "2",
        "DESC",
      ],
    )
    .await?;
    assert!(by_box.contains("union square"));
    assert!(by_box.contains("4545"));
    assert!(!by_box.contains("central park"));

    // GEOSEARCHSTORE with STOREDIST stores distances as ZSET scores.
    assert_eq!(
      run(
        &store,
        &mut s,
        &[
          "GEOSEARCHSTORE",
          "p:out",
          "p:nyc",
          "FROMMEMBER",
          "central park",
          "BYRADIUS",
          "5",
          "km",
          "STOREDIST",
        ],
      )
      .await?,
      ":3\r\n"
    );
    let self_dist = parse_bulk(&run(&store, &mut s, &["ZSCORE", "p:out", "central park"]).await?)?;
    assert_eq!(self_dist.parse::<f64>()?, 0.0);

    // Antimeridian crossing search.
    run(
      &store,
      &mut s,
      &[
        "GEOADD", "p:idl", "179.9", "0", "west", "-179.9", "0", "east",
      ],
    )
    .await?;
    let idl = run(
      &store,
      &mut s,
      &["GEORADIUS", "p:idl", "179.95", "0", "50", "km", "ASC"],
    )
    .await?;
    assert!(idl.contains("west") && idl.contains("east"));

    // Exact zero-radius match and BYPOLYGON across hemispheres.
    run(
      &store,
      &mut s,
      &[
        "GEOADD", "p:poly", "0", "45", "a", "10", "-20", "b", "0", "-60", "c",
      ],
    )
    .await?;
    let north = run(
      &store,
      &mut s,
      &[
        "GEOSEARCH",
        "p:poly",
        "BYPOLYGON",
        "4",
        "-90",
        "-30",
        "90",
        "-30",
        "90",
        "85",
        "-90",
        "85",
      ],
    )
    .await?;
    assert!(north.contains("$1\r\na\r\n"));
    assert!(north.contains("$1\r\nb\r\n"));
    assert!(!north.contains("$1\r\nc\r\n"));

    // Illegal option combinations.
    assert!(
      run(
        &store,
        &mut s,
        &["GEOSEARCH", "p:nyc", "BYRADIUS", "1", "km"],
      )
      .await?
      .starts_with("-ERR")
    );
    assert!(
      run(
        &store,
        &mut s,
        &[
          "GEOSEARCH",
          "p:nyc",
          "FROMLONLAT",
          "0",
          "0",
          "BYRADIUS",
          "1",
          "km",
          "STOREDIST",
        ],
      )
      .await?
      .starts_with("-ERR")
    );
    assert!(
      run(
        &store,
        &mut s,
        &["GEORADIUS", "p:nyc", "0", "0", "1", "km", "ANY"],
      )
      .await?
      .starts_with("-ERR")
    );
    assert!(
      run(
        &store,
        &mut s,
        &[
          "GEORADIUS",
          "p:nyc",
          "0",
          "0",
          "1",
          "km",
          "WITHDIST",
          "STORE",
          "p:dst"
        ],
      )
      .await?
      .starts_with("-ERR")
    );
    assert!(
      run(
        &store,
        &mut s,
        &[
          "GEORADIUS_RO",
          "p:nyc",
          "0",
          "0",
          "1",
          "km",
          "STORE",
          "p:dst"
        ],
      )
      .await?
      .starts_with("-ERR")
    );
    assert!(
      run(
        &store,
        &mut s,
        &[
          "GEORADIUSBYMEMBER_RO",
          "p:nyc",
          "central park",
          "5",
          "km",
          "WITHHASH",
        ],
      )
      .await?
      .starts_with("*3\r\n")
    );
    Ok(())
  })
}
