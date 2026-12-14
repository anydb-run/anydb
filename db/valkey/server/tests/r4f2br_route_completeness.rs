//! Routing completeness anchor across the dispatch tables.
//!
//! The generated perfect-hash probe table must route exactly the union of the
//! data [`CMD_TABLE`] and the platform dispatch set below: every name of the
//! union resolves through [`resolve`] with its own dispatch plane and every
//! data name resolves through [`lookup`] to its own identifier. A table
//! regeneration that drops one name fails here instead of surfacing as an
//! unknown-command protocol error at runtime.

use anydb_valkey_server::cmd_table::{
  CMD_TABLE, PubSubRoute, RouteKind, TxnRoute, lookup, resolve, routed_name_li,
};

/// Platform names outside the data table, with the dispatch plane each one
/// routes to. The list mirrors the non-data branches of the route builder, so
/// a new platform command added there must join this list in the same change.
const PLATFORM_LI: &[(&[u8], RouteKind)] = &[
  (b"QUIT", RouteKind::Quit),
  (b"RESET", RouteKind::Reset),
  (b"ECHO", RouteKind::Echo),
  (b"SLOWLOG", RouteKind::Slowlog),
  (b"MONITOR", RouteKind::Monitor),
  (b"ROLE", RouteKind::Role),
  (b"MULTI", RouteKind::Txn(TxnRoute::Multi)),
  (b"EXEC", RouteKind::Txn(TxnRoute::Exec)),
  (b"DISCARD", RouteKind::Txn(TxnRoute::Discard)),
  (b"WATCH", RouteKind::Txn(TxnRoute::Watch)),
  (b"UNWATCH", RouteKind::Txn(TxnRoute::Unwatch)),
  (b"REPLCONF", RouteKind::ReplOut),
  (b"PSYNC", RouteKind::ReplOut),
  (b"SYNC", RouteKind::ReplOut),
  (b"WAIT", RouteKind::ReplOut),
  (b"WAITAOF", RouteKind::ReplOut),
  (b"REPLICAOF", RouteKind::ReplCtl),
  (b"SLAVEOF", RouteKind::ReplCtl),
  (b"PUBLISH", RouteKind::PubSub(PubSubRoute::Publish)),
  (b"SPUBLISH", RouteKind::PubSub(PubSubRoute::SPublish)),
  (b"SUBSCRIBE", RouteKind::PubSub(PubSubRoute::Subscribe)),
  (b"PSUBSCRIBE", RouteKind::PubSub(PubSubRoute::PSubscribe)),
  (b"SSUBSCRIBE", RouteKind::PubSub(PubSubRoute::SSubscribe)),
  (b"UNSUBSCRIBE", RouteKind::PubSub(PubSubRoute::Unsubscribe)),
  (
    b"PUNSUBSCRIBE",
    RouteKind::PubSub(PubSubRoute::PUnsubscribe),
  ),
  (
    b"SUNSUBSCRIBE",
    RouteKind::PubSub(PubSubRoute::SUnsubscribe),
  ),
  (b"PUBSUB", RouteKind::PubSub(PubSubRoute::Introspect)),
  (b"AUTH", RouteKind::Core),
  (b"HELLO", RouteKind::Core),
  (b"PING", RouteKind::Core),
  (b"SELECT", RouteKind::Core),
  (b"CLIENT", RouteKind::Core),
  (b"COMMAND", RouteKind::Core),
  (b"INFO", RouteKind::Core),
  (b"ACL", RouteKind::Core),
];

#[test]
fn every_data_name_routes_to_its_own_identifier() {
  assert!(!CMD_TABLE.is_empty());
  for (name, id) in CMD_TABLE {
    let route = resolve(name).unwrap_or_else(|| panic!("{name:?} left the route table"));
    assert_eq!(route.kind, RouteKind::Data(*id), "{name:?} drifted plane");
    assert_eq!(lookup(name), Some(*id), "{name:?} drifted identifier");
  }
}

#[test]
fn every_platform_name_routes_to_its_own_plane() {
  for (name, want) in PLATFORM_LI {
    let route = resolve(name).unwrap_or_else(|| panic!("{name:?} left the route table"));
    assert_eq!(&route.kind, want, "{name:?} drifted plane");
  }
}

#[test]
fn data_and_platform_dispatch_is_disjoint() {
  for (name, _) in PLATFORM_LI {
    assert!(
      lookup(name).is_none(),
      "{name:?} is both a data command and a platform command"
    );
  }
}

/// Exact set equality between the generated probe table and the routed union.
///
/// The forward-only checks above stay blind to a name the table gains without
/// a matching [`CMD_TABLE`] row or platform branch: `route_kind` answers it
/// with the `Core` catch-all and every resolve still succeeds. This assertion
/// compares the sorted name sets, so such a stray name fails here.
#[test]
fn route_table_equals_the_data_and_platform_union() {
  let mut want: Vec<&[u8]> = CMD_TABLE
    .iter()
    .map(|(name, _)| *name)
    .chain(PLATFORM_LI.iter().map(|(name, _)| *name))
    .collect();
  want.sort_unstable();
  let mut have: Vec<&[u8]> = routed_name_li().to_vec();
  have.sort_unstable();
  assert_eq!(
    have, want,
    "route table drifted from the data and platform union"
  );
}
