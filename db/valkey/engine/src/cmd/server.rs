//! Tenant-scoped `INFO`, `ROLE`, and `TIME` command handlers.

use std::time::{SystemTime, UNIX_EPOCH};

use anydb_base::OrgId;
use anydb_ddl::{
  SYS_VALKEY_DOMAIN_PREFIX, VALKEY_META_PREFIX_LEN, VALKEY_SPACE_IDENTITY, VALKEY_SPACE_ROTATION,
  valkey_meta_end, valkey_meta_prefix,
};
use anydb_spi_kv::{KeyRange, KvBatch, KvStore};
use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::{CmdArg, RespVersion};
use anydb_valkey_repl::{REPL_ID_LEN, ReplPos};
use itoa::Buffer;

use super::CmdId;
use crate::{Failure, Result, Session, storage::split};

const SECTION_SERVER: u8 = 1 << 0;
const SECTION_CLIENTS: u8 = 1 << 1;
const SECTION_REPLICATION: u8 = 1 << 2;
const SECTION_KEYSPACE: u8 = 1 << 3;
const SECTION_ALL: u8 = SECTION_SERVER | SECTION_CLIENTS | SECTION_REPLICATION | SECTION_KEYSPACE;

const POSITION_TAG: u8 = b'p';
const STAGING_TAG: u8 = b's';
const CHECKPOINT_HEAD_LEN: usize = 64;
const META_KEY_HEADER_LEN: usize = VALKEY_META_PREFIX_LEN + 8;
const KEYSPACE_SCAN_PAGE: usize = 256;
const KEYSPACE_SCAN_LIMIT: usize = 65_536;

/// Replication state read from durable control keys without exposing endpoint identities.
#[derive(Clone, Copy)]
struct ReplicaStatus {
  repl_id: [u8; REPL_ID_LEN],
  offset: u64,
  connected: bool,
  sync_in_progress: bool,
}

#[derive(Default)]
struct KeyspaceStats {
  keys: u64,
  expires: u64,
  ttl_sum_ms: u128,
}

/// Executes `INFO [section ...]`, `ROLE`, or `TIME` for the current session.
pub(crate) async fn run<K: KvStore>(
  session: &Session,
  store: &K,
  id: CmdId,
  args: &[CmdArg<'_>],
  now: u64,
) -> Result<Reply> {
  match id {
    CmdId::Info => info(session, store, args, now).await,
    CmdId::Role => role(session, store).await,
    CmdId::Time => time(),
    _ => Err(Failure::Command("ERR unsupported command")),
  }
}

fn control_resource_key(org: OrgId, tag: u8, resource: u64) -> Vec<u8> {
  let mut key = Vec::with_capacity(SYS_VALKEY_DOMAIN_PREFIX.len() + 8 + 1 + 8);
  key.extend_from_slice(SYS_VALKEY_DOMAIN_PREFIX);
  key.extend_from_slice(&org.get().to_be_bytes());
  key.push(tag);
  key.extend_from_slice(&resource.to_be_bytes());
  key
}

fn word_le(raw: &[u8]) -> Result<u64> {
  let bytes: [u8; 8] = raw.try_into().map_err(|_| Failure::Storage)?;
  Ok(u64::from_le_bytes(bytes))
}

fn decode_checkpoint_pos(raw: &[u8]) -> Result<ReplPos> {
  // Discard the trailing endpoint identity so upstream hosts never leak to clients.
  let (head, _source) = raw
    .split_first_chunk::<CHECKPOINT_HEAD_LEN>()
    .ok_or(Failure::Storage)?;
  let offset = word_le(&head[40..48])?;
  let generation = word_le(&head[48..56])?;
  if matches!(generation, 0 | u64::MAX) {
    return Err(Failure::Storage);
  }
  ReplPos::parse(&head[..REPL_ID_LEN], offset).map_err(|_| Failure::Storage)
}

async fn load_replica_status<K: KvStore>(
  store: &K,
  org: OrgId,
  resource: u64,
) -> Result<ReplicaStatus> {
  let pos_key = control_resource_key(org, POSITION_TAG, resource);
  let raw_pos = store.get(&pos_key, None, None).await?;
  let staging_key = control_resource_key(org, STAGING_TAG, resource);
  let raw_staging = store.get(&staging_key, None, None).await?;

  let sync_in_progress = match raw_staging {
    None => false,
    Some(raw) => {
      let marker: [u8; 8] = raw.try_into().map_err(|_| Failure::Storage)?;
      u64::from_be_bytes(marker) != 0
    }
  };
  let (repl_id, offset, connected) = match raw_pos.as_deref() {
    None => ([b'0'; REPL_ID_LEN], 0, false),
    Some(raw) => {
      let pos = decode_checkpoint_pos(raw)?;
      (pos.repl_id, pos.offset, true)
    }
  };
  Ok(ReplicaStatus {
    repl_id,
    offset,
    connected,
    sync_in_progress,
  })
}

fn section_mask(args: &[CmdArg<'_>]) -> u8 {
  if args.is_empty() {
    return SECTION_ALL;
  }
  let mut mask = 0_u8;
  for arg in args {
    let name = arg.as_bytes();
    if name.eq_ignore_ascii_case(b"default")
      || name.eq_ignore_ascii_case(b"all")
      || name.eq_ignore_ascii_case(b"everything")
    {
      mask |= SECTION_ALL;
    } else if name.eq_ignore_ascii_case(b"server") {
      mask |= SECTION_SERVER;
    } else if name.eq_ignore_ascii_case(b"clients") {
      mask |= SECTION_CLIENTS;
    } else if name.eq_ignore_ascii_case(b"replication") {
      mask |= SECTION_REPLICATION;
    } else if name.eq_ignore_ascii_case(b"keyspace") {
      mask |= SECTION_KEYSPACE;
    }
    // Unknown or unsupported node-level sections are ignored, matching Valkey.
  }
  mask
}

fn start_section(out: &mut Vec<u8>, title: &[u8]) {
  if !out.is_empty() {
    out.extend_from_slice(b"\r\n");
  }
  out.extend_from_slice(b"# ");
  out.extend_from_slice(title);
  out.extend_from_slice(b"\r\n");
}

fn push_field(out: &mut Vec<u8>, name: &[u8], value: &[u8]) {
  out.extend_from_slice(name);
  out.push(b':');
  out.extend_from_slice(value);
  out.extend_from_slice(b"\r\n");
}

fn push_u64_field(out: &mut Vec<u8>, name: &[u8], value: u64) {
  let mut buf = Buffer::new();
  push_field(out, name, buf.format(value).as_bytes());
}

fn after_key(key: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(key.len() + 1);
  out.extend_from_slice(key);
  out.push(0);
  out
}

async fn scan_keyspace<K: KvStore>(
  session: &Session,
  store: &K,
  now: u64,
) -> Result<KeyspaceStats> {
  let space = if session.access.replica {
    VALKEY_SPACE_ROTATION
  } else {
    VALKEY_SPACE_IDENTITY
  };
  let mut cursor = valkey_meta_prefix(session.org, session.generation, space, session.db);
  let end = valkey_meta_end(session.org, session.generation, space, session.db);
  let mut batch = KvBatch::new();
  let mut stats = KeyspaceStats::default();
  let mut scanned = 0_usize;

  while cursor < end {
    let range = KeyRange::forward(cursor, end.clone(), KEYSPACE_SCAN_PAGE);
    let status = store.scan_into(&range, None, &mut batch, None).await?;
    for (k, v) in batch.iter() {
      scanned = scanned.saturating_add(1);
      if scanned > KEYSPACE_SCAN_LIMIT {
        return Err(Failure::Command("ERR keyspace scan limit exceeded"));
      }
      let raw_key = k.get(META_KEY_HEADER_LEN..).ok_or(Failure::Storage)?;
      if !raw_key.starts_with(&session.access.prefix) {
        continue;
      }
      let (expiry, _tag, _body) = split(v)?;
      if expiry != 0 && expiry <= now {
        continue;
      }
      stats.keys = stats.keys.checked_add(1).ok_or(Failure::Storage)?;
      if expiry != 0 {
        stats.expires = stats.expires.checked_add(1).ok_or(Failure::Storage)?;
        stats.ttl_sum_ms = stats
          .ttl_sum_ms
          .checked_add(u128::from(expiry - now))
          .ok_or(Failure::Storage)?;
      }
    }
    if !status.has_more() {
      break;
    }
    let Some((last_key, _)) = batch.iter().next_back() else {
      break;
    };
    cursor = after_key(last_key);
  }
  Ok(stats)
}

async fn info<K: KvStore>(
  session: &Session,
  store: &K,
  args: &[CmdArg<'_>],
  now: u64,
) -> Result<Reply> {
  let mask = section_mask(args);
  let mut out = Vec::new();
  if mask & SECTION_SERVER != 0 {
    start_section(&mut out, b"Server");
    push_field(&mut out, b"server", b"anydb");
    push_u64_field(&mut out, b"selected_db", session.db);
    let proto = match session.version {
      RespVersion::Resp2 => b"2".as_slice(),
      RespVersion::Resp3 => b"3".as_slice(),
    };
    push_field(&mut out, b"resp_version", proto);
  }
  if mask & SECTION_CLIENTS != 0 {
    start_section(&mut out, b"Clients");
    push_u64_field(&mut out, b"connected_clients", 1);
    push_u64_field(&mut out, b"blocked_clients", 0);
  }
  if mask & SECTION_REPLICATION != 0 {
    start_section(&mut out, b"Replication");
    if session.access.replica {
      let status = load_replica_status(store, session.org, session.resource.get()).await?;
      push_field(&mut out, b"role", b"slave");
      push_field(
        &mut out,
        b"master_link_status",
        if status.connected { b"up" } else { b"down" },
      );
      push_u64_field(
        &mut out,
        b"master_sync_in_progress",
        u64::from(status.sync_in_progress),
      );
      push_field(&mut out, b"master_replid", &status.repl_id);
      push_u64_field(&mut out, b"slave_repl_offset", status.offset);
    } else {
      push_field(&mut out, b"role", b"master");
      push_u64_field(&mut out, b"connected_slaves", 0);
      push_u64_field(&mut out, b"master_repl_offset", 0);
    }
  }
  if mask & SECTION_KEYSPACE != 0 {
    start_section(&mut out, b"Keyspace");
    if session.access.read {
      let stats = scan_keyspace(session, store, now).await?;
      if stats.keys > 0 {
        let avg_ttl = if stats.expires == 0 {
          0
        } else {
          u64::try_from(stats.ttl_sum_ms / u128::from(stats.expires))
            .map_err(|_| Failure::Storage)?
        };
        let mut num = Buffer::new();
        out.extend_from_slice(b"db");
        out.extend_from_slice(num.format(session.db).as_bytes());
        out.extend_from_slice(b":keys=");
        out.extend_from_slice(num.format(stats.keys).as_bytes());
        out.extend_from_slice(b",expires=");
        out.extend_from_slice(num.format(stats.expires).as_bytes());
        out.extend_from_slice(b",avg_ttl=");
        out.extend_from_slice(num.format(avg_ttl).as_bytes());
        out.extend_from_slice(b"\r\n");
      }
    }
  }
  Ok(Reply::Bulk(out))
}

async fn role<K: KvStore>(session: &Session, store: &K) -> Result<Reply> {
  if !session.access.replica {
    return Ok(Reply::Array(vec![
      Reply::Bulk(b"master".to_vec()),
      Reply::Integer(0),
      Reply::Array(Vec::new()),
    ]));
  }
  let status = load_replica_status(store, session.org, session.resource.get()).await?;
  let state = if status.sync_in_progress {
    b"sync".as_slice()
  } else if status.connected {
    b"connected".as_slice()
  } else {
    b"connect".as_slice()
  };
  let offset = i64::try_from(status.offset).map_err(|_| Failure::Storage)?;
  Ok(Reply::Array(vec![
    Reply::Bulk(b"slave".to_vec()),
    Reply::Bulk(Vec::new()),
    Reply::Integer(0),
    Reply::Bulk(state.to_vec()),
    Reply::Integer(offset),
  ]))
}

fn time() -> Result<Reply> {
  let elapsed = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_err(|_| Failure::Command("ERR system clock before Unix epoch"))?;
  let mut sec_buf = Buffer::new();
  let mut usec_buf = Buffer::new();
  Ok(Reply::Array(vec![
    Reply::Bulk(sec_buf.format(elapsed.as_secs()).as_bytes().to_vec()),
    Reply::Bulk(usec_buf.format(elapsed.subsec_micros()).as_bytes().to_vec()),
  ]))
}
