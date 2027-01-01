//! Tenant-scoped `INFO`, `ROLE`, and `TIME` command handlers.

#[cfg(unix)]
use core::mem::MaybeUninit;
#[cfg(target_os = "windows")]
use core::mem::size_of;
#[cfg(target_os = "linux")]
use std::fs;
use std::{
  env::consts::{ARCH, OS},
  process::id as process_id,
  sync::OnceLock,
  time::{Instant, SystemTime, UNIX_EPOCH},
};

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
#[cfg(target_os = "windows")]
use windows_sys::Win32::{
  Foundation::FILETIME,
  System::{
    ProcessStatus::{GetProcessMemoryInfo, PROCESS_MEMORY_COUNTERS},
    Threading::{GetCurrentProcess, GetProcessTimes},
  },
};

use super::CmdId;
use crate::{Failure, Result, Session, storage::split};

const VALKEY_VERSION: &[u8] = b"9.2.2";
const REDIS_VERSION: &[u8] = b"9.2.2";

const SECTION_SERVER: u8 = 1 << 0;
const SECTION_CLIENTS: u8 = 1 << 1;
const SECTION_MEMORY: u8 = 1 << 2;
const SECTION_REPLICATION: u8 = 1 << 3;
const SECTION_CPU: u8 = 1 << 4;
const SECTION_KEYSPACE: u8 = 1 << 5;
const SECTION_ALL: u8 = SECTION_SERVER
  | SECTION_CLIENTS
  | SECTION_MEMORY
  | SECTION_REPLICATION
  | SECTION_CPU
  | SECTION_KEYSPACE;

static ENGINE_START: OnceLock<Instant> = OnceLock::new();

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

#[derive(Clone, Copy)]
struct ProcessCpu {
  sys_secs: u64,
  sys_usecs: u32,
  user_secs: u64,
  user_usecs: u32,
}

#[derive(Clone, Copy)]
struct ProcessMem {
  used_bytes: u64,
  rss_bytes: u64,
  peak_bytes: u64,
}

#[cfg(unix)]
fn c_field(raw: &[libc::c_char]) -> String {
  let bytes: Vec<u8> = raw
    .iter()
    .take_while(|&&b| b != 0)
    .map(|&b| b as u8)
    .collect();
  String::from_utf8_lossy(&bytes).into_owned()
}

#[cfg(unix)]
fn os_banner() -> String {
  let mut name = MaybeUninit::<libc::utsname>::zeroed();
  // SAFETY: `name` points to valid writable `libc::utsname` storage.
  let rc = unsafe { libc::uname(name.as_mut_ptr()) };
  if rc == 0 {
    // SAFETY: `uname` returned 0, so `name` is initialized.
    let info = unsafe { name.assume_init() };
    let sys = c_field(&info.sysname);
    let rel = c_field(&info.release);
    let mach = c_field(&info.machine);
    if !sys.is_empty() {
      return format!("{sys} {rel} {mach}");
    }
  }
  format!("{OS} {ARCH}")
}

#[cfg(not(unix))]
fn os_banner() -> String {
  format!("{OS} {ARCH}")
}

#[cfg(unix)]
fn timeval_parts(tv: libc::timeval) -> (u64, u32) {
  let secs = u64::try_from(tv.tv_sec).unwrap_or(0);
  let usecs = u32::try_from(tv.tv_usec).unwrap_or(0);
  (secs + u64::from(usecs / 1_000_000), usecs % 1_000_000)
}

#[cfg(target_os = "linux")]
fn linux_rss_bytes() -> Option<u64> {
  if let Ok(text) = fs::read_to_string("/proc/self/statm")
    && let Some(pages_raw) = text.split_whitespace().nth(1)
    && let Ok(pages) = pages_raw.parse::<u64>()
  {
    // SAFETY: `_SC_PAGESIZE` is a valid `sysconf` selector with no side effects.
    let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    if let Ok(page_bytes) = u64::try_from(page_size)
      && let Some(total) = pages.checked_mul(page_bytes)
      && total > 0
    {
      return Some(total);
    }
  }
  let text = fs::read_to_string("/proc/self/status").ok()?;
  for line in text.lines() {
    let Some(rest) = line.strip_prefix("VmRSS:") else {
      continue;
    };
    let kb = rest.split_whitespace().next()?.parse::<u64>().ok()?;
    return kb.checked_mul(1024).filter(|&b| b > 0);
  }
  None
}

#[cfg(all(unix, not(target_os = "linux")))]
fn linux_rss_bytes() -> Option<u64> {
  None
}

#[cfg(unix)]
fn rusage_rss_bytes(ru: &libc::rusage) -> Option<u64> {
  let raw = u64::try_from(ru.ru_maxrss).ok()?;
  let bytes = if cfg!(target_vendor = "apple") {
    raw
  } else {
    raw.checked_mul(1024)?
  };
  (bytes > 0).then_some(bytes)
}

#[cfg(unix)]
fn read_rusage() -> Result<libc::rusage> {
  let mut ru = MaybeUninit::<libc::rusage>::zeroed();
  // SAFETY: `ru` points to valid writable `libc::rusage` storage and `RUSAGE_SELF` is valid.
  let rc = unsafe { libc::getrusage(libc::RUSAGE_SELF, ru.as_mut_ptr()) };
  if rc != 0 {
    return Err(Failure::Storage);
  }
  // SAFETY: `getrusage` returned 0, so `ru` is initialized.
  Ok(unsafe { ru.assume_init() })
}

#[cfg(unix)]
fn read_process_cpu() -> Result<ProcessCpu> {
  let ru = read_rusage()?;
  let (sys_secs, sys_usecs) = timeval_parts(ru.ru_stime);
  let (user_secs, user_usecs) = timeval_parts(ru.ru_utime);
  Ok(ProcessCpu {
    sys_secs,
    sys_usecs,
    user_secs,
    user_usecs,
  })
}

#[cfg(unix)]
fn read_process_mem() -> Result<ProcessMem> {
  let ru = read_rusage()?;
  let peak_bytes = rusage_rss_bytes(&ru);
  let rss_bytes = linux_rss_bytes().or(peak_bytes).ok_or(Failure::Storage)?;
  Ok(ProcessMem {
    used_bytes: rss_bytes,
    rss_bytes,
    peak_bytes: peak_bytes.unwrap_or(rss_bytes).max(rss_bytes),
  })
}

#[cfg(target_os = "windows")]
fn filetime_parts(ft: FILETIME) -> (u64, u32) {
  let ticks = (u64::from(ft.dwHighDateTime) << 32) | u64::from(ft.dwLowDateTime);
  let total_usecs = ticks / 10;
  (total_usecs / 1_000_000, (total_usecs % 1_000_000) as u32)
}

#[cfg(target_os = "windows")]
fn read_process_cpu() -> Result<ProcessCpu> {
  let mut creation = FILETIME {
    dwLowDateTime: 0,
    dwHighDateTime: 0,
  };
  let mut exit = creation;
  let mut kernel = creation;
  let mut user = creation;
  // SAFETY: `GetCurrentProcess` returns a valid pseudo-handle and FILETIME pointers are valid.
  let ok = unsafe {
    GetProcessTimes(
      GetCurrentProcess(),
      &raw mut creation,
      &raw mut exit,
      &raw mut kernel,
      &raw mut user,
    )
  };
  if ok == 0 {
    return Err(Failure::Storage);
  }
  let (sys_secs, sys_usecs) = filetime_parts(kernel);
  let (user_secs, user_usecs) = filetime_parts(user);
  Ok(ProcessCpu {
    sys_secs,
    sys_usecs,
    user_secs,
    user_usecs,
  })
}

#[cfg(target_os = "windows")]
fn read_process_mem() -> Result<ProcessMem> {
  let mut counters = PROCESS_MEMORY_COUNTERS {
    cb: size_of::<PROCESS_MEMORY_COUNTERS>() as u32,
    PageFaultCount: 0,
    PeakWorkingSetSize: 0,
    WorkingSetSize: 0,
    QuotaPeakPagedPoolUsage: 0,
    QuotaPagedPoolUsage: 0,
    QuotaPeakNonPagedPoolUsage: 0,
    QuotaNonPagedPoolUsage: 0,
    PagefileUsage: 0,
    PeakPagefileUsage: 0,
  };
  // SAFETY: `GetCurrentProcess` returns a valid pseudo-handle and `counters.cb` matches struct size.
  let ok = unsafe {
    GetProcessMemoryInfo(
      GetCurrentProcess(),
      &raw mut counters,
      size_of::<PROCESS_MEMORY_COUNTERS>() as u32,
    )
  };
  if ok == 0 {
    return Err(Failure::Storage);
  }
  let rss_bytes = u64::try_from(counters.WorkingSetSize).map_err(|_| Failure::Storage)?;
  let peak_bytes = u64::try_from(counters.PeakWorkingSetSize).map_err(|_| Failure::Storage)?;
  if rss_bytes == 0 {
    return Err(Failure::Storage);
  }
  Ok(ProcessMem {
    used_bytes: rss_bytes,
    rss_bytes,
    peak_bytes: peak_bytes.max(rss_bytes),
  })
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
    } else if name.eq_ignore_ascii_case(b"memory") {
      mask |= SECTION_MEMORY;
    } else if name.eq_ignore_ascii_case(b"replication") {
      mask |= SECTION_REPLICATION;
    } else if name.eq_ignore_ascii_case(b"cpu") {
      mask |= SECTION_CPU;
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

fn push_cpu_field(out: &mut Vec<u8>, name: &[u8], secs: u64, usecs: u32) {
  let mut buf = Buffer::new();
  out.extend_from_slice(name);
  out.push(b':');
  out.extend_from_slice(buf.format(secs).as_bytes());
  out.push(b'.');
  let mut frac = [b'0'; 6];
  let mut rem = usecs % 1_000_000;
  for idx in (0..6).rev() {
    frac[idx] = b'0' + (rem % 10) as u8;
    rem /= 10;
  }
  out.extend_from_slice(&frac);
  out.extend_from_slice(b"\r\n");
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
    push_field(&mut out, b"valkey_version", VALKEY_VERSION);
    push_field(&mut out, b"redis_version", REDIS_VERSION);
    push_field(&mut out, b"redis_mode", b"standalone");
    let os = os_banner();
    push_field(&mut out, b"os", os.as_bytes());
    push_u64_field(&mut out, b"arch_bits", u64::from(usize::BITS));
    push_u64_field(&mut out, b"process_id", u64::from(process_id()));
    let uptime = ENGINE_START.get_or_init(Instant::now).elapsed().as_secs();
    push_u64_field(&mut out, b"uptime_in_seconds", uptime);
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
  if mask & SECTION_MEMORY != 0 {
    let mem = read_process_mem()?;
    start_section(&mut out, b"Memory");
    push_u64_field(&mut out, b"used_memory", mem.used_bytes);
    push_u64_field(&mut out, b"used_memory_rss", mem.rss_bytes);
    push_u64_field(&mut out, b"used_memory_peak", mem.peak_bytes);
    push_u64_field(&mut out, b"maxmemory", 0);
    push_field(&mut out, b"maxmemory_policy", b"noeviction");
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
  if mask & SECTION_CPU != 0 {
    let cpu = read_process_cpu()?;
    start_section(&mut out, b"CPU");
    push_cpu_field(&mut out, b"used_cpu_sys", cpu.sys_secs, cpu.sys_usecs);
    push_cpu_field(&mut out, b"used_cpu_user", cpu.user_secs, cpu.user_usecs);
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
