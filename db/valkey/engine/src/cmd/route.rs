//! Compile-time unified command routing index across connection and session commands.

use core::{cmp::Ordering, result::Result as CoreResult};

use super::{
  CmdDesc, CmdId, ConnClass, Entry, EntryFlags, ResolveErr, ResolvedCmd, table::CMD_TABLE_DATA,
};

/// Single-lookup routing outcome for an inbound connection command.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WireRoute {
  /// Connection-level control, reply-gate, or Pub/Sub command.
  Conn(ConnClass),
  /// Session/engine command resolution result.
  Session(CoreResult<ResolvedCmd, ResolveErr>),
}

#[derive(Clone, Copy)]
struct ContainerRef {
  bare: Option<&'static CmdDesc>,
  entries: EntryFlags,
  prefix_len: usize,
  sub_start: usize,
  sub_end: usize,
}

#[derive(Clone, Copy)]
enum WireItem {
  Engine(&'static CmdDesc),
  Container(ContainerRef),
  Conn(ConnClass),
}

#[derive(Clone, Copy)]
struct WireEntry {
  name: &'static [u8],
  item: WireItem,
}

const fn bytes_eq(a: &[u8], b: &[u8]) -> bool {
  if a.len() != b.len() {
    return false;
  }
  let mut idx = 0;
  while idx < a.len() {
    if a[idx] != b[idx] {
      return false;
    }
    idx += 1;
  }
  true
}

const fn bytes_eq_prefix(haystack: &[u8], prefix: &[u8]) -> bool {
  if haystack.len() < prefix.len() {
    return false;
  }
  let mut idx = 0;
  while idx < prefix.len() {
    if haystack[idx] != prefix[idx] {
      return false;
    }
    idx += 1;
  }
  true
}

const fn has_pipe(raw: &[u8]) -> bool {
  let mut idx = 0;
  while idx < raw.len() {
    if raw[idx] == b'|' {
      return true;
    }
    idx += 1;
  }
  false
}

const fn cmp_bytes(a: &[u8], b: &[u8]) -> Ordering {
  let min_len = if a.len() < b.len() { a.len() } else { b.len() };
  let mut idx = 0;
  while idx < min_len {
    if a[idx] < b[idx] {
      return Ordering::Less;
    }
    if a[idx] > b[idx] {
      return Ordering::Greater;
    }
    idx += 1;
  }
  if a.len() < b.len() {
    Ordering::Less
  } else if a.len() > b.len() {
    Ordering::Greater
  } else {
    Ordering::Equal
  }
}

const fn find_sub_range(container: &[u8]) -> (usize, usize) {
  let mut start = CMD_TABLE_DATA.len();
  let mut end = 0;
  let mut idx = 0;
  while idx < CMD_TABLE_DATA.len() {
    let cand = CMD_TABLE_DATA[idx].name;
    if cand.len() > container.len()
      && cand[container.len()] == b'|'
      && bytes_eq_prefix(cand, container)
    {
      if start == CMD_TABLE_DATA.len() {
        start = idx;
      }
      end = idx + 1;
    }
    idx += 1;
  }
  (start, end)
}

const fn find_bare(name: &[u8]) -> Option<&'static CmdDesc> {
  let mut idx = 0;
  while idx < CMD_TABLE_DATA.len() {
    if bytes_eq(CMD_TABLE_DATA[idx].name, name) {
      return Some(&CMD_TABLE_DATA[idx]);
    }
    idx += 1;
  }
  None
}

const fn command_container() -> WireItem {
  let (sub_start, sub_end) = find_sub_range(b"COMMAND");
  WireItem::Container(ContainerRef {
    bare: find_bare(b"COMMAND"),
    entries: EntryFlags::SESSION,
    prefix_len: b"COMMAND|".len(),
    sub_start,
    sub_end,
  })
}

const fn sub_container(name: &[u8], entries: EntryFlags) -> WireItem {
  let (sub_start, sub_end) = find_sub_range(name);
  WireItem::Container(ContainerRef {
    bare: None,
    entries,
    prefix_len: name.len() + 1,
    sub_start,
    sub_end,
  })
}

const SPECIALS: &[(&[u8], WireItem)] = &[
  (b"AUTH", WireItem::Conn(ConnClass::Auth)),
  (b"CLIENT", WireItem::Conn(ConnClass::Client)),
  (b"COMMAND", command_container()),
  (b"ECHO", WireItem::Conn(ConnClass::Echo)),
  (b"FUNCTION", sub_container(b"FUNCTION", EntryFlags::SESSION)),
  (b"HELLO", WireItem::Conn(ConnClass::Hello)),
  (b"PSUBSCRIBE", WireItem::Conn(ConnClass::PubSub)),
  (b"PUBLISH", WireItem::Conn(ConnClass::PubSub)),
  (b"PUBSUB", WireItem::Conn(ConnClass::PubSub)),
  (b"PUNSUBSCRIBE", WireItem::Conn(ConnClass::PubSub)),
  (b"QUIT", WireItem::Conn(ConnClass::Quit)),
  (b"RESET", WireItem::Conn(ConnClass::Reset)),
  (b"SCRIPT", sub_container(b"SCRIPT", EntryFlags::SESSION)),
  (b"SUBSCRIBE", WireItem::Conn(ConnClass::PubSub)),
  (b"UNSUBSCRIBE", WireItem::Conn(ConnClass::PubSub)),
  (
    b"XGROUP",
    sub_container(
      b"XGROUP",
      EntryFlags::SESSION
        .union(EntryFlags::SCRIPT)
        .union(EntryFlags::REPLICA),
    ),
  ),
  (
    b"XINFO",
    sub_container(b"XINFO", EntryFlags::SESSION.union(EntryFlags::SCRIPT)),
  ),
];

const fn skip_in_merge(name: &[u8]) -> bool {
  has_pipe(name) || bytes_eq(name, b"COMMAND")
}

const fn count_wire_entries() -> usize {
  let mut count = SPECIALS.len();
  let mut idx = 0;
  while idx < CMD_TABLE_DATA.len() {
    if !skip_in_merge(CMD_TABLE_DATA[idx].name) {
      count += 1;
    }
    idx += 1;
  }
  count
}

const WIRE_LEN: usize = count_wire_entries();

const DUMMY_ENTRY: WireEntry = WireEntry {
  name: b"",
  item: WireItem::Conn(ConnClass::Session),
};

const fn build_wire_table() -> [WireEntry; WIRE_LEN] {
  let mut out = [DUMMY_ENTRY; WIRE_LEN];
  let mut i = 0;
  let mut j = 0;
  let mut k = 0;
  while i < CMD_TABLE_DATA.len() && skip_in_merge(CMD_TABLE_DATA[i].name) {
    i += 1;
  }
  while i < CMD_TABLE_DATA.len() || j < SPECIALS.len() {
    let take_cmd = if j >= SPECIALS.len() {
      true
    } else if i >= CMD_TABLE_DATA.len() {
      false
    } else {
      matches!(
        cmp_bytes(CMD_TABLE_DATA[i].name, SPECIALS[j].0),
        Ordering::Less
      )
    };
    if take_cmd {
      out[k] = WireEntry {
        name: CMD_TABLE_DATA[i].name,
        item: WireItem::Engine(&CMD_TABLE_DATA[i]),
      };
      i += 1;
      while i < CMD_TABLE_DATA.len() && skip_in_merge(CMD_TABLE_DATA[i].name) {
        i += 1;
      }
    } else {
      out[k] = WireEntry {
        name: SPECIALS[j].0,
        item: SPECIALS[j].1,
      };
      j += 1;
    }
    k += 1;
  }
  out
}

const fn build_buckets(table: &[WireEntry]) -> [(u16, u16); 26] {
  let mut buckets = [(0_u16, 0_u16); 26];
  let mut idx = 0;
  while idx < table.len() {
    let first = table[idx].name[0];
    if first >= b'A' && first <= b'Z' {
      let b = (first - b'A') as usize;
      if buckets[b].1 == 0 {
        buckets[b].0 = idx as u16;
      }
      buckets[b].1 = (idx + 1) as u16;
    }
    idx += 1;
  }
  buckets
}

static WIRE_TABLE: [WireEntry; WIRE_LEN] = build_wire_table();
static WIRE_BUCKETS: [(u16, u16); 26] = build_buckets(&WIRE_TABLE);

#[inline]
pub(super) fn cmp_upper_ci(table_name: &[u8], query: &[u8]) -> Ordering {
  let min_len = table_name.len().min(query.len());
  for idx in 0..min_len {
    let ord = table_name[idx].cmp(&query[idx].to_ascii_uppercase());
    if ord != Ordering::Equal {
      return ord;
    }
  }
  table_name.len().cmp(&query.len())
}

#[inline]
fn lookup_wire(name: &[u8]) -> Option<&'static WireEntry> {
  let &first = name.first()?;
  let bucket = usize::from(first.to_ascii_uppercase().wrapping_sub(b'A'));
  let &(start, end) = WIRE_BUCKETS.get(bucket)?;
  let slice = WIRE_TABLE.get(usize::from(start)..usize::from(end))?;
  slice
    .binary_search_by(|entry| cmp_upper_ci(entry.name, name))
    .ok()
    .map(|idx| &slice[idx])
}

#[inline]
fn resolve_desc(
  entry: Entry,
  desc: &'static CmdDesc,
  arg_cnt: usize,
) -> CoreResult<ResolvedCmd, ResolveErr> {
  if !desc.allows(entry) {
    return Err(ResolveErr::NotAllowed);
  }
  let spec = desc.spec().ok_or(ResolveErr::Unsupported)?;
  if !spec.accepts_arg_cnt(arg_cnt + 1) {
    return Err(ResolveErr::Syntax);
  }
  if matches!(desc.id, CmdId::Ping) && arg_cnt > 1 {
    return Err(ResolveErr::Unsupported);
  }
  Ok(ResolvedCmd { desc, spec })
}

fn resolve_container(
  entry: Entry,
  info: ContainerRef,
  sub: Option<&[u8]>,
  arg_cnt: usize,
) -> CoreResult<ResolvedCmd, ResolveErr> {
  if !info.entries.contains(entry.flag()) {
    return Err(ResolveErr::NotAllowed);
  }
  let desc = match sub {
    None => info.bare.ok_or(ResolveErr::Syntax)?,
    Some(sub_name) => {
      let sub_slice = &CMD_TABLE_DATA[info.sub_start..info.sub_end];
      sub_slice
        .binary_search_by(|desc| cmp_upper_ci(&desc.name[info.prefix_len..], sub_name))
        .ok()
        .map(|idx| &sub_slice[idx])
        .ok_or(ResolveErr::Syntax)?
    }
  };
  if !desc.allows(entry) {
    return Err(ResolveErr::NotAllowed);
  }
  let spec = desc.spec().ok_or(ResolveErr::Unsupported)?;
  if !spec.accepts_arg_cnt(arg_cnt + 1) {
    return Err(ResolveErr::Syntax);
  }
  Ok(ResolvedCmd { desc, spec })
}

/// Returns the connection routing class for `name`, if it is a connection/PubSub command.
#[inline]
#[must_use]
pub fn conn_class(name: &[u8]) -> Option<ConnClass> {
  match lookup_wire(name).map(|entry| entry.item) {
    Some(WireItem::Conn(class)) => Some(class),
    _ => None,
  }
}

/// Returns whether `name` is a subcommand-only container (`SCRIPT`, `FUNCTION`, `XGROUP`, `XINFO`).
#[inline]
pub(super) fn is_script_container(name: &[u8]) -> bool {
  matches!(
    lookup_wire(name).map(|entry| entry.item),
    Some(WireItem::Container(info)) if info.bare.is_none()
  )
}

/// Single-lookup resolution for an engine entry (`Session`, `Script`, or `Replica`).
pub(super) fn resolve_entry(
  entry: Entry,
  name: &[u8],
  sub: Option<&[u8]>,
  arg_cnt: usize,
) -> CoreResult<ResolvedCmd, ResolveErr> {
  let Some(found) = lookup_wire(name) else {
    return Err(ResolveErr::Unsupported);
  };
  match found.item {
    WireItem::Conn(_) => Err(ResolveErr::Unsupported),
    WireItem::Engine(desc) => resolve_desc(entry, desc, arg_cnt),
    WireItem::Container(info) => resolve_container(entry, info, sub, arg_cnt),
  }
}

/// Single-lookup routing for inbound client connection commands.
#[must_use]
pub fn resolve_wire(name: &[u8], sub: Option<&[u8]>, arg_cnt: usize) -> WireRoute {
  let Some(found) = lookup_wire(name) else {
    return WireRoute::Session(Err(ResolveErr::Unsupported));
  };
  match found.item {
    WireItem::Conn(class) => WireRoute::Conn(class),
    WireItem::Engine(desc) => WireRoute::Session(resolve_desc(Entry::Session, desc, arg_cnt)),
    WireItem::Container(info) => {
      WireRoute::Session(resolve_container(Entry::Session, info, sub, arg_cnt))
    }
  }
}
